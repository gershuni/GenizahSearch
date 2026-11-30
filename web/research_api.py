"""Bounded background API jobs; existing endpoint responses are preserved."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
import json
from pathlib import Path
import secrets
import tempfile
import threading
import time

from fastapi import Request
from fastapi.responses import JSONResponse, Response
from pydantic import ValidationError

# Admission counts only jobs still queued or running. Finished jobs are kept for their
# retention so a client can fetch the result, but they hold no worker: until 2026-11-30
# both job stores refused a new job once 32 jobs were merely KEPT, which capped the whole
# server at 32 searches per ten minutes however idle it was (19% of one long agent
# session's searches were refused that way). Finished results are bounded on their own
# (MAX_RETAINED_JOBS and a byte limit), and the oldest are released early to make room.
MAX_ACTIVE_JOBS = 32
MAX_ACTIVE_PER_OWNER = 2
MAX_RETAINED_JOBS = 512
MAX_RESULT_BYTES = 16 * 1024**2
# Disk for kept results: what 32 results at the size limit took before.
MAX_RETAINED_BYTES = 32 * MAX_RESULT_BYTES
# Most searches finish in under half a second, so a full store frees up within seconds.
BUSY_RETRY_SECONDS = 5


@dataclass
class APIJob:
    owner: str
    token: str = field(default_factory=lambda: secrets.token_urlsafe(32))
    cancel: threading.Event = field(default_factory=threading.Event)
    state: str = 'queued'
    status: str = 'Queued'
    progress: tuple = (0, 0)
    task: asyncio.Task | None = None
    finished: float | None = None
    http_status: int = 200
    media_type: str = 'application/json'
    stored_bytes: int = 0  # the kept result's size, once finished

    def update(self, status, progress):
        self.status = status
        self.progress = progress
        self.state = 'queued' if status.startswith(('Queued', 'Waiting')) else 'running'


def busy_refusal(code, message, status):
    """A refusal that started nothing, with the delay after which the same request may be sent again."""
    return JSONResponse({'error': {'code': code, 'message': message}}, status_code=status,
                        headers={'Retry-After': str(BUSY_RETRY_SECONDS)})


def release_oldest_finished(jobs, *, max_count, max_bytes, size, release=None):
    """Drop the oldest finished jobs of *jobs* until fewer than *max_count* are left and
    their *size* sums to at most *max_bytes*. Jobs still queued or running are never
    touched. *release* is called with each dropped job (to delete its stored result)."""
    finished = sorted((job for job in jobs.values() if job.finished is not None),
                      key=lambda job: job.finished)
    count, total = len(finished), sum(size(job) for job in finished)
    for job in finished:
        if count < max_count and total <= max_bytes:
            break
        jobs.pop(job.token, None)
        if release is not None:
            release(job)
        count -= 1
        total -= size(job)


def register_research_api(app, prefix, search_endpoint, parallels_endpoint):
    from shared.api_errors import APIError
    from web.search_api import SearchRequest, ParallelsRequest, enforce_mode_gate, _resolve_rate_limit_key

    directory = tempfile.TemporaryDirectory(prefix='genizah-api-jobs-')
    root = Path(directory.name)
    records = {}
    # Kept by app state so its lifetime matches the serving app, not a request.
    app.state.research_api_jobs = records
    app.state.research_api_directory = directory
    ttl = 600

    async def shutdown():
        tasks = []
        for job in records.values():
            job.cancel.set()
            if job.task is not None and not job.task.done():
                job.task.cancel()
                tasks.append(job.task)
        await asyncio.gather(*tasks, return_exceptions=True)
        directory.cleanup()

    # Starlette 1.x has no add_event_handler. A mounted sub-app's lifespan never
    # runs, so web/main.py also registers this on the host app (as for
    # shutdown_chatgpt_jobs); the lifespan covers a top-level FastAPI app.
    app.state.shutdown_research_api_jobs = shutdown
    if hasattr(app, 'on_shutdown'):
        app.on_shutdown(shutdown)
    else:
        previous_lifespan = app.router.lifespan_context

        @asynccontextmanager
        async def lifespan(application):
            async with previous_lifespan(application) as state:
                try:
                    yield state
                finally:
                    await shutdown()

        app.router.lifespan_context = lifespan

    def error(code, message, status):
        return JSONResponse({'error': {'code': code, 'message': message}}, status_code=status)

    def prune():
        for token, job in list(records.items()):
            if job.finished is not None and time.monotonic() - job.finished >= ttl:
                records.pop(token)
                (root / token).unlink(missing_ok=True)

    def owner(request):
        enforce_mode_gate(request)
        return _resolve_rate_limit_key(request)

    async def execute(job, handler, scope, body):
        async def receive():
            return {'type': 'http.request', 'body': body, 'more_body': False}
        try:
            response = await handler(Request(scope, receive))
            if not isinstance(response, Response):
                response = JSONResponse(response)
            if len(response.body) > MAX_RESULT_BYTES:
                response = error('research_result_too_large',
                                 'Result exceeded the background transfer allowance.', 503)
            job.http_status = response.status_code
            job.media_type = response.media_type or 'application/json'
            await asyncio.to_thread((root / job.token).write_bytes, response.body)
            job.stored_bytes = len(response.body)
            job.state = 'completed' if response.status_code < 400 else 'failed'
            job.status = job.state.capitalize()
        except (asyncio.CancelledError, InterruptedError):
            job.state, job.status = 'cancelled', 'Cancelled'
        except Exception:
            job.state, job.status = 'failed', 'Search could not complete'
            job.http_status = 500
        finally:
            job.cancel.set()
            job.finished = time.monotonic()

    def refusal(client):
        """The busy refusal for a new job of *client*, or None when one may start now."""
        active = [job for job in records.values() if job.finished is None]
        if len(active) >= MAX_ACTIVE_JOBS:
            return busy_refusal('research_queue_full', 'Every background job slot is running a search. '
                                'Retry after the indicated delay; no job was started.', 503)
        if sum(job.owner == client for job in active) >= MAX_ACTIVE_PER_OWNER:
            return busy_refusal('research_jobs_busy', 'Two background jobs are already active for this '
                                'client. Retry after the indicated delay; no job was started.', 429)
        return None

    def make_room():
        """Release the oldest finished results until this job's result fits beside the rest."""
        active = sum(job.finished is None for job in records.values())
        release_oldest_finished(
            # Running jobs, this one included, count too: once they finish no release runs,
            # so the store holds at most MAX_RETAINED_JOBS jobs of either kind.
            records, max_count=MAX_RETAINED_JOBS - active,
            # Each running job, this one included, may still write up to MAX_RESULT_BYTES.
            max_bytes=MAX_RETAINED_BYTES - (active + 1) * MAX_RESULT_BYTES,
            size=lambda job: job.stored_bytes,
            release=lambda job: (root / job.token).unlink(missing_ok=True))

    def submit_endpoint(handler, model, route):
        async def submit(request: Request):
            try:
                client = owner(request)
            except APIError as exc:
                return error(exc.code, str(exc), exc.http_status)
            prune()
            refused = refusal(client)
            if refused is not None:
                return refused
            body = bytearray()
            async for chunk in request.stream():
                body.extend(chunk)
                if len(body) > 65536:
                    return error('invalid_request', 'Job request exceeds 64 KiB.', 413)
            try:
                parsed = json.loads(body)
                model.model_validate(parsed)
            except APIError as exc:
                # A model validator's coded rejection (gap over the limit, a
                # metadata mode with a gap) is the same answer the synchronous
                # route gives, not a bare 500.
                return error(exc.code, str(exc), exc.http_status)
            except (ValueError, ValidationError):
                return error('invalid_request', 'Request must match the corresponding search API schema.', 400)
            # Reading the body yields; repeat admission atomically with insertion.
            refused = refusal(client)
            if refused is not None:
                return refused
            make_room()
            job = APIJob(client)
            records[job.token] = job
            scope = dict(request.scope, research_job=job, path=f'{prefix}/{route}',
                         raw_path=f'{prefix}/{route}'.encode())
            job.task = asyncio.create_task(execute(job, handler, scope, bytes(body)))
            external_prefix = request.scope.get('root_path', '').rstrip('/') + prefix
            return JSONResponse({
                'job_id': job.token, 'state': 'queued', 'retention_seconds': ttl,
                'status_url': f'{external_prefix}/research/jobs/{job.token}',
                'result_url': f'{external_prefix}/research/jobs/{job.token}/result',
            }, status_code=202, headers={'Cache-Control': 'no-store'})
        return submit

    def lookup(request, token):
        client = owner(request)
        prune()
        job = records.get(token)
        return job if job is not None and job.owner == client else None

    async def status(request: Request, job_id: str):
        try:
            job = lookup(request, job_id)
        except APIError as exc:
            return error(exc.code, str(exc), exc.http_status)
        if job is None:
            return error('job_not_found', 'Job does not exist or has expired.', 404)
        return JSONResponse({'job_id': job.token, 'state': job.state, 'status': job.status,
                             'progress': list(job.progress), 'result_status': job.http_status if job.finished else None},
                            headers={'Cache-Control': 'no-store'})

    async def result(request: Request, job_id: str):
        try:
            job = lookup(request, job_id)
        except APIError as exc:
            return error(exc.code, str(exc), exc.http_status)
        if job is None:
            return error('job_not_found', 'Job does not exist or has expired.', 404)
        if job.finished is None:
            return error('job_pending', 'Search is still queued or running.', 409)
        if job.state == 'cancelled':
            return error('job_cancelled', 'Search was cancelled.', 409)
        path = root / job.token
        if not path.exists():
            return error('job_cancelled' if job.state == 'cancelled' else 'job_failed', job.status, 409)
        try:
            content = await asyncio.to_thread(path.read_bytes)
        except FileNotFoundError:
            # Expired or released to make room (make_room) while this read waited.
            return error('job_not_found', 'Job does not exist or has expired.', 404)
        return Response(content, status_code=job.http_status,
                        media_type=job.media_type, headers={'Cache-Control': 'no-store'})

    async def cancel(request: Request, job_id: str):
        try:
            job = lookup(request, job_id)
        except APIError as exc:
            return error(exc.code, str(exc), exc.http_status)
        if job is None:
            return error('job_not_found', 'Job does not exist or has expired.', 404)
        job.cancel.set()
        if job.finished is None:
            job.task.cancel()
            await asyncio.gather(job.task, return_exceptions=True)
            job.state, job.status = 'cancelled', 'Cancelled'
            job.finished = time.monotonic()
        return JSONResponse({'job_id': job.token, 'state': job.state}, headers={'Cache-Control': 'no-store'})

    app.add_api_route(f'{prefix}/search/jobs', submit_endpoint(search_endpoint, SearchRequest, 'search'), methods=['POST'])
    app.add_api_route(f'{prefix}/parallels/jobs', submit_endpoint(parallels_endpoint, ParallelsRequest, 'parallels'), methods=['POST'])
    app.add_api_route(f'{prefix}/research/jobs/{{job_id}}', status, methods=['GET'])
    app.add_api_route(f'{prefix}/research/jobs/{{job_id}}', cancel, methods=['DELETE'])
    app.add_api_route(f'{prefix}/research/jobs/{{job_id}}/result', result, methods=['GET'])
