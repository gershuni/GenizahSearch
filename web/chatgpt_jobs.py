"""Bounded research jobs whose opaque IDs survive changes in ChatGPT egress IP.

These are separate from the existing IP-bound research jobs. IDs are private
bearer capabilities, not manuscript links. No job listing endpoint is exposed.
"""
import asyncio
from contextlib import asynccontextmanager
import time
import json

from fastapi import Request
from fastapi.responses import JSONResponse, Response

from web.api_hardening import API_CHANNEL_SCOPE_KEY
from web.chatgpt_api import CHUNK_JOB_SCOPE_KEY
from web.research_api import APIJob, BUSY_RETRY_SECONDS, release_oldest_finished
from web.chatgpt_pagination import build_pages, page_budget, MAX_STORED_BYTES

# Admission counts only jobs still queued or running; finished results are bounded by
# MAX_RETAINED_JOBS and MAX_CACHE_BYTES, and the oldest are released first to make room
# (web/research_api.py says why).
MAX_ACTIVE_JOBS = 32
MAX_ACTIVE_PER_OWNER = 2
MAX_RETAINED_JOBS = 512
MAX_JOB_SECONDS = 600
RETENTION_SECONDS = 600
POLL_SECONDS = 10
MAX_CACHE_BYTES = 64 * 1024 * 1024
MAX_RAW_BYTES = 16 * 1024 * 1024
RETRIEVALS_PER_MINUTE = 60
# Chunk parallels run up to the website's time limit (three minutes) on a research
# worker shared with website searches, and these jobs bypass the API's heavy-search
# budget: at most this many run at once, so they can never hold every worker.
MAX_ACTIVE_CHUNK_JOBS = 1
CHUNK_BUSY_RETRY_SECONDS = 30


def register_chatgpt_jobs(app, handlers, prepare, finish, owner):
    jobs = {}
    app.state.chatgpt_jobs = jobs

    def error(code, message, status):
        return JSONResponse({'error': {'code': code, 'message': message}}, status_code=status,
                            headers={'Cache-Control': 'no-store'})

    def busy(code, message, status, retry_after=None):
        """A refusal that started no search: the same request may be sent after Retry-After."""
        response = error(code, message, status)
        response.headers['Retry-After'] = str(BUSY_RETRY_SECONDS if retry_after is None else retry_after)
        return response

    def make_room(active):
        """Release the oldest finished results until a new job's saved pages fit beside the rest."""
        # Running jobs, this one included, count too: once they finish no release runs,
        # so the store holds at most MAX_RETAINED_JOBS jobs of either kind.
        release_oldest_finished(jobs, max_count=MAX_RETAINED_JOBS - active,
                                # Each running job, this one included, reserves MAX_STORED_BYTES.
                                max_bytes=MAX_CACHE_BYTES - (active + 1) * MAX_STORED_BYTES,
                                size=lambda job: job.stored_bytes)

    def prune():
        now = time.monotonic()
        for token, job in list(jobs.items()):
            if job.finished is not None and now - job.finished >= RETENTION_SECONDS:
                del jobs[token]

    def pending(job):
        return JSONResponse({'job_id': job.token, 'state': job.state,
                             'status': job.status, 'progress': list(job.progress),
                             'next_action': 'getResearchJob', 'poll_after_seconds': 2,
                             'retention_seconds': RETENTION_SECONDS}, status_code=202,
                            headers={'Cache-Control': 'no-store', 'Retry-After': '2'})

    async def run(job, handler, request):
        # Read the caller's channel here, before the pagination closure is handed to a
        # thread: MCP pages are sized for MCP's serializer (web/chatgpt_pagination.py).
        page_bytes, measure = page_budget(request.scope.get(API_CHANNEL_SCOPE_KEY))
        try:
            response = await asyncio.wait_for(handler(request), MAX_JOB_SECONDS)
            if not isinstance(response, Response):
                response = JSONResponse(response)
            if response.status_code < 400:
                if len(response.body) > MAX_RAW_BYTES:
                    raise ValueError('Search output exceeds the storage allowance; narrow the query.')
                def paginate():
                    return build_pages(json.loads(response.body), job.token,
                                       page_bytes=page_bytes, measure=measure)
                # Serialization is performed once off the event loop.
                pages, size = await asyncio.to_thread(paginate)
                prune()
                if sum(getattr(j, 'stored_bytes', 0) for j in jobs.values()) + size > MAX_CACHE_BYTES:
                    raise ValueError('Saved result capacity is full; try later or narrow the query.')
                job.pages, job.stored_bytes = pages, size
                job.response = Response(status_code=200)
            else:
                job.response = finish(response)
        except ValueError:
            job.response = error('chatgpt_storage_limit',
                                 'Search results could not be stored within the transfer allowance; narrow the query or try later.', 503)
        except TimeoutError:
            job.response = error('research_job_timeout', 'Search exceeded the background job allowance. No complete result is available.', 504)
        except asyncio.CancelledError:
            job.response = error('job_cancelled', 'The search job was cancelled.', 409)
            raise
        except Exception:
            job.response = error('research_job_failed', 'The search could not complete. No complete result is available.', 500)
        finally:
            job.cancel.set()
            job.finished = time.monotonic()
            job.state = 'completed' if job.response.status_code < 400 else 'failed'

    def submit(kind):
        async def endpoint(request: Request):
            client = owner(request)  # Same mode gate/proxy rules as original API.
            if isinstance(client, JSONResponse):
                return client
            prepared = await prepare(kind, request)
            if isinstance(prepared, JSONResponse):
                return prepared
            prune()
            # No await between admission and insertion.
            active = [j for j in jobs.values() if j.finished is None]
            if len(active) >= MAX_ACTIVE_JOBS:
                return busy('research_queue_full', 'Every background search slot is running a search. '
                            'Retry after the indicated delay; no search was started.', 503)
            if (len(active) + 1) * MAX_STORED_BYTES > MAX_CACHE_BYTES:
                # Finished results make room (make_room); running searches cannot.
                return busy('chatgpt_storage_limit', 'Saved-result capacity is held by running searches. '
                            'Retry after the indicated delay; no new search was started.', 503)
            if sum(j.owner == client for j in active) >= MAX_ACTIVE_PER_OWNER:
                return busy('research_jobs_busy', 'Two searches from this address are already running. '
                            'Retry after the indicated delay; no search was started.', 429)
            chunk = bool(prepared.scope.get(CHUNK_JOB_SCOPE_KEY))
            if chunk and sum(getattr(j, 'chunk', False) for j in active) >= MAX_ACTIVE_CHUNK_JOBS:
                return busy('research_jobs_busy', 'Another chunk search is running on the shared search '
                            'workers. Retry after the indicated delay; no search was started.', 429,
                            CHUNK_BUSY_RETRY_SECONDS)
            make_room(len(active))
            job = APIJob(client)
            job.chunk = chunk
            job.response = None
            job.pages, job.stored_bytes = {}, 0
            job.read_times = []
            job.polling = False
            jobs[job.token] = job
            prepared.scope = dict(prepared.scope, research_job=job)
            job.task = asyncio.create_task(run(job, handlers['/' + kind], prepared))
            return pending(job)
        return endpoint

    async def poll(request: Request, job_id: str):
        guard = owner(request)  # Gate still applies; possession of the ID authorizes retrieval.
        if isinstance(guard, JSONResponse):
            return guard
        prune()
        job = jobs.get(job_id)
        if job is None:
            return error('job_not_found', 'Job ID is unknown, expired, or lost after a server restart. This is not an empty search result.', 404)
        try:
            page = int(request.query_params.get('page', '0'))
            collection = request.query_params.get('collection', 'results')
            if page < 0 or collection not in ('results', 'filtered'):
                raise ValueError()
        except ValueError:
            return error('invalid_page', 'Use a nonnegative page number and results or filtered collection.', 400)
        now = time.monotonic()
        job.read_times = [stamp for stamp in job.read_times if now - stamp < 60]
        if len(job.read_times) >= RETRIEVALS_PER_MINUTE or job.polling:
            response = error('rate_limited', 'Retrieve pages sequentially; retry after the indicated delay.', 429)
            response.headers['Retry-After'] = '2' if job.polling else '60'
            return response
        job.read_times.append(now)
        if job.finished is None:
            # A cancelled/disconnected poll must never cancel the running search.
            job.polling = True
            try:
                await asyncio.wait({job.task}, timeout=POLL_SECONDS)
            finally:
                job.polling = False
        if job.finished is None:
            return pending(job)
        response = job.response
        if job.pages:
            pages = job.pages[collection]
            if page >= len(pages):
                return error('invalid_page', 'Page is beyond the saved results. Follow pagination.next_page.', 400)
            return Response(pages[page], media_type='application/json', headers={'Cache-Control': 'no-store'})
        response.headers['Cache-Control'] = 'no-store'
        return response

    async def shutdown():
        tasks = []
        for job in jobs.values():
            job.cancel.set()
            if job.task is not None and not job.task.done():
                job.task.cancel()
                tasks.append(job.task)
        await asyncio.gather(*tasks, return_exceptions=True)
        jobs.clear()

    app.state.shutdown_chatgpt_jobs = shutdown
    previous_lifespan = app.router.lifespan_context

    @asynccontextmanager
    async def lifespan(application):
        async with previous_lifespan(application) as state:
            try:
                yield state
            finally:
                await shutdown()

    app.router.lifespan_context = lifespan
    app.add_api_route('/chatgpt/search/jobs', submit('search'), methods=['POST'], include_in_schema=False)
    app.add_api_route('/chatgpt/parallels/jobs', submit('parallels'), methods=['POST'], include_in_schema=False)
    app.add_api_route('/chatgpt/jobs/{job_id}', poll, methods=['GET'], include_in_schema=False)
