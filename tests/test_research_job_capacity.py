"""Kept results never refuse a new search; only searches still running fill the job stores.

On 2026-11-29/30 one long agent session had 372 of its 2,003 searches refused with
research_queue_full while almost every search finished in under half a second: both job
stores (web/chatgpt_jobs.py, which the MCP server and the GPT use, and web/research_api.py)
counted FINISHED jobs, kept ten minutes for their results, against the 32-job limit. The
whole server could start 32 searches per ten minutes, however idle it was.
"""
import asyncio
from pathlib import Path
import time
from types import SimpleNamespace

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
import httpx

import web.chatgpt_jobs as chatgpt_jobs
import web.research_api as research_api
from web.chatgpt_api import register_chatgpt_api
from web.chatgpt_pagination import MAX_STORED_BYTES
from web.research_api import register_research_api

BODY = {'query': 'שלום', 'search_mode': 'exact'}
# Well past the old limit of 32 kept jobs.
MANY = 40


def payload():
    return {'schema_version': 1, 'count': 0, 'total': 0, 'request': BODY, 'results': [], 'warnings': []}


def facade(monkeypatch, handler):
    """The GPT/MCP job routes over *handler*, each request owned by its client address."""
    monkeypatch.setattr('web.chatgpt_api._job_owner', lambda request: request.client.host)
    monkeypatch.setattr(chatgpt_jobs, 'POLL_SECONDS', 0.05)
    child = FastAPI()
    for kind in ('search', 'parallels', 'browse', 'capabilities', 'criteria'):
        child.add_api_route('/' + kind, handler, methods=['POST', 'GET'])
    register_chatgpt_api(child)
    return child


def client(app, ip='192.0.2.1'):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app, client=(ip, 1)), base_url='http://test')


async def quick(request: Request):
    return JSONResponse(payload())


async def finish_job(http, token):
    for _ in range(100):
        response = await http.get('/chatgpt/jobs/' + token)
        if response.status_code != 202:
            return response
    raise AssertionError('job did not finish')


# --- the GPT/MCP job store (web/chatgpt_jobs.py) -----------------------------------------------

def test_many_quick_searches_in_a_row_are_all_admitted(monkeypatch):
    """The reproduction: before the fix the 33rd search was refused with nothing running."""
    async def exercise():
        child = facade(monkeypatch, quick)
        async with client(child) as http:
            for n in range(MANY):
                submitted = await http.post('/chatgpt/search/jobs', json=BODY)
                assert submitted.status_code == 202, (n, submitted.text)
                assert (await finish_job(http, submitted.json()['job_id'])).status_code == 200
        jobs = child.state.chatgpt_jobs
        assert len(jobs) == MANY and all(job.finished is not None for job in jobs.values())
        await child.state.shutdown_chatgpt_jobs()
    asyncio.run(exercise())


def test_the_oldest_kept_results_make_room(monkeypatch):
    monkeypatch.setattr(chatgpt_jobs, 'MAX_RETAINED_JOBS', 3)

    async def exercise():
        child = facade(monkeypatch, quick)
        async with client(child) as http:
            tokens = []
            for _ in range(5):
                tokens.append((await http.post('/chatgpt/search/jobs', json=BODY)).json()['job_id'])
                await finish_job(http, tokens[-1])
            # Admitting a job releases the oldest finished ones down to two, so with the
            # fifth's result three are kept: the third, the fourth and the fifth.
            assert list(child.state.chatgpt_jobs) == tokens[2:]
            for token in tokens[:2]:
                assert (await http.get('/chatgpt/jobs/' + token)).json()['error']['code'] == 'job_not_found'
            assert (await http.get('/chatgpt/jobs/' + tokens[-1])).status_code == 200
        await child.state.shutdown_chatgpt_jobs()
    asyncio.run(exercise())


def test_running_jobs_count_toward_the_kept_limit(monkeypatch):
    """Nothing is released when running jobs finish, so admission makes room for them too:
    the store never holds more than MAX_RETAINED_JOBS jobs, finished and running together."""
    monkeypatch.setattr(chatgpt_jobs, 'MAX_RETAINED_JOBS', 3)

    async def exercise():
        gate = asyncio.Event()
        gate.set()

        async def handler(request: Request):
            await gate.wait()
            return JSONResponse(payload())

        child = facade(monkeypatch, handler)
        async with client(child, '192.0.2.1') as one, client(child, '192.0.2.2') as two:
            finished = []
            for _ in range(2):
                finished.append((await one.post('/chatgpt/search/jobs', json=BODY)).json()['job_id'])
                await finish_job(one, finished[-1])
            gate.clear()
            running = [(await http.post('/chatgpt/search/jobs', json=BODY)).json()['job_id']
                       for http in (one, two)]
            assert len(child.state.chatgpt_jobs) == 3
            assert finished[0] not in child.state.chatgpt_jobs
            gate.set()
            for token, http in zip(running, (one, two)):
                await finish_job(http, token)
            assert len(child.state.chatgpt_jobs) == 3
        await child.state.shutdown_chatgpt_jobs()
    asyncio.run(exercise())


def test_running_api_jobs_count_toward_the_kept_limit(monkeypatch):
    monkeypatch.setenv('SEARCH_API_MODE', 'open')
    monkeypatch.setattr(research_api, 'MAX_RETAINED_JOBS', 3)

    async def exercise():
        gate = asyncio.Event()
        gate.set()

        async def handler(request):
            await gate.wait()
            return JSONResponse(payload())

        app = api_app(handler)
        async with client(app, '192.0.2.1') as one, client(app, '192.0.2.2') as two:
            for _ in range(2):
                await finish_api_job(one, await one.post('/api/search/jobs', json=BODY))
            gate.clear()
            running = [(http, await http.post('/api/search/jobs', json=BODY)) for http in (one, two)]
            assert len(app.state.research_api_jobs) == 3
            gate.set()
            for http, created in running:
                await finish_api_job(http, created)
            assert len(app.state.research_api_jobs) == 3
        app.state.research_api_directory.cleanup()
    asyncio.run(exercise())


def test_kept_result_bytes_make_room_too(monkeypatch):
    """Saved pages are bounded by MAX_CACHE_BYTES; a finished result gives way, never a refusal."""
    monkeypatch.setattr(chatgpt_jobs, 'MAX_CACHE_BYTES', 2 * MAX_STORED_BYTES)

    async def exercise():
        child = facade(monkeypatch, quick)
        async with client(child) as http:
            first = (await http.post('/chatgpt/search/jobs', json=BODY)).json()['job_id']
            await finish_job(http, first)
            child.state.chatgpt_jobs[first].stored_bytes = MAX_STORED_BYTES + 1
            second = await http.post('/chatgpt/search/jobs', json=BODY)
            assert second.status_code == 202
            assert first not in child.state.chatgpt_jobs
        await child.state.shutdown_chatgpt_jobs()
    asyncio.run(exercise())


def test_running_searches_still_fill_the_store_and_the_refusal_says_when_to_retry(monkeypatch):
    """The limit that protects the workers stays: it counts searches still running."""
    monkeypatch.setattr(chatgpt_jobs, 'MAX_ACTIVE_JOBS', 2)

    async def exercise():
        gate = asyncio.Event()

        async def held(request: Request):
            await gate.wait()
            return JSONResponse(payload())

        child = facade(monkeypatch, held)
        async with client(child, '192.0.2.1') as one, client(child, '192.0.2.2') as two, \
                client(child, '192.0.2.3') as three:
            running = [await one.post('/chatgpt/search/jobs', json=BODY),
                       await two.post('/chatgpt/search/jobs', json=BODY)]
            assert [response.status_code for response in running] == [202, 202]
            refused = await three.post('/chatgpt/search/jobs', json=BODY)
            assert refused.status_code == 503
            assert refused.json()['error']['code'] == 'research_queue_full'
            assert refused.headers['Retry-After'] == str(research_api.BUSY_RETRY_SECONDS)
            gate.set()
            for response, http in zip(running, (one, two)):
                await finish_job(http, response.json()['job_id'])
            assert (await three.post('/chatgpt/search/jobs', json=BODY)).status_code == 202
        await child.state.shutdown_chatgpt_jobs()
    asyncio.run(exercise())


def test_a_callers_third_running_search_is_refused_with_a_retry_delay(monkeypatch):
    async def exercise():
        gate = asyncio.Event()

        async def held(request: Request):
            await gate.wait()
            return JSONResponse(payload())

        child = facade(monkeypatch, held)
        async with client(child) as http:
            for _ in range(2):
                assert (await http.post('/chatgpt/search/jobs', json=BODY)).status_code == 202
            refused = await http.post('/chatgpt/search/jobs', json=BODY)
            assert refused.status_code == 429
            assert refused.json()['error']['code'] == 'research_jobs_busy'
            assert refused.headers['Retry-After'] == str(research_api.BUSY_RETRY_SECONDS)
            gate.set()
        await child.state.shutdown_chatgpt_jobs()
    asyncio.run(exercise())


# --- the IP-bound API job store (web/research_api.py) -------------------------------------------

def api_app(handler):
    app = FastAPI()
    register_research_api(app, '/api', handler, handler)
    return app


async def finish_api_job(http, created):
    status_url = created.json()['status_url']
    for _ in range(200):
        if (await http.get(status_url)).json()['state'] not in ('queued', 'running'):
            return
        await asyncio.sleep(0.005)
    raise AssertionError('job did not finish')


def test_many_quick_api_jobs_in_a_row_are_all_admitted(monkeypatch):
    monkeypatch.setenv('SEARCH_API_MODE', 'open')

    async def exercise():
        app = api_app(quick)
        async with client(app) as http:
            for n in range(MANY):
                created = await http.post('/api/search/jobs', json=BODY)
                assert created.status_code == 202, (n, created.text)
                await finish_api_job(http, created)
                assert (await http.get(created.json()['result_url'])).status_code == 200
        app.state.research_api_directory.cleanup()
    asyncio.run(exercise())


def test_released_api_results_are_deleted(monkeypatch):
    monkeypatch.setenv('SEARCH_API_MODE', 'open')
    monkeypatch.setattr(research_api, 'MAX_RETAINED_JOBS', 2)

    async def exercise():
        app = api_app(quick)
        root = app.state.research_api_directory.name
        async with client(app) as http:
            created = []
            for _ in range(3):
                created.append(await http.post('/api/search/jobs', json=BODY))
                await finish_api_job(http, created[-1])
            oldest = created[0].json()['job_id']
            assert oldest not in app.state.research_api_jobs
            assert not (Path(root) / oldest).exists()
            assert (await http.get(created[0].json()['status_url'])).status_code == 404
            assert (await http.get(created[-1].json()['result_url'])).status_code == 200
        app.state.research_api_directory.cleanup()
    asyncio.run(exercise())


def test_a_result_released_while_it_is_read_is_job_not_found(monkeypatch):
    """A result file can go (expiry, or released to make room) after the result route saw it
    and before its read in a thread opened it: that is the expiry answer, not a 500."""
    monkeypatch.setenv('SEARCH_API_MODE', 'open')

    async def exercise():
        app = api_app(quick)
        async with client(app) as http:
            created = await http.post('/api/search/jobs', json=BODY)
            await finish_api_job(http, created)
            real_read = Path.read_bytes

            def released_meanwhile(path):
                path.unlink()
                return real_read(path)
            monkeypatch.setattr(Path, 'read_bytes', released_meanwhile)
            response = await http.get(created.json()['result_url'])
            monkeypatch.setattr(Path, 'read_bytes', real_read)
            assert response.status_code == 404
            assert response.json()['error']['code'] == 'job_not_found'
        app.state.research_api_directory.cleanup()
    asyncio.run(exercise())


def test_running_api_jobs_still_fill_the_store(monkeypatch):
    monkeypatch.setenv('SEARCH_API_MODE', 'open')
    monkeypatch.setattr(research_api, 'MAX_ACTIVE_JOBS', 1)

    async def exercise():
        async def held(request):
            await asyncio.Event().wait()

        app = api_app(held)
        async with client(app, '192.0.2.1') as one, client(app, '192.0.2.2') as two:
            running = await one.post('/api/search/jobs', json=BODY)
            assert running.status_code == 202
            refused = await two.post('/api/search/jobs', json=BODY)
            assert refused.status_code == 503 and refused.json()['error']['code'] == 'research_queue_full'
            assert refused.headers['Retry-After'] == str(research_api.BUSY_RETRY_SECONDS)
            busy = await one.post('/api/search/jobs', json=BODY)
            assert busy.status_code == 503  # the store is full before this client's own cap
            await one.delete(running.json()['status_url'])
            assert (await two.post('/api/search/jobs', json=BODY)).status_code == 202
            for job in list(app.state.research_api_jobs.values()):
                job.task.cancel()
        app.state.research_api_directory.cleanup()
    asyncio.run(exercise())


# --- the release rule itself --------------------------------------------------------------------

def release_oldest_finished(*args, **kwargs):
    return research_api.release_oldest_finished(*args, **kwargs)


def job(token, finished, size=0):
    return SimpleNamespace(token=token, finished=finished, stored_bytes=size)


def test_release_takes_the_oldest_finished_and_never_a_running_job():
    now = time.monotonic()
    jobs = {j.token: j for j in (job('running', None), job('new', now), job('old', now - 9),
                                  job('mid', now - 5))}
    released = []
    release_oldest_finished(jobs, max_count=2, max_bytes=10**9, size=lambda j: j.stored_bytes,
                            release=released.append)
    assert [j.token for j in released] == ['old', 'mid']
    assert set(jobs) == {'running', 'new'}


def test_release_frees_bytes_oldest_first():
    now = time.monotonic()
    jobs = {j.token: j for j in (job('a', now - 3, 50), job('b', now - 2, 50), job('c', now - 1, 50))}
    release_oldest_finished(jobs, max_count=100, max_bytes=60, size=lambda j: j.stored_bytes)
    assert list(jobs) == ['c']
