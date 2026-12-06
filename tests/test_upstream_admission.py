# -*- coding: utf-8 -*-
"""Admission per upstream for the library image proxies (web/upstream_admission.py).

Driven at the ASGI level (a FastAPI app called with hand-made scope/receive/send), with fake
blocking bodies and no network. Pins:

- a healthy host refuses nothing in a burst of 30 requests, and never runs more than
  UPSTREAM_HOST_MAX_FETCHES at once;
- a stalled host holds at most its own 6 threads; the shared pool (anyio's default limiter,
  Starlette's threadpool) is never borrowed for an admitted body;
- a full queue is refused at once, and a wait past UPSTREAM_HOST_QUEUE_WAIT is refused when it
  ends: 503, Retry-After 2, Cache-Control no-store;
- a browser that goes away while queued gives its place back and its body never runs;
- a browser that goes away after admission does not cancel the running body;
- ``host_of`` answering None runs the function in the shared pool, as before;
- the route keeps its parameters (path and query), its OpenAPI shows no Request parameter,
  and the plain function stays callable as ``.sync``.
"""
from __future__ import annotations

import threading
import time

import anyio
import anyio.to_thread
import pytest
from fastapi import FastAPI
from starlette.responses import Response

from web import upstream_admission as ua


def _scope(path, query=b''):
    return {
        'type': 'http', 'asgi': {'version': '3.0'}, 'http_version': '1.1', 'method': 'GET',
        'scheme': 'http', 'path': path, 'raw_path': path.encode(), 'query_string': query,
        'root_path': '', 'headers': [(b'host', b'testserver')],
        'client': ('198.51.100.7', 1234), 'server': ('testserver', 80),
    }


def _receive_forever():
    sent = []

    async def receive():
        if not sent:
            sent.append(1)
            return {'type': 'http.request', 'body': b'', 'more_body': False}
        await anyio.sleep_forever()
    return receive


def _receive_disconnect_on(event: anyio.Event):
    sent = []

    async def receive():
        if not sent:
            sent.append(1)
            return {'type': 'http.request', 'body': b'', 'more_body': False}
        await event.wait()
        return {'type': 'http.disconnect'}
    return receive


async def _call(app, path, receive=None, query=b''):
    out = {}

    async def send(message):
        if message['type'] == 'http.response.start':
            out['status'] = message['status']
            out['headers'] = {k.decode().lower(): v.decode() for k, v in message['headers']}
        elif message['type'] == 'http.response.body':
            out['body'] = out.get('body', b'') + message.get('body', b'')
    await app(_scope(path, query), receive or _receive_forever(), send)
    return out


class _Body:
    """A fake upstream fetch: counts calls and concurrency; blocks while ``gate`` is clear."""

    def __init__(self, delay=0.0, blocking=False):
        self.delay = delay
        self.gate = threading.Event()
        if not blocking:
            self.gate.set()
        self.lock = threading.Lock()
        self.calls = 0
        self.running = 0
        self.peak = 0
        self.finished = 0
        self.threads = set()

    def __call__(self, sys_id: str, page: int = 0):
        with self.lock:
            self.calls += 1
            self.running += 1
            self.peak = max(self.peak, self.running)
            self.threads.add(threading.get_ident())
        try:
            self.gate.wait(10)
            if self.delay:
                time.sleep(self.delay)
            return Response(content=f'{sys_id}:{page}'.encode(), media_type='image/jpeg')
        finally:
            with self.lock:
                self.running -= 1
                self.finished += 1


def _app(body, host_of=None):
    app = FastAPI()
    fn = body

    def cambridge_image(sys_id: str, page: int = 0):
        return fn(sys_id, page)

    app.get('/img/{sys_id}')(ua.host_admitted(host_of or ua.fixed_upstream('cambridge'))(cambridge_image))
    return app


def _run(coro_fn):
    return anyio.run(coro_fn)


async def _until(predicate, timeout=5.0):
    with anyio.fail_after(timeout):
        while not predicate():
            await anyio.sleep(0.01)


def test_defaults():
    assert ua.UPSTREAM_HOST_MAX_FETCHES == 6
    assert ua.UPSTREAM_HOST_QUEUE_WAIT == 10
    assert ua.UPSTREAM_HOST_MAX_QUEUED == 64


def test_a_healthy_host_refuses_nothing_in_a_burst_of_thirty():
    body = _Body(delay=0.05)
    app = _app(body)
    results = []

    async def main():
        async with anyio.create_task_group() as group:
            for n in range(30):
                async def one(n=n):
                    results.append(await _call(app, f'/img/{n}'))
                group.start_soon(one)
    _run(main)
    assert [r['status'] for r in results] == [200] * 30
    assert body.calls == 30
    assert body.peak <= ua.UPSTREAM_HOST_MAX_FETCHES


def test_parameters_reach_the_function():
    body = _Body()
    out = _run(lambda: _call(_app(body), '/img/990001', query=b'page=3'))
    assert out['status'] == 200 and out['body'] == b'990001:3'


def test_a_stalled_host_holds_only_its_own_threads_and_refuses_a_full_queue_at_once():
    body = _Body(blocking=True)
    app = _app(body)
    results = []
    shared_borrowed = []

    async def main():
        async with anyio.create_task_group() as group:
            total = ua.UPSTREAM_HOST_MAX_FETCHES + ua.UPSTREAM_HOST_MAX_QUEUED + 5
            for n in range(total):
                async def one(n=n):
                    results.append(await _call(app, f'/img/{n}'))
                group.start_soon(one)
            # The five past the queue are answered at once, while the rest wait.
            await _until(lambda: len(results) == 5)
            await _until(lambda: body.running == ua.UPSTREAM_HOST_MAX_FETCHES)
            shared_borrowed.append(anyio.to_thread.current_default_thread_limiter().borrowed_tokens)
            assert ua._upstreams['cambridge'].queued == ua.UPSTREAM_HOST_MAX_QUEUED
            body.gate.set()
    _run(main)
    refused = [r for r in results if r['status'] == 503]
    assert len(refused) == 5
    for r in refused:
        assert r['headers']['retry-after'] == '2'
        assert r['headers']['cache-control'] == 'no-store'
    assert body.peak == ua.UPSTREAM_HOST_MAX_FETCHES
    assert shared_borrowed == [0]                 # no thread of the shared pool was used
    assert len(body.threads) <= ua.UPSTREAM_HOST_MAX_FETCHES
    assert ua._upstreams['cambridge'].refused_full == 5


def test_a_wait_past_the_deadline_is_refused(monkeypatch):
    monkeypatch.setattr(ua, 'UPSTREAM_HOST_QUEUE_WAIT', 0.2)
    body = _Body(blocking=True)
    app = _app(body)
    late = {}

    async def main():
        async with anyio.create_task_group() as group:
            for n in range(ua.UPSTREAM_HOST_MAX_FETCHES):
                group.start_soon(_call, app, f'/img/{n}')
            await _until(lambda: body.running == ua.UPSTREAM_HOST_MAX_FETCHES)
            started = time.monotonic()
            late.update(await _call(app, '/img/late'))
            late['waited'] = time.monotonic() - started
            body.gate.set()
    _run(main)
    assert late['status'] == 503 and late['headers']['retry-after'] == '2'
    assert 0.15 <= late['waited'] < 2.0
    assert body.calls == ua.UPSTREAM_HOST_MAX_FETCHES
    assert ua._upstreams['cambridge'].refused_wait == 1


def test_a_disconnect_while_queued_frees_the_place_and_runs_no_body():
    body = _Body(blocking=True)
    app = _app(body)
    gone = {}

    async def main():
        leave = anyio.Event()
        async with anyio.create_task_group() as group:
            for n in range(ua.UPSTREAM_HOST_MAX_FETCHES):
                group.start_soon(_call, app, f'/img/{n}')
            await _until(lambda: body.running == ua.UPSTREAM_HOST_MAX_FETCHES)

            async def queued():
                gone.update(await _call(app, '/img/gone', receive=_receive_disconnect_on(leave)))
            group.start_soon(queued)
            await _until(lambda: ua._upstreams['cambridge'].queued == 1)
            leave.set()
            await _until(lambda: 'status' in gone)
            assert ua._upstreams['cambridge'].queued == 0
            body.gate.set()
    _run(main)
    assert body.calls == ua.UPSTREAM_HOST_MAX_FETCHES   # the one that left never ran
    assert ua._upstreams['cambridge'].gone == 1
    assert ua._upstreams['cambridge'].refused_wait == 0


def test_a_disconnect_after_admission_does_not_cancel_the_running_body():
    body = _Body(blocking=True)
    app = _app(body)
    out = {}

    async def main():
        leave = anyio.Event()
        async with anyio.create_task_group() as group:
            async def one():
                out.update(await _call(app, '/img/x', receive=_receive_disconnect_on(leave)))
            group.start_soon(one)
            await _until(lambda: body.running == 1)
            leave.set()
            await anyio.sleep(0.1)
            assert body.finished == 0
            body.gate.set()
    _run(main)
    assert body.finished == 1
    assert out['status'] == 200


def test_no_upstream_runs_in_the_shared_pool():
    body = _Body(blocking=True)
    app = _app(body, host_of=lambda **_: None)
    borrowed = []

    async def main():
        async with anyio.create_task_group() as group:
            group.start_soon(_call, app, '/img/1')
            await _until(lambda: body.running == 1)
            borrowed.append(anyio.to_thread.current_default_thread_limiter().borrowed_tokens)
            body.gate.set()
    _run(main)
    assert borrowed == [1]
    assert 'cambridge' not in ua._upstreams


def test_upstreams_are_independent():
    body = _Body(blocking=True)
    other = _Body()
    app = _app(body)
    app.get('/other/{sys_id}')(ua.host_admitted(ua.fixed_upstream('manchester'))(
        lambda sys_id, page=0: other(sys_id, page)))
    got = {}

    async def main():
        async with anyio.create_task_group() as group:
            for n in range(ua.UPSTREAM_HOST_MAX_FETCHES + 3):
                group.start_soon(_call, app, f'/img/{n}')
            await _until(lambda: body.running == ua.UPSTREAM_HOST_MAX_FETCHES)
            got.update(await _call(app, '/other/1'))
            body.gate.set()
    _run(main)
    assert got['status'] == 200


def test_openapi_hides_the_request_and_sync_stays_callable():
    body = _Body()

    def cambridge_image(sys_id: str, page: int = 0):
        return body(sys_id, page)
    endpoint = ua.host_admitted(ua.fixed_upstream('cambridge'))(cambridge_image)
    app = FastAPI()
    app.get('/img/{sys_id}')(endpoint)
    params = app.openapi()['paths']['/img/{sys_id}']['get']['parameters']
    assert sorted(p['name'] for p in params) == ['page', 'sys_id']
    assert endpoint.sync is cambridge_image
    assert endpoint.sync(sys_id='1', page=2).body == b'1:2'


@pytest.mark.parametrize('url,expected', [
    ('https://images.lib.cam.ac.uk/iiif/x/full/2000,/0/default.jpg', 'cambridge'),
    ('https://luna.manchester.ac.uk/x', 'manchester'),
    ('https://hebrew.bodleian.ox.ac.uk/x', 'oxford'),
    ('https://iiif-cloud.princeton.edu/x', 'jts'),
    ('https://figgy.princeton.edu/x', 'jts'),
    ('https://iiif-images.library.upenn.edu/x', 'katz'),
    ('https://iiif.nli.org.il/IIIFv21/FL1/full/2000,/0/default.jpg', None),
    ('https://rosetta.nli.org.il/x', None),
    ('https://other.example.org/x', None),        # never a key: callers cannot add upstreams
    ('not a url', None),
])
def test_upstream_of_url(url, expected):
    assert ua.upstream_of_url(url) == expected


def test_unavailable_response_carries_the_breaker_time():
    from shared.upstream_fetch import HostUnavailable
    resp = ua.unavailable_response(HostUnavailable('images.lib.cam.ac.uk', 42))
    assert resp.status_code == 503
    assert resp.headers['retry-after'] == '42'
    assert resp.headers['cache-control'] == 'no-store'
