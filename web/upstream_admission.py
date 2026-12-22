# -*- coding: utf-8 -*-
"""Admission to a library host's fetches: a slow host can hold only its own threads.

The image proxies in web/api.py are blocking functions. Registered as plain ``def`` routes they
ran in Starlette's shared pool of 40 threads, which every other synchronous route uses too. On
2026-05-25 a degraded NLI held all of them, and any library host that answers slowly can do the
same: each request waits on the host with a thread of the shared pool.

``host_admitted(host_of)`` registers such a function as an ``async`` route instead. A request
names its upstream (``host_of`` over the route's arguments: ``"cambridge"``, a hostname, or None
for a route that fetches from no capped host). Then:

1. Admission. Each upstream has an ``anyio.Semaphore`` of ``UPSTREAM_HOST_MAX_FETCHES`` (6).
   A request waits for it at most ``UPSTREAM_HOST_QUEUE_WAIT`` (10 s), with at most
   ``UPSTREAM_HOST_MAX_QUEUED`` (64) requests waiting per upstream. A waiting request holds no
   thread: it is a suspended coroutine on the event loop. While it waits, a watcher on the
   ASGI ``receive`` ends the wait when the browser goes away (``http.disconnect``: a reader who
   scrolled past a thumbnail), and its place in the queue is given back.
2. The body. An admitted request runs the blocking function with
   ``anyio.to_thread.run_sync(..., limiter=<the upstream's own CapacityLimiter>,
   abandon_on_cancel=False)``: in threads of that upstream's own, never in the shared pool, and
   never cancelled once started (the deadline covers only the wait, and a disconnect after
   admission changes nothing).
3. A refusal -- the queue full, or the wait past its deadline -- is 503 with ``Retry-After: 2``
   and ``Cache-Control: no-store``, so neither the browser nor Cloudflare keeps it.

So one stalled host holds at most its 6 threads, plus coroutines that cost no thread, and every
other route keeps the shared pool. A healthy host refuses nothing in an ordinary burst: thirty
thumbnails at 0.2 s each with 6 slots are all served within about a second.

A route with no upstream (``host_of`` answers None: an NLI URL on ``/api/proxy_image``, an unknown
provider) runs as Starlette ran it before, in the shared pool. The function itself stays
callable in process as ``route.sync`` (``puzzle_ext_image`` calls the provider proxies so).

Not counted here: whether the host is up. That is the host's circuit breaker
(shared/host_circuit_breaker.py, kept by shared/upstream_fetch.py::guarded_get), whose
``HostUnavailable`` a route answers with ``unavailable_response``.
"""
from __future__ import annotations

import functools
import inspect
import logging
import os
from typing import Callable, Optional
from urllib.parse import urlparse

import anyio
import anyio.to_thread
from starlette.requests import Request
from starlette.responses import Response

logger = logging.getLogger(__name__)

UPSTREAM_HOST_MAX_FETCHES = max(1, int(os.environ.get('UPSTREAM_HOST_MAX_FETCHES', '6')))
UPSTREAM_HOST_QUEUE_WAIT = max(0.1, float(os.environ.get('UPSTREAM_HOST_QUEUE_WAIT', '10')))
UPSTREAM_HOST_MAX_QUEUED = max(0, int(os.environ.get('UPSTREAM_HOST_MAX_QUEUED', '64')))

#: Retry-After of a request refused admission.
REFUSED_RETRY_AFTER = 2

#: The upstream of a library image host, by hostname suffix (the hosts of
#: shared/puzzle_image_service.py::DIRECT_IMAGE_HOST_SUFFIXES and Penn's), so that
#: /api/proxy_image and a library's own route share that library's slots.
_UPSTREAM_BY_SUFFIX = (
    ('cam.ac.uk', 'cambridge'),
    ('manchester.ac.uk', 'manchester'),
    ('ox.ac.uk', 'oxford'),
    ('princeton.edu', 'jts'),
    ('jtsa.edu', 'jts'),
    ('upenn.edu', 'katz'),
)
_NLI_SUFFIX = 'nli.org.il'
LIBRARY_UPSTREAMS = frozenset(name for _suffix, name in _UPSTREAM_BY_SUFFIX)


def upstream_of_url(url: str) -> Optional[str]:
    """The library a proxied URL is admitted under; None for an NLI host (NLI keeps its own
    limits) and for any other host. Only the fixed library names are ever keys, so callers
    cannot add upstreams: a host /api/proxy_image does not allow is refused before any fetch."""
    try:
        host = (urlparse(str(url)).hostname or '').lower().rstrip('.')
    except ValueError:
        return None
    if not host or host == _NLI_SUFFIX or host.endswith('.' + _NLI_SUFFIX):
        return None
    for suffix, name in _UPSTREAM_BY_SUFFIX:
        if host == suffix or host.endswith('.' + suffix):
            return name
    return None


def fixed_upstream(name: str) -> Callable[..., Optional[str]]:
    """``host_of`` for a route that always fetches from one library."""
    def _host_of(**_kwargs):
        return name
    return _host_of


def provider_upstream(provider: str = '', **_kwargs) -> Optional[str]:
    """``host_of`` for ``/api/puzzle_ext_image``: the library named by ``provider``."""
    return provider if provider in LIBRARY_UPSTREAMS else None


def proxied_upstream(url: str = '', **_kwargs) -> Optional[str]:
    """``host_of`` for ``/api/proxy_image``: the upstream of the proxied URL."""
    return upstream_of_url(url)


class _Upstream:
    """One upstream's slots, threads and counts. Created and used on the event loop."""

    def __init__(self):
        self.semaphore = anyio.Semaphore(UPSTREAM_HOST_MAX_FETCHES)
        self.limiter = anyio.CapacityLimiter(UPSTREAM_HOST_MAX_FETCHES)
        self.queued = 0
        self.running = 0
        self.refused_full = 0
        self.refused_wait = 0
        self.gone = 0


_upstreams: dict[str, _Upstream] = {}


def _upstream(key: str) -> _Upstream:
    entry = _upstreams.get(key)
    if entry is None:
        entry = _upstreams[key] = _Upstream()
    return entry


def refused_response() -> Response:
    return Response(content='Image temporarily unavailable', status_code=503,
                    headers={'Retry-After': str(REFUSED_RETRY_AFTER), 'Cache-Control': 'no-store'})


def unavailable_response(exc) -> Response:
    """The answer to ``HostUnavailable``: 503 with the breaker's time left as Retry-After."""
    retry = max(1, int(getattr(exc, 'retry_after', 0) or 0))
    return Response(content='Image temporarily unavailable', status_code=503,
                    headers={'Retry-After': str(retry), 'Cache-Control': 'no-store'})


def not_answering_response(url: str) -> Response:
    """The answer when a library host timed out or did not connect: 503, as for an open
    breaker, with Retry-After the host's breaker time left, or its whole window while it is
    still closed. A 500 read as the website's own fault, and the viewer as no image."""
    from shared.host_circuit_breaker import breaker_for
    breaker = breaker_for(url)
    retry = breaker.retry_after() or breaker.window
    return Response(content='Image temporarily unavailable', status_code=503,
                    headers={'Retry-After': str(max(1, int(retry))), 'Cache-Control': 'no-store'})


async def _admit(entry: _Upstream, receive) -> str:
    """'admitted' (a slot is held), 'full', 'timeout' or 'gone'."""
    try:
        entry.semaphore.acquire_nowait()     # a free slot: no queue, no watcher
        return 'admitted'
    except anyio.WouldBlock:
        pass
    if entry.queued >= UPSTREAM_HOST_MAX_QUEUED:
        return 'full'
    outcome = 'timeout'
    entry.queued += 1
    in_queue = True

    def leave_queue():
        nonlocal in_queue
        if in_queue:
            in_queue = False
            entry.queued -= 1

    try:
        async with anyio.create_task_group() as group:
            async def wait():
                nonlocal outcome
                with anyio.move_on_after(UPSTREAM_HOST_QUEUE_WAIT):
                    await entry.semaphore.acquire()
                    outcome = 'admitted'
                    leave_queue()
                group.cancel_scope.cancel()

            async def watch():
                nonlocal outcome
                try:
                    while True:
                        message = await receive()
                        if message.get('type') == 'http.disconnect':
                            if outcome != 'admitted':
                                outcome = 'gone'
                                leave_queue()
                            group.cancel_scope.cancel()
                            return
                except anyio.get_cancelled_exc_class():
                    raise
                except Exception:
                    return  # no watcher: the request still waits, bounded by the deadline

            group.start_soon(wait)
            group.start_soon(watch)
    finally:
        leave_queue()
    return outcome


async def admit_and_run(key: str, receive, body: Callable[[], object]):
    """Admit a request to ``key``'s slots, then run ``body`` in ``key``'s own threads."""
    entry = _upstream(key)
    outcome = await _admit(entry, receive)
    if outcome != 'admitted':
        if outcome == 'full':
            entry.refused_full += 1
        elif outcome == 'timeout':
            entry.refused_wait += 1
        else:
            entry.gone += 1
        if outcome != 'gone':
            logger.info('Upstream %s refused a request (%s): %d running, %d queued',
                        key, outcome, entry.running, entry.queued)
        return refused_response()
    entry.running += 1
    try:
        return await anyio.to_thread.run_sync(body, limiter=entry.limiter, abandon_on_cancel=False)
    finally:
        entry.running -= 1
        entry.semaphore.release()


def host_admitted(host_of: Callable[..., Optional[str]]):
    """Register a blocking route function as an ``async`` route admitted per upstream.

    ``host_of`` is called with the route's arguments (keywords) and names the upstream, or None
    to run the function in the shared pool as before. The returned endpoint has the function's
    signature plus a ``Request`` (unless the function already takes one), and keeps the plain
    function as ``.sync``.
    """
    def decorate(fn):
        signature = inspect.signature(fn, eval_str=True)
        own_request = next((name for name, p in signature.parameters.items()
                            if p.annotation is Request), None)
        request_name = own_request or '_upstream_request'
        params = list(signature.parameters.values())
        if own_request is None:
            params.append(inspect.Parameter(request_name, inspect.Parameter.KEYWORD_ONLY,
                                            annotation=Request))

        @functools.wraps(fn)
        async def endpoint(**kwargs):
            request = kwargs[request_name] if own_request else kwargs.pop(request_name)
            route_args = {k: v for k, v in kwargs.items() if k != request_name}
            try:
                key = host_of(**route_args)
            except Exception:
                logger.debug('host_of failed for %s', fn.__name__, exc_info=True)
                key = None
            body = functools.partial(fn, **kwargs)
            if key is None:
                return await anyio.to_thread.run_sync(body)
            return await admit_and_run(key, request.receive, body)

        endpoint.__signature__ = signature.replace(parameters=params)
        endpoint.sync = fn
        return endpoint
    return decorate


def upstream_stats() -> dict:
    """Each upstream's admission counts, and every non-NLI host breaker (runtime stats)."""
    out = {key: {'running': e.running, 'queued': e.queued, 'refused_full': e.refused_full,
                 'refused_wait': e.refused_wait, 'gone_while_queued': e.gone}
           for key, e in list(_upstreams.items())}
    try:
        from shared.host_circuit_breaker import stats as breaker_stats
        breakers = breaker_stats()
    except Exception:
        breakers = {}
    return {'limits': {'max_fetches': UPSTREAM_HOST_MAX_FETCHES,
                       'queue_wait': UPSTREAM_HOST_QUEUE_WAIT,
                       'max_queued': UPSTREAM_HOST_MAX_QUEUED},
            'upstreams': out, 'breakers': breakers}


def _reset_for_tests() -> None:
    """Forget every upstream. For TESTS only."""
    _upstreams.clear()
