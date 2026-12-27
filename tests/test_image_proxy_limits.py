"""The image proxies' minute limit and daily budget per address (web/image_proxy_limits.py).

Pins: every image-proxy route registered by web/api.py is charged and nothing else is; a 429 with
Retry-After once an address's daily budget or minute limit is spent; the minute limit refuses
first and a refusal spends no daily budget; addresses, including visitors behind nginx, are
counted apart; web/main.py registers the middleware inside the crawler check; and a reader's
browse visit, and the heaviest reader's day in the nginx logs, stay well under the defaults.
"""
from __future__ import annotations

import ast
import asyncio
import re
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient

from web import api_hardening
from web import image_proxy_limits as ipl

REPO = Path(__file__).resolve().parents[1]
VISITOR = '198.51.100.7'
OTHER = '203.0.113.9'


@pytest.fixture
def limits(monkeypatch):
    """Set the two limits for one test (both are read again on every request)."""
    def _set(*, daily: int, minute: int):
        monkeypatch.setenv(ipl.IMAGE_PROXY_DAILY_LIMIT_ENV, str(daily))
        monkeypatch.setenv(ipl.IMAGE_PROXY_MINUTE_LIMIT_ENV, str(minute))
    monkeypatch.delenv(ipl.IMAGE_PROXY_DAILY_LIMIT_ENV, raising=False)
    monkeypatch.delenv(ipl.IMAGE_PROXY_MINUTE_LIMIT_ENV, raising=False)
    return _set


@pytest.fixture
def clock(monkeypatch):
    """A clock the counters read (web/api_hardening.py's `time`), moved by the test."""
    import time as real_time
    now = [1_800_000_000.0]
    monkeypatch.setattr(api_hardening, 'time',
                        SimpleNamespace(time=lambda: now[0], monotonic=real_time.monotonic))
    return now


@pytest.fixture(scope='module')
def routes_app():
    """web/api.py's routes on a bare app, with the middleware as web/main.py adds it."""
    from web.api import init_api_routes
    app = FastAPI()
    init_api_routes(app_override=app)
    app.add_middleware(ipl.ImageProxyBudgetMiddleware)
    return app


def _client(app, host=VISITOR):
    return TestClient(app, client=(host, 50000))


# Two real image routes that answer 400 before any fetch: no network in these tests.
NO_FETCH = ('/api/nli_image/not-an-id', '/api/proxy_image?url=')


# --- which paths are charged -------------------------------------------------------------

def _image_routes(app):
    return [r for r in app.routes if isinstance(r, APIRoute) and 'GET' in r.methods
            and r.path.startswith('/api/') and re.search(r'image|folio|puzzle', r.path)]


def test_every_image_proxy_route_is_charged(routes_app):
    """A new image route in web/api.py must be added to IMAGE_PROXY_ROUTES, and a removed one
    taken out: the two lists are the same."""
    routes = _image_routes(routes_app)
    names = {r.path.split('/')[2] for r in routes}
    assert names == set(ipl.IMAGE_PROXY_ROUTES)
    for route in routes:
        concrete = re.sub(r'\{[^}]+\}', '990001234560205171', route.path)
        assert ipl.is_image_proxy_path(concrete), route.path


@pytest.mark.parametrize('path', [
    '/api/fl_ids/990001234560205171', '/api/search', '/api/browse', '/api/puzzle_process',
    '/api/puzzle_export', '/api/whats-new', '/browse', '/manuscript/990001234560205171',
    '/api/cambridge_image', '/api/cambridge_image/1/2', '/api/proxy_image/x',
    '/api/nli_image_by_sysid_x/1', '/static/api/cambridge_image/1',
])
def test_other_paths_are_not_charged(path):
    assert not ipl.is_image_proxy_path(path)


def test_only_get_and_head_are_charged(routes_app, limits):
    limits(daily=1, minute=0)
    client = _client(routes_app)
    assert client.post(NO_FETCH[1]).status_code == 405
    assert client.get(NO_FETCH[1]).status_code == 400
    assert client.get(NO_FETCH[1]).status_code == 429


# --- the daily budget ---------------------------------------------------------------------

def test_daily_budget_answers_429_with_retry_after(routes_app, limits, clock):
    limits(daily=3, minute=0)
    client = _client(routes_app)
    for path in (NO_FETCH[0], NO_FETCH[1], NO_FETCH[0]):
        assert client.get(path).status_code == 400  # the route's own answer: charged, not refused
    clock[0] += 3600
    refused = client.get(NO_FETCH[1])  # the budget is one across the routes
    assert refused.status_code == 429
    assert refused.json()['error']['code'] == 'daily_limit_reached'
    assert 'Bulk downloading is not permitted' in refused.json()['error']['message']
    assert refused.headers['cache-control'] == 'no-store'
    # Admissible again once the first request is a day old: 23 hours from now.
    assert int(refused.headers['retry-after']) == 86400 - 3600

    clock[0] += 86400 - 3600 - 1
    assert client.get(NO_FETCH[0]).status_code == 429
    clock[0] += 1
    assert client.get(NO_FETCH[0]).status_code == 400


def test_zero_switches_the_daily_budget_off(routes_app, limits):
    limits(daily=0, minute=0)
    client = _client(routes_app)
    assert all(client.get(NO_FETCH[1]).status_code == 400 for _ in range(25))


# --- the minute limit ---------------------------------------------------------------------

def test_minute_limit_refuses_first_and_spends_no_daily_budget(routes_app, limits, clock):
    limits(daily=100, minute=2)
    client = _client(routes_app)
    assert client.get(NO_FETCH[0]).status_code == 400
    assert client.get(NO_FETCH[1]).status_code == 400
    refused = client.get(NO_FETCH[0])
    assert refused.status_code == 429
    assert refused.json()['error']['code'] == 'rate_limited'
    assert 1 <= int(refused.headers['retry-after']) <= 60
    assert refused.headers['cache-control'] == 'no-store'
    assert len(ipl.DAILY_BUDGET._buckets[VISITOR][0]) == 2  # the refused request spent none

    clock[0] += 61
    assert client.get(NO_FETCH[0]).status_code == 400


# --- addresses -----------------------------------------------------------------------------

def test_addresses_are_counted_apart(routes_app, limits):
    limits(daily=2, minute=0)
    first, second = _client(routes_app, VISITOR), _client(routes_app, OTHER)
    assert [first.get(NO_FETCH[1]).status_code for _ in range(3)] == [400, 400, 429]
    assert [second.get(NO_FETCH[1]).status_code for _ in range(3)] == [400, 400, 429]


def test_visitors_behind_nginx_are_counted_apart(routes_app, limits):
    """Production: the peer is nginx (127.0.0.1) and the visitor is nginx's X-Forwarded-For
    entry. Keyed on the visitor, not on nginx, which every visitor shares."""
    limits(daily=2, minute=0)
    nginx = _client(routes_app, '127.0.0.1')

    def get(visitor):
        return nginx.get(NO_FETCH[1], headers={'X-Forwarded-For': visitor}).status_code

    assert [get(VISITOR) for _ in range(3)] == [400, 400, 429]
    assert [get(OTHER) for _ in range(2)] == [400, 400]
    assert set(ipl.DAILY_BUDGET._buckets) == {VISITOR, OTHER}


# --- web/main.py ---------------------------------------------------------------------------

def test_main_registers_the_middleware_inside_the_crawler_check():
    """Registered before `_mark_non_document_paths_noindex` (the crawler 403), so it runs inside
    it, and before `SlowRequestTimingMiddleware`, which must stay outermost."""
    tree = ast.parse((REPO / 'web' / 'main.py').read_text(encoding='utf-8'))
    lines = {}
    for node in tree.body:
        if (isinstance(node, ast.Expr) and isinstance(node.value, ast.Call)
                and getattr(node.value.func, 'attr', '') == 'add_middleware'):
            lines[ast.unparse(node.value.args[0])] = node.lineno
        if isinstance(node, ast.AsyncFunctionDef) and node.name == '_mark_non_document_paths_noindex':
            lines['crawler_check'] = node.lineno
    assert lines['ImageProxyBudgetMiddleware'] < lines['crawler_check']
    assert lines['ImageProxyBudgetMiddleware'] < lines['SlowRequestTimingMiddleware']


# --- readers stay well under the defaults ---------------------------------------------------

def _run(app, paths, clock=None, per_minute=None, host=VISITOR):
    """Send GETs for *paths* through *app* (ASGI, no network); the statuses. With *per_minute*,
    the clock moves on a minute after every that many requests."""
    statuses = []

    async def one(path):
        url_path, _, query = path.partition('?')
        scope = {'type': 'http', 'method': 'GET', 'path': url_path, 'raw_path': url_path.encode(),
                 'query_string': query.encode(), 'headers': [], 'client': (host, 50000),
                 'server': ('test', 80), 'scheme': 'http', 'http_version': '1.1', 'root_path': ''}
        sent = []

        async def receive():
            return {'type': 'http.request', 'body': b'', 'more_body': False}

        async def send(message):
            sent.append(message)

        await app(scope, receive, send)
        return next(m['status'] for m in sent if m['type'] == 'http.response.start')

    async def all_of_them():
        for i, path in enumerate(paths):
            if per_minute and i and i % per_minute == 0:
                clock[0] += 60
            statuses.append(await one(path))

    asyncio.run(all_of_them())
    return statuses


async def _image(scope, receive, send):
    """Stands in for the image routes: every image arrives."""
    await send({'type': 'http.response.start', 'status': 200, 'headers': []})
    await send({'type': 'http.response.body', 'body': b'img'})


def _browse_visit():
    """The image requests of one Browse visit, as the page builds them: a reader reads a
    30-page manuscript at NLI and a 30-page one at Cambridge, every page, each page a preview
    and the full image (web/components/image_resolution.py)."""
    from web.components.image_resolution import preview_url, resolve_image_url
    urls = []
    for page in range(1, 31):
        nli = resolve_image_url(sys_id='990001234560205171', p_num=page, total_pages=30,
                                nli_circuit_open=False)['img_url']
        cambridge = resolve_image_url(
            sys_id='990009876540205171', p_num=page, total_pages=30, active_source='cambridge',
            source_user_override=True, cambridge_images=[{'canvas': i} for i in range(30)],
            surface='thumbnail', nli_circuit_open=False)['img_url']
        for url in (nli, cambridge):
            urls += [preview_url(url), url]
    assert all(urls) and any('/api/cambridge_image/' in u for u in urls)
    return urls


def test_a_browse_visit_is_well_under_the_limits(limits, clock):
    urls = _browse_visit()
    assert _run(ipl.ImageProxyBudgetMiddleware(_image), urls) == [200] * len(urls)
    # Every image the page asks for is charged (the URLs it builds match the routes) ...
    assert len(ipl.DAILY_BUDGET._buckets[VISITOR][0]) == len(urls) == 120
    # ... and a visit spends a fiftieth of the day's budget, within one minute.
    assert len(urls) * 50 <= ipl.IMAGE_PROXY_DAILY_LIMIT_DEFAULT
    assert len(urls) * 8 <= ipl.IMAGE_PROXY_MINUTE_LIMIT_DEFAULT


# The heaviest day of one address with a browser's user agent in the nginx logs of 2026-11-16
# to 2026-11-30 (1,187 such days): 2,866 image requests; the heaviest minute of any such day, 408.
HEAVIEST_READER_DAY = 2866
HEAVIEST_READER_MINUTE = 408


def test_the_heaviest_reader_day_in_the_logs_is_never_refused(limits, clock):
    paths = [f'/api/nli_image_by_sysid/990001234560205171?page={i}' for i in range(HEAVIEST_READER_DAY)]
    statuses = _run(ipl.ImageProxyBudgetMiddleware(_image), paths, clock=clock,
                    per_minute=HEAVIEST_READER_MINUTE)
    assert statuses == [200] * HEAVIEST_READER_DAY
    assert ipl.IMAGE_PROXY_DAILY_LIMIT_DEFAULT >= 2 * HEAVIEST_READER_DAY
    assert ipl.IMAGE_PROXY_MINUTE_LIMIT_DEFAULT >= 2 * HEAVIEST_READER_MINUTE


def test_a_bulk_client_is_held_to_the_daily_budget(limits, clock):
    """At the bulk client's own pace (under 62 a minute), the default budget stops it at
    6,000 a day per address."""
    paths = [f'/api/cambridge_image/{990000000000205171 + i}?page=0'
             for i in range(ipl.IMAGE_PROXY_DAILY_LIMIT_DEFAULT + 50)]
    statuses = _run(ipl.ImageProxyBudgetMiddleware(_image), paths, clock=clock, per_minute=60)
    assert statuses.count(200) == ipl.IMAGE_PROXY_DAILY_LIMIT_DEFAULT
    assert statuses[ipl.IMAGE_PROXY_DAILY_LIMIT_DEFAULT:] == [429] * 50
