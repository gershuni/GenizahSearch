# -*- coding: utf-8 -*-
"""web/error_tracking.py: unhandled server exceptions -> PostHog `$exception` events.

Covers the payload shape (what PostHog error tracking groups on), the scrub, the rate limit
and daily cap, the production-only gate, every capture point (ASGI middleware, NiceGUI's
app.on_exception, the asyncio loop handler, threading.excepthook) and their wiring in
web/main.py, and that delivery goes only through shared.posthog_server's queue.

Events are collected with tests/mcp_events.CapturedEvents in place of the shared queue: the
real drain thread, if an earlier test started it, re-reads that module global and would take
events from a real Queue. requests.post on that module is replaced by a stub that fails, so a
test can never reach PostHog even with the fake key these tests install.
"""

from __future__ import annotations

import ast
import asyncio
import importlib.util
import json
import os
import queue
import threading
from pathlib import Path

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

import shared.posthog_server as ph
import web.error_tracking as et
from tests.mcp_events import CapturedEvents

REPO_ROOT = Path(__file__).resolve().parent.parent
PUBLIC = 'https://genizahsearch.com'


class _Captured(CapturedEvents):
    """CapturedEvents, plus the get_nowait that posthog_server._reset_for_tests drains with."""

    def get_nowait(self):
        raise queue.Empty


class _NoNetwork:
    @staticmethod
    def post(*args, **kwargs):  # pragma: no cover - reaching it is the failure
        raise AssertionError('a test tried to POST to PostHog')


@pytest.fixture(autouse=True)
def events(monkeypatch):
    ph._reset_for_tests()
    captured = _Captured()
    monkeypatch.setattr(ph, '_event_queue', captured)
    monkeypatch.setattr(ph, 'requests', _NoNetwork)
    monkeypatch.setenv('POSTHOG_API_KEY', 'phc_test_not_a_real_key')
    monkeypatch.delenv(et.SWITCH_ENV, raising=False)
    et._reset_for_tests()
    yield captured
    et._reset_for_tests()
    ph._reset_for_tests()


@pytest.fixture
def production():
    """The process has answered a request for the public site."""
    et.note_request_host('genizahsearch.com')
    assert et.delivery_allowed()


def _raise_value_error():
    raise ValueError('inner problem')


def _chained() -> RuntimeError:
    try:
        try:
            _raise_value_error()
        except ValueError as inner:
            raise RuntimeError('outer problem') from inner
    except RuntimeError as exc:
        return exc
    raise AssertionError('unreachable')


def _raised(exc: BaseException) -> BaseException:
    try:
        raise exc
    except BaseException as caught:  # noqa: BLE001 - returned to the test
        return caught


# ---------------------------------------------------------------------------
# Payload shape
# ---------------------------------------------------------------------------

def test_event_is_a_server_exception_with_the_fields_posthog_groups_on(events, production):
    assert et.capture_exception(_chained(), capture_point='http', path='/x/{id}', method='GET')
    [event] = events.drain()
    assert event['event'] == '$exception'
    assert event['distinct_id'] == et.DISTINCT_ID
    props = event['properties']
    assert props['$exception_level'] == 'error'
    assert props['$exception_handled'] is False
    assert props['$exception_source'] == 'server'
    assert props['$lib'] == 'posthog-python'
    assert props['$process_person_profile'] is False
    assert props['error_source'] == 'server'
    assert props['platform'] == 'web'
    assert props['capture_point'] == 'http'
    assert props['path'] == '/x/{id}'
    assert props['http_method'] == 'GET'
    assert props['suppressed_since_last'] == 0
    from version import APP_VERSION
    assert props['app_version'] == APP_VERSION


def test_exception_list_is_outermost_first_with_raw_python_frames(production):
    props = et.build_properties(_chained(), capture_point='http')
    outer, inner = props['$exception_list']
    assert (outer['type'], outer['value']) == ('RuntimeError', 'outer problem')
    assert outer['mechanism'] == {'type': 'generic', 'handled': False, 'synthetic': False,
                                  'exception_id': 0}
    assert (inner['type'], inner['value']) == ('ValueError', 'inner problem')
    assert inner['mechanism'] == {'type': 'chained', 'source': 'cause',
                                  'exception_id': 1, 'parent_id': 0}
    assert 'module' not in outer  # builtins carry no module
    for entry in (outer, inner):
        assert entry['stacktrace']['type'] == 'raw'
        frames = entry['stacktrace']['frames']
        assert frames
        for frame in frames:
            assert frame['platform'] == 'python'
            assert isinstance(frame['filename'], str) and frame['filename']
            assert isinstance(frame['function'], str) and frame['function']
            assert isinstance(frame['lineno'], int)
            assert isinstance(frame['in_app'], bool)
    # Oldest call first, the raise site last.
    raise_site = inner['stacktrace']['frames'][-1]
    assert raise_site['function'] == '_raise_value_error'
    assert raise_site['filename'] == 'tests/test_server_error_tracking.py'
    assert raise_site['in_app'] is True
    assert raise_site['module'] == __name__
    assert raise_site['context_line'] == "raise ValueError('inner problem')"


def test_library_and_stdlib_frames_are_not_in_app_and_carry_no_machine_path():
    try:
        json.loads('{not json')
    except ValueError as exc:
        props = et.build_properties(exc, capture_point='http')
    frames = props['$exception_list'][0]['stacktrace']['frames']
    stdlib = [f for f in frames if f['filename'].startswith('stdlib/json/')]
    assert stdlib and not any(f['in_app'] for f in stdlib)
    dumped = json.dumps(props)
    assert str(REPO_ROOT) not in dumped
    assert str(REPO_ROOT).replace('\\', '/') not in dumped
    assert os.path.expanduser('~') not in dumped


def test_venv_and_site_packages_under_the_checkout_are_not_in_app():
    inside = str(REPO_ROOT / 'venv' / 'lib' / 'python3.11' / 'site-packages' / 'x' / 'y.py')
    assert not et._is_in_app(inside)
    assert et._relative_filename(inside) == 'site-packages/x/y.py'
    assert et._is_in_app(str(REPO_ROOT / 'web' / 'main.py'))
    assert et._relative_filename(str(REPO_ROOT / 'web' / 'main.py')) == 'web/main.py'


def test_a_deep_stack_keeps_the_innermost_frames():
    def dive(n):
        if n == 0:
            raise RecursionError('deep')
        return dive(n - 1)

    exc = _raised_from(lambda: dive(et.MAX_FRAMES + 30))
    frames = et.build_properties(exc, capture_point='http')['$exception_list'][0][
        'stacktrace']['frames']
    assert len(frames) == et.MAX_FRAMES
    assert frames[-1]['function'].endswith('dive')


def _raised_from(fn) -> BaseException:
    try:
        fn()
    except BaseException as exc:  # noqa: BLE001
        return exc
    raise AssertionError('did not raise')


def test_a_cause_cycle_and_a_long_chain_stop():
    a, b = ValueError('a'), ValueError('b')
    a.__cause__, b.__cause__ = b, a
    assert len(et._chain(a)) == 2
    head = ValueError('0')
    current = head
    for i in range(1, 20):
        nxt = ValueError(str(i))
        current.__cause__ = nxt
        current = nxt
    assert len(et._chain(head)) == et.MAX_CHAIN


# ---------------------------------------------------------------------------
# Scrub
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('raw, gone', [
    ('user reader@example.org not found', 'reader@example.org'),
    ('GET https://x.supabase.co/rest/v1/lists?user_id=eq.42&select=* failed', 'user_id=eq.42'),
    ("bad {'access_token': 'abcdef123456'}", 'abcdef123456'),
    ('refresh_token=zzzyyyxxx111 rejected', 'zzzyyyxxx111'),
    ('header Authorization: Bearer abcdefghijklmnopq', 'abcdefghijklmnopq'),
    ('jwt eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0In0.sig expired', 'eyJzdWIiOiIxMjM0In0'),
    ('key phc_abcdefghijklmnop leaked', 'phc_abcdefghijklmnop'),
    ('row 123e4567-e89b-12d3-a456-426614174000 missing', '123e4567-e89b-12d3-a456-426614174000'),
    ('password: hunter22', 'hunter22'),
    ('Syntax error in query "בראשית ברא"',
     'בראשית'),
    ('كتاب failed', 'كتاب'),
])
def test_scrub_removes_personal_data(raw, gone):
    assert gone not in et.scrub_text(raw)


@pytest.mark.parametrize('raw', [
    "bad {'password': 'correct horse battery staple'}",
    'bad {"access_token": "correct horse, battery; staple"}',
    "secret = 'correct}horse)battery]staple' rejected",
    'token="correct&horse battery=staple"',
    "password: 'correct horse battery staple",  # the cut fell inside the quotes
])
def test_scrub_removes_the_whole_of_a_quoted_secret(raw):
    scrubbed = et.scrub_text(raw)
    for word in ('correct', 'horse', 'battery', 'staple'):
        assert word not in scrubbed, scrubbed
    assert '[redacted]' in scrubbed


def test_scrub_keeps_the_quotes_and_what_follows_a_quoted_secret():
    assert et.scrub_text("bad {'password': 'a b c', 'user': 'x'}") == \
        "bad {'password': '[redacted]', 'user': 'x'}"
    assert et.scrub_text('token=abc123 then more') == 'token=[redacted] then more'


def test_scrub_keeps_an_ordinary_message_and_cuts_long_ones():
    assert et.scrub_text("KeyError: 'sys_id'") == "KeyError: 'sys_id'"
    assert et.scrub_text('invalid literal for int() with base 10: 12a') == \
        'invalid literal for int() with base 10: 12a'
    assert len(et.scrub_text('a b ' * 1000)) == et.VALUE_MAX_CHARS
    hebrew = et.scrub_text('no rows for בראשית ברא here')
    assert hebrew == 'no rows for [text] here'


def test_exception_value_and_path_are_scrubbed_in_the_event(events, production):
    exc = _raised(ValueError('no list for reader@example.org'))
    et.capture_exception(exc, capture_point='http', path='/search/אבג')
    [event] = events.drain()
    dumped = json.dumps(event, ensure_ascii=False)
    assert 'reader@example.org' not in dumped
    assert 'אבג' not in dumped
    assert event['properties']['path'] == '/search/[text]'


# ---------------------------------------------------------------------------
# Rate limit and daily cap
# ---------------------------------------------------------------------------

class _Clock:
    def __init__(self):
        self.now = 1000.0
        self.day = '2026-12-13'


def _limiter(clock, **kw):
    return et.RateLimiter(monotonic=lambda: clock.now, utc_day=lambda: clock.day, **kw)


def test_one_event_per_fingerprint_per_cooldown_then_the_held_count():
    clock = _Clock()
    lim = _limiter(clock, cooldown_seconds=600, daily_cap=100)
    assert lim.admit('a') == 0
    assert lim.admit('a') is None
    clock.now += 599
    assert lim.admit('a') is None
    assert lim.admit('b') == 0  # another fingerprint is not held back
    clock.now += 1
    assert lim.admit('a') == 2  # the two held back since the last one sent
    assert lim.admit('a') is None


def test_daily_cap_holds_every_fingerprint_until_the_next_utc_day(caplog):
    clock = _Clock()
    lim = _limiter(clock, cooldown_seconds=600, daily_cap=3)
    assert [lim.admit(k) for k in 'abc'] == [0, 0, 0]
    with caplog.at_level('WARNING', logger='web.error_tracking'):
        assert lim.admit('d') is None
        assert lim.admit('e') is None
    assert sum('sent today' in r.getMessage() for r in caplog.records) == 1
    assert lim.sent_today == 3
    clock.day = '2026-12-14'
    assert lim.admit('d') == 1


def test_the_fingerprint_table_stays_bounded(monkeypatch):
    monkeypatch.setattr(et, 'MAX_FINGERPRINTS', 50)
    clock = _Clock()
    lim = _limiter(clock, cooldown_seconds=1, daily_cap=10_000)
    for i in range(500):
        clock.now += 2
        lim.admit(f'k{i}')
    assert len(lim._last_sent) <= 51
    assert len(lim._suppressed) <= 50


def test_a_looping_failure_sends_one_event(events, production):
    for _ in range(1000):
        try:
            _raise_value_error()
        except ValueError as exc:
            et.capture_exception(exc, capture_point='nicegui')
    assert len(events.drain()) == 1


def test_the_daily_cap_bounds_a_month_inside_the_free_tier():
    # 100K exceptions a month are free, shared with the browser's errors.
    assert et.DAILY_CAP * 31 <= 20_000
    assert et.FINGERPRINT_COOLDOWN_SECONDS >= 300


def test_the_same_exception_object_is_sent_once(events, production):
    exc = _chained()
    assert et.capture_exception(exc, capture_point='nicegui')
    assert not et.capture_exception(exc, capture_point='http')
    assert len(events.drain()) == 1


# ---------------------------------------------------------------------------
# Production only
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('host', [
    '', 'localhost', 'localhost:8081', '127.0.0.1:8081', '[::1]:8081', '::1', '0.0.0.0:8081',
    '192.168.1.20:8081', '10.0.0.5', '172.16.3.4', 'testserver', 'DESKTOP-ABC123:8081',
    'genizah.localhost', 'box.local', 'site.test', 'my.internal',
])
def test_local_hosts(host):
    assert et.is_local_host(host)


@pytest.mark.parametrize('host', [
    'genizahsearch.com', 'www.genizahsearch.com:443', 'GENIZAHSEARCH.COM.', '44.247.206.248',
])
def test_public_hosts(host):
    assert not et.is_local_host(host)


def test_nothing_is_sent_from_a_local_run(events):
    for host in ('localhost:8081', '127.0.0.1', 'testserver', '192.168.1.20:8081'):
        et.note_request_host(host)
    assert not et.delivery_allowed()
    assert not et.capture_exception(_chained(), capture_point='http')
    assert events.drain() == []


def test_nothing_is_sent_without_a_key(events, monkeypatch):
    monkeypatch.setenv('POSTHOG_API_KEY', '')
    et.note_request_host('genizahsearch.com')
    assert not et.capture_exception(_chained(), capture_point='http')
    assert events.drain() == []


@pytest.mark.parametrize('off', ['0', 'false', 'OFF', 'no'])
def test_the_switch_turns_it_off(events, monkeypatch, off):
    monkeypatch.setenv(et.SWITCH_ENV, off)
    et.note_request_host('genizahsearch.com')
    assert not et.capture_exception(_chained(), capture_point='http')
    assert events.drain() == []


def test_the_test_process_itself_has_no_key():
    """tests/conftest.py blanks the key for every test; these tests set a fake one."""
    src =(REPO_ROOT / 'tests' / 'conftest.py').read_text(encoding='utf-8')
    assert 'os.environ["POSTHOG_API_KEY"] = ""' in src


@pytest.mark.parametrize('exc', [
    KeyboardInterrupt(), SystemExit(1), asyncio.CancelledError(), ConnectionResetError(),
    BrokenPipeError(),
])
def test_disconnects_and_shutdowns_are_not_defects(events, production, exc):
    assert not et.capture_exception(_raised(exc), capture_point='asyncio')
    assert events.drain() == []


# ---------------------------------------------------------------------------
# Capture points
# ---------------------------------------------------------------------------

def _app() -> FastAPI:
    api = FastAPI()

    @api.get('/boom/{item}')
    def api_boom(item: str):
        raise KeyError('missing item')  # a message that echoes `item` would carry it

    @api.post('/save')
    def api_save(body: dict):
        raise RuntimeError('save failed')

    app = FastAPI()

    @app.get('/page/{sys_id}')
    def page(sys_id: str):
        raise ZeroDivisionError('page broke')

    @app.get('/missing')
    def missing():
        raise HTTPException(status_code=404)

    @app.get('/ok')
    def ok():
        return {'ok': True}

    app.mount('/api', api)
    app.add_middleware(et.ServerExceptionMiddleware)
    return app


def test_middleware_captures_a_page_and_a_mounted_api_error(events):
    client = TestClient(_app(), base_url=PUBLIC, raise_server_exceptions=False)
    assert client.get('/ok').status_code == 200
    assert et.delivery_allowed()  # learnt from the Host header
    assert client.get('/page/990001').status_code == 500
    assert client.get('/api/boom/abc').status_code == 500
    page_event, api_event = events.drain()
    assert page_event['properties']['capture_point'] == 'http'
    assert page_event['properties']['path'] == '/page/{sys_id}'
    assert page_event['properties']['http_method'] == 'GET'
    assert page_event['properties']['$exception_list'][0]['type'] == 'ZeroDivisionError'
    assert api_event['properties']['path'] == '/api/boom/{item}'
    assert api_event['properties']['$exception_list'][0]['type'] == 'KeyError'


def test_middleware_reraises_unchanged():
    client = TestClient(_app(), base_url=PUBLIC, raise_server_exceptions=True)
    with pytest.raises(ZeroDivisionError, match='page broke'):
        client.get('/page/1')


def test_middleware_ignores_handled_http_errors(events):
    client = TestClient(_app(), base_url=PUBLIC, raise_server_exceptions=False)
    assert client.get('/missing').status_code == 404
    assert events.drain() == []


def test_middleware_sends_nothing_from_localhost(events):
    client = TestClient(_app(), base_url='http://localhost:8081', raise_server_exceptions=False)
    assert client.get('/page/1').status_code == 500
    assert events.drain() == []


def test_no_body_query_cookie_or_header_reaches_the_event(events):
    client = TestClient(_app(), base_url=PUBLIC, raise_server_exceptions=False)
    client.get('/api/boom/secretitem?q=topsecretquery',
               headers={'Cookie': 'session=cookievalue123', 'Authorization': 'Bearer tokval999888'})
    client.post('/api/save', json={'email': 'reader@example.org', 'note': 'privatenote'},
                headers={'Cookie': 'session=cookievalue123'})
    found = events.drain()
    assert len(found) == 2
    dumped = json.dumps(found)
    for secret in ('topsecretquery', 'cookievalue123', 'tokval999888', 'reader@example.org',
                   'privatenote', 'secretitem'):
        assert secret not in dumped


def test_nicegui_handler_captures(events, production):
    et.on_nicegui_exception(_chained())
    [event] = events.drain()
    assert event['properties']['capture_point'] == 'nicegui'


def test_asyncio_handler_captures_and_keeps_the_previous_handler(events, production):
    seen = []

    async def main():
        loop = asyncio.get_running_loop()
        loop.set_exception_handler(lambda _loop, context: seen.append(context['message']))
        et.install_loop_handler()
        et.install_loop_handler()  # once per loop
        loop.call_exception_handler({'message': 'Task exception was never retrieved',
                                     'exception': _chained()})
        loop.call_exception_handler({'message': 'no exception here'})

    asyncio.run(main())
    [event] = events.drain()
    assert event['properties']['capture_point'] == 'asyncio'
    assert seen == ['Task exception was never retrieved', 'no exception here']


def test_thread_hook_captures_and_keeps_the_previous_hook(events, production, monkeypatch):
    previous = []
    monkeypatch.setattr(et, '_previous_thread_hook', lambda args: previous.append(args.exc_type))
    monkeypatch.setattr(threading, 'excepthook', et._thread_excepthook)
    worker = threading.Thread(target=_raise_value_error, name='doomed')
    worker.start()
    worker.join()
    [event] = events.drain()
    assert event['properties']['capture_point'] == 'thread'
    assert previous == [ValueError]


def test_install_wires_every_capture_point(monkeypatch):
    class FakeApp:
        def __init__(self):
            self.middleware, self.exception, self.startup = [], [], []

        def add_middleware(self, cls):
            self.middleware.append(cls)

        def on_exception(self, fn):
            self.exception.append(fn)

        def on_startup(self, fn):
            self.startup.append(fn)

    monkeypatch.setattr(et, '_installed', False)
    monkeypatch.setattr(et, '_previous_thread_hook', None)
    def original(args):  # whatever hook ran before; web.main may already have installed ours
        pass

    monkeypatch.setattr(threading, 'excepthook', original)
    app = FakeApp()
    et.install(app)
    et.install(app)  # idempotent
    assert app.middleware == [et.ServerExceptionMiddleware]
    assert app.exception == [et.on_nicegui_exception]
    assert app.startup == [et.install_loop_handler]
    assert threading.excepthook is et._thread_excepthook
    assert et._previous_thread_hook is original


def test_web_main_installs_it_inside_the_timing_middleware():
    import web.main as wm
    from web.perf_watch import SlowRequestTimingMiddleware
    classes = [m.cls for m in wm.app.user_middleware]
    # user_middleware[0] is the outermost.
    assert classes[0] is SlowRequestTimingMiddleware
    assert classes[1] is et.ServerExceptionMiddleware
    assert et.on_nicegui_exception in wm.app._exception_handlers
    startup = [getattr(h, '__wrapped__', h) for h in wm.app._startup_handlers]
    assert any(h is et.install_loop_handler or getattr(h, '__name__', '') == 'install_loop_handler'
               for h in startup)


def test_the_check_endpoint_raises_only_with_the_secret(events, monkeypatch):
    import web.main as wm
    client = TestClient(wm.app, base_url=PUBLIC, raise_server_exceptions=False)
    monkeypatch.setattr(wm, '_MEMSTAT_SECRET', '')
    assert client.get('/_internal/error-check').status_code == 503
    monkeypatch.setattr(wm, '_MEMSTAT_SECRET', 'right-secret-for-test')
    assert client.get('/_internal/error-check',
                      headers={'X-Memstat-Secret': 'wrong'}).status_code == 401
    assert events.drain() == []
    response = client.get('/_internal/error-check',
                          headers={'X-Memstat-Secret': 'right-secret-for-test'})
    assert response.status_code == 500
    [event] = events.drain()
    props = event['properties']
    assert props['$exception_list'][0]['type'] == 'ErrorTrackingCheck'
    assert props['path'] == '/_internal/error-check'
    assert 'right-secret-for-test' not in json.dumps(event)


# ---------------------------------------------------------------------------
# Only through the queue: no direct call to PostHog
# ---------------------------------------------------------------------------

def _imports(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding='utf-8'))
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(a.name for a in node.names)
        elif isinstance(node, ast.ImportFrom):
            names.add(node.module or '')
    return names


def test_error_tracking_reaches_posthog_only_through_the_shared_queue():
    path = REPO_ROOT / 'web' / 'error_tracking.py'
    src = path.read_text(encoding='utf-8')
    imported = _imports(path)
    assert 'shared.posthog_server' in imported
    for direct in ('requests', 'httpx', 'urllib.request', 'posthog', 'aiohttp', 'web.analytics'):
        assert direct not in imported, direct
    assert 'posthog.com' not in src
    assert 'POSTHOG_CAPTURE_URL' not in src
    assert 'enqueue_event(EVENT_NAME' in src


def _load_direct_call_guard():
    spec = importlib.util.spec_from_file_location(
        '_direct_posthog_guard_copy', REPO_ROOT / 'tests' / 'test_telemetry_no_direct_posthog.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_direct_call_guard_still_fails_on_a_direct_call(tmp_path, monkeypatch):
    """tests/test_telemetry_no_direct_posthog.py's production loop, pointed at a tree with one
    planted direct call, fails and names it; without the plant the same tree passes."""
    guard = _load_direct_call_guard()
    desktop = tmp_path / 'desktop'
    desktop.mkdir()
    (desktop / 'telemetry.py').write_text(
        'from shared.posthog_server import enqueue_event\n', encoding='utf-8')
    rogue = desktop / 'rogue.py'
    rogue.write_text(
        'from shared.posthog_server import enqueue_event\n\n\n'
        'def report(exc):\n    enqueue_event("$exception", {"value": str(exc)})\n',
        encoding='utf-8')
    monkeypatch.setattr(guard, 'REPO_ROOT', tmp_path)
    monkeypatch.setattr(guard, 'DESKTOP_DIR', desktop)
    monkeypatch.setattr(guard, 'CHOKEPOINT', (desktop / 'telemetry.py').resolve())
    with pytest.raises(pytest.fail.Exception) as failure:
        guard.test_no_direct_posthog_outside_chokepoint()
    message = str(failure.value)
    assert 'desktop/rogue.py:1' in message
    assert 'enqueue_event(...) [bare call]' in message
    rogue.unlink()
    guard.test_no_direct_posthog_outside_chokepoint()


def test_the_direct_call_guard_passes_on_the_real_tree():
    _load_direct_call_guard().test_no_direct_posthog_outside_chokepoint()
