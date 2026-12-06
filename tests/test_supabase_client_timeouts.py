# -*- coding: utf-8 -*-
"""Every Supabase client web/supabase_client.py builds has a bounded request timeout.

Only the public read client had one. ``get_client()``, the per-user client and
every throwaway (sign-in, sign-up, refresh, sign-out, reset and confirmation
mails, OAuth) used the PostgREST default of 120 s, so during a Supabase
slowdown each call parked a worker thread for two minutes, and a call made on
the event loop froze the site for as long.

No network to Supabase: a fake ``create_client`` records the options; the
real-client tests build from dummy credentials and talk only to a local socket
that accepts a connection and never answers.
"""

import socket
import threading
import time

import pytest

import web.supabase_client as sb


@pytest.fixture
def dummy_env(monkeypatch):
    monkeypatch.setattr(sb, 'SUPABASE_URL', 'https://example.supabase.co')
    monkeypatch.setattr(sb, 'SUPABASE_ANON_KEY', 'dummy-anon-key')
    monkeypatch.setattr(sb, '_client', None)
    monkeypatch.setattr(sb, '_public_read_client', None)


class _Auth:
    """Every auth call a throwaway makes, answering nothing useful."""

    def __getattr__(self, name):
        return lambda *a, **k: None

    _storage = None
    _storage_key = 'k'


class _Fake:
    def __init__(self):
        self.auth = _Auth()


def _recording_create_client(monkeypatch):
    seen = []

    def fake(url, key, options=None, **kw):
        seen.append(options)
        return _Fake()

    monkeypatch.setattr(sb, 'create_client', fake)
    return seen


def _assert_bounded(options):
    assert options is not None, 'built with no options: the PostgREST default is 120 s'
    assert options.postgrest_client_timeout == sb.POSTGREST_TIMEOUT_S
    assert options.storage_client_timeout == sb.STORAGE_TIMEOUT_S


def test_the_bounds_are_shorter_than_the_library_defaults():
    from postgrest.constants import DEFAULT_POSTGREST_CLIENT_TIMEOUT
    assert sb.POSTGREST_TIMEOUT_S < DEFAULT_POSTGREST_CLIENT_TIMEOUT
    # Above Supabase's 8 s statement timeout for `authenticated`, so a legitimate
    # statement is cancelled by the server before the client gives up on it.
    assert 8 < sb.POSTGREST_TIMEOUT_S <= 30
    assert 0 < sb.STORAGE_TIMEOUT_S <= 30


def test_get_client_is_built_with_the_bounds(dummy_env, monkeypatch):
    seen = _recording_create_client(monkeypatch)
    sb.get_client()
    assert len(seen) == 1
    _assert_bounded(seen[0])


def test_the_per_user_client_is_built_with_the_bounds(dummy_env, monkeypatch):
    seen = _recording_create_client(monkeypatch)
    import web.safe_storage as ss
    # A token far from expiry (exp in 2100), so no refresh runs.
    import base64
    import json
    payload = base64.urlsafe_b64encode(json.dumps({'exp': 4102444800}).encode()).decode().rstrip('=')
    token = f'h.{payload}.s'
    monkeypatch.setattr(ss, 'safe_user_get',
                        lambda key, default=None: {'access_token': token, 'refresh_token': 'r'}
                        if key == 'auth_session' else default)
    monkeypatch.setattr(ss, 'get_persisted_session_uuid', lambda: None)
    monkeypatch.setattr(sb, '_apply_user_auth_to_client', lambda client, tok: None)
    client = sb.get_user_client()
    assert isinstance(client, _Fake)
    assert len(seen) == 1
    _assert_bounded(seen[0])


@pytest.mark.parametrize('call', [
    lambda: sb.sign_up('a@example.org', 'pw'),
    lambda: sb.sign_in('a@example.org', 'pw'),
    lambda: sb.sign_out('token'),
    lambda: sb.request_password_reset('a@example.org'),
    lambda: sb.resend_confirmation_email('a@example.org'),
    lambda: sb.set_session_from_url('a', 'r'),
], ids=['sign_up', 'sign_in', 'sign_out', 'reset', 'resend', 'set_session_from_url'])
def test_every_throwaway_is_built_with_the_bounds(dummy_env, monkeypatch, call):
    seen = _recording_create_client(monkeypatch)
    call()
    assert len(seen) == 1
    _assert_bounded(seen[0])


def test_no_create_client_call_in_the_module_is_left_without_options():
    import ast
    import inspect
    tree = ast.parse(inspect.getsource(sb))
    bare = [node.lineno for node in ast.walk(tree)
            if isinstance(node, ast.Call) and getattr(node.func, 'id', None) == 'create_client'
            and not any(k.arg == 'options' for k in node.keywords)]
    assert bare == [], f'create_client(...) without options= at lines {bare}'


def test_each_client_gets_its_own_options_object(dummy_env, monkeypatch):
    """The options carry the GoTrue session storage: sharing one object would
    share sessions and PKCE verifiers between throwaways."""
    seen = _recording_create_client(monkeypatch)
    sb.sign_in('a@example.org', 'pw')
    sb.sign_in('b@example.org', 'pw')
    assert seen[0] is not seen[1]
    assert seen[0].storage is not seen[1].storage


def test_a_real_client_carries_the_bounds_on_each_sub_client(dummy_env):
    client = sb.create_client(sb.SUPABASE_URL, sb.SUPABASE_ANON_KEY, options=sb._client_options())
    assert client.postgrest.session.timeout.read == sb.POSTGREST_TIMEOUT_S
    assert client.storage._client.timeout.read == sb.STORAGE_TIMEOUT_S
    # GoTrue gets no timeout from us (see the module comment); it relies on
    # httpx's own default. Fail loudly if an upgrade leaves it unbounded.
    auth_timeout = client.auth._http_client.timeout
    assert auth_timeout.read is not None and auth_timeout.read <= 30
    assert auth_timeout.connect is not None and auth_timeout.connect <= 30


# ---------------------------------------------------------------------------
# What a timeout looks like to the caller
# ---------------------------------------------------------------------------

@pytest.fixture
def silent_server(monkeypatch):
    """A local socket that accepts connections and never answers."""
    for var in ('HTTP_PROXY', 'HTTPS_PROXY', 'ALL_PROXY', 'http_proxy', 'https_proxy', 'all_proxy'):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv('NO_PROXY', '127.0.0.1,localhost')
    srv = socket.socket()
    srv.bind(('127.0.0.1', 0))
    srv.listen(8)
    held = []
    stop = threading.Event()

    def accept():
        srv.settimeout(0.2)
        while not stop.is_set():
            try:
                conn, _ = srv.accept()
                held.append(conn)
            except OSError:
                continue

    t = threading.Thread(target=accept, daemon=True)
    t.start()
    yield f'http://127.0.0.1:{srv.getsockname()[1]}'
    stop.set()
    t.join(2)
    for conn in held:
        conn.close()
    srv.close()


@pytest.fixture
def hanging_client(silent_server, monkeypatch):
    monkeypatch.setattr(sb, 'POSTGREST_TIMEOUT_S', 1)
    monkeypatch.setattr(sb, '_client', None)
    return sb.create_client(silent_server, 'dummy-anon-key', options=sb._client_options())


def test_a_hung_read_reports_a_failure_not_an_empty_list(hanging_client):
    started = time.monotonic()
    result = sb.get_list_item_sys_ids(1, client=hanging_client)
    elapsed = time.monotonic() - started
    assert result is None, 'a timed-out read must read as a failure, not as an empty list'
    assert elapsed < 10


def test_a_hung_write_reports_an_error(hanging_client):
    started = time.monotonic()
    result = sb.add_list_items(1, [{'sys_id': '990001'}], client=hanging_client)
    assert 'error' in result and 'success' not in result
    assert time.monotonic() - started < 10


def test_a_hung_counts_rpc_raises_so_the_page_takes_its_fallback(hanging_client, monkeypatch):
    import httpx
    monkeypatch.setattr(sb, 'get_user_client', lambda: hanging_client)
    with pytest.raises(httpx.TimeoutException):
        sb.get_list_item_counts()
