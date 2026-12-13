"""The web process writes no log line per outgoing request (web/log_levels.py,
web/supabase_client.py::get_user_client).

On the live server on 2026-12-13 the web process logged 883K lines in 4.6 hours. httpx's
"HTTP Request:" INFO lines were 86K of them and get_user_client's "No auth_session tokens" INFO
line 62K. With the public MCP server on, the MCP SDK gives the root logger INFO and a rich console
handler, so each of those lines was formatted on the event loop's thread. These tests reproduce
that configuration and check that the lines are no longer written while warnings and errors still
are.
"""

import ast
import logging
from pathlib import Path

import pytest

from web.log_levels import REQUEST_LOGGERS, quiet_request_loggers

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture
def restore_request_logger_levels():
    names = REQUEST_LOGGERS + ('httpcore.http11', 'httpcore.connection')
    saved = {name: logging.getLogger(name).level for name in names}
    yield
    for name, level in saved.items():
        logging.getLogger(name).setLevel(level)


def test_the_request_loggers_are_httpx_and_httpcore():
    assert set(REQUEST_LOGGERS) == {'httpx', 'httpcore'}


def test_httpx_and_httpcore_keep_warnings_and_drop_requests(restore_request_logger_levels, caplog):
    for name in REQUEST_LOGGERS + ('httpcore.http11',):
        logging.getLogger(name).setLevel(logging.NOTSET)
    quiet_request_loggers()
    # The root logger as the MCP SDK leaves it: INFO, with a handler (caplog's here).
    with caplog.at_level(logging.INFO):
        logging.getLogger('httpx').info('HTTP Request: GET https://example.invalid "HTTP/1.1 200 OK"')
        logging.getLogger('httpcore.http11').info('receive_response_headers.complete')
        logging.getLogger('httpx').warning('httpx warning kept')
        logging.getLogger('httpcore.connection').error('httpcore error kept')
    messages = [(record.name, record.levelno, record.getMessage()) for record in caplog.records]
    assert messages == [
        ('httpx', logging.WARNING, 'httpx warning kept'),
        ('httpcore.connection', logging.ERROR, 'httpcore error kept'),
    ]


def test_web_main_quiets_the_request_loggers_at_import():
    """web/main.py imports quiet_request_loggers and calls it at module level, so every way of
    starting the web app runs it (a call inside a function or a comment would not)."""
    tree = ast.parse((ROOT / 'web' / 'main.py').read_text(encoding='utf-8'))
    imported = any(
        isinstance(node, ast.ImportFrom) and node.module == 'web.log_levels'
        and any(alias.name == 'quiet_request_loggers' and alias.asname is None for alias in node.names)
        for node in tree.body
    )
    called = [
        node for node in tree.body
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call)
        and isinstance(node.value.func, ast.Name) and node.value.func.id == 'quiet_request_loggers'
    ]
    assert imported, 'web/main.py does not import quiet_request_loggers from web.log_levels'
    assert len(called) == 1, 'web/main.py does not call quiet_request_loggers() at module level'
    # Before the MCP server is registered: nothing sends a request before the call.
    register = next(
        node for node in tree.body
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call)
        and isinstance(node.value.func, ast.Name) and node.value.func.id == 'register_mcp_server'
    )
    assert called[0].lineno < register.lineno


def test_signed_out_get_user_client_logs_at_debug(monkeypatch, caplog):
    import web.supabase_client as mod

    anonymous = object()
    monkeypatch.setattr('web.safe_storage.safe_user_get', lambda key, default=None: None)
    monkeypatch.setattr(mod, 'get_client', lambda: anonymous)
    with caplog.at_level(logging.DEBUG, logger=mod.logger.name):
        assert mod.get_user_client() is anonymous
    records = [record for record in caplog.records if record.name == mod.logger.name]
    assert [(record.levelno, record.getMessage()) for record in records] == [
        (logging.DEBUG, '[get_user_client] No auth_session tokens — returning anonymous singleton'),
    ]


def test_signed_out_get_user_client_is_silent_at_info(monkeypatch, caplog):
    # The live configuration with the MCP server on: the root logger at INFO.
    import web.supabase_client as mod

    monkeypatch.setattr('web.safe_storage.safe_user_get', lambda key, default=None: None)
    monkeypatch.setattr(mod, 'get_client', lambda: object())
    with caplog.at_level(logging.INFO):
        for _ in range(3):
            mod.get_user_client()
    assert [record for record in caplog.records if record.name == mod.logger.name] == []
