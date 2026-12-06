"""GET /healthz answers 200 only once the process can serve; deploy.sh waits on it.

The deploy used to call a restart successful when `systemctl is-active` said so, which is true
before the app has opened its search index. The endpoint is public and polled, so it must be
cheap, must name no paths or versions, and must never read, create or re-sign a session cookie.
"""
from __future__ import annotations

import json
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import web.health as health
from web.state import state

ROOT = Path(__file__).resolve().parents[1]


class _Wrapper:
    """Stands in for web.research_jobs.IsolatedEngine: the engine is held in ``_engine``."""

    def __init__(self, engine):
        self._engine = engine


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(health, '_engine_started', None)
    monkeypatch.setattr(state, 'searcher', None)
    monkeypatch.setattr(state, 'meta_mgr', None)
    app = FastAPI()
    health.register_health_route(app)
    return TestClient(app)


class _Catalogue:
    """Stands in for MetadataManager's libraries.csv load: catalogue_loaded() and the event
    set when the load has ended, read or not (_csv_bank_done)."""

    def __init__(self, *, loaded=True, done=None):
        self._csv_bank_done = threading.Event()
        if loaded if done is None else done:
            self._csv_bank_done.set()
        self._loaded = loaded

    def catalogue_loaded(self):
        return self._loaded


def _ready(monkeypatch, *, index_open=True, catalogue=None):
    health.mark_engine_started(True)
    engine = SimpleNamespace(searcher=object() if index_open else None)
    monkeypatch.setattr(state, 'searcher', _Wrapper(engine))
    monkeypatch.setattr(state, 'meta_mgr', catalogue or _Catalogue())


def test_before_the_engine_has_started_it_is_starting(client):
    response = client.get('/healthz')
    assert response.status_code == 503
    assert response.json() == {'status': 'starting', 'waiting': ['engine', 'search_index', 'catalogue']}


def test_ready_is_ok(client, monkeypatch):
    _ready(monkeypatch)
    response = client.get('/healthz')
    assert response.status_code == 200
    assert response.json() == {'status': 'ok'}


def test_a_failed_engine_start_is_unavailable(client, monkeypatch):
    health.mark_engine_started(False)
    response = client.get('/healthz')
    assert response.status_code == 503
    assert response.json()['status'] == 'unavailable'
    assert 'engine' in response.json()['failed']


def test_an_engine_without_an_open_search_index_is_unavailable(client, monkeypatch):
    # SearchEngine.reload_index only logs when the index is missing or fails to open.
    _ready(monkeypatch, index_open=False)
    response = client.get('/healthz')
    assert response.status_code == 503
    assert response.json() == {'status': 'unavailable', 'failed': ['search_index']}


def test_a_catalogue_still_loading_is_starting(client, monkeypatch):
    # initialize_engine starts the libraries.csv load in the background and does not wait.
    _ready(monkeypatch, catalogue=_Catalogue(loaded=False, done=False))
    response = client.get('/healthz')
    assert response.status_code == 503
    assert response.json() == {'status': 'starting', 'waiting': ['catalogue']}


def test_a_catalogue_whose_load_ended_unread_is_unavailable(client, monkeypatch):
    _ready(monkeypatch, catalogue=_Catalogue(loaded=False, done=True))
    response = client.get('/healthz')
    assert response.status_code == 503
    assert response.json() == {'status': 'unavailable', 'failed': ['catalogue']}


def test_a_fully_loaded_catalogue_is_ok(client, monkeypatch):
    _ready(monkeypatch, catalogue=_Catalogue(loaded=True, done=True))
    assert client.get('/healthz').json() == {'status': 'ok'}


def test_the_real_metadata_manager_has_what_the_check_reads():
    from shared.metadata_manager import MetadataManager
    manager = MetadataManager.__new__(MetadataManager)
    manager._csv_bank_loaded = False
    manager._csv_bank_done = threading.Event()
    assert health._catalogue_state(manager) == 'pending'
    manager._csv_bank_done.set()
    assert health._catalogue_state(manager) == 'failed'
    manager._csv_bank_loaded = True
    assert health._catalogue_state(manager) == 'ok'


def test_an_unwrapped_engine_is_read_too(client, monkeypatch):
    _ready(monkeypatch)
    monkeypatch.setattr(state, 'searcher', SimpleNamespace(searcher=object()))
    assert client.get('/healthz').status_code == 200


def test_the_body_names_only_fixed_check_names(client, monkeypatch):
    for setup in (lambda: None, lambda: _ready(monkeypatch, index_open=False), lambda: _ready(monkeypatch)):
        setup()
        body = client.get('/healthz').json()
        assert set(body) <= {'status', 'waiting', 'failed'}
        names = body.get('waiting', []) + body.get('failed', [])
        assert set(names) <= {'engine', 'search_index', 'catalogue'}
        text = json.dumps(body)
        assert '/' not in text and '\\' not in text and not any(c.isdigit() for c in text)


def test_it_is_never_cached_or_indexed(client, monkeypatch):
    _ready(monkeypatch)
    response = client.get('/healthz')
    assert response.headers['cache-control'] == 'no-store'
    assert 'noindex' in response.headers['x-robots-tag']


def test_head_is_answered_like_get(client, monkeypatch):
    assert client.head('/healthz').status_code == 503
    _ready(monkeypatch)
    assert client.head('/healthz').status_code == 200


def test_it_never_reads_creates_or_reissues_a_session(monkeypatch):
    from web.framework_patches import (_CacheSafeRequestTrackingMiddleware, _CacheSafeSessionMiddleware,
                                       _SESSION_FREE_PATHS)
    assert health.HEALTH_PATH in _SESSION_FREE_PATHS
    _ready(monkeypatch)
    app = FastAPI()
    health.register_health_route(app)
    stack = _CacheSafeSessionMiddleware(_CacheSafeRequestTrackingMiddleware(app), secret_key='test-secret')
    with TestClient(stack) as stacked:
        for cookie in ({}, {'Cookie': 'session=an-existing-cookie'}):
            response = stacked.get('/healthz', headers=cookie)
            assert response.status_code == 200
            assert 'set-cookie' not in response.headers


def test_the_web_app_registers_it_and_reports_the_engine_start():
    source = (ROOT / 'web' / 'main.py').read_text(encoding='utf-8')
    assert 'register_health_route(app)' in source
    start = source.index('init_ok = await run.io_bound(_init_sync)')
    assert 'mark_engine_started(init_ok)' in source[start:start + 300]
