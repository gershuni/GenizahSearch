# -*- coding: utf-8 -*-
"""A loose shelfmark resolves through the API and MCP, on the real data (local-data lane).

Each spelling the plan marks "yes" (and a library's short name in front) is sent to
``POST /api/search`` and to the MCP ``search_manuscripts`` tool, search_mode ``shelfmark``, over
the real search engine and catalogue: the sample manuscript, `L-G Bib.VII.37` (sys_id
990053928670205171), must come back, with the caller's query and the
``shelfmark_searched_as`` warning. The controls answer as today. Needs the Tantivy index
(tests/real_index.py, tests/needs_local_data.py). The plain record page and Browse's lookup
on the real catalogue are in tests/test_shelfmark_alias_catalogue.py, Browse's page itself in
tests/render_smoke/test_browse_shelfmark_alias_render_smoke.py.
"""
from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager

import httpx2
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from mcp.client import Client
from mcp.client.streamable_http import streamable_http_client

import web.api_hardening as hardening
import web.chatgpt_jobs as chatgpt_jobs
import web.mcp_server as mcp_server
import web.search_api as search_api
from tests.mcp_events import CapturedEvents
from tests.test_shelfmark_alias import LOGGED_ALIAS_SPELLINGS

SID = '990053928670205171'
SPELLING = 'L-G Bib. VII 37'
CASES = [(text, SPELLING) for text in LOGGED_ALIAS_SPELLINGS] + [
    ('CUL L-G Bib. VII 37', 'L-G Bib. VII 37'),
    ('CUL L-G Bible 7.37', SPELLING),
]


@pytest.fixture(scope='module')
def warm(real_web_state):
    # The cold builds are not the subject: the CUDL alias index, the resolver's and the
    # Shelfmark search's indexes (the first call builds each).
    from shared.shelfmark_bridge import ensure_alias_index
    ensure_alias_index()
    real_web_state.meta_mgr.resolve_catalog_form('L-G Bib.VII.37')
    real_web_state.meta_mgr.search_by_meta('L-G Bib.VII.37', 'shelfmark')
    return real_web_state


@pytest.fixture
def client(warm, monkeypatch):
    monkeypatch.setenv('SEARCH_API_MODE', 'open')
    monkeypatch.setenv('SEARCH_API_POSTHOG_SAMPLE_N', '999999')
    app = FastAPI()
    search_api.init_search_api(app_override=app)
    return TestClient(app)


def _ids(body):
    return [row['locator']['sys_id'] for row in body['results']]


def _searched_as(body):
    return [w['searched_as'] for w in body['warnings'] if isinstance(w, dict) and w.get('code') == 'shelfmark_searched_as']


@pytest.mark.parametrize('text, searched_as', CASES)
def test_post_api_search_finds_the_sample(client, text, searched_as):
    response = client.post('/api/search', json={'query': text, 'search_mode': 'shelfmark'})
    assert response.status_code == 200, response.text[:500]
    body = response.json()
    assert SID in _ids(body)
    assert (body['query'], body['request']['search_mode']) == (text, 'shelfmark')
    assert _searched_as(body) == [searched_as]


@pytest.mark.parametrize('text, expected', [
    ('L-G Bib.VII.37', SID),
    ('L-G Bib. V 37', '990053927170205171'),
    ('T-S Ar.7.37', '990051257460205171'),
])
def test_the_controls_are_not_retried(client, text, expected):
    body = client.post('/api/search', json={'query': text, 'search_mode': 'shelfmark'}).json()
    assert expected in _ids(body) and _searched_as(body) == []


@pytest.mark.parametrize('text, spelling', [('Manchester A 1', 'A 1'), ('JTS T-S 12.1', 'T-S 12.1')])
def test_a_library_prefix_retry_returns_only_what_the_resolver_names(client, warm, text, spelling):
    """Unbounded, these retries returned 59,931 and 301 records (measured 2026-11-27)."""
    from web.services import resolve_shelfmark
    named = sorted(m.sys_id for m in resolve_shelfmark(text).manuscripts)
    body = client.post('/api/search', json={'query': text, 'search_mode': 'shelfmark', 'limit': 100}).json()
    assert sorted(_ids(body)) == named and body['total'] == len(named)
    assert _searched_as(body) == [spelling]


def test_a_partial_shelfmark_still_finds_nothing(client):
    body = client.post('/api/search', json={'query': 'L-G Bib.737', 'search_mode': 'shelfmark'}).json()
    assert body['results'] == [] and _searched_as(body) == []


def test_the_retry_keeps_a_library_filter(client):
    kept = client.post('/api/search', json={'query': 'L-G Bible 7.37', 'search_mode': 'shelfmark',
                                            'filters': {'library': ['CUL']}}).json()
    assert _ids(kept) == [SID] and _searched_as(kept) == [SPELLING]
    other = client.post('/api/search', json={'query': 'L-G Bible 7.37', 'search_mode': 'shelfmark',
                                             'filters': {'library': ['JTS']}}).json()
    assert other['results'] == [] and _searched_as(other) == []


@pytest.fixture
def mcp_host(warm, monkeypatch):
    monkeypatch.setenv('SEARCH_API_MODE', 'open')
    monkeypatch.setenv('SEARCH_API_POSTHOG_SAMPLE_N', '999999')
    monkeypatch.setattr(hardening, '_event_queue', CapturedEvents())
    monkeypatch.setattr(hardening, '_start_drain_thread_once', lambda: None)
    monkeypatch.setattr(mcp_server, 'MCP_ENABLED', True)
    monkeypatch.setattr(chatgpt_jobs, 'POLL_SECONDS', 0.05)
    from web.chatgpt_api import register_chatgpt_api
    child = FastAPI()
    search_api.init_search_api(app_override=child, path_prefix='')
    register_chatgpt_api(child)

    @asynccontextmanager
    async def lifespan(app):
        try:
            yield
        finally:
            await child.state.shutdown_chatgpt_jobs()

    host = FastAPI(lifespan=lifespan)
    host.mount('/api', child)
    assert mcp_server.register_mcp_server(host, child)
    return host


@pytest.mark.parametrize('text, searched_as', CASES)
def test_the_mcp_search_tool_finds_the_sample(mcp_host, text, searched_as):
    async def go():
        async with mcp_host.router.lifespan_context(mcp_host):
            http = httpx2.AsyncClient(transport=httpx2.ASGITransport(app=mcp_host, client=('198.51.100.9', 4444)),
                                      base_url='http://127.0.0.1:8081')
            async with Client(streamable_http_client('http://127.0.0.1:8081/mcp', http_client=http),
                              mode='legacy') as client:
                result = await client.call_tool('search_manuscripts', {'query': text, 'search_mode': 'shelfmark'})
                body = json.loads(result.content[0].text)
                # A search still running answers with its job: follow it, as an agent does.
                for _ in range(100):
                    if body.get('next_action') != 'get_research_job':
                        break
                    await asyncio.sleep(0.2)
                    result = await client.call_tool('get_research_job', {'job_id': body['job_id']})
                    body = json.loads(result.content[0].text)
                return body
    body = asyncio.run(asyncio.wait_for(go(), timeout=120))
    assert SID in _ids(body), body
    assert body['query'] == text and _searched_as(body) == [searched_as]
