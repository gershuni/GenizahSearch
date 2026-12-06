# -*- coding: utf-8 -*-
"""The API's and MCP's Shelfmark search tries the catalogue's spelling (AI traffic PR 3b).

A Shelfmark search that found nothing is searched once more, in ``_run_search_sync``, with the
spelling the resolver answers exactly: an alias (``L-G Bible 6.26`` -> ``L-G Bib. VI 26``) or
the input without a library's name in front (``CUL L-G Bib. VI 26``). The second search runs
in the same worker, under the same deadline, with the same filters and settings, among the
manuscripts the resolver names for that spelling (the Shelfmark search reads a spelling more
widely than the resolver: `A 1` finds tens of thousands); the route is entered, and its budget
spent, once. The response keeps the caller's query and mode and says
which spelling was searched (the ``shelfmark_searched_as`` warning).

The engine is a stub that answers a Shelfmark search from the fixture catalogue's real
``search_by_meta`` (tests/record_page_fixture.py), so a spelling the search does not find
today is not found here either.
"""
from __future__ import annotations

import asyncio
import json
import threading
import time
from contextlib import asynccontextmanager

import httpx2
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from mcp.client import Client
from mcp.client.streamable_http import streamable_http_client

import shared.shelfmark_bridge as bridge
import web.api_hardening as hardening
import web.chatgpt_jobs as chatgpt_jobs
import web.mcp_server as mcp_server
import web.search_api as search_api
from tests import record_page_fixture as fx
from tests.mcp_events import CapturedEvents
from tests.test_shelfmark_alias import LOOSE_SPELLINGS
from web.state import state

SPELLING = 'L-G Bib. VI 26'
WARNING = 'shelfmark_searched_as'


class Engine:
    """Records every call: its arguments, its thread and the search deadline it ran under."""

    def __init__(self):
        self.calls = []

    def execute_search(self, **kwargs):
        from shared.search_regex import _deadline
        self.calls.append(dict(kwargs, thread=threading.get_ident(), deadline=_deadline.get()))
        if kwargs['mode'] != 'Shelfmark':
            return []
        found = state.meta_mgr.search_by_meta(kwargs['query_str'], 'shelfmark')
        restrict = kwargs.get('restrict_sys_ids')
        if restrict is not None:
            found = [sys_id for sys_id in found if sys_id in restrict]
        return [{'uid': f'{sys_id}_IE1_P1', 'raw_header': f'{sys_id}_IE1_P1', 'snippet': '', 'full_text': '',
                 'sort_score': 0.0,
                 'display': {'shelfmark': state.meta_mgr.csv_bank[sys_id]['shelfmark'], 'title': '',
                             'id': sys_id, 'library_code': 'CUL'}}
                for sys_id in sorted(found)]

    def queries(self):
        return [call['query_str'] for call in self.calls]


@pytest.fixture(autouse=True)
def _no_bridge(monkeypatch):
    monkeypatch.setattr(bridge, 'lookup_cudl', lambda text: None)


@pytest.fixture
def engine(monkeypatch):
    monkeypatch.setenv('SEARCH_API_MODE', 'open')
    monkeypatch.setenv('SEARCH_API_POSTHOG_SAMPLE_N', '999999')
    search_api._rate_limiter.reset_for_tests()
    search_api._daily_budget.reset_for_tests()
    stub = Engine()
    monkeypatch.setattr(state, 'meta_mgr', fx.manager())
    monkeypatch.setattr(state, 'searcher', stub)
    return stub


@pytest.fixture
def client(engine):
    app = FastAPI()
    search_api.init_search_api(app_override=app)
    return TestClient(app)


def search(client, query, mode='shelfmark', **extra):
    response = client.post('/api/search', json={'query': query, 'search_mode': mode, **extra})
    assert response.status_code == 200, response.text
    return response.json()


def found(body):
    return [row['locator']['sys_id'] for row in body['results']]


def notes(body):
    return [w for w in body['warnings'] if isinstance(w, dict) and w.get('code') == WARNING]


@pytest.mark.parametrize('spelling', LOOSE_SPELLINGS + ['Lewis-Gibson Bib. VI 26'])
def test_a_loose_spelling_is_searched_as_the_catalogue_writes_it(client, engine, spelling):
    body = search(client, spelling)
    assert found(body) == [fx.SYS]
    assert engine.queries() == [spelling, SPELLING]
    # The caller's query and mode, unchanged; the spelling used, said.
    assert (body['query'], body['mode'], body['request']['search_mode']) == (spelling, 'Shelfmark', 'shelfmark')
    assert notes(body) == [{
        'code': WARNING, 'searched_as': SPELLING,
        'message': f'No shelfmark matched "{spelling}" as written; these results are for "{SPELLING}".'}]


@pytest.mark.parametrize('spelling, searched_as', [
    ('CUL L-G Bib. VI 26', 'L-G Bib. VI 26'),
    ('Cambridge L-G Bib.VI.26', 'L-G Bib.VI.26'),
    ('CUL L-G Bible 6.26', SPELLING),
])
def test_a_library_name_in_front_is_retried_the_same_way(client, engine, spelling, searched_as):
    body = search(client, spelling)
    assert found(body) == [fx.SYS]
    assert engine.queries() == [spelling, searched_as]
    assert body['query'] == spelling
    assert [n['searched_as'] for n in notes(body)] == [searched_as]


def test_the_retry_keeps_the_callers_filters_settings_worker_and_deadline(client, engine, monkeypatch):
    monkeypatch.setenv('SEARCH_API_CORE_TIMEOUT', '30')
    real = engine.execute_search

    def slow_first(**kwargs):
        rows = real(**kwargs)
        if len(engine.calls) == 1:
            time.sleep(0.1)   # past several ticks of the clock: a fresh deadline would differ
        return rows
    monkeypatch.setattr(engine, 'execute_search', slow_first)
    body = search(client, 'L-G Bible 6.26', filters={'library': ['CUL']}, limit=7)
    assert found(body) == [fx.SYS]
    first, second = engine.calls
    assert first['query_str'] == 'L-G Bible 6.26' and second['query_str'] == SPELLING
    assert first['restrict_sys_ids'] and fx.SYS in first['restrict_sys_ids']
    assert first['max_rows'] == 7
    assert first['corpus_scope'] == second['corpus_scope'] == 'genizah'   # never a My Library
    # The caller's filter, narrowed to the manuscripts the resolver names for the spelling.
    assert second['restrict_sys_ids'] == {fx.SYS}
    # Everything else is the first call's: mode, settings, the worker thread and the one
    # deadline (a second deadline would extend the request's time).
    assert first['deadline'] is not None
    same = ('query_str', 'restrict_sys_ids')
    assert {k: v for k, v in first.items() if k not in same} == {k: v for k, v in second.items() if k not in same}
    assert body['request']['filters'] == {'library': ['CUL']}


def test_without_filters_the_retry_is_bound_to_the_named_manuscripts(client, engine):
    body = search(client, 'L-G Bible 6.26')
    assert found(body) == [fx.SYS]
    first, second = engine.calls
    assert first['restrict_sys_ids'] is None and second['restrict_sys_ids'] == {fx.SYS}


def test_the_retry_finds_only_what_the_resolver_names(client, engine, monkeypatch):
    """`T-S 12.123` as a Shelfmark search also finds `T-S AS 12.123`; the resolver names one
    record for it. A library's name in front is taken off to look the shelfmark up, not to
    widen the answer."""
    rows = dict(fx.CATALOGUE)
    rows['990000000270205171'] = ('T-S AS 12.123', 'CUL', 'Another shelfmark', ['T-S AS 12.123'])
    monkeypatch.setattr(state, 'meta_mgr', fx.manager(rows))
    assert sorted(state.meta_mgr.search_by_meta('T-S 12.123', 'shelfmark')) == [fx.SYS_DATED, '990000000270205171']
    body = search(client, 'CUL T-S 12.123')
    assert found(body) == [fx.SYS_DATED]
    assert engine.queries() == ['CUL T-S 12.123', 'T-S 12.123']
    assert [n['searched_as'] for n in notes(body)] == ['T-S 12.123']


def test_the_retry_spends_the_budget_once(client, engine, monkeypatch):
    charged = []
    for name in ('_rate_limiter', '_daily_budget'):
        limiter = getattr(search_api, name)
        real = limiter.check
        monkeypatch.setattr(limiter, 'check', lambda ip, _real=real, _name=name: charged.append(_name) or _real(ip))
    events = []
    monkeypatch.setattr(search_api, 'capture_api_event', lambda **kwargs: events.append(kwargs))
    body = search(client, 'L-G Bible 6.26')
    assert found(body) == [fx.SYS] and len(engine.calls) == 2
    assert charged == ['_rate_limiter', '_daily_budget']
    assert [(e['endpoint'], e['result_count']) for e in events] == [('search', 1)]


@pytest.mark.parametrize('text, sys_id', [
    ('L-G Bib.VI.26', fx.SYS),
    # A library's name in front that the search finds as written (a stored call number):
    # its bare form is also answered exactly, and still nothing is searched again.
    ('Cambridge University Library Ms. T-S K 8.26', '990000000080205171'),
])
def test_a_search_that_found_something_is_not_retried(client, engine, text, sys_id):
    from web.services import shelfmark_search_retry
    if text.startswith('Cambridge'):
        assert shelfmark_search_retry(text) == ('Ms. T-S K 8.26', frozenset({sys_id}))
    body = search(client, text)
    assert found(body) == [sys_id]
    assert engine.queries() == [text]
    assert notes(body) == []


def test_only_the_shelfmark_search_is_retried(client, engine):
    body = search(client, 'L-G Bible 6.26', mode='title')
    assert body['results'] == [] and notes(body) == []
    assert engine.queries() == ['L-G Bible 6.26']


@pytest.mark.parametrize('text, searched_as', [('JTS ZZ 5.5', 'ZZ 5.5'), ('JTS L-G Bible 6.5', 'L-G Bib. VI 5')])
def test_a_library_name_in_front_keeps_its_library(client, engine, monkeypatch, text, searched_as):
    """A shelfmark two libraries share: the retry returns the named library's record, as the
    resolver (and so Browse) answers the input, not every library's."""
    rows = dict(fx.CATALOGUE)
    rows.update({
        '990000000300205171': ('ZZ 5.5', 'CUL', '', ['ZZ 5.5']),
        '990000000310205171': ('ZZ 5.5', 'JTS', '', ['ZZ 5.5']),
        '990000000320205171': ('L-G Bib.VI.5', 'CUL', '', ['L-G Bib.VI.5']),
        '990000000330205171': ('L-G Bib.VI.5', 'JTS', '', ['L-G Bib.VI.5']),
    })
    monkeypatch.setattr(state, 'meta_mgr', fx.manager(rows))
    assert len(state.meta_mgr.search_by_meta(searched_as, 'shelfmark')) == 2
    body = search(client, text)
    jts = '990000000310205171' if text.startswith('JTS ZZ') else '990000000330205171'
    assert found(body) == [jts]
    assert engine.queries() == [text, searched_as]
    assert [n['searched_as'] for n in notes(body)] == [searched_as]


def test_a_filter_that_excludes_the_named_manuscript_is_not_searched_again(client, engine):
    # The library filter leaves only a JTS record, and the spelling names a CUL one: nothing
    # is left to search, so the answer is the empty one, with no warning.
    body = search(client, 'L-G Bible 6.26', filters={'library': ['JTS']})
    assert body['results'] == [] and body['total'] == 0 and notes(body) == []
    assert engine.queries() == ['L-G Bible 6.26']


def test_a_retry_that_finds_nothing_says_nothing(client, engine, monkeypatch):
    # The engine finds nothing for the catalogue's spelling either (as the real Shelfmark
    # search does for `L-G Talm. II 71`): the answer is the empty one, with no warning.
    real = engine.execute_search
    monkeypatch.setattr(engine, 'execute_search', lambda **kw: real(**kw) and [])
    body = search(client, 'L-G Bible 6.26')
    assert body['results'] == [] and body['total'] == 0 and notes(body) == []
    assert engine.queries() == ['L-G Bible 6.26', SPELLING]


def test_no_spelling_to_try_means_one_search_and_no_lookup(client, engine, monkeypatch):
    monkeypatch.setattr(state.meta_mgr, 'resolve_catalog_forms', lambda *a, **k: pytest.fail('looked up'))
    body = search(client, 'QQ 999')
    assert body['results'] == [] and notes(body) == []
    assert engine.queries() == ['QQ 999']


def test_a_spelling_the_resolver_does_not_answer_exactly_is_not_searched(client, engine):
    body = search(client, 'L-G Bible 6.37')   # `L-G Bib. VI 37`: no such record here
    assert body['results'] == [] and notes(body) == []
    assert engine.queries() == ['L-G Bible 6.37']


def test_a_failed_lookup_keeps_the_empty_answer(client, engine, monkeypatch):
    def broken(*args, **kwargs):
        raise RuntimeError('resolver defect')
    monkeypatch.setattr(state.meta_mgr, 'resolve_catalog_forms', broken)
    body = search(client, 'L-G Bible 6.26')
    assert body['results'] == [] and notes(body) == []
    assert engine.queries() == ['L-G Bible 6.26']


def test_the_first_searchs_signals_are_not_the_answers(client, engine, monkeypatch):
    """A cut-off signal the first search left on the worker thread is dropped before the
    retry: the retried answer says only what its own search said."""
    from shared.search_engine import _note_search_cutoff
    real = engine.execute_search

    def first_cut(**kwargs):
        rows = real(**kwargs)
        if len(engine.calls) == 1:
            _note_search_cutoff(capped=True)
        return rows
    monkeypatch.setattr(engine, 'execute_search', first_cut)
    body = search(client, 'L-G Bible 6.26')
    assert found(body) == [fx.SYS]
    assert 'results_cut_off' not in body['warnings']


def test_no_retry_while_the_catalogue_is_still_loading(client, engine, monkeypatch):
    monkeypatch.setattr(state.meta_mgr, '_csv_bank_loaded', False)
    body = search(client, 'L-G Bible 6.26')
    assert body['results'] == [] and notes(body) == []
    assert engine.queries() == ['L-G Bible 6.26']


# ---------------------------------------------------------------- the MCP search tool

@pytest.fixture
def mcp_host(engine, monkeypatch):
    """The real search route under the real /api/chatgpt facade and MCP server (as
    web/main.py builds them); only the engine is a stub."""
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


def _mcp_search(host, query):
    async def go():
        async with host.router.lifespan_context(host):
            http = httpx2.AsyncClient(transport=httpx2.ASGITransport(app=host, client=('198.51.100.9', 4444)),
                                      base_url='http://127.0.0.1:8081')
            async with Client(streamable_http_client('http://127.0.0.1:8081/mcp', http_client=http),
                              mode='legacy') as client:
                result = await client.call_tool('search_manuscripts', {'query': query, 'search_mode': 'shelfmark'})
                return json.loads(result.content[0].text)
    return asyncio.run(asyncio.wait_for(go(), timeout=60))


@pytest.mark.parametrize('spelling', ['L-G Bible 6.26', 'MS-LG-BIBLE-00006-00026', 'CUL L-G Bib. VI 26'])
def test_the_mcp_search_tool_gets_the_same_answer(mcp_host, engine, monkeypatch, spelling):
    charged = []
    real = search_api._daily_budget.check
    monkeypatch.setattr(search_api._daily_budget, 'check', lambda ip: charged.append(ip) or real(ip))
    body = _mcp_search(mcp_host, spelling)
    assert found(body) == [fx.SYS]
    assert body['query'] == spelling and body['request']['search_mode'] == 'shelfmark'
    assert [n['searched_as'] for n in notes(body)] == ['L-G Bib. VI 26']
    assert len(engine.calls) == 2 and len(charged) == 1
