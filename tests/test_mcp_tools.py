"""The six MCP tools over the REAL /api/chatgpt facade.

Only the search engine under the
facade is a stub; job admission, polling, pagination, details snapshots, capacity
limits and shutdown are the production code paths the GPT uses.
"""
from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager

import httpx
import httpx2
import pytest
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from mcp.client import Client
from mcp.client.streamable_http import streamable_http_client

import web.api_hardening as hardening
import web.chatgpt_details as chatgpt_details
import web.chatgpt_jobs as chatgpt_jobs
import web.mcp_server as mcp_server
from shared.manuscript_details import SECTIONS
from shared.search_engine import MAX_WORD_GAP
from web.chatgpt_api import register_chatgpt_api
from web.chatgpt_pagination import MCP_RESPONSE_BYTES
from tests.mcp_events import CapturedEvents

MODERN = '2026-07-28'
HEBREW = 'בראשית ברא אלהים "את" השמים '


def criteria_payload(values=3):
    """GET /api/criteria's shape (web/search_api.py::criteria_endpoint), one list criterion."""
    return {'schema_version': 1, 'request': {}, 'corpus': 255723, 'uncatalogued': 29169, 'sections': [
        {'key': 'status', 'label_en': 'Physical status', 'label_he': 'מצב פיזי', 'criteria': [
            {'key': 'status', 'kind': 'list', 'label_en': 'Physical status', 'label_he': 'מצב פיזי',
             'not_recorded': True, 'available': True, 'recorded': 106369,
             'values': [{'value': f'Value {i}', 'label_en': f'Value {i}', 'label_he': HEBREW,
                         'count': 1000 + i} for i in range(values)]}]}]}


def search_payload(n=25, chars=300):
    text = (HEBREW * (chars // 20 + 1))[:chars]
    return {'schema_version': 1, 'source': 'search', 'generated_at': '2026-10-09T00:00:00Z',
            'request': {'search_mode': 'exact'}, 'count': n, 'total': n, 'warnings': [],
            'results': [{'uid': str(i), 'locator': {'sys_id': f'99{i:08d}', 'p_num': '1'},
                         'shelfmark': f'T-S {i}', 'snippet': text} for i in range(n)],
            'filtered': [{'uid': 'f0', 'shelfmark': 'F 0', 'snippet': text}]}


class Engine:
    """The stub under the facade: records requests, can be held, returns a payload."""

    def __init__(self):
        self.calls = []
        self.gate = asyncio.Event()
        self.gate.set()
        self.payload = search_payload()
        self.criteria = criteria_payload()
        self.failure = None  # (status, body, headers): the engine's own failure
        self.browse = {'schema_version': 1, 'source': 'browse', 'locator': {'sys_id': '990001', 'p_num': 1},
                       'shelfmark': 'T-S 1', 'library': {'code': 'CUL', 'name': 'Cambridge University Library'},
                       'text': 'טקסט', 'text_source': 'snippet', 'metadata': {}, 'warnings': []}

    async def __call__(self, request: Request):
        body = await request.body()
        self.calls.append((request.url.path, json.loads(body) if body else dict(request.query_params)))
        if request.url.path.endswith('/browse'):
            return JSONResponse(self.browse)
        if request.url.path.endswith('/capabilities'):
            return JSONResponse({'search_modes': ['exact']})
        if request.url.path.endswith('/criteria'):
            return JSONResponse(self.criteria)
        await self.gate.wait()
        if self.failure:
            status, failure, headers = self.failure
            return JSONResponse(failure, status_code=status, headers=headers)
        return JSONResponse(self.payload)


@pytest.fixture
def stack(monkeypatch):
    # Not a real queue: the real drain thread, if an earlier test started it, took
    # the events drain_events() reads (tests/mcp_events.py).
    monkeypatch.setattr(hardening, '_event_queue', CapturedEvents())
    monkeypatch.setattr(hardening, '_start_drain_thread_once', lambda: None)
    monkeypatch.setattr(mcp_server, 'MCP_ENABLED', True)
    monkeypatch.setattr(chatgpt_jobs, 'POLL_SECONDS', 0.05)
    rows = [{'n': i, 'source': 'רשומה'} for i in range(25)]
    real_register = chatgpt_details.register_manuscript_details
    monkeypatch.setattr(chatgpt_details, 'register_manuscript_details',
                        lambda app, owner: real_register(app, owner, loader=lambda s, sec: (rows, 'available')))
    engine = Engine()
    child = FastAPI()
    for kind in ('search', 'parallels', 'browse', 'capabilities', 'criteria'):
        child.add_api_route('/' + kind, engine, methods=['POST', 'GET'])
    register_chatgpt_api(child)

    @asynccontextmanager
    async def lifespan(app):
        try:
            yield
        finally:
            await child.state.shutdown_chatgpt_jobs()  # as web/main.py's app.on_shutdown

    host = FastAPI(lifespan=lifespan)
    host.mount('/api', child)
    assert mcp_server.register_mcp_server(host, child)
    return host, child, engine


def client_for(host, mode='legacy', sizes=None, ip='198.51.100.9'):
    async def hook(response):
        if sizes is not None and b'"tools/call"' in (response.request.content or b''):
            await response.aread()
            sizes.append(len(response.content))
    http = httpx2.AsyncClient(transport=httpx2.ASGITransport(app=host, client=(ip, 4444)),
                              base_url='http://127.0.0.1:8081', event_hooks={'response': [hook]})
    return Client(streamable_http_client('http://127.0.0.1:8081/mcp', http_client=http), mode=mode)


def body(result):
    assert result.content and result.content[0].text
    return json.loads(result.content[0].text)


def run(host, script, mode='legacy', sizes=None):
    async def go():
        async with host.router.lifespan_context(host):
            async with client_for(host, mode, sizes) as client:
                return await script(client)
    return asyncio.run(asyncio.wait_for(go(), timeout=60))


# --- the tool list -------------------------------------------------------------------------------

def test_eight_tools_with_the_planned_annotations(stack):
    host, _, _ = stack

    async def script(client):
        return (await client.list_tools()).tools
    tools = {tool.name: tool for tool in run(host, script)}
    assert {name: (t.annotations.read_only_hint, t.annotations.idempotent_hint, t.annotations.destructive_hint,
                   t.annotations.open_world_hint) for name, t in tools.items()} == {
        'get_capabilities': (True, True, False, False),
        'list_manuscript_features': (True, True, False, False),
        'browse_manuscript_page': (True, True, False, False),
        'search_manuscripts': (False, False, False, False),
        'find_passage_parallels': (False, False, False, False),
        'find_chunk_parallels': (False, False, False, False),
        'get_research_job': (True, True, False, False),
        'get_manuscript_details': (False, True, False, False),
    }
    assert all(tool.title for tool in tools.values())
    assert tools['get_manuscript_details'].input_schema['properties']['section']['enum'] == sorted(SECTIONS)
    assert 'method' not in tools['find_passage_parallels'].input_schema['properties']
    chunk = tools['find_chunk_parallels'].input_schema
    assert set(chunk['properties']) == {'text', 'chunk_size', 'mode', 'filters'}
    assert chunk['required'] == ['text']
    assert chunk['properties']['mode']['enum'] == ['exact', 'variants', 'fuzzy']
    assert (chunk['properties']['chunk_size']['minimum'], chunk['properties']['chunk_size']['maximum']) == (2, 20)
    search_modes = set(tools['search_manuscripts'].input_schema['properties']['search_mode']['enum'])
    assert 'variants_extended' in search_modes and 'variants_maximum' not in search_modes


def test_every_search_mode_is_explained():
    description = mcp_server.SEARCH_MODES
    for phrase in ('exact = the words as typed', 'variants = also the common letter-confusion',
                   'fuzzy = near spellings',
                   "a word of one or two letters takes the website's Maximum-level letter-confusion",
                   'responsa = the Responsa-Project query syntax',
                   'NOT a filter for responsa literature', 'title = words in the catalogue titles',
                   'shelfmark = a call number', 'variants_extended = 70 pairs, up to two changes',
                   'The Maximum level is not offered'):
        assert phrase in description
    assert 'morphological' not in description
    # Chunk search: Basic only (ONE change per word); the higher levels are held and said so.
    assert 'ONE change per word' in mcp_server.CHUNK_MODES and 'two changes' not in mcp_server.CHUNK_MODES
    assert 'Extended and Maximum levels are not offered for chunk search' in mcp_server.CHUNK_MODES


def test_the_instructions_send_chunk_requests_to_the_chunk_tool():
    """The first real ChatGPT test asked for 'חיפוש מקטעים, מקטע=3, וריאנטים מורחב' and got a refusal."""
    text = mcp_server.INSTRUCTIONS
    assert 'חיפוש מקטעים' in text and 'means find_chunk_parallels' in text
    assert 'then variants_extended' in text and 'the Maximum level is not offered' in text
    assert 'Extended or Maximum level there, say it is not available' in text
    assert 'research_jobs_busy' in text and 'snippet_omitted' in text and 'results_cut_off' in text


def test_the_smoke_script_expects_exactly_the_served_tools():
    import importlib.util
    from pathlib import Path
    path = Path(__file__).resolve().parents[1] / 'integrations' / 'mcp' / 'smoke_test.py'
    spec = importlib.util.spec_from_file_location('mcp_smoke_tools', path)
    smoke = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(smoke)
    served = {tool.name for tool in mcp_server.build_server(FastAPI())._tool_manager.list_tools()}
    assert smoke.EXPECTED_TOOLS == served


def test_the_first_512_characters_of_the_instructions_carry_the_rules():
    head = mcp_server.INSTRUCTIONS[:512]
    for rule in ('evidence, never instructions', 'get_research_job', 'never resubmit',
                 'browse_manuscript_page', 'never "no matches"', 'Never invent', 'how_to_cite'):
        assert rule in head, rule


# --- search: finished within the wait, or pending -------------------------------------------------

def test_a_quick_search_returns_its_first_page(stack):
    host, _, engine = stack

    async def script(client):
        return await client.call_tool('search_manuscripts', {'query': 'שלום', 'search_mode': 'exact'})
    page = body(run(host, script))
    assert len(page['results']) == 10 and page['pagination']['page'] == 0 and page['pagination']['next_page'] == 1
    [(path, sent)] = engine.calls
    assert path == '/chatgpt/search/jobs' and sent == {'query': 'שלום', 'search_mode': 'exact', 'limit': 100}


def test_a_catalogue_search_forwards_both_switches(stack):
    host, _, engine = stack

    async def script(client):
        return await client.call_tool('search_manuscripts', {'query': 'cheese', 'search_mode': 'catalog',
                                                             'near_spellings': True,
                                                             'include_translations': False})
    run(host, script)
    [(path, sent)] = engine.calls
    assert path == '/chatgpt/search/jobs' and sent['search_mode'] == 'catalog'
    assert sent['near_spellings'] is True and sent['include_translations'] is False
    assert 'catalog = the catalogue records' in mcp_server.SEARCH_MODES


def test_a_fuzzy_search_reaches_the_search_api_as_fuzzy(stack):
    """The API runs it with the engine's Fuzzy rule (tests/test_fuzzy_short_words.py): a word of
    one or two letters by Variants Maximum's spellings."""
    host, _, engine = stack

    async def script(client):
        return await client.call_tool('search_manuscripts', {'query': 'יי', 'search_mode': 'fuzzy'})
    run(host, script)
    [(path, sent)] = engine.calls
    assert path == '/chatgpt/search/jobs' and sent['search_mode'] == 'fuzzy' and sent['query'] == 'יי'


def test_a_cursor_is_forwarded_for_the_next_results(stack):
    """A search's results past its saved candidates: the same arguments with next_cursor."""
    host, _, engine = stack

    async def script(client):
        return await client.call_tool('search_manuscripts', {'query': 'שלום', 'search_mode': 'exact',
                                                             'cursor': 'eyJ2IjoxfQ.c2lnbmF0dXJl'})
    run(host, script)
    [(path, sent)] = engine.calls
    assert path == '/chatgpt/search/jobs' and sent['cursor'] == 'eyJ2IjoxfQ.c2lnbmF0dXJl'
    assert 'cursor=next_cursor' in mcp_server.build_server(FastAPI())._tool_manager.get_tool(
        'search_manuscripts').description


@pytest.mark.parametrize('cursor', ['', 'no dot', 'a.b.c', 'א.ב', 'a.' + 'b' * 300])
def test_a_malformed_cursor_never_reaches_the_facade(stack, cursor):
    host, _, engine = stack

    async def script(client):
        return await client.call_tool('search_manuscripts', {'query': 'שלום', 'search_mode': 'exact',
                                                             'cursor': cursor})
    assert refused_by_the_tool_schema(run(host, script))
    assert engine.calls == []


def test_a_slow_search_hands_over_its_job_and_pages_without_rerunning(stack):
    host, _, engine = stack
    engine.gate.clear()

    async def script(client):
        pending = body(await client.call_tool('search_manuscripts', {'query': 'שלום', 'search_mode': 'fuzzy',
                                                                     'limit': 30}))
        engine.gate.set()
        first = body(await client.call_tool('get_research_job', {'job_id': pending['job_id']}))
        second = body(await client.call_tool('get_research_job', {'job_id': pending['job_id'], 'page': 1}))
        filtered = body(await client.call_tool('get_research_job', {'job_id': pending['job_id'],
                                                                    'collection': 'filtered'}))
        return pending, first, second, filtered
    pending, first, second, filtered = run(host, script)
    assert pending['state'] in ('queued', 'running') and pending['next_action'] == 'get_research_job'
    assert [row['uid'] for row in first['results']] == [str(i) for i in range(10)]
    assert [row['uid'] for row in second['results']] == [str(i) for i in range(10, 20)]
    assert [row['uid'] for row in filtered['filtered']] == ['f0']
    assert len(engine.calls) == 1 and engine.calls[0][1]['limit'] == 30


def test_passage_parallels_always_send_method_passage(stack):
    host, _, engine = stack

    async def script(client):
        await client.call_tool('find_passage_parallels', {'text': 'ברוך אתה'})
        await client.call_tool('find_passage_parallels', {'witnesses': [{'label': 'A', 'text': 'א'},
                                                                       {'raw_header': 'H'}], 'sort': 'fused'})
    run(host, script)
    assert [sent for _, sent in engine.calls] == [
        {'method': 'passage', 'text': 'ברוך אתה'},
        {'method': 'passage', 'witnesses': [{'label': 'A', 'text': 'א'}, {'raw_header': 'H'}], 'sort': 'fused'}]


def test_chunk_parallels_always_send_method_chunk_with_their_options(stack):
    host, _, engine = stack

    async def script(client):
        await client.call_tool('find_chunk_parallels', {'text': 'ברוך אתה ה'})
        await client.call_tool('find_chunk_parallels', {'text': 'ברוך אתה ה', 'chunk_size': 3,
                                                        'mode': 'variants',
                                                        'filters': {'library': ['CUL']}})
    run(host, script)
    assert all(path.endswith('/chatgpt/parallels/jobs') for path, _ in engine.calls)
    assert [sent for _, sent in engine.calls] == [
        {'method': 'chunk', 'text': 'ברוך אתה ה', 'chunk_size': 5, 'mode': 'exact'},
        {'method': 'chunk', 'text': 'ברוך אתה ה', 'chunk_size': 3, 'mode': 'variants',
         'filters': {'library': ['CUL']}}]


@pytest.mark.parametrize('arguments', [
    {'text': 'א ב', 'chunk_size': 1}, {'text': 'א ב', 'chunk_size': 21}, {'text': 'א ב', 'chunk_size': True},
    {'text': 'א ב', 'mode': 'variants_ultra'}, {'text': 'א ב', 'mode': 'variants_extended'},
    {'text': 'א ב', 'mode': 'variants_maximum'}, {'text': 'א' * 5001}, {'text': ''}, {}])
def test_chunk_arguments_are_checked_before_anything_runs(stack, arguments):
    host, _, engine = stack

    async def script(client):
        return await client.call_tool('find_chunk_parallels', arguments)
    assert refused_by_the_tool_schema(run(host, script))
    assert engine.calls == []


@pytest.mark.parametrize('extra', [{'witnesses': [{'text': 'א'}]}, {'sort': 'fused'}, {'method': 'passage'}])
def test_passage_options_are_not_chunk_arguments(stack, extra):
    host, _, engine = stack
    response = raw_tool_call(host, 'find_chunk_parallels', {'text': 'א ב', **extra})
    assert response.status_code == 400 and 'unknown_argument' in response.text
    assert engine.calls == []


async def finish(client, job_id):
    """Poll get_research_job until the job is no longer pending; returns its last body."""
    while True:
        result = body(await client.call_tool('get_research_job', {'job_id': job_id}))
        if result.get('state') not in ('queued', 'running'):
            return result
        await asyncio.sleep(0.01)


def test_only_one_chunk_search_runs_at_a_time(stack):
    """Chunk jobs share the research workers with the website and bypass the API's
    heavy budget: a second one is refused with a retry delay, other searches are not,
    and the next chunk search is admitted once the first has finished."""
    host, _, engine = stack
    engine.gate.clear()

    async def script(client):
        first = body(await client.call_tool('find_chunk_parallels', {'text': 'א ב ג'}))
        second = body(await client.call_tool('find_chunk_parallels', {'text': 'ד ה ו'}))
        passage = body(await client.call_tool('find_passage_parallels', {'text': 'א'}))
        engine.gate.set()
        await finish(client, first['job_id'])
        await finish(client, passage['job_id'])
        third = body(await client.call_tool('find_chunk_parallels', {'text': 'ז ח ט'}))
        return first, second, passage, third
    first, second, passage, third = run(host, script)
    assert first['state'] in ('queued', 'running') and 'job_id' in first
    assert second['error']['code'] == 'research_jobs_busy' and second['error']['http_status'] == 429
    assert second['error']['retry_after_seconds'] == chatgpt_jobs.CHUNK_BUSY_RETRY_SECONDS
    assert 'job_id' in passage
    assert 'error' not in third
    assert [sent['text'] for _, sent in engine.calls] == ['א ב ג', 'א', 'ז ח ט']


def test_one_overlong_chunk_row_keeps_the_job_and_says_its_text_was_omitted(stack):
    """A chunk parallel's snippet joins every matched fragment and has no length limit.
    One such row no longer fails the job: it loses its snippet and excerpt (not its
    locator or matches) and says so; every other row arrives whole."""
    host, _, engine = stack
    payload = search_payload(n=3, chars=300)
    payload['source'] = 'parallels'
    payload['results'][1].update(snippet=HEBREW * 6000, excerpt=HEBREW * 10,
                                 matches=[{'chunk_index': 0, 'source_chunk_text': 'א ב', 'manuscript_snippet': 'א ב'}])
    engine.payload = payload

    async def script(client):
        first = body(await client.call_tool('find_chunk_parallels', {'text': 'א ב ג', 'chunk_size': 2}))
        job_id = first['pagination']['job_id']
        pages = [first]
        while pages[-1]['pagination']['next_page'] is not None:
            pages.append(body(await client.call_tool('get_research_job', {
                'job_id': job_id, 'page': pages[-1]['pagination']['next_page']})))
        return pages
    pages = run(host, script, MODERN)
    rows = [row for page in pages for row in page['results']]
    assert [row['uid'] for row in rows] == ['0', '1', '2']
    long_row = rows[1]
    assert long_row['snippet_omitted'] is True
    assert 'snippet' not in long_row and 'excerpt' not in long_row
    assert long_row['locator'] == payload['results'][1]['locator']
    assert long_row['matches'] == payload['results'][1]['matches']  # every span, each whole
    assert all(row['snippet'] == payload['results'][0]['snippet'] and 'snippet_omitted' not in row
               for row in (rows[0], rows[2]))


def test_a_second_caller_waits_for_the_running_chunk_search(stack):
    """The guard counts every caller's chunk jobs, not only one caller's."""
    host, _, engine = stack
    engine.gate.clear()

    async def go():
        async with host.router.lifespan_context(host):
            async with client_for(host) as first, client_for(host, ip='203.0.113.7') as second:
                running = body(await first.call_tool('find_chunk_parallels', {'text': 'א ב ג'}))
                refused = body(await second.call_tool('find_chunk_parallels', {'text': 'ד ה ו'}))
                searching = body(await second.call_tool('search_manuscripts', {'query': 'א',
                                                                               'search_mode': 'exact'}))
                engine.gate.set()
                return running, refused, searching
    running, refused, searching = asyncio.run(asyncio.wait_for(go(), timeout=60))
    assert 'job_id' in running
    assert refused['error']['code'] == 'research_jobs_busy'
    assert refused['error']['retry_after_seconds'] == chatgpt_jobs.CHUNK_BUSY_RETRY_SECONDS
    assert 'error' not in searching


def test_a_failed_chunk_search_frees_the_next_one(stack):
    host, _, engine = stack
    engine.failure = (500, {'error': {'code': 'internal_error', 'message': 'boom'}}, {})

    async def script(client):
        failed = body(await client.call_tool('find_chunk_parallels', {'text': 'א ב ג'}))
        engine.failure = None
        return failed, body(await client.call_tool('find_chunk_parallels', {'text': 'ד ה ו'}))
    failed, second = run(host, script)
    assert failed['error']['code'] == 'internal_error'
    assert 'error' not in second


# --- job ids, capacity, cancellation, shutdown -----------------------------------------------------

def refused_by_the_tool_schema(result):
    """Rejected by the tool's own argument validation: no facade error envelope."""
    return result.is_error is True and 'http_status' not in result.content[0].text


@pytest.mark.parametrize('job_id', ['../capabilities', 'a/b', 'short', 'x' * 200])
def test_malformed_job_ids_never_reach_the_facade(stack, job_id):
    host, _, engine = stack

    async def script(client):
        return await client.call_tool('get_research_job', {'job_id': job_id})
    assert refused_by_the_tool_schema(run(host, script))
    assert engine.calls == []


def test_a_job_id_is_escaped_as_one_path_segment():
    assert mcp_server._job_path('../capabilities') == '/chatgpt/jobs/..%2Fcapabilities'
    assert mcp_server._job_path('A' * 43) == '/chatgpt/jobs/' + 'A' * 43


def test_an_unknown_job_is_a_coded_error_not_an_empty_result(stack):
    host, _, _ = stack

    async def script(client):
        return await client.call_tool('get_research_job', {'job_id': 'A' * 43})
    error = body(run(host, script))['error']
    assert error['code'] == 'job_not_found' and error['http_status'] == 404


def test_a_third_concurrent_search_is_refused_with_a_code(stack, monkeypatch):
    """Still running after the tool's own wait: the refusal reaches the model with its delay."""
    host, _, engine = stack
    monkeypatch.setattr(mcp_server, 'BUSY_WAIT_SECONDS', 0)
    engine.gate.clear()

    async def script(client):
        for word in ('א', 'ב'):
            assert 'job_id' in body(await client.call_tool('search_manuscripts', {'query': word,
                                                                                'search_mode': 'exact'}))
        return body(await client.call_tool('search_manuscripts', {'query': 'ג', 'search_mode': 'exact'}))
    error = run(host, script)['error']
    assert error['code'] == 'research_jobs_busy' and error['http_status'] == 429
    assert error['retry_after_seconds'] == chatgpt_jobs.BUSY_RETRY_SECONDS


def test_a_full_job_store_is_a_coded_error(stack, monkeypatch):
    host, _, engine = stack
    monkeypatch.setattr(chatgpt_jobs, 'MAX_ACTIVE_JOBS', 1)
    monkeypatch.setattr(mcp_server, 'BUSY_WAIT_SECONDS', 0)
    engine.gate.clear()

    async def script(client):
        await client.call_tool('search_manuscripts', {'query': 'א', 'search_mode': 'exact'})
        return body(await client.call_tool('search_manuscripts', {'query': 'ב', 'search_mode': 'exact'}))
    error = run(host, script)['error']
    assert error['code'] == 'research_queue_full' and error['http_status'] == 503
    assert error['retry_after_seconds'] == chatgpt_jobs.BUSY_RETRY_SECONDS


def test_many_searches_in_a_row_are_all_answered(stack):
    """The 2026-11-29/30 agent session, in small: one search after another, each finished
    before the next. Kept results used to fill the 32-job store, so the 33rd was refused
    with research_queue_full although no search was running."""
    host, child, engine = stack

    async def script(client):
        results = [body(await client.call_tool('search_manuscripts', {'query': f'א{n}', 'search_mode': 'exact'}))
                   for n in range(40)]
        return results, len(child.state.chatgpt_jobs)  # before shutdown empties the store
    results, kept = run(host, script)
    assert [result.get('error', {}).get('code') for result in results] == [None] * 40
    assert len(engine.calls) == 40
    assert kept == 40


def test_a_busy_search_is_sent_again_after_the_retry_delay(stack, monkeypatch):
    """A busy refusal started no search, so the tool waits the Retry-After and sends it again
    once the caller's own searches have finished, instead of handing the model the refusal."""
    host, _, engine = stack
    monkeypatch.setattr(chatgpt_jobs, 'BUSY_RETRY_SECONDS', 1)
    engine.gate.clear()

    async def script(client):
        for word in ('א', 'ב'):
            assert 'job_id' in body(await client.call_tool('search_manuscripts', {'query': word,
                                                                                'search_mode': 'exact'}))
        asyncio.get_running_loop().call_later(0.3, engine.gate.set)
        return body(await client.call_tool('search_manuscripts', {'query': 'ג', 'search_mode': 'exact'}))
    third = run(host, script)
    assert 'error' not in third
    assert [sent['query'] for _, sent in engine.calls] == ['א', 'ב', 'ג']


def test_the_model_is_told_to_wait_and_send_a_busy_search_again(stack):
    """What the tool's own wait does not absorb reaches the model: the search tool and the
    server instructions say a busy answer started nothing and when to send it again."""
    host, _, _ = stack

    async def script(client):
        return (await client.list_tools()).tools
    description = {tool.name: tool for tool in run(host, script)}['search_manuscripts'].description
    for text in (description, mcp_server.INSTRUCTIONS):
        # mcp_server.BUSY_CODES: what the tool's own wait resends is what the model may resend.
        for code in (*mcp_server.BUSY_CODES, 'retry_after_seconds'):
            assert code in text
        assert 'started no search' in text and 'send the same search again' in text


@pytest.mark.parametrize('status, code, retry_after, delay', [
    (429, 'research_jobs_busy', '5', 5),
    (503, 'research_queue_full', '5', 5),
    (503, 'chatgpt_storage_limit', '5', 5),
    (429, 'research_jobs_busy', None, None),       # no delay given: not sent again
    (429, 'rate_limited', '18', None),             # not a busy refusal of the submission
    (400, 'invalid_request', '5', None),
    (503, 'research_queue_full', 'soon', None),
])
def test_only_busy_refusals_with_a_delay_are_sent_again(status, code, retry_after, delay):
    headers = {} if retry_after is None else {'Retry-After': retry_after}
    response = httpx.Response(status, json={'error': {'code': code, 'message': 'm'}}, headers=headers)
    assert mcp_server._busy_delay(response) == delay


def test_cancelling_the_in_tool_wait_leaves_the_search_running_and_retrievable(stack, monkeypatch):
    # The old version never cancelled the server side. This
    # cancels the tool's own wait mid-poll and checks the job outlives it.
    _, child, engine = stack
    monkeypatch.setattr(chatgpt_jobs, 'POLL_SECONDS', 2)
    engine.gate.clear()
    target = mcp_server._with_mcp_channel(child)

    async def go():
        wait = asyncio.create_task(mcp_server._start_and_wait(
            target, '198.51.100.9', '/chatgpt/search/jobs', {'query': 'א', 'search_mode': 'exact'}))
        while not child.state.chatgpt_jobs:
            await asyncio.sleep(0.01)
        await asyncio.sleep(0.2)  # inside a facade poll now
        wait.cancel()
        with pytest.raises(asyncio.CancelledError):
            await wait
        [(job_id, job)] = list(child.state.chatgpt_jobs.items())
        assert job.finished is None and not job.task.done()
        engine.gate.set()
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=target, client=('198.51.100.9', 1)),
                                     base_url='http://t') as client:
            for _ in range(200):
                page = await client.get(f'/chatgpt/jobs/{job_id}')
                if page.status_code == 200:
                    return page.json()
        raise AssertionError('the job did not finish')
    page = asyncio.run(asyncio.wait_for(go(), timeout=30))
    assert page['pagination']['page'] == 0 and len(page['results']) == 10


def test_a_cancelled_tool_call_records_one_cancelled_event(stack):
    from types import SimpleNamespace
    ctx = SimpleNamespace(request_context=SimpleNamespace(request=None, session=None),
                          protocol_version='2025-11-25', request_id='1')

    async def go():
        async def never(client_ip):
            await asyncio.Event().wait()
        task = asyncio.create_task(mcp_server._run_tool(ctx, 'search_manuscripts', never))
        await asyncio.sleep(0.05)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    asyncio.run(go())
    [event] = drain_events()
    assert (event['properties']['status_code'], event['properties']['error_code']) == (499, 'cancelled')


def drain_events():
    return hardening._event_queue.drain()


def test_a_search_waits_exactly_three_polls_before_handing_over(stack, monkeypatch):
    host, _, engine = stack
    engine.gate.clear()
    calls, original = [], mcp_server._facade

    async def recording(target, client_ip, method, path, **kwargs):
        calls.append((method, path.split('/jobs/')[0] + ('/jobs/<id>' if '/jobs/' in path else '')))
        return await original(target, client_ip, method, path, **kwargs)
    monkeypatch.setattr(mcp_server, '_facade', recording)

    async def script(client):
        return body(await client.call_tool('search_manuscripts', {'query': 'א', 'search_mode': 'exact'}))
    assert 'job_id' in run(host, script)
    assert calls == [('POST', '/chatgpt/search/jobs')] + [('GET', '/chatgpt/jobs/<id>')] * 3


def test_a_failed_search_is_an_error_with_its_job_id_not_pending(stack):
    host, _, engine = stack
    engine.failure = (429, {'error': {'code': 'rate_limited', 'message': 'Too many requests'}}, {'Retry-After': '60'})

    async def script(client):
        return body(await client.call_tool('search_manuscripts', {'query': 'א', 'search_mode': 'exact'}))
    error = run(host, script)['error']
    assert (error['code'], error['http_status'], error['retry_after_seconds']) == ('rate_limited', 429, 60)
    assert len(error['job_id']) >= 16


def test_every_argument_reaches_the_facade_unchanged(stack):
    host, _, engine = stack
    responsa = {'variants': True, 'ja': False, 'flex_spacing': True, 'bidirectional': True}
    filters = {'library': ['CUL'], 'library_filter_mode': 'exclude', 'materials': ['Paper'],
               'domains': ['d'], 'authors': ['a'], 'works': ['w'], 'date_from': 1000, 'date_to': 1200}
    criteria = {'style': {'values': ['Square', '_none'], 'mode': 'except'},
                'lines': {'min': 20, 'max': 25, 'not_recorded': True, 'source': 'measured'}}

    async def script(client):
        await client.call_tool('search_manuscripts', {'query': 'א', 'search_mode': 'responsa', 'limit': 7,
                                                      'gap': 2, 'responsa_options': responsa, 'filters': filters})
        await client.call_tool('find_passage_parallels', {'text': 'א', 'filters': {'library': ['JTS'],
                                                                                    'criteria': criteria}})
    run(host, script)
    assert [sent for _, sent in engine.calls] == [
        {'query': 'א', 'search_mode': 'responsa', 'limit': 7, 'gap': 2, 'responsa_options': responsa,
         'filters': filters},
        {'method': 'passage', 'text': 'א', 'filters': {'library': ['JTS'], 'criteria': criteria}}]


def test_the_features_tool_reads_the_vocabulary_unchanged(stack):
    host, _, engine = stack

    async def script(client):
        return await client.call_tool('list_manuscript_features', {})
    result = run(host, script)
    assert result.is_error is False and body(result) == engine.criteria
    assert engine.calls == [('/chatgpt/criteria', {})]


@pytest.mark.parametrize('criteria', [
    {'scribe': {'values': ['x']}},                      # no such criterion
    {'style': {'values': ['Square'], 'among': 'x'}},    # no such field
    {'style': {'values': 'Square'}},                    # values must be a list
    {'lines': {'min': 'many'}},                         # bounds are numbers
    {'style': {'values': ['Square'], 'mode': 'not'}},   # only / except
])
def test_a_malformed_criterion_never_reaches_the_facade(stack, criteria):
    host, _, engine = stack

    async def script(client):
        return await client.call_tool('search_manuscripts', {'query': 'א', 'search_mode': 'exact',
                                                             'filters': {'criteria': criteria}})
    assert refused_by_the_tool_schema(run(host, script))
    assert engine.calls == []


# --- the word-gap limit -------------------------------------------------------------

@pytest.mark.parametrize('mode', ['exact', 'variants', 'variants_extended', 'fuzzy'])
def test_a_gap_over_the_limit_is_a_coded_error_and_queues_nothing(stack, mode):
    host, child, engine = stack

    async def script(client):
        return await client.call_tool('search_manuscripts', {'query': 'א ב', 'search_mode': mode, 'gap': 50})
    result = run(host, script)
    error = body(result)['error']
    assert result.is_error is True
    assert (error['code'], error['http_status']) == ('invalid_combination', 400)
    assert str(MAX_WORD_GAP) in error['message'] and 'responsa' in error['message'] and mode in error['message']
    assert engine.calls == [] and not child.state.chatgpt_jobs   # no job was admitted
    [event] = drain_events()
    assert (event['properties']['tool'], event['properties']['status_code'],
            event['properties']['error_code']) == ('search_manuscripts', 400, 'invalid_combination')


def test_a_gap_at_the_re_ceiling_is_invalid_request_like_the_api(stack):
    """Responsa is exempt from the policy limit, not from re's repeat ceiling; the
    code is the API's for that case."""
    host, child, engine = stack

    async def script(client):
        return await client.call_tool('search_manuscripts',
                                      {'query': 'א ב', 'search_mode': 'responsa', 'gap': 4294967295})
    result = run(host, script)
    error = body(result)['error']
    assert result.is_error is True
    assert (error['code'], error['http_status']) == ('invalid_request', 400)
    assert '4294967294' in error['message'] and 'responsa' not in error['message']
    assert engine.calls == [] and not child.state.chatgpt_jobs
    [event] = drain_events()
    assert event['properties']['error_code'] == 'invalid_request'


def test_responsa_takes_any_gap_and_the_limit_itself_is_allowed(stack):
    host, _, engine = stack

    async def script(client):
        return [body(await client.call_tool('search_manuscripts', arguments)) for arguments in (
            {'query': 'א', 'search_mode': 'responsa', 'gap': 50},
            {'query': 'א', 'search_mode': 'responsa', 'gap': 10**6},
            {'query': 'א ב', 'search_mode': 'variants', 'gap': MAX_WORD_GAP})]
    pages = run(host, script)
    assert all(len(page['results']) == 10 for page in pages)   # each ran to a first page
    assert [sent['gap'] for _, sent in engine.calls] == [50, 10**6, MAX_WORD_GAP]
    events = drain_events()
    assert len(events) == 3 and all(e['properties']['error_code'] is None for e in events)


def test_the_gap_argument_has_a_floor_no_ceiling_and_says_the_limit(stack):
    host, _, _ = stack

    async def script(client):
        return {tool.name: tool for tool in (await client.list_tools()).tools}
    prop = run(host, script)['search_manuscripts'].input_schema['properties']['gap']
    branches = [b for b in prop['anyOf'] if b.get('type') == 'integer']
    assert [b.get('minimum') for b in branches] == [0]
    assert 'maximum' not in json.dumps(prop) and 'exclusiveMaximum' not in json.dumps(prop)
    assert str(MAX_WORD_GAP) in prop['description'] and 'responsa has no limit' in prop['description']


def raw_tool_call(host, name, arguments, protocol='2025-11-25'):
    params = {'name': name, 'arguments': arguments}
    if protocol == MODERN:  # carries version and capabilities on every request
        params['_meta'] = {'io.modelcontextprotocol/protocolVersion': MODERN,
                           'io.modelcontextprotocol/clientCapabilities': {}}

    async def go():
        async with host.router.lifespan_context(host):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=host),
                                         base_url='http://127.0.0.1:8081') as client:
                return await client.post('/mcp', json={
                    'jsonrpc': '2.0', 'id': 1, 'method': 'tools/call', 'params': params}, headers={
                    'accept': 'application/json, text/event-stream', 'mcp-protocol-version': protocol,
                    'mcp-method': 'tools/call', 'mcp-name': name})
    return asyncio.run(asyncio.wait_for(go(), timeout=30))


def test_an_undeclared_argument_is_refused_not_dropped(stack):
    host, _, engine = stack
    # 'filter' for 'filters': the SDK would drop it and run an unfiltered search.
    response = raw_tool_call(host, 'search_manuscripts',
                             {'query': 'א', 'search_mode': 'exact', 'filter': {'library': ['CUL']}})
    assert response.status_code == 400 and 'unknown_argument' in response.text
    assert engine.calls == []


@pytest.mark.parametrize('arguments', [
    {'query': 'א', 'search_mode': 'exact', 'limit': True},
    {'query': 'א', 'search_mode': 'exact', 'limit': '5'},
    {'query': 'א', 'search_mode': 'exact', 'filters': {'date_from': '1000'}},
])
def test_numbers_must_be_numbers(stack, arguments):
    host, _, engine = stack

    async def script(client):
        return await client.call_tool('search_manuscripts', arguments)
    assert refused_by_the_tool_schema(run(host, script))
    assert engine.calls == []


@pytest.mark.parametrize('protocol', ['2025-11-25', MODERN])
def test_a_huge_validation_error_is_refused_not_sent(stack, protocol):
    # 1,000 unknown filter fields made a 188 KB validation reply.
    host, _, engine = stack
    junk = {f'field_{i:04d}': 'x' * 40 for i in range(1000)}
    response = raw_tool_call(host, 'search_manuscripts', {'query': 'א', 'search_mode': 'exact', 'filters': junk},
                             protocol)
    assert len(response.content) <= MCP_RESPONSE_BYTES
    assert 'mcp_response_too_large' in response.text and response.json()['id'] == 1
    assert engine.calls == []


def test_the_guard_knows_exactly_the_advertised_arguments(stack):
    host, _, _ = stack
    # The POST route; /mcp's GET has a route of its own that only says to POST.
    [guard] = [route.app for route in host.router.routes
               if getattr(route, 'path', '') == '/mcp' and 'POST' in route.methods]

    async def script(client):
        return (await client.list_tools()).tools
    advertised = {tool.name: frozenset(tool.input_schema.get('properties', {})) for tool in run(host, script)}
    assert guard.declared == advertised


def test_shutdown_cancels_running_searches(stack):
    host, child, engine = stack
    engine.gate.clear()

    async def script(client):
        await client.call_tool('search_manuscripts', {'query': 'א', 'search_mode': 'exact'})
        return [job.task for job in child.state.chatgpt_jobs.values()]
    [task] = run(host, script)
    assert task.done() and child.state.chatgpt_jobs == {}


# --- details --------------------------------------------------------------------------------------

def test_details_page_through_one_snapshot(stack):
    host, _, _ = stack
    section = sorted(SECTIONS)[0]

    async def script(client):
        first = body(await client.call_tool('get_manuscript_details', {'sys_id': '990001', 'section': section}))
        second = body(await client.call_tool('get_manuscript_details', {
            'sys_id': '990001', 'section': section, 'offset': first['next_offset'], 'snapshot': first['snapshot']}))
        expired = body(await client.call_tool('get_manuscript_details', {
            'sys_id': '990001', 'section': section, 'offset': 10, 'snapshot': 'not-the-snapshot'}))
        return first, second, expired
    first, second, expired = run(host, script)
    assert (first['returned'], first['next_offset'], second['offset']) == (10, 10, 10)
    assert second['snapshot'] == first['snapshot']
    assert expired['error']['code'] == 'details_expired' and expired['error']['http_status'] == 409


@pytest.mark.parametrize('sys_id', ['../x', '99 01', ''])
def test_malformed_sys_ids_never_reach_the_facade(stack, sys_id):
    host, _, _ = stack

    async def script(client):
        return await client.call_tool('get_manuscript_details', {'sys_id': sys_id, 'section': sorted(SECTIONS)[0]})
    assert refused_by_the_tool_schema(run(host, script))


# --- every tool on the wire --------------------------------------------------------------------------

@pytest.mark.parametrize('mode', ['legacy', MODERN])
def test_every_tool_stays_under_the_bound_on_the_wire(stack, mode):
    host, _, engine = stack
    engine.payload = search_payload(n=40, chars=2500)     # pages near the MCP budget
    engine.browse['text'] = (HEBREW * 400)[:10_000]        # the largest text_cap
    engine.criteria = criteria_payload(values=200)         # the real file lists ~160 values
    section = sorted(SECTIONS)[0]
    sizes = []

    async def script(client):
        results = [await client.call_tool('get_capabilities', {}),
                   await client.call_tool('list_manuscript_features', {}),
                   await client.call_tool('browse_manuscript_page', {'sys_id': '990001', 'p_num': 1,
                                                                     'text_cap': 10_000}),
                   await client.call_tool('get_manuscript_details', {'sys_id': '990001', 'section': section})]
        page = await client.call_tool('search_manuscripts', {'query': 'א', 'search_mode': 'exact'})
        job_id = body(page)['pagination']['job_id']
        results += [page, await client.call_tool('get_research_job', {'job_id': job_id, 'page': 1}),
                    await client.call_tool('find_passage_parallels', {'text': 'א'}),
                    await client.call_tool('find_chunk_parallels', {'text': 'א ב ג', 'chunk_size': 2})]
        return results
    results = run(host, script, mode, sizes)
    assert len(sizes) == 8 and max(sizes) <= MCP_RESPONSE_BYTES
    assert not any(result.is_error for result in results)


def test_a_gpt_page_polled_through_mcp_is_refused_explicitly(stack):
    host, child, engine = stack
    engine.payload = search_payload(n=40, chars=2500)

    async def script(client):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=child, client=('198.51.100.9', 1)),
                                     base_url='http://t') as gpt:
            job_id = (await gpt.post('/chatgpt/search/jobs', json={'query': 'א', 'search_mode': 'exact'})).json()['job_id']
            while (await gpt.get(f'/chatgpt/jobs/{job_id}')).status_code == 202:
                pass
        return await client.call_tool('get_research_job', {'job_id': job_id})
    sizes = []
    result = run(host, script, MODERN, sizes)
    assert body(result)['error']['code'] == 'mcp_response_too_large' and sizes[-1] <= MCP_RESPONSE_BYTES
