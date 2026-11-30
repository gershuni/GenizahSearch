# -*- coding: utf-8 -*-
"""Requests agents sent that should have worked.

The server logs show agents guessing their way to a manuscript. The near misses below are
answered here; ``/browse?q=`` is a page and is tested in
``tests/render_smoke/test_browse_query_aliases_render_smoke.py``, and a shelfmark in the
record page's path (``/manuscript/<shelfmark>``, ``/manuscripts``) in
``tests/test_record_page.py``.

- ``/openapi.json``, ``/docs``, ``/api/`` and the other guessed documentation addresses
  (``/redoc``, ``/swagger.json``, ``/SEARCH_API.md``, ...) redirect to the API's own
  documentation. Read on the real application with its ``/api`` mount: a bare FastAPI app
  serves ``/docs`` itself and would pass without the redirect.
- ``/api/manuscript/<sys_id>``, ``/api/manuscripts/<sys_id>`` and
  ``/api/chatgpt/manuscript/<sys_id>`` redirect to ``/api/browse``, and
  ``/api/chatgpt/manuscript-details/<sys_id>`` to the details' query form; without a system
  number (or a section) they are 404s that say what to send, naming the addresses as
  ``/llms.txt`` lists them.
- ``GET /api/browse?sys_id=...`` alone opens page 1, and ``page`` is read as ``p_num``.
- ``GET /api/search`` and ``GET /mcp`` still answer 405 with ``Allow: POST``, and now say
  to POST and where the documentation is.
- A shelfmark sent to ``/api/browse`` (as ``shelfmark=``, or as the ``sys_id``) is refused
  with the address that looks it up, before the model's general refusal of unknown names.
"""
from __future__ import annotations

import asyncio
from unittest.mock import MagicMock
from urllib.parse import quote

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import web.main  # noqa: F401 -- registers the redirects, the /api mount and the page routes
from nicegui import app as nicegui_app
from tests.test_mcp_http import INITIALIZE, MCP_HEADERS, make_facade, make_host, raw_client
from web.search_api import (
    BrowseRequest,
    _browse_rate_limiter,
    _rate_limiter,
    _validate_locator,
    init_search_api,
)
from shared.manuscript_details import SECTIONS
from web.api_near_misses import SEARCH_API_DOC
from web.services import BrowsePage, get_service
from web.state import state

SITE = 'https://genizahsearch.com'
SHELFMARK = 'L-G Bib.VI.26'
LOOKUP = '/manuscript?shelfmark=' + quote(SHELFMARK, safe='')


@pytest.fixture
def clean_env(monkeypatch):
    monkeypatch.setenv('SEARCH_API_MODE', 'open')
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '30')
    monkeypatch.setenv('SEARCH_API_POSTHOG_SAMPLE_N', '999999')
    monkeypatch.setenv('SEARCH_API_BROWSE_TIMEOUT', '1.0')
    monkeypatch.setenv('SEARCH_API_BROWSE_CORE_TIMEOUT', '2.0')
    _rate_limiter.reset_for_tests()
    _browse_rate_limiter.reset_for_tests()


@pytest.fixture
def api():
    """A bare app with the API routes, at /api as the bare-app tests have them."""
    bare = FastAPI()
    init_search_api(app_override=bare)
    return TestClient(bare)


@pytest.fixture
def real():
    """The site's own application, with its middlewares and the /api mount."""
    return TestClient(nicegui_app)


def _page(**overrides) -> BrowsePage:
    base = dict(
        uid='IE99_P3_FL12345', p_num=3, text='text', full_header='h_99001_IE99_P3_FL12345',
        total_pages=50, current_idx=2, sys_id='99001', fl_id='FL12345', shelfmark='T-S 99.99',
        title='Title', library_code='CUL', library_name='Cambridge University Library',
        volume_ie='IE99', volumes=[{'ie_id': 'IE99', 'suffix': 1, 'page_count': 50}],
        folio_label='1r', folio_images=[], cambridge_images=[], physical_metadata=None,
        library_viewer_url=None, external_provider='',
    )
    base.update(overrides)
    return BrowsePage(**base)


@pytest.fixture
def pages(monkeypatch):
    """Record which page the browse route asks the provider for."""
    asked = []
    svc = get_service()

    def by_number(sys_id, **kwargs):
        asked.append(('p_num', sys_id, kwargs.get('p_num'), kwargs.get('volume_ie')))
        return _page()

    def by_fl(fl_id, sys_id=None):
        asked.append(('fl_id', sys_id, fl_id, None))
        return _page()

    monkeypatch.setattr(svc, 'get_browse_page', by_number)
    monkeypatch.setattr(svc, 'get_browse_page_by_fl', by_fl)
    monkeypatch.setattr('shared.browse_service._pgp_sync', lambda *a, **k: None)
    monkeypatch.setattr('shared.browse_service._fjms_sync', lambda *a, **k: None)
    monkeypatch.setattr('shared.browse_service._nli_sync', lambda *a, **k: None)
    return asked


@pytest.fixture
def searcher(monkeypatch):
    """A search engine that finds one manuscript, for the valid POST."""
    fake = MagicMock()
    fake.execute_search.return_value = [{
        'uid': 'uid_001',
        'display': {'shelfmark': 'T-S 12.345', 'title': 'Test', 'id': '9912345678901234',
                    'library_code': 'CUL'},
        'raw_header': 'header_9912345678901234_IE99_P7', 'snippet': 'a *match* here',
        'full_text': 'lorem ipsum', 'sort_score': 0.5,
    }]
    mgr = MagicMock()
    mgr.get_meta_for_id.return_value = ('T-S 12.345', 'Test Title')
    mgr.parse_full_id_components.return_value = {
        'sys_id': '9912345678901234', 'ie_id': 'IE99', 'p_num': '7', 'fl_id': None}
    monkeypatch.setattr(state, 'searcher', fake)
    monkeypatch.setattr(state, 'meta_mgr', mgr)
    return fake


def _error(response):
    body = response.json()
    return body['error']['code'], body['error']['message']


# --- the documentation's guessed addresses ------------------------------------------------

@pytest.mark.parametrize('guess,target', [
    ('/openapi.json', '/api/openapi.json'),
    ('/docs', '/api/docs'),
    ('/api/', '/api/docs'),
])
def test_a_guessed_documentation_address_redirects_to_the_real_one(real, guess, target):
    response = real.get(guess, follow_redirects=False)
    assert response.status_code == 307, (guess, response.status_code, response.text[:200])
    assert response.headers['location'] == target


def test_the_redirects_land_on_the_documentation(real):
    spec = real.get('/openapi.json')
    assert spec.status_code == 200
    assert spec.json()['info']['title'] == 'GenizahSearch Search-Helper API'
    for guess in ('/docs', '/api/'):
        page = real.get(guess)
        assert page.status_code == 200
        assert '/api/openapi.json' in page.text  # Swagger UI, reading the API's own spec


def test_the_redirects_are_not_in_the_api_description(real):
    paths = real.get('/api/openapi.json').json()['paths']
    assert '/' not in paths and '/openapi.json' not in paths and '/docs' not in paths
    assert not [path for path in paths if 'manuscript' in path and path != '/chatgpt/manuscript-details']
    assert '/swagger.json' not in paths and '/v1/openapi.json' not in paths


# The documentation's other guessed addresses, each seen in a server log.
OTHER_DOC_GUESSES = [
    ('/redoc', '/api/redoc'),
    ('/swagger', '/api/docs'),
    ('/api-docs', '/api/docs'),
    ('/swagger.json', '/api/openapi.json'),
    ('/api/swagger.json', '/api/openapi.json'),
    ('/api/v1/openapi.json', '/api/openapi.json'),
    ('/SEARCH_API.md', SEARCH_API_DOC),
    ('/api/SEARCH_API.md', SEARCH_API_DOC),
    ('/docs/SEARCH_API.md', SEARCH_API_DOC),
]


@pytest.mark.parametrize('guess,target', OTHER_DOC_GUESSES)
def test_another_guessed_documentation_address_redirects_to_the_real_one(real, guess, target):
    response = real.get(guess, follow_redirects=False)
    assert response.status_code == 307, (guess, response.status_code, response.text[:200])
    assert response.headers['location'] == target


@pytest.mark.parametrize('target', sorted({t for _, t in OTHER_DOC_GUESSES if t.startswith('/')}))
def test_each_documentation_target_is_served(real, target):
    assert real.get(target).status_code == 200, target


def test_the_markdown_guesses_go_to_the_reference_the_api_names(real):
    assert SEARCH_API_DOC in real.get('/api/openapi.json').json()['info']['description']


# --- a manuscript's guessed addresses under /api -----------------------------------------------

SYS_ID = '990001520630205171'


@pytest.mark.parametrize('guess', [
    f'/api/manuscript/{SYS_ID}',
    f'/api/manuscripts/{SYS_ID}',
    f'/api/chatgpt/manuscript/{SYS_ID}',
    f'/api/manuscripts?q={SYS_ID}',
    f'/api/manuscript?sys_id={SYS_ID}',
])
def test_a_guessed_json_record_address_redirects_to_api_browse(real, guess):
    response = real.get(guess, follow_redirects=False)
    assert response.status_code == 307, (guess, response.status_code, response.text[:200])
    assert response.headers['location'] == f'/api/browse?sys_id={SYS_ID}'


def test_the_page_asked_for_goes_with_it(real):
    response = real.get(f'/api/manuscript/{SYS_ID}?page=3', follow_redirects=False)
    assert response.headers['location'] == f'/api/browse?sys_id={SYS_ID}&page=3'


@pytest.mark.parametrize('guess,named', [
    ('/api/manuscript/' + quote(SHELFMARK), SHELFMARK),
    ('/api/manuscripts?q=' + quote('L-G Bib. 7.37'), 'L-G Bib. 7.37'),
    ('/api/chatgpt/manuscript/' + quote('ARAB-YEVR 260'), 'ARAB-YEVR 260'),
    ('/api/manuscript/3381', '3381'),  # digits, but not the corpus's system number (99...)
])
def test_a_guessed_json_record_address_with_a_shelfmark_says_how_to_look_it_up(real, guess, named):
    response = real.get(guess, follow_redirects=False)
    assert response.status_code == 404
    detail = response.json()['detail']
    assert f"'{named}' is not a system number" in detail
    assert '/manuscript?shelfmark=' + quote(named, safe='') in detail
    assert 'GET /api/browse?sys_id=<sys_id>' in detail
    assert 'POST /api/search and "search_mode": "shelfmark"' in detail


def test_details_with_the_sys_id_in_the_path_redirect_to_the_query_form(real):
    response = real.get(f'/api/chatgpt/manuscript-details/{SYS_ID}?section=fjms_catalog&offset=0',
                        follow_redirects=False)
    assert response.status_code == 307
    assert response.headers['location'] == (
        f'/api/chatgpt/manuscript-details?sys_id={SYS_ID}&section=fjms_catalog&offset=0')


@pytest.mark.parametrize('query', ['', '?section=nothing'])
def test_details_with_no_section_say_what_the_query_form_takes(real, query):
    response = real.get(f'/api/chatgpt/manuscript-details/{SYS_ID}{query}', follow_redirects=False)
    assert response.status_code == 404
    detail = response.json()['detail']
    assert f'GET /api/chatgpt/manuscript-details?sys_id={SYS_ID}&section=<section>' in detail
    assert all(section in detail for section in SECTIONS)


def test_every_answer_names_the_addresses_as_llms_txt_lists_them(real):
    """The 404s name the addresses llms.txt and /ai give (web/agent_addresses.py), written alike."""
    listed = real.get('/llms.txt').text
    detail = real.get('/api/manuscripts').json()['detail']
    for method, path in (('GET ', '/api/browse?sys_id=<sys_id>'), ('GET ', '/manuscript/<sys_id>'),
                         ('', '/manuscript?shelfmark=<shelfmark>')):
        assert method + path in detail
        assert method + SITE + path in listed, path
    details = real.get(f'/api/chatgpt/manuscript-details/{SYS_ID}').json()['detail']
    assert 'GET /api/chatgpt/manuscript-details?sys_id=' in details
    assert f'GET {SITE}/api/chatgpt/manuscript-details?sys_id=<sys_id>&section=<section>' in listed


# --- GET /api/browse: page 1 by default, `page` read as `p_num` ------------------------------

def test_sys_id_alone_opens_page_one(api, pages, clean_env):
    response = api.get('/api/browse?sys_id=99001')
    assert response.status_code == 200, response.text
    assert pages == [('p_num', '99001', 1, None)]


def test_a_volume_alone_opens_its_page_one(api, pages, clean_env):
    assert api.get('/api/browse?sys_id=99001&volume_ie=IE99').status_code == 200
    assert pages == [('p_num', '99001', 1, 'IE99')]


def test_page_is_read_as_p_num(api, pages, clean_env):
    response = api.get('/api/browse?sys_id=99001&page=2')
    assert response.status_code == 200, response.text
    assert pages == [('p_num', '99001', 2, None)]


def test_page_and_p_num_that_agree_are_one_page(api, pages, clean_env):
    assert api.get('/api/browse?sys_id=99001&page=2&p_num=2').status_code == 200
    assert pages == [('p_num', '99001', 2, None)]


def test_page_and_p_num_that_differ_are_refused(api, pages, clean_env):
    response = api.get('/api/browse?sys_id=99001&page=2&p_num=3')
    assert response.status_code == 400
    code, message = _error(response)
    assert code == 'locator_conflict'
    assert 'page=2' in message and 'p_num=3' in message
    assert pages == []


@pytest.mark.parametrize('value', ['abc', '0'])
def test_a_page_that_is_not_a_page_number_is_refused(api, pages, clean_env, value):
    response = api.get(f'/api/browse?sys_id=99001&page={value}')
    assert response.status_code == 400
    assert _error(response)[0] == 'invalid_request'
    assert pages == []


def test_a_uid_with_no_page_opens_its_own_page_not_page_one(api, pages, clean_env):
    response = api.get('/api/browse?sys_id=99001&uid=IE99_P3_FL12345')
    assert response.status_code == 200, response.text
    assert pages == [('fl_id', '99001', 'FL12345', None)]


def test_an_fl_id_with_no_page_opens_its_own_page(api, pages, clean_env):
    assert api.get('/api/browse?sys_id=99001&fl_id=FL777').status_code == 200
    assert pages == [('fl_id', '99001', 'FL777', None)]


def test_a_version_with_no_page_is_left_to_the_edition():
    # The edition names its own page, or the handler's edition step falls back to page 1 with
    # the warning page_not_identified; the default must not decide it first.
    located = _validate_locator(BrowseRequest(sys_id='99001', version='fgp:12'))
    assert located.effective_p_num is None and located.effective_fl_id is None
    plain = _validate_locator(BrowseRequest(sys_id='99001'))
    assert plain.effective_p_num == 1 and plain.requested_uid is None


def test_the_api_description_names_page_and_the_default(real):
    browse = real.get('/api/openapi.json').json()['paths']['/browse']['get']
    parameters = {p['name']: p for p in browse['parameters']}
    assert parameters['page']['in'] == 'query' and parameters['page']['required'] is False
    assert 'p_num' in parameters['page']['description']
    assert 'page 1' in parameters['p_num']['description']
    assert 'shelfmark' in parameters['sys_id']['description']


# --- a shelfmark sent to /api/browse ----------------------------------------------------------

@pytest.mark.parametrize('query', [
    f'shelfmark={quote(SHELFMARK)}',
    f'sys_id=99001&p_num=1&shelfmark={quote(SHELFMARK)}',
    f'shelfmark={quote(SHELFMARK)}&unknown=x',  # before the model's refusal of unknown names
])
def test_a_shelfmark_parameter_is_refused_with_the_address_that_looks_it_up(
        api, pages, clean_env, query):
    response = api.get('/api/browse?' + query)
    assert response.status_code == 400
    code, message = _error(response)
    assert code == 'invalid_request'
    assert 'not a shelfmark' in message
    assert LOOKUP in message
    assert 'POST /api/search and "search_mode": "shelfmark"' in message
    assert 'each result gives its sys_id' in message
    assert 'fields' not in response.json()['error']  # not the model's refusal
    assert pages == []


@pytest.mark.parametrize('query', [
    f'sys_id={quote(SHELFMARK)}',
    f'sys_id={quote(SHELFMARK)}&p_num=1',
    f'sys_id={quote(SHELFMARK)}&unknown=x',
])
def test_a_shelfmark_given_as_the_sys_id_is_refused(api, pages, clean_env, query):
    response = api.get('/api/browse?' + query)
    assert response.status_code == 400
    code, message = _error(response)
    assert code == 'invalid_request'
    assert 'not a system number' in message
    assert LOOKUP in message
    assert 'POST /api/search and "search_mode": "shelfmark"' in message
    assert pages == []


@pytest.mark.parametrize('query', ['sys_id=', 'sys_id=%20', 'sys_id=%20&p_num=1'])
def test_an_empty_sys_id_is_refused_not_looked_up(api, pages, clean_env, query):
    # Page 1 is the default now, so an empty sys_id would otherwise reach the provider.
    response = api.get('/api/browse?' + query)
    assert response.status_code == 400
    code, message = _error(response)
    assert code == 'invalid_request' and message.startswith('sys_id is empty')
    assert pages == []


def test_spaces_around_a_system_number_are_dropped(api, pages, clean_env):
    response = api.get('/api/browse?sys_id=%2099001%20')
    assert response.status_code == 200, response.text
    assert pages == [('p_num', '99001', 1, None)]


def test_other_unknown_names_keep_the_models_refusal(api, pages, clean_env):
    response = api.get('/api/browse?sys_id=99001&q=x')
    assert response.status_code == 400
    assert response.json()['error']['fields'] == ['q']
    assert pages == []


# --- GET where POST is meant ------------------------------------------------------------------

@pytest.mark.parametrize('client_name', ['api', 'real'])
def test_get_api_search_says_to_post_and_where_the_documentation_is(request, clean_env, client_name):
    client = request.getfixturevalue(client_name)
    response = client.get('/api/search?query=' + quote(SHELFMARK))
    assert response.status_code == 405
    assert response.headers['allow'] == 'POST'
    detail = response.json()['detail']
    assert 'POST' in detail and '/api/docs' in detail and '/api/openapi.json' in detail
    assert '{"query": "T-S 12.123", "search_mode": "shelfmark"}' in detail


@pytest.mark.parametrize('client_name', ['api', 'real'])
def test_a_valid_post_to_api_search_still_searches(request, clean_env, searcher, client_name):
    client = request.getfixturevalue(client_name)
    response = client.post('/api/search', json={'query': 'T-S 12.345', 'search_mode': 'shelfmark'})
    assert response.status_code == 200, response.text
    assert response.json()['mode'] == 'Shelfmark'
    assert searcher.execute_search.called


def test_get_mcp_says_to_post_and_where_the_documentation_is(monkeypatch):
    host, added = make_host(make_facade(), monkeypatch)
    assert added

    async def go():
        async with host.router.lifespan_context(host):
            async with raw_client(host) as c:
                return (await c.get('/mcp'), await c.delete('/mcp'),
                        await c.post('/mcp', headers=MCP_HEADERS, content=INITIALIZE))

    get, delete, post = asyncio.run(asyncio.wait_for(go(), timeout=30))
    assert get.status_code == 405 and get.headers['allow'] == 'POST'
    detail = get.json()['detail']
    assert 'POST' in detail and 'SEARCH_API.md#mcp-server' in detail and '/api/docs' in detail
    assert delete.status_code == 405 and delete.headers['allow'] == 'POST'
    assert post.status_code == 200  # the control: MCP itself still answers


def test_with_mcp_switched_off_there_is_no_mcp_answer(monkeypatch):
    host, added = make_host(make_facade(), monkeypatch, enabled=False)
    assert not added

    async def go():
        async with raw_client(host) as c:
            return await c.get('/mcp')

    assert asyncio.run(asyncio.wait_for(go(), timeout=30)).status_code == 404
