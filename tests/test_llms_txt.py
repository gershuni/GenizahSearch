# -*- coding: utf-8 -*-
"""/llms.txt gives an agent the exact addresses that read one manuscript (AI traffic PR 3c).

The file names, with their method and parameters:

- the plain pages: the record by system number and by shelfmark, one page's transcription, and
  Browse with the images;
- the JSON routes: ``GET /api/browse``, ``GET /api/chatgpt/manuscript-details`` with its sections,
  and ``POST /api/search`` with the body that looks a shelfmark up;
- the MCP server and the tool that looks a shelfmark up, only while ``MCP_ENABLED`` is on (the
  rule of the record page, ``web/record_page.py::mcp_enabled``).

The old advice to wait for the page's scripts ("allow time for the full DOM") is gone: it stood
on two lines, so it is looked for in the text with its lines joined.

Every address is then taken from the served file, filled in with a manuscript of the record
page's fixtures (tests/record_page_fixture.py), and requested on the routes as web/main.py
composes them: it must answer. Browse is a NiceGUI page; the render-smoke test
(tests/render_smoke/test_ai_addresses_render_smoke.py) requests it on the real application.
"""
from __future__ import annotations

import asyncio
import json
import re
from contextlib import asynccontextmanager
from urllib.parse import quote

import httpx2
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from mcp.client import Client
from mcp.client.streamable_http import streamable_http_client

import shared.shelfmark_bridge as bridge
import web.agent_addresses as agent_addresses
import web.api_hardening as hardening
import web.chatgpt_jobs as chatgpt_jobs
import web.mcp_server as mcp_server
import web.search_api as search_api
from shared.manuscript_details import SECTIONS
from tests import record_page_fixture as fx
from tests.mcp_events import CapturedEvents
from web.state import state

SITE = 'https://genizahsearch.com'
# One address of each kind, with its method, as the file writes it.
PAGE_ADDRESSES = (
    ('GET', '/manuscript/<sys_id>'),
    ('GET', '/manuscript?shelfmark=<shelfmark>'),
    ('GET', '/manuscript/<sys_id>/page/<uid>'),
    ('GET', '/manuscript/<sys_id>/text'),
    ('GET', '/browse?sys_id=<sys_id>&page=<n>'),
)
JSON_ADDRESSES = (
    ('GET', '/api/browse?sys_id=<sys_id>&page=<n>'),
    ('GET', '/api/chatgpt/manuscript-details?sys_id=<sys_id>&section=<section>'),
    ('POST', '/api/search'),
)
MCP_ADDRESS = ('POST', '/mcp')
ADDRESS = re.compile(r'`(GET|POST) ' + re.escape(SITE) + r'([^`]*)`')
BODY = re.compile(r'JSON body `(\{[^`]*\})`')
LOOSE = 'L-G Bible 6.26'   # a loosely written spelling of fx.SYS's shelfmark (dev #168)


class Engine:
    """The fixture's search engine (its browse map and texts), and a Shelfmark search answered
    from the fixture catalogue, as tests/test_search_api_shelfmark_alias.py answers it."""

    def __init__(self):
        self._browse = fx.engine()

    def __getattr__(self, name):
        return getattr(self._browse, name)

    def execute_search(self, **kwargs):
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


@pytest.fixture(autouse=True)
def _site_data(monkeypatch, tmp_path):
    monkeypatch.setattr(bridge, 'lookup_cudl', lambda text: None)
    fx.install_sidecars(monkeypatch, tmp_path)
    fx.install_pages(monkeypatch)
    monkeypatch.setattr(state, 'searcher', Engine())
    for name in ('SEARCH_API_DAILY_LIMIT', 'SEARCH_API_RATE_LIMIT', 'SEARCH_API_BROWSE_TEXT_CAP',
                 'MANUSCRIPT_DETAILS_DAILY_LIMIT'):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv('SEARCH_API_MODE', 'open')
    monkeypatch.setenv('SEARCH_API_POSTHOG_SAMPLE_N', '999999')
    monkeypatch.setattr(hardening, '_event_queue', CapturedEvents())
    monkeypatch.setattr(hardening, '_start_drain_thread_once', lambda: None)
    monkeypatch.setattr(chatgpt_jobs, 'POLL_SECONDS', 0.05)
    for limiter in (search_api._rate_limiter, search_api._daily_budget, search_api._browse_rate_limiter):
        limiter.reset_for_tests()
    yield
    for limiter in (search_api._rate_limiter, search_api._daily_budget, search_api._browse_rate_limiter):
        limiter.reset_for_tests()


@pytest.fixture
def outbound(monkeypatch):
    """Every request the server tries to send out, refused and recorded: none may reach the network."""
    import requests
    sent = []

    def refuse(self, method, url, *args, **kwargs):
        sent.append(url)
        raise requests.ConnectionError('no network in this test')
    monkeypatch.setattr(requests.Session, 'request', refuse)
    return sent


@pytest.fixture
def mcp(monkeypatch):
    """MCP_ENABLED on: the flag the record page reads and the one the server's registration reads."""
    from web import feature_flags
    monkeypatch.setattr(feature_flags, 'MCP_ENABLED', True)
    monkeypatch.setattr(mcp_server, 'MCP_ENABLED', True)


def _site(with_mcp=False):
    """The site's routes as web/main.py composes them: web/api.py's routes (robots, llms.txt, the
    record pages) on the host, the search API and the /api/chatgpt facade mounted at /api, and
    the MCP server."""
    from web.api import init_api_routes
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
    init_api_routes(app_override=host)
    host.mount('/api', child)
    if with_mcp:
        assert mcp_server.register_mcp_server(host, child)
    return host


def _llms(host=None):
    response = TestClient(host or _site()).get('/llms.txt')
    assert response.status_code == 200
    assert response.headers['content-type'].startswith('text/plain')
    return response.text


def _addresses(text):
    """(method, path) of every address the file gives, in its order."""
    return [(method, path) for method, path in ADDRESS.findall(text)]


def _line(text, method, path):
    """The file's line for one address."""
    lines = [line for line in text.splitlines() if f'`{method} {SITE}{path}`' in line]
    assert len(lines) == 1, (method, path, lines)
    return lines[0]


def _filled(path, shelfmark=LOOSE):
    values = {'<sys_id>': fx.SYS, '<shelfmark>': quote(shelfmark, safe=''), '<uid>': fx.P1, '<n>': '1',
              '<section>': 'fjms_catalog'}
    for name, value in values.items():
        path = path.replace(name, value)
    assert '<' not in path, path
    return path


# ---------------------------------------------------------------- what the file says

def test_the_file_gives_each_address_with_its_method():
    text = _llms()
    assert _addresses(text) == list(PAGE_ADDRESSES + JSON_ADDRESSES)
    # What each placeholder is
    assert '<sys_id> is the manuscript\'s system number (digits only)' in text
    assert '<uid> a page as its record lists it' in text
    assert '<n> a page number counting from 1' in text


def test_each_line_says_what_its_address_gives():
    text = _llms()
    record = _line(text, 'GET', '/manuscript/<sys_id>')
    assert 'plain HTML' in record and 'no scripts' in record
    by_shelfmark = _line(text, 'GET', '/manuscript?shelfmark=<shelfmark>')
    assert 'loosely written shelfmark is resolved' in by_shelfmark
    assert 'One manuscript opens its record; several are listed' in by_shelfmark
    page = _line(text, 'GET', '/manuscript/<sys_id>/page/<uid>')
    assert "One page's texts as plain HTML" in page
    assert 'every scholarly edition and translation of the page' in page and 'automatic transcription' in page
    assert 'The record lists each page with its uid' in page
    whole = _line(text, 'GET', '/manuscript/<sys_id>/text')
    assert "The whole manuscript's text as plain HTML" in whole
    assert 'each once, then the automatic transcription page by page' in whole
    browse = _line(text, 'GET', '/browse?sys_id=<sys_id>&page=<n>')
    assert 'with its images' in browse and 'drawn by scripts' in browse
    api_browse = _line(text, 'GET', '/api/browse?sys_id=<sys_id>&page=<n>')
    assert 'One page as JSON' in api_browse and 'uid=<uid>' in api_browse
    details = _line(text, 'GET', '/api/chatgpt/manuscript-details?sys_id=<sys_id>&section=<section>')
    for section in SECTIONS:
        assert section in details
    assert 'offset' in details and 'snapshot' in details
    search = _line(text, 'POST', '/api/search')
    assert 'POST only' in search and 'GET is refused' in search and 'locator.sys_id' in search
    assert json.loads(BODY.search(search).group(1)) == {'query': '<shelfmark>', 'search_mode': 'shelfmark'}


def test_a_long_details_section_continues_with_next_offset_and_snapshot(outbound):
    """The reply's ``offset`` is the one just asked for: a client that resent it would read the
    first page again. Both languages name ``next_offset`` and ``snapshot``, fields of the reply."""
    host = _site()
    text = _llms(host)
    path = '/api/chatgpt/manuscript-details?sys_id=<sys_id>&section=<section>'
    details = _line(text, 'GET', path)
    assert 'next_offset' in details and 'snapshot' in details and 'null' in details
    he = next(address.he for address in agent_addresses.addresses() if address.path == path)
    assert 'next_offset' in he and 'snapshot' in he and 'null' in he
    with TestClient(host, base_url='http://127.0.0.1:8081') as client:
        reply = client.get(_filled(path)).json()
    assert {'offset', 'next_offset', 'snapshot'} <= reply.keys()
    assert outbound == []


def test_the_old_advice_to_wait_for_the_scripts_is_gone():
    text = _llms()
    joined = ' '.join(line.strip() for line in text.splitlines())
    assert 'allow time for the full DOM' not in joined
    assert 'WebSocket hydration' not in joined
    assert 'full DOM' not in joined
    # What replaces it: Browse needs scripts, the record page does not
    assert '/manuscript/<sys_id>' in joined.split('## Crawler guidance', 1)[1]


def test_the_genizah_is_said_to_hold_over_350000_fragments():
    """The size the whole site gives (the About page's "over 350,000"), never another."""
    text = ' '.join(_llms().split())
    assert 'over 350,000 Jewish manuscript fragments' in text
    assert '400,000' not in text


def test_robots_rules_are_stated_as_robots_txt_has_them():
    host = _site()
    text, robots = _llms(host), TestClient(host).get('/robots.txt').text
    joined = ' '.join(line.strip() for line in text.splitlines())
    assert ('robots.txt closes user-account and admin paths and /api/ to crawlers, and opens '
            "/manuscript only to fetchers that act on a person's request") in joined
    general = robots.split('\n\n', 1)[0]
    assert 'Disallow: /api/' in general and 'Disallow: /manuscript' in general


def test_without_mcp_the_file_names_no_mcp_server():
    text = _llms()
    assert '/mcp' not in text and 'search_manuscripts' not in text


def test_with_mcp_the_file_names_the_server_and_the_shelfmark_tool(mcp):
    text = _llms()
    assert _addresses(text) == list(PAGE_ADDRESSES + JSON_ADDRESSES + (MCP_ADDRESS,))
    line = _line(text, *MCP_ADDRESS)
    assert 'Streamable HTTP' in line and 'no sign-in' in line
    assert 'search_manuscripts with search_mode "shelfmark" looks a shelfmark up' in line
    assert 'browse_manuscript_page' in line and 'get_manuscript_details' in line


# ---------------------------------------------------------------- each address answers

def test_each_address_in_the_file_answers(outbound):
    host = _site()
    text = _llms(host)
    addresses = _addresses(text)
    asked = set()
    with TestClient(host, base_url='http://127.0.0.1:8081') as client:
        for method, path in addresses:
            if path.startswith('/browse'):
                continue   # a NiceGUI page: the render-smoke test requests it
            if method == 'POST':
                body = json.loads(BODY.search(_line(text, method, path)).group(1).replace('<shelfmark>', LOOSE))
                response = client.post(path, json=body)
                assert response.status_code == 200, response.text
                assert [row['locator']['sys_id'] for row in response.json()['results']] == [fx.SYS]
                refused = client.get(path)
                assert refused.status_code == 405, 'the file says a GET is refused'
            else:
                response = client.get(_filled(path))
                assert response.status_code == 200, (path, response.status_code, response.text[:500])
                if path.startswith('/manuscript'):
                    assert response.headers['content-type'].startswith('text/html')
                    assert 'L-G Bib.VI.26' in response.text
                else:
                    assert response.headers['content-type'].startswith('application/json')
                    assert response.json()['sys_id' if 'details' in path else 'locator']
            asked.add((method, path))
    assert asked == set(PAGE_ADDRESSES[:4] + JSON_ADDRESSES)
    assert outbound == []


def test_the_shelfmark_address_opens_the_record_for_the_stored_spelling_and_a_loose_one():
    _, path = PAGE_ADDRESSES[1]
    assert ('GET', path) in _addresses(_llms())
    with TestClient(_site(), base_url='http://127.0.0.1:8081') as client:
        for shelfmark in ('L-G Bib.VI.26', LOOSE):
            response = client.get(_filled(path, shelfmark), follow_redirects=False)
            assert response.status_code in (302, 303, 307), (shelfmark, response.status_code)
            assert response.headers['location'].endswith(f'/manuscript/{fx.SYS}')


def test_the_mcp_tool_the_file_names_looks_the_shelfmark_up(mcp, outbound):
    host = _site(with_mcp=True)
    line = _line(_llms(host), *MCP_ADDRESS)
    tool = re.search(r'(\w+) with search_mode "shelfmark"', line).group(1)

    async def go():
        async with host.router.lifespan_context(host):
            http = httpx2.AsyncClient(transport=httpx2.ASGITransport(app=host, client=('198.51.100.9', 4444)),
                                      base_url='http://127.0.0.1:8081')
            async with Client(streamable_http_client('http://127.0.0.1:8081/mcp', http_client=http),
                              mode='legacy') as client:
                result = await client.call_tool(tool, {'query': LOOSE, 'search_mode': 'shelfmark'})
                return json.loads(result.content[0].text)
    body = asyncio.run(asyncio.wait_for(go(), timeout=60))
    assert [row['locator']['sys_id'] for row in body['results']] == [fx.SYS]
    assert outbound == []


# ---------------------------------------------------------------- what robots.txt allows

def _section(text, heading):
    return text.split(f'## {heading}\n', 1)[1].split('\n## ', 1)[0]


def test_the_api_contract_is_not_listed_as_a_crawlable_endpoint():
    """robots.txt disallows /api/ for every group: the OpenAPI contract and its docs are for programs
    that call the API, and the file says so, rather than listing them beside the sitemap."""
    host = _site()
    text, robots = _llms(host), TestClient(host).get('/robots.txt').text
    for group in robots.split('\n\n'):
        rules = group.splitlines()
        if 'User-agent' in group and 'Disallow: /' not in rules:   # a group closed to all of the site
            assert 'Disallow: /api/' in rules
    assert '/api/' not in _section(text, 'Machine-readable endpoints')
    api = _section(text, 'For programs that call the API')
    assert 'robots.txt closes /api/' in ' '.join(api.split())
    assert 'api/openapi.json' in api and 'api/docs' in api


def test_the_citation_address_and_the_reading_address_are_told_apart():
    joined = ' '.join(line.strip() for line in _section(_llms(), 'Crawler guidance').splitlines())
    # The citation address does not follow the sitemap, which may list the plain record pages
    # in Browse's place (web/manuscript_indexing.py::records_cover).
    assert "A manuscript's stable address, the one to cite, is /browse?sys_id=<sys_id>." in joined
    assert 'sitemap lists' not in joined
    assert 'citation-worthy' not in joined
    assert "a fetcher that acts on a person's request fetches /manuscript/<sys_id>" in joined
