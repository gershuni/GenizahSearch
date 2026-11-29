# -*- coding: utf-8 -*-
"""Render-smoke: /ai and /llms.txt give the same exact addresses, and they answer (AI traffic PR 3c).

On the real application (web/main.py):

- the /ai page lists every address /llms.txt gives, each with the same words in English, in a
  section of its own with a link to /llms.txt; in the Hebrew interface the words are Hebrew and
  the addresses stay as they are;
- the MCP server's line is there only while ``MCP_ENABLED`` is on;
- every GET address /llms.txt gives, filled in with a fixture manuscript
  (tests/record_page_fixture.py), answers 200 on the real application, Browse included: its
  served HTML names the manuscript's plain record.

tests/test_llms_txt.py checks the file's lines, its POST address and the MCP tool on the routes
alone.
"""
from __future__ import annotations

import re
from unittest.mock import patch
from urllib.parse import quote

import pytest

import shared.shelfmark_bridge as bridge
import web.search_api as search_api
from tests import record_page_fixture as fx
from tests.render_smoke.test_ai_listings_render import _run
from tests.render_smoke.test_browse_plain_record_render_smoke import Catalogue
from web.state import state

SITE = 'https://genizahsearch.com'
ADDRESS = re.compile(r'`(GET|POST) ' + re.escape(SITE) + r'([^`]*)`(?: with the JSON body `[^`]*`)?: (.*)$')
HEADING = 'Addresses for AI agents and scripts'
HEADING_HE = 'כתובות לסוכני AI ולסקריפטים'
INTRO = ("<sys_id> is the manuscript's system number (digits only), <uid> a page as its record lists "
         'it, and <n> a page number counting from 1.')
INTRO_HE = '<sys_id> הוא מספר המערכת של כתב היד (ספרות בלבד), <uid> הוא דף כפי שהוא מופיע ברשומה, ו־<n> הוא מספר דף, החל מ־1.'
MCP_LINE = f'POST {SITE}/mcp'


@pytest.fixture
def mcp_flag(monkeypatch):
    from web import feature_flags

    def apply(on):
        monkeypatch.setattr(feature_flags, 'MCP_ENABLED', on)
    return apply


@pytest.fixture(autouse=True)
def _no_listings(monkeypatch):
    import web.ai_listings as listings
    for name in (listings.CHATGPT_SETTING, listings.CLAUDE_SETTING, listings.ANNOUNCE_SETTING):
        monkeypatch.delenv(name, raising=False)


def _ai_and_llms(lang='en'):
    """(labels of /ai in page order, hrefs of /ai, the served /llms.txt), from one application."""
    async def driver(user, client):
        await user.open('/ai')
        with user._client:
            elements = list(user._client.elements.values())
        labels = [str(getattr(e, 'text', '') or '') + str(getattr(e, 'content', '') or '') for e in elements]
        hrefs = [(getattr(e, '_props', None) or {}).get('href') for e in elements]
        llms = await client.get('/llms.txt')
        assert llms.status_code == 200
        return [label for label in labels if label], [h for h in hrefs if h], llms.text
    return _run(driver, lang)


def _lines(llms):
    """[(method + ' ' + full address, what it gives)] of /llms.txt, in its order."""
    found = []
    for line in llms.splitlines():
        match = ADDRESS.search(line)
        if match:
            found.append((f'{match.group(1)} {SITE}{match.group(2)}', match.group(3)))
    return found


def test_the_ai_page_lists_every_address_of_llms_txt_with_its_words(mcp_flag):
    mcp_flag(True)
    labels, hrefs, llms = _ai_and_llms()
    lines = _lines(llms)
    assert len(lines) == 9 and lines[-1][0] == MCP_LINE
    heading = _heading(labels, HEADING)
    assert labels[heading + 1] == INTRO
    for address, words in lines:
        at = labels.index(address)
        assert at > heading and _words_after(labels, at) == words, (address, labels[at + 1])
    assert labels.index('POST https://genizahsearch.com/api/search') + 1 == labels.index(
        '{"query": "<shelfmark>", "search_mode": "shelfmark"}')
    assert '/llms.txt' in hrefs


def _heading(labels, heading):
    """Where a heading is: its element holds the heading's own HTML (web/components/typography.py)."""
    found = [i for i, label in enumerate(labels) if label.endswith(f'>{heading}</h2>')]
    assert len(found) == 1, heading
    return found[0]


def _words_after(labels, at):
    """The label after an address, past its JSON body if it has one."""
    return labels[at + 2] if labels[at + 1].startswith('{') else labels[at + 1]


def test_the_addresses_are_hebrew_in_the_hebrew_ui(mcp_flag):
    mcp_flag(True)
    labels, _, llms = _ai_and_llms('he')
    lines = _lines(llms)
    heading = _heading(labels, HEADING_HE)
    assert labels[heading + 1] == INTRO_HE and not any(HEADING in label for label in labels)
    for address, words in lines:
        at = labels.index(address)
        assert at > heading
        hebrew = _words_after(labels, at)
        assert hebrew != words and re.search('[א-ת]', hebrew), address


def test_without_mcp_neither_surface_names_the_mcp_server(mcp_flag):
    mcp_flag(False)
    labels, _, llms = _ai_and_llms()
    assert _heading(labels, HEADING) > 0
    assert MCP_LINE not in labels and '/mcp' not in llms
    assert [address for address, _ in _lines(llms)][:5] == [
        f'GET {SITE}/manuscript/<sys_id>', f'GET {SITE}/manuscript?shelfmark=<shelfmark>',
        f'GET {SITE}/manuscript/<sys_id>/page/<uid>', f'GET {SITE}/manuscript/<sys_id>/text',
        f'GET {SITE}/browse?sys_id=<sys_id>&page=<n>']


@pytest.fixture
def outbound(monkeypatch):
    """Every request the server tries to send out (a library's MARC record, an image), refused
    and recorded: nothing here may reach the network."""
    import requests
    sent = []

    def refuse(self, method, url, *args, **kwargs):
        sent.append(url)
        raise requests.ConnectionError('no network in this test')
    monkeypatch.setattr(requests.Session, 'request', refuse)
    return sent


def test_every_get_address_of_llms_txt_answers_on_the_real_application(monkeypatch, tmp_path, outbound):
    monkeypatch.setattr(bridge, 'lookup_cudl', lambda text: None)
    fx.install_sidecars(monkeypatch, tmp_path)
    fx.install_pages(monkeypatch)
    for name in ('SEARCH_API_DAILY_LIMIT', 'SEARCH_API_RATE_LIMIT', 'SEARCH_API_BROWSE_TEXT_CAP',
                 'MANUSCRIPT_DETAILS_DAILY_LIMIT'):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv('SEARCH_API_MODE', 'open')
    monkeypatch.setenv('SEARCH_API_POSTHOG_SAMPLE_N', '999999')
    for limiter in (search_api._rate_limiter, search_api._daily_budget, search_api._browse_rate_limiter):
        limiter.reset_for_tests()
    values = {'<sys_id>': fx.SYS, '<shelfmark>': quote('L-G Bible 6.26', safe=''), '<uid>': fx.P1,
              '<n>': '1', '<section>': 'fjms_catalog'}

    def get_addresses(browse):
        """The GET addresses of /llms.txt, filled in: Browse's alone, or all the others."""
        async def driver(_user, client):
            llms = (await client.get('/llms.txt')).text
            answers = {}
            for address, _ in _lines(llms):
                method, url = address.split(' ', 1)
                if method != 'GET' or url.startswith(f'{SITE}/browse') != browse:
                    continue
                path = url[len(SITE):]
                for name, value in values.items():
                    path = path.replace(name, value)
                response = await client.get(path, follow_redirects=True)
                answers[url] = (response.status_code, response.text)
            return answers
        return _run(driver)

    try:
        answers = get_addresses(browse=False)
        # Browse over the catalogue in memory that its own render-smoke tests use: the real
        # catalogue's manager would ask the library for the manuscript's MARC record.
        with patch.object(state, 'meta_mgr', Catalogue(fx.bank(), loaded=True)):
            answers.update(get_addresses(browse=True))
    finally:
        for limiter in (search_api._rate_limiter, search_api._daily_budget, search_api._browse_rate_limiter):
            limiter.reset_for_tests()
    assert len(answers) == 7, sorted(answers)
    for url, (status, body) in answers.items():
        assert status == 200, (url, status, body[:300])
    assert 'id="text-' + fx.P1 + '"' in answers[f'{SITE}/manuscript/<sys_id>/text'][1]   # the whole text
    browse = answers[f'{SITE}/browse?sys_id=<sys_id>&page=<n>'][1]
    assert f'/manuscript/{fx.SYS}' in browse   # Browse's served HTML names the plain record
    assert 'L-G Bib.VI.26' in answers[f'{SITE}/manuscript?shelfmark=<shelfmark>'][1]
    assert outbound == []
