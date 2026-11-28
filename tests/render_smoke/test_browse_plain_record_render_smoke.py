# -*- coding: utf-8 -*-
"""Render-smoke: /browse points to the manuscript's plain record (AI traffic plan, PR 3a, second part).

A fetcher that runs no scripts gets nothing of Browse's own page: it is drawn over the websocket.
So the served HTML of ``/browse?sys_id=...`` names the plain record page (``/manuscript/<sys_id>``,
``web/record_page.py``) three ways, all from the catalogue in memory:

* the Manuscript JSON-LD gains the other call numbers, the title and the plain page's address;
* ``<link rel="alternate">`` to the plain page;
* a ``<noscript>`` block with the shelfmark, the title, the library and the link.

Facts come only from a catalogue row that is really there: while the catalogue loads, a missing
row is not a missing manuscript, and the block holds the link alone. A shelfmark-only address is
not resolved while the page is built; its block links to ``/manuscript?shelfmark=...``.

Each test requests the real page (``test_browse_head_escaping.py``'s harness) and reads the HTML
it serves. The markers are inert (``<i id=probe>``).
"""
from __future__ import annotations

import html as html_lib
import json
import re
from types import SimpleNamespace
from unittest.mock import patch
from urllib.parse import quote

import pytest

from tests.render_smoke.test_ai_listings_render import _run
from web.state import state

SITE = 'https://genizahsearch.com'
SID = '990053928670205171'
OTHER = '990000000070205171'
PROBE = '<i id=probe>'
ROW = {'shelfmark': 'L-G Bib.VII.37', 'title': 'Bible: I Chronicles 3', 'library_code': 'CUL', 'oxford_part_id': '',
       'call_numbers_raw': ['L-G Bib.VII.37', 'Ms. Bib. VII 37', 'L-G Bib. VII 37']}
JSON_LD = re.compile(r'<script type="application/ld\+json">(.*?)</script>', re.DOTALL)
NOSCRIPT = re.compile(r'<noscript>(.*?)</noscript>', re.DOTALL)


class Catalogue(SimpleNamespace):
    """A catalogue in memory whose resolvers say when they are asked: the page must not ask them."""

    def __init__(self, bank, loaded=None):
        """``loaded``: what ``catalogue_loaded()`` answers; None, no such accessor (as SimpleNamespace)."""
        super().__init__(csv_bank=bank, asked=[])
        if loaded is not None:
            self.catalogue_loaded = lambda: loaded

    def _asked(self, name):
        def call(*args, **kwargs):
            self.asked.append((name, args))
            return None
        return call

    def __getattr__(self, name):
        if name.startswith('resolve') or name.startswith('search'):
            return self._asked(name)
        raise AttributeError(name)


def _get(catalogue, **params):
    """(status, served HTML) of /browse with ``params`` over ``catalogue``."""
    address = '/browse?' + '&'.join(f'{name}={quote(value, safe="")}' for name, value in params.items())

    async def driver(_user, client):
        response = await client.get(address)
        return response.status_code, response.text

    with patch.object(state, 'meta_mgr', catalogue):
        return _run(driver)


def _manuscript(page):
    blocks = {data['@type']: data for data in (json.loads(body) for body in JSON_LD.findall(page))}
    return blocks.get('Manuscript')


def _alternates(page):
    return [html_lib.unescape(h) for h in re.findall(r'<link rel="alternate" type="text/html" href="([^"]*)">', page)]


def _block(page):
    """The one <noscript> block that names the plain page: (facts, link hrefs)."""
    blocks = [b for b in NOSCRIPT.findall(page) if '/manuscript' in b]
    assert len(blocks) == 1, blocks
    facts = {html_lib.unescape(dt): html_lib.unescape(dd)
             for dt, dd in re.findall(r'<dt>(.*?)</dt><dd>(.*?)</dd>', blocks[0], re.DOTALL)}
    hrefs = [html_lib.unescape(h) for h in re.findall(r'<a href="([^"]*)"', blocks[0])]
    return facts, hrefs


@pytest.mark.parametrize('params', [{'sys_id': SID}, {'sys_id': SID, 'shelfmark': 'L-G Bib.VII.37'}])
def test_the_served_page_names_the_plain_record_with_the_core_facts(params):
    status, page = _get(Catalogue({SID: ROW}), **params)
    assert status == 200
    manuscript = _manuscript(page)
    assert manuscript['name'] == 'L-G Bib.VII.37' and manuscript['identifier'] == SID
    assert manuscript['headline'] == 'Bible: I Chronicles 3'
    assert manuscript['alternateName'] == ['Ms. Bib. VII 37', 'L-G Bib. VII 37']
    assert manuscript['subjectOf']['url'] == f'{SITE}/manuscript/{SID}'
    assert _alternates(page) == [f'{SITE}/manuscript/{SID}']
    facts, hrefs = _block(page)
    assert facts == {'Shelfmark': 'L-G Bib.VII.37', 'Title': 'Bible: I Chronicles 3',
                     'Library': manuscript['holdingArchive']['name']}
    assert 'Cambridge' in facts['Library']
    assert hrefs == [f'/manuscript/{SID}']


@pytest.mark.parametrize('catalogue', [Catalogue({}, loaded=False), Catalogue({OTHER: ROW}), None],
                         ids=['loading', 'no-row-no-accessor', 'no-catalogue'])
def test_with_the_row_missing_the_block_holds_the_link_and_no_facts(catalogue):
    status, page = _get(catalogue, sys_id=SID)
    assert status == 200
    facts, hrefs = _block(page)
    assert facts == {} and hrefs == [f'/manuscript/{SID}']
    manuscript = _manuscript(page)
    assert manuscript['subjectOf']['url'] == f'{SITE}/manuscript/{SID}'
    assert not {'headline', 'alternateName', 'holdingArchive'} & set(manuscript)
    assert _alternates(page) == [f'{SITE}/manuscript/{SID}']


@pytest.mark.parametrize('param', ['shelfmark', 'q'])
def test_a_shelfmark_alone_links_to_the_lookup_and_is_not_resolved(param):
    catalogue = Catalogue({SID: ROW})
    status, page = _get(catalogue, **{param: 'L-G Bib.VII.37'})
    assert status == 200
    lookup = '/manuscript?shelfmark=L-G%20Bib.VII.37'
    facts, hrefs = _block(page)
    assert facts == {} and hrefs == [lookup]
    assert _alternates(page) == [SITE + lookup]
    assert _manuscript(page) is None                  # the generic head, as before
    assert catalogue.asked == []


def test_a_manuscript_the_whole_catalogue_does_not_have_gets_no_plain_page():
    # Read to the end without it (one known only from the NLI cache): its record page answers 404
    status, page = _get(Catalogue({OTHER: ROW}, loaded=True), sys_id=SID)
    assert status == 200
    assert _alternates(page) == []
    assert not [b for b in NOSCRIPT.findall(page) if '/manuscript' in b]
    assert 'subjectOf' not in _manuscript(page)
    # the same catalogue with its row: the plain page is named
    status, page = _get(Catalogue({SID: ROW}, loaded=True), sys_id=SID)
    assert _alternates(page) == [f'{SITE}/manuscript/{SID}']
    assert _manuscript(page)['subjectOf']['url'] == f'{SITE}/manuscript/{SID}'


@pytest.mark.parametrize('params', [{'shelfmark': SID}, {'q': SID}, {'shelfmark': ' ' + SID + ' '},
                                    {'sys_id': SID, 'shelfmark': SID}])
def test_a_shelfmark_that_is_a_system_number_gets_the_manuscripts_own_head(params):
    # Browse opens such a shelfmark as the system number it is; the head now says so too (Codex on #167)
    status, page = _get(Catalogue({SID: ROW}), **params)
    assert status == 200
    canonical = re.findall(r'<link rel="canonical" href="([^"]*)">', page)
    assert [html_lib.unescape(c) for c in canonical] == [f'{SITE}/browse?sys_id={SID}']
    manuscript = _manuscript(page)
    assert manuscript['name'] == 'L-G Bib.VII.37' and manuscript['identifier'] == SID   # not the digits
    assert manuscript['headline'] == 'Bible: I Chronicles 3'
    facts, hrefs = _block(page)
    assert facts['Shelfmark'] == 'L-G Bib.VII.37' and hrefs == [f'/manuscript/{SID}']


def test_an_address_with_no_manuscript_names_no_plain_page():
    status, page = _get(Catalogue({SID: ROW}))
    assert status == 200
    assert _alternates(page) == []
    assert not [b for b in NOSCRIPT.findall(page) if '/manuscript' in b]


@pytest.mark.parametrize('params', [
    {'shelfmark': 'X</noscript>' + PROBE + '"'},
    {'shelfmark': '"><i id=probe>'},
    {'q': '</script>' + PROBE},
    {'sys_id': SID, 'shelfmark': 'X</noscript>' + PROBE},
    {'sys_id': SID + '"><i id=probe>', 'shelfmark': '</noscript>' + PROBE},
])
def test_no_value_of_the_address_comes_back_as_markup(params):
    status, page = _get(Catalogue({SID: ROW}), **params)
    assert status == 200
    assert PROBE not in page
    for body in JSON_LD.findall(page):
        json.loads(body)
    _facts, hrefs = _block(page)
    assert len(hrefs) == 1 and _alternates(page) == [SITE + hrefs[0]]


def test_the_library_is_named_in_english_whatever_language_the_desktop_app_saved():
    # get_library_display without lang= follows genizah_core.CURRENT_LANG, the desktop app's saved
    # language on the machine that runs the site: Hebrew there wrote the JSON-LD's library in Hebrew
    with patch('genizah_core.CURRENT_LANG', 'he'):
        status, page = _get(Catalogue({SID: ROW}), sys_id=SID)
    assert status == 200
    facts, _hrefs = _block(page)
    assert facts['Library'] == _manuscript(page)['holdingArchive']['name'] == 'Cambridge University Library'


def test_no_catalogue_value_comes_back_as_markup():
    hostile = 'X</noscript></script>' + PROBE + '"'
    row = {'shelfmark': hostile, 'title': hostile, 'library_code': '</noscript>' + PROBE, 'oxford_part_id': '',
           'call_numbers_raw': [hostile, 'Y</noscript>' + PROBE]}
    status, page = _get(Catalogue({SID: row}), sys_id=SID)
    assert status == 200
    assert PROBE not in page
    facts, hrefs = _block(page)
    assert facts['Shelfmark'] == hostile and facts['Title'] == hostile
    assert facts['Library'] == '</noscript>' + PROBE
    assert hrefs == [f'/manuscript/{SID}']
    manuscript = _manuscript(page)
    assert manuscript['headline'] == hostile and manuscript['alternateName'] == ['Y</noscript>' + PROBE]
