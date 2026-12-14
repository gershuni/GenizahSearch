# -*- coding: utf-8 -*-
"""Render-smoke: /browse names a record whose shelfmark has no number by its own number.

539 Manchester records had the shelfmark "Gaster, Moses Collection", so their /browse pages had one
title, description and heading, and Google took them for copies of one another (2026-12-14). Each
now has a heading of its own (shared/heading_shelfmark.py): the served head (title, description,
structured data, the no-script block), the title Browse writes once the manuscript is shown, and the
visible heading. The page's shelfmark (``BrowsePage.shelfmark``) stays the catalogue's.

Harnesses: ``test_browse_head_escaping`` (the served head and the written title) and
``test_browse_button_icons_render_smoke`` (the green card).
"""
from __future__ import annotations

import html as html_lib
import json
import re
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from tests.render_smoke.test_ai_listings_render import _run
from web.state import state

SID = '990053781310205171'
SHELFMARK, HEADING = 'Gaster, Moses Collection', 'Gaster Printed series 205'
CALLS = [HEADING, SHELFMARK, 'Gaster, Moses Collection Printed series 205', 'Ms. Gaster Printed series 205',
         'The University of Manchester Library Ms. Gaster Printed series 205']
CATALOGUE = SimpleNamespace(csv_bank={SID: {
    'shelfmark': SHELFMARK, 'heading_shelfmark': HEADING, 'library_code': 'Manchester', 'title': '',
    'call_numbers_raw': CALLS}}, nli_cache={})
JSON_LD = re.compile(r'<script type="application/ld\+json">(.*?)</script>', re.DOTALL)


def _served(address):
    async def driver(_user, client):
        response = await client.get(address)
        return response.status_code, response.text

    with patch.object(state, 'meta_mgr', CATALOGUE):
        return _run(driver)


def _meta(page, name):
    [value] = re.findall(rf'<meta (?:name|property)="{name}" content="([^"]*)"', page)
    return html_lib.unescape(value)


def test_the_served_head_names_the_records_own_number():
    status, page = _served(f'/browse?sys_id={SID}')
    assert status == 200
    [title] = re.findall(r'<title>(.*?)</title>', page, re.DOTALL)
    assert html_lib.unescape(title).startswith(HEADING + ' — '), title
    assert HEADING in _meta(page, 'description') and SHELFMARK not in _meta(page, 'description')
    blocks = {d['@type']: d for d in (json.loads(b) for b in JSON_LD.findall(page))}
    assert blocks['Manuscript']['name'] == HEADING
    assert SHELFMARK in blocks['Manuscript']['alternateName']       # the catalogue's, still said
    assert blocks['BreadcrumbList']['itemListElement'][-1]['name'] == HEADING
    noscript = re.search(r'<noscript>.*?</noscript>', page, re.DOTALL).group(0)
    assert f'<dd>{HEADING}</dd>' in noscript and f'<dd>{html_lib.escape(SHELFMARK)}</dd>' not in noscript


@pytest.mark.parametrize('named', ['Gaster%2C%20Moses%20Collection',      # the catalogue's shelfmark
                                   'Gaster%20Printed%20series%20161'])     # another record's number
def test_the_heading_wins_over_the_addresss_shelfmark(named):
    """As Browse's visible heading and the no-script block name the record."""
    _status, page = _served(f'/browse?sys_id={SID}&shelfmark={named}')
    assert html_lib.unescape(re.search(r'<title>(.*?)</title>', page).group(1)).startswith(HEADING + ' — ')
    blocks = {d['@type']: d for d in (json.loads(b) for b in JSON_LD.findall(page))}
    assert blocks['Manuscript']['name'] == HEADING


def test_the_written_title_and_the_visible_heading_name_the_records_own_number():
    from nicegui import Client

    from tests.render_smoke.test_browse_button_icons_render_smoke import (
        OPEN_PAGE, _all_elements, _run_browse, _wait_until)
    from web.pages import browse

    shown = replace(OPEN_PAGE, sys_id=SID, shelfmark=SHELFMARK, library_code='Manchester',
                    library_name='The University of Manchester Library')
    sent, got = [], {}
    real = Client.run_javascript

    def recording(self, code, **kwargs):
        sent.append((self, code))
        return real(self, code, **kwargs)

    def written(user):
        return [code for client, code in sent
                if client is user._client and 'history.replaceState' in code and 'document.title' in code]

    def headings(user):
        return [e.content for e in _all_elements(user) if isinstance(e, browse._BrowseHeading)]

    async def driver(user):
        await user.open(f'/browse?sys_id={SID}')
        # Both: the title is written (browse.py, the address and title script) before the
        # header card draws its heading, so waiting for the title alone read no heading
        # about half the time.
        await _wait_until(lambda: written(user) and headings(user))
        got['written'] = written(user)
        got['headings'] = headings(user)

    with patch.object(state, 'meta_mgr', CATALOGUE), patch.object(Client, 'run_javascript', recording):
        _run_browse(shown, driver, lang='en')
    literal = re.search(r'document\.title = ("(?:[^"\\]|\\.)*");', got['written'][0])
    assert json.loads(literal.group(1)).startswith(HEADING + ' — ')
    [heading] = got['headings']
    assert f'>{HEADING}</span></h2>' in heading and SHELFMARK not in heading, heading
