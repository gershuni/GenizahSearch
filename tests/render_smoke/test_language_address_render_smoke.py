# -*- coding: utf-8 -*-
"""Render-smoke: a page's language in its address (web/language_address.py), on the real pages.

The visitor's language is NOT stubbed here: each request goes through
``web.main._resolve_ui_language`` with its own ``Accept-Language`` and the session cookie the
client keeps, so the address, the browser and the stored choice meet as they do on the site.

- ``?lang=he`` gives the Hebrew page to an English browser, ``?lang=en`` the English page to a
  Hebrew one; without ``lang`` the page follows the browser, as before.
- A page with a language address names its own version as canonical, the three ``hreflang``
  alternates and ``og:locale:alternate``; a noindex manuscript names no alternates.
- The address fills a missing stored choice and never overwrites one.
- A page without ``lang`` says ``Vary: Accept-Language`` (and ``Cookie``, from the session); with
  it, it does not vary on the browser.
- From a Hebrew address, the menu and the plain block keep ``?lang=he`` on the public pages.
"""
from __future__ import annotations

import html as html_lib
import json
import os
import re
from contextlib import AsyncExitStack, asynccontextmanager
from types import SimpleNamespace
from unittest.mock import patch

import httpx
import pytest
from nicegui import core
from nicegui.context import context as nicegui_context
from nicegui.testing.general import prepare_simulation
from nicegui.ui_run import set_storage_secret

import web.main  # noqa: F401  (registers the pages)
from tests.render_smoke._bounded_run import run_bounded
from web.state import state

SITE = 'https://genizahsearch.com'
SID = '990053927650205171'
MISSING = '990999999999999999'
ENGLISH = {'Accept-Language': 'en-US,en;q=0.9'}
HEBREW = {'Accept-Language': 'he-IL,he;q=0.9'}
JSON_LD = re.compile(r'<script type="application/ld\+json">(.*?)</script>', re.DOTALL)


class Catalogue(SimpleNamespace):
    def catalogue_loaded(self):
        return True

    def unique_shelfmark_sys_id(self, query):
        return None


@asynccontextmanager
async def _client():
    saved_handlers = list(core.app._startup_handlers)
    core.app._startup_handlers.clear()
    try:
        prepare_simulation()
        set_storage_secret('language-address-render-smoke-secret', {})
        async with AsyncExitStack() as stack:
            os.environ['NICEGUI_USER_SIMULATION'] = 'true'
            try:
                await stack.enter_async_context(core.app.router.lifespan_context(core.app))
                yield await stack.enter_async_context(httpx.AsyncClient(
                    transport=httpx.ASGITransport(core.app), base_url='http://test'))
            finally:
                os.environ.pop('NICEGUI_USER_SIMULATION', None)
    finally:
        core.app._startup_handlers.clear()
        core.app._startup_handlers.extend(saved_handlers)


def _visit(*requests):
    """[(status, headers, text)] for each (path, headers), one client and its cookies throughout."""
    saved_slots = list(nicegui_context.slot_stack)

    async def invoke():
        async with _client() as client:
            out = []
            for path, headers in requests:
                response = await client.get(path, headers=headers)
                out.append((response.status_code, response.headers, response.text))
            return out

    catalogue = Catalogue(csv_bank={SID: {'shelfmark': 'T-S 1.1', 'library_code': 'CUL', 'title': 'Bible'}})
    try:
        with patch.object(state, 'meta_mgr', catalogue):
            return run_bounded(invoke())
    finally:
        nicegui_context.slot_stack.clear()
        nicegui_context.slot_stack.extend(saved_slots)


def _one(page, pattern):
    found = re.findall(pattern, page, re.DOTALL)
    assert len(found) == 1, (pattern, found)
    return html_lib.unescape(found[0])


def _lang(page):
    return _one(page, r'<html lang="([^"]*)"')


def _alternates(page):
    return {lang: html_lib.unescape(href)
            for lang, href in re.findall(r'<link rel="alternate" hreflang="([^"]*)" href="([^"]*)">', page)}


@pytest.mark.parametrize('path', ['/', '/start', '/about', '/help', '/browse', f'/browse?sys_id={SID}'])
def test_the_address_decides_the_language_and_the_head_names_both_versions(path):
    joiner = '&' if '?' in path else '?'
    (s_he, h_he, he), (s_en, h_en, en), (s_bare, h_bare, bare) = _visit(
        (f'{path}{joiner}lang=he', ENGLISH), (f'{path}{joiner}lang=en', HEBREW), (path, HEBREW))
    assert s_he == s_en == s_bare == 200
    assert _lang(he) == 'he' and 'dir="rtl"' in he
    assert _lang(en) == 'en'
    assert _lang(bare) == 'he'   # no lang: the browser, as before
    assert 'translated-rtl' in en
    assert 'translated-rtl' not in he and 'translated-rtl' not in bare
    he_url, en_url = f'{SITE}{path}{joiner}lang=he', f'{SITE}{path}'
    assert _one(he, r'<link rel="canonical" href="([^"]*)">') == he_url
    assert _one(en, r'<link rel="canonical" href="([^"]*)">') == en_url
    for page in (he, en, bare):
        assert _alternates(page) == {'he': he_url, 'en': en_url, 'x-default': en_url}
    assert _one(he, r'<meta property="og:locale:alternate" content="([^"]*)">') == 'en_US'
    assert _one(en, r'<meta property="og:locale:alternate" content="([^"]*)">') == 'he_IL'
    # The address alone decides a page with lang; one without varies on the visitor
    assert 'accept-language' not in h_he.get('vary', '').lower()
    assert 'accept-language' not in h_en.get('vary', '').lower()
    assert {'accept-language', 'cookie'} <= {v.strip().lower() for v in h_bare.get('vary', '').split(',')}


def test_a_manuscript_the_catalogue_does_not_have_names_no_alternates():
    [(status, _headers, page)] = _visit((f'/browse?sys_id={MISSING}&lang=he', ENGLISH))
    assert status == 200 and 'noindex' in page
    assert _alternates(page) == {}


def test_a_page_without_a_language_address_is_unchanged():
    [(status, _headers, page)] = _visit(('/catalog-browse?lang=he', ENGLISH))
    assert status == 200
    assert _alternates(page) == {}
    assert _one(page, r'<link rel="canonical" href="([^"]*)">') == f'{SITE}/catalog-browse'


def test_the_address_fills_a_missing_choice_and_never_overwrites_one():
    # No choice yet: the Hebrew address becomes it, so the next bare page is Hebrew too
    filled = _visit(('/about?lang=he', ENGLISH), ('/help', ENGLISH))
    assert [_lang(text) for _s, _h, text in filled] == ['he', 'he']
    # A choice made (here by an English address first) is kept: Hebrew only where the address says
    kept = _visit(('/about?lang=en', HEBREW), ('/about?lang=he', ENGLISH), ('/help', HEBREW))
    assert [_lang(text) for _s, _h, text in kept] == ['en', 'he', 'en']


def test_the_home_page_structured_data_is_in_its_language():
    [(_s, _h, page)] = _visit(('/?lang=he', ENGLISH))
    blocks = {data['@type']: data for data in (json.loads(b) for b in JSON_LD.findall(page))}
    assert blocks['WebSite']['url'] == f'{SITE}/?lang=he' and blocks['WebSite']['inLanguage'] == 'he'
    assert 'תעתיקים' in blocks['Dataset']['description']
    assert blocks['FAQPage']['inLanguage'] == 'he'


def test_the_about_page_structured_data_is_in_its_language():
    [(_s, _h, he), (_s2, _h2, en)] = _visit(('/about?lang=he', ENGLISH), ('/about?lang=en', HEBREW))
    about_he = next(d for d in (json.loads(b) for b in JSON_LD.findall(he)) if d['@type'] == 'AboutPage')
    about_en = next(d for d in (json.loads(b) for b in JSON_LD.findall(en)) if d['@type'] == 'AboutPage')
    assert about_he['url'] == f'{SITE}/about?lang=he' and about_he['name'] == 'מהי גניזת קהיר?'
    assert '350,000' in about_he['description'] and about_he['inLanguage'] == 'he'
    assert about_en['url'] == f'{SITE}/about' and about_en['name'] == 'What is the Cairo Genizah?'


def test_a_hebrew_manuscript_page_has_hebrew_breadcrumbs_and_address():
    [(_s, _h, page)] = _visit((f'/browse?sys_id={SID}&lang=he', ENGLISH))
    blocks = {data['@type']: data for data in (json.loads(b) for b in JSON_LD.findall(page))}
    crumbs = blocks['BreadcrumbList']['itemListElement']
    assert crumbs[0]['name'] == 'דף הבית' and crumbs[2]['item'] == f'{SITE}/browse?sys_id={SID}&lang=he'
    assert blocks['Manuscript']['url'] == f'{SITE}/browse?sys_id={SID}&lang=he'


def test_from_a_hebrew_address_the_plain_block_links_keep_it():
    [(_s, _h, he), (_s2, _h2, bare)] = _visit(('/about?lang=he', ENGLISH), ('/about', ENGLISH))
    block = _one(he, r'(<noscript><div id="plain-page".*?</noscript>)')
    assert 'href="/?lang=he"' in block and 'href="/help?lang=he"' in block
    assert 'href="/search"' in block   # a page without a Hebrew address keeps its one address
    assert 'lang=he' not in _one(bare, r'(<noscript><div id="plain-page".*?</noscript>)')


def _menu_hrefs(path):
    """The hrefs of the sidebar's page links on the rendered page at ``path``."""
    from nicegui.testing.user import User
    saved_slots = list(nicegui_context.slot_stack)

    async def invoke():
        async with _client() as client:
            user = User(client)
            await user.open(path)
            with user._client:
                return {(getattr(e, '_props', None) or {}).get('href')
                        for e in user._client.elements.values()
                        if 'nav-item' in (getattr(e, '_classes', None) or [])} - {None}

    try:
        with patch.object(state, 'meta_mgr', Catalogue(csv_bank={})):
            return run_bounded(invoke())
    finally:
        nicegui_context.slot_stack.clear()
        nicegui_context.slot_stack.extend(saved_slots)


def test_from_a_hebrew_address_the_menu_keeps_it_on_the_public_pages():
    hrefs = _menu_hrefs('/help?lang=he')
    assert {'/?lang=he', '/browse?lang=he', '/start?lang=he', '/about?lang=he', '/help?lang=he'} <= hrefs
    assert '/search' in hrefs and '/settings' in hrefs
    assert not any('lang=' in h for h in _menu_hrefs('/help'))


@pytest.mark.parametrize('path', [f'/browse?sys_id={SID}', '/search', '/catalog-browse'])
def test_a_page_reached_with_lang_keeps_it_in_the_addresses_it_writes(path):
    joiner = '&' if '?' in path else '?'
    (_s, _h, addressed), (_s2, _h2, bare) = _visit((f'{path}{joiner}lang=he', ENGLISH), (path, ENGLISH))
    guard = "const L = 'he';"
    assert guard in addressed and "history[name] = function" in addressed
    assert "history[name] = function" not in bare   # reached without lang: it gains none
