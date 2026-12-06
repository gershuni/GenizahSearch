# -*- coding: utf-8 -*-
"""Render-smoke: what the first response of a page says before any script runs (web/site_head.py).

Most of a page arrives over the websocket, so a fetcher that runs no scripts reads only this.
Each test requests the real page and reads the HTML it serves, in English and in Hebrew (the
visitor's language, ``web.main._resolve_ui_language``).

- The ``<html>`` tag, ``og:locale``, the title and the description are in the language the page is
  written in. Until 2026-12 every page said ``lang="he"`` and ``he_IL`` whatever its language, and
  carried a Hebrew+English description, a keywords tag and ``content-language: he, en``.
- The information pages carry a plain block: a heading, a sentence and links to the main pages.
- A manuscript's title names its library; its description is its catalogue facts in one
  language, never its text. A system number the catalogue, read to the end, does not have is
  ``noindex``. A shelfmark that names one manuscript for certain is canonical to its system number.
- The home page's structured data: the Organization's logo is the square icon, and a Dataset
  states the transcriptions' DOI and licence.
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

SID = '990053927650205171'
SHELFMARK = 'L-G Bib.VI.26'
MISSING = '990999999999999999'
JSON_LD = re.compile(r'<script type="application/ld\+json">(.*?)</script>', re.DOTALL)
INFO_PAGES = ('/', '/start', '/about', '/help')


class Catalogue(SimpleNamespace):
    """A catalogue of one record, read to the end."""

    def catalogue_loaded(self):
        return True

    def unique_shelfmark_sys_id(self, query):
        return SID if query == SHELFMARK else None


def _catalogue(title='Bible fragment'):
    return Catalogue(csv_bank={SID: {'shelfmark': SHELFMARK, 'library_code': 'CUL', 'title': title,
                                     'call_numbers_raw': [SHELFMARK, 'Lewis-Gibson Bible 6.26']}})


def _get(path, lang='en', catalogue=None):
    async def driver(_user, client):
        response = await client.get(path)
        return response.status_code, response.text

    with patch.object(state, 'meta_mgr', catalogue or _catalogue()):
        return _run(driver, lang)


def _one(page, pattern):
    found = re.findall(pattern, page, re.DOTALL)
    assert len(found) == 1, (pattern, found)
    return html_lib.unescape(found[0])


def _html_tag(page):
    return _one(page, r'(<html[^>]*>)')


def _blocks(page):
    return {data['@type']: data for data in (json.loads(body) for body in JSON_LD.findall(page))}


@pytest.mark.parametrize('lang,direction,locale', [('en', 'ltr', 'en_US'), ('he', 'rtl', 'he_IL')])
@pytest.mark.parametrize('path', INFO_PAGES)
def test_an_information_page_says_one_language_and_has_a_plain_block(path, lang, direction, locale):
    status, page = _get(path, lang)
    assert status == 200
    assert _html_tag(page) == f'<html lang="{lang}" dir="{direction}">'
    assert _one(page, r'<meta property="og:locale" content="([^"]*)">') == locale
    assert 'name="keywords"' not in page and 'content-language' not in page
    title = _one(page, r'<title>(.*?)</title>').strip()
    description = _one(page, r'<meta name="description" content="([^"]*)">')
    hebrew = re.compile('[֐-׿]')
    for text in (title, description):
        # One language: Hebrew letters in the Hebrew page, none in the English one
        assert bool(hebrew.search(text)) == (lang == 'he'), text
    block = _one(page, r'(<noscript><div id="plain-page".*?</noscript>)')
    assert f'lang="{lang}"' in block
    # The page's own visible heading and sentence (tests/test_info_pages_in_a_browser.py renders it)
    from web.site_head import info_heading, info_sentence
    assert _one(block, r'<h1>(.*?)</h1>') == info_heading(path, lang)
    sentence = info_sentence(path, lang)
    assert (_one(block, r'<p>(.*?)</p>') == sentence) if sentence else '<p>' not in block
    links = re.findall(r'<a href="([^"]*)">', block)
    assert set(links) == {'/', '/start', '/search', '/browse', '/catalog-browse', '/discoveries', '/about',
                          '/help', '/privacy'} - {path}


def test_the_home_page_structured_data():
    for lang in ('en', 'he'):
        _status, page = _get('/', lang)
        blocks = _blocks(page)
        assert blocks['Organization']['logo'] == 'https://genizahsearch.com/static/genizahsearch-icon-512.png'
        assert blocks['FAQPage']['inLanguage'] == lang
        dataset = blocks['Dataset']
        assert dataset['identifier'] == 'https://doi.org/10.5281/zenodo.17734473'
        assert dataset['license'] == 'https://creativecommons.org/licenses/by/4.0/'


def test_the_about_page_structured_data_uses_the_canonical_address():
    # Each language's own address: the Hebrew page's is ?lang=he (web/language_address.py)
    for lang, address in (('en', 'https://genizahsearch.com/about'), ('he', 'https://genizahsearch.com/about?lang=he')):
        _status, page = _get('/about', lang)
        about = _blocks(page)['AboutPage']
        assert about['url'] == _one(page, r'<link rel="canonical" href="([^"]*)">') == address
        assert about['isPartOf']['url'] == 'https://genizahsearch.com'
        assert about['inLanguage'] == lang
        assert 'GenizahSearch.com' not in page


@pytest.mark.parametrize('lang', ['en', 'he'])
def test_a_manuscript_title_names_its_library_and_its_description_its_catalogue_facts(lang):
    _status, page = _get(f'/browse?sys_id={SID}', lang)
    title = _one(page, r'<title>(.*?)</title>').strip()
    description = _one(page, r'<meta name="description" content="([^"]*)">')
    library = 'Cambridge University Library' if lang == 'en' else 'ספריית אוניברסיטת קיימברידג׳'
    assert title.startswith(f'{SHELFMARK} — {library} | ')
    assert SHELFMARK in description and 'Bible fragment' in description and library in description
    assert _html_tag(page) == ('<html lang="en" dir="ltr">' if lang == 'en' else '<html lang="he" dir="rtl">')
    assert 'name="robots"' not in page
    # The other language's words are not in it
    assert ('צפייה' in description) == (lang == 'he') and ('View' in description) == (lang == 'en')


@pytest.mark.parametrize('title', [SHELFMARK, 'L-G BIB VI 26', 'Lewis-Gibson Bible 6.26'])
def test_a_title_that_repeats_a_call_number_is_left_out(title):
    _status, page = _get(f'/browse?sys_id={SID}', 'en', _catalogue(title=title))
    description = _one(page, r'<meta name="description" content="([^"]*)">')
    assert description.count(SHELFMARK) == 1 and 'Lewis-Gibson' not in description
    assert description.startswith(f'View Cairo Genizah manuscript {SHELFMARK}, held by ')


def test_a_system_number_the_catalogue_does_not_have_is_not_indexed():
    status, page = _get(f'/browse?sys_id={MISSING}')
    assert status == 200   # Browse can still show a manuscript known only from the NLI cache
    assert _one(page, r'<meta name="robots" content="([^"]*)">') == 'noindex, noarchive, follow'
    # A real one is indexed
    _status, page = _get(f'/browse?sys_id={SID}')
    assert 'name="robots"' not in page


def test_a_shelfmark_that_names_one_manuscript_is_canonical_to_it():
    _status, page = _get(f'/browse?shelfmark={quote(SHELFMARK)}')
    assert _one(page, r'<link rel="canonical" href="([^"]*)">') == f'https://genizahsearch.com/browse?sys_id={SID}'
    assert _blocks(page)['Manuscript']['identifier'] == SID
    # One it cannot name for certain keeps the generic page
    _status, page = _get(f'/browse?shelfmark={quote("T-S 12")}')
    assert _one(page, r'<link rel="canonical" href="([^"]*)">') == 'https://genizahsearch.com/browse'
    assert _blocks(page) == {}


def test_a_page_that_writes_no_meta_keeps_the_old_html_tag():
    """/reset-hints writes no page meta: the template's default, lang="he" and no dir."""
    _status, page = _get('/reset-hints')
    assert _html_tag(page) == '<html lang="he">'


class LoadingCatalogue(Catalogue):
    """The catalogue during its background read: rows so far, not read to the end."""

    def catalogue_loaded(self):
        return self.loaded


def test_a_record_not_yet_read_is_never_called_missing():
    """Three outcomes, as web/browse_head.py::record_may_exist gives them: the record is there; the
    catalogue has been read to the end without it (noindex); the catalogue is still being read
    (the page answers as it always did). A valid record asked for just after a restart, before
    its row is read, is the third: no noindex. So is any id then."""
    reading = LoadingCatalogue(csv_bank={}, loaded=False)
    for sys_id in (SID, MISSING):
        status, page = _get(f'/browse?sys_id={sys_id}', catalogue=reading)
        assert status == 200 and 'name="robots"' not in page, sys_id
        assert _one(page, r'<link rel="canonical" href="([^"]*)">') == f'https://genizahsearch.com/browse?sys_id={sys_id}'
    # Read to the end: the record is indexed, the missing id is not
    done = LoadingCatalogue(csv_bank=_catalogue().csv_bank, loaded=True)
    assert 'name="robots"' not in _get(f'/browse?sys_id={SID}', catalogue=done)[1]
    assert 'noindex' in _get(f'/browse?sys_id={MISSING}', catalogue=done)[1]


def test_a_shelfmark_is_not_canonicalised_while_the_catalogue_is_read():
    """unique_shelfmark_sys_id answers only once the catalogue has been read to the end
    (tests/test_metadata_unique_shelfmark.py); before, the page keeps the generic tags."""
    from shared.metadata_manager import MetadataManager
    reading = LoadingCatalogue(csv_bank=_catalogue().csv_bank, loaded=False)
    reading.unique_shelfmark_sys_id = lambda q: MetadataManager.unique_shelfmark_sys_id(reading, q)
    reading._csv_bank_loaded = False
    _status, page = _get(f'/browse?shelfmark={quote(SHELFMARK)}', catalogue=reading)
    assert _one(page, r'<link rel="canonical" href="([^"]*)">') == 'https://genizahsearch.com/browse'
    assert 'name="robots"' not in page
