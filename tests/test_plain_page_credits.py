# -*- coding: utf-8 -*-
"""The plain pages name the licence of the automatic transcriptions they credit.

The MiDRASH automatic transcriptions are released under CC BY 4.0 (the /help page's
"Citation Requirement", the home page's footer and the desktop's About dialog say so). Each
plain page that credits them (the record's list of transcribed pages, the whole manuscript's
text, one page's page) names that licence and links it, under the citation rows and only
there: a scholarly edition's credit carries no licence line, since the repository records no
licence for any edition.

The whole text's page also links Browse at its top, for a reader who arrives on it from
outside the site.
"""
from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import shared.shelfmark_bridge as bridge
from shared.export_utils import MIDRASH_LICENCE_NAME, MIDRASH_LICENCE_URL
from tests import record_page_fixture as fx
from tests.test_record_page import visible

LICENCE_URL = 'https://creativecommons.org/licenses/by/4.0/'
LICENCE_LINE = f'Licence: CC BY 4.0, {LICENCE_URL}'
LICENCE_LINK = f'<a href="{LICENCE_URL}">{LICENCE_URL}</a>'
MIDRASH_HEADING = 'Transcription: automatic (MiDRASH)'
CITATION = 'Citation: Stoekl Ben Ezra, D., Bambaci, L.'


@pytest.fixture(autouse=True)
def _pages(monkeypatch, tmp_path):
    monkeypatch.setattr(bridge, 'lookup_cudl', lambda text: None)
    fx.install_sidecars(monkeypatch, tmp_path)
    fx.install_pages(monkeypatch)
    for name in ('SEARCH_API_DAILY_LIMIT', 'SEARCH_API_RATE_LIMIT', 'SEARCH_API_MODE',
                 'SEARCH_API_BROWSE_TEXT_CAP', 'MANUSCRIPT_DETAILS_DAILY_LIMIT', 'WEB_FGP_ENABLED'):
        monkeypatch.delenv(name, raising=False)
    from web import manuscript_limits
    from web.search_api import _browse_rate_limiter
    _browse_rate_limiter.reset_for_tests()
    manuscript_limits.reset_for_tests()
    yield
    _browse_rate_limiter.reset_for_tests()
    manuscript_limits.reset_for_tests()


@pytest.fixture
def client():
    from web.record_page import RecordPool, register_record_routes
    pool = RecordPool(places=12)
    app = FastAPI()
    register_record_routes(app, pool=pool)
    with TestClient(app, base_url='http://127.0.0.1:8081') as test_client:
        yield test_client
    pool.shutdown()


def _section(html, name):
    start = html.index(f'id="{name}"')
    return html[start:html.index('</section>', start)]


def test_the_licence_is_the_one_the_site_states():
    assert (MIDRASH_LICENCE_NAME, MIDRASH_LICENCE_URL) == ('CC BY 4.0', LICENCE_URL)
    from pathlib import Path
    repo = Path(__file__).resolve().parents[1]
    assert 'published under the CC BY 4.0 licence' in (repo / 'shared' / 'help' / '10-start.md').read_text(encoding='utf-8')
    assert LICENCE_URL in (repo / 'desktop' / 'settings_dialogs.py').read_text(encoding='utf-8')


def test_the_records_list_of_pages_names_the_licence_after_the_citation(client):
    listed = client.get(f'/manuscript/{fx.SYS}')
    assert listed.status_code == 200
    pages = _section(listed.text, 'pages')
    assert LICENCE_LINK in pages
    text = visible(pages)
    assert text.index(MIDRASH_HEADING) < text.index(CITATION) < text.index(LICENCE_LINE)
    assert visible(listed.text).count(LICENCE_LINE) == 1
    # No transcribed page listed: nothing credited, no licence named.
    bare = client.get(f'/manuscript/{fx.SYS_BARE}')
    assert bare.status_code == 200 and LICENCE_URL not in bare.text


def test_the_whole_text_names_the_licence_once_under_the_automatic_texts(client):
    page = client.get(f'/manuscript/{fx.SYS_DATED}/text')
    assert page.status_code == 200
    text = visible(page.text)
    assert text.count(LICENCE_LINE) == 1
    automatic = visible(_section(page.text, 'pages'))
    assert automatic.index(MIDRASH_HEADING) < automatic.index(LICENCE_LINE)
    assert LICENCE_URL not in _section(page.text, 'editions')   # no edition is given a licence


def test_a_pages_page_names_the_licence_under_its_automatic_text_only(client):
    page = client.get(f'/manuscript/{fx.SYS_DATED}/page/{fx.D1}')
    assert page.status_code == 200
    text = visible(page.text)
    assert text.count(LICENCE_LINE) == 1
    assert text.index(MIDRASH_HEADING, text.index('Translated by FGP translator T.')) < text.index(LICENCE_LINE)
    assert text.index(LICENCE_LINE) < text.index(fx.TEXTS[fx.D1], text.index(LICENCE_LINE) - 1000)
    # A page with no automatic text credits nobody's automatic text.
    empty = client.get(f'/manuscript/{fx.SYS}/page/{fx.P2}')
    assert empty.status_code == 200 and LICENCE_URL not in empty.text


@pytest.mark.parametrize('reading, status', [
    (None, 200), ({'text': 'א', 'added': '2027-01', 'only': False}, 200), ({'text': 'א', 'added': '2027-01', 'only': True}, 404)])
def test_a_page_only_a_reading_has_is_no_page_here(client, monkeypatch, reading, status):
    """Its text is MiDRASH-Dicta's (shared/new_pages.py): these pages credit MiDRASH alone."""
    from shared import browse_service
    fetch = browse_service.fetch_browse_page

    async def with_reading(**asked):
        page = await fetch(**asked)
        page.reading = reading
        return page
    monkeypatch.setattr(browse_service, 'fetch_browse_page', with_reading)
    answer = client.get(f'/manuscript/{fx.SYS_DATED}/page/{fx.D1}')
    assert answer.status_code == status and (MIDRASH_HEADING in answer.text) is (status == 200)


def test_the_whole_text_links_browse_at_its_top(client):
    page = client.get(f'/manuscript/{fx.SYS_DATED}/text')
    browse = f'/browse?sys_id={fx.SYS_DATED}'
    top = page.text[:page.text.index('id="editions"')]
    assert f'<dt>On Browse</dt><dd><bdi><a href="{browse}">{browse}</a></bdi></dd>' in top
