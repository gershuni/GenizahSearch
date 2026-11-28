# -*- coding: utf-8 -*-
"""The record page links the holding library's own manifests, records and (Oxford) pages
and images, other than NLI's, from shared/library_manifests.py, in "Other ways to read this
manuscript".

The part is read on the page's pool under its one deadline, like every other part: unread
says so once, never "no link"; read and empty adds nothing.
"""
from __future__ import annotations

import json

import pytest

import shared.library_manifests as lm
from tests import record_page_fixture as fx
from tests.test_record_page import UNREAD, _client, visible
from web.state import state

_HOLDING_LIBRARIES = (lm.CAMBRIDGE, lm.PRINCETON, lm.MANCHESTER, lm.PENN, lm.BODLEIAN)

MANIFEST = 'https://cudl.lib.cam.ac.uk/iiif/MS-TS-00012-00123'
TEI = 'https://services.cudl.lib.cam.ac.uk/v1/metadata/tei/MS-TS-00012-00123'
LINKS_UNREAD = "The holding library's manifests, records and images: " + UNREAD
BROWSER_CHECK = ('The site of the Bodleian Libraries first checks that a browser is asking: '
                 'a script that fetches these addresses gets the check page.')

SYS_OXFORD = '990000000310205171'
BODLEIAN = 'https://hebrew.bodleian.ox.ac.uk/'
OXFORD_PARTS = {'MS. Heb. d. 46': {'MS. Heb. d. 46/30': {
    'volume_url': BODLEIAN + 'catalog/volume_71', 'metadata': {'title': 'MS. Heb. d. 46/30'},
    'folio_range': [60, 70],
    'images': [{'label': '64a', 'full_url': BODLEIAN + 'fragments/full/MS_HEB_d_46_64a.jpg'},
               {'label': '64b', 'full_url': BODLEIAN + 'fragments/full/MS_HEB_d_46_64b.jpg'}]}}}


@pytest.fixture(autouse=True)
def _no_bridge(monkeypatch):
    import shared.shelfmark_bridge as bridge
    monkeypatch.setattr(bridge, 'lookup_cudl', lambda text: None)


@pytest.fixture
def catalogue(monkeypatch, tmp_path):
    """The record page's catalogue, with one Oxford record and its Bodleian part loaded."""
    from shared.codicological import CodicologicalManager
    from shared.config import Config
    path = tmp_path / 'oxford.json'
    path.write_text(json.dumps(OXFORD_PARTS), encoding='utf-8')
    monkeypatch.setattr(Config, 'OXFORD_DB', str(path))
    mm = fx.manager({**fx.CATALOGUE, SYS_OXFORD: ('MS heb. d.46/64', 'Oxford', '', ['MS heb. d.46/64'])})
    mm.codico_mgr = CodicologicalManager()
    assert mm.codico_mgr.load(csv_bank=mm.csv_bank)
    monkeypatch.setattr(state, 'meta_mgr', mm)
    monkeypatch.setattr(state, 'searcher', fx.searcher())
    return mm


@pytest.fixture
def pool():
    from web.record_page import RecordPool
    p = RecordPool(places=12)
    yield p
    p.shutdown()


def _links(html):
    start = html.index('<section id="links">')
    return html[start:html.index('</section>', start)]


def _get(pool, sys_id):
    with _client(pool) as client:
        return client.get(f'/manuscript/{sys_id}')


def test_a_cambridge_record_links_its_cudl_manifest_and_tei_record(monkeypatch, tmp_path, catalogue, pool):
    fx.install_sidecars(monkeypatch, tmp_path)
    response = _get(pool, fx.SYS_DATED)
    assert response.status_code == 200
    links = _links(response.text)
    assert f'<a href="{MANIFEST}">{MANIFEST}</a>' in links
    assert f'<a href="{TEI}">{TEI}</a>' in links
    text = visible(links)
    assert f'IIIF manifest (Cambridge Digital Library): {MANIFEST}' in text
    assert f'Catalogue record, TEI XML (Cambridge Digital Library): {TEI}' in text
    assert 'browser is asking' not in text
    assert UNREAD not in visible(response.text)


def test_an_oxford_record_links_its_leaf_images_and_volume_with_the_browser_check(
        monkeypatch, tmp_path, catalogue, pool):
    fx.install_sidecars(monkeypatch, tmp_path)
    response = _get(pool, SYS_OXFORD)
    assert response.status_code == 200
    text = visible(_links(response.text))
    for line in (f'Image of leaf 64, recto (Bodleian Libraries): {BODLEIAN}fragments/full/MS_HEB_d_46_64a.jpg',
                 f'Image of leaf 64, verso (Bodleian Libraries): {BODLEIAN}fragments/full/MS_HEB_d_46_64b.jpg',
                 f'Catalogue page of the volume (Bodleian Libraries): {BODLEIAN}catalog/volume_71',
                 BROWSER_CHECK):
        assert line in text, line
    assert text.count('browser is asking') == 1
    assert UNREAD not in visible(response.text)


def test_a_record_with_no_library_link_adds_nothing(monkeypatch, tmp_path, catalogue, pool):
    fx.install_sidecars(monkeypatch, tmp_path)
    response = _get(pool, fx.SYS)
    links = visible(_links(response.text))
    # NLI's own manifest line (record_page._nli_links) is on every corpus record; the holding
    # library's items are the ones that name their library in parentheses.
    assert "The National Library of Israel's IIIF manifest" in links
    assert not any(f'({library})' in links for library in _HOLDING_LIBRARIES)
    assert 'holding library' not in links
    assert UNREAD not in visible(response.text)


def test_unread_library_links_say_so_once_and_the_record_is_incomplete(monkeypatch, tmp_path, catalogue, pool):
    from tests.mcp_events import CapturedEvents
    captured = CapturedEvents()
    monkeypatch.setattr('web.api_hardening._event_queue', captured)
    monkeypatch.setattr('web.api_hardening._should_sample', lambda: True)
    fx.install_sidecars(monkeypatch, tmp_path, nli_drop=('cambridge_manifests',))
    response = _get(pool, fx.SYS_DATED)
    assert response.status_code == 200
    text = visible(response.text)
    assert text.count(UNREAD) == 1
    assert LINKS_UNREAD in visible(_links(response.text))
    assert MANIFEST not in response.text
    assert captured.drain()[0]['properties']['record_complete'] is False


def test_oxford_parts_still_loading_are_unread(monkeypatch, tmp_path, catalogue, pool):
    fx.install_sidecars(monkeypatch, tmp_path)
    monkeypatch.setattr(catalogue.codico_mgr, '_loaded', False)
    response = _get(pool, SYS_OXFORD)
    assert LINKS_UNREAD in visible(_links(response.text))
    assert 'volume_71' not in response.text


def test_library_link_values_are_escaped_and_only_http_links(monkeypatch, tmp_path, catalogue, pool):
    import shared.manuscript_record as manuscript_record
    fx.install_sidecars(monkeypatch, tmp_path)
    monkeypatch.setattr(manuscript_record, 'read_library_links', lambda sys_id, meta_mgr: [
        {'library': fx.HOSTILE, 'kind': 'manifest', 'part': fx.HOSTILE, 'format': '',
         'url': 'javascript:alert(1)'},
        {'library': 'L', 'kind': 'record', 'part': '', 'format': fx.HOSTILE,
         'url': 'https://example.org/a"><i id=probe>'},
    ])
    response = _get(pool, fx.SYS)
    assert fx.PROBE not in response.text
    links = _links(response.text)
    assert 'href="javascript' not in links
    assert 'javascript:alert(1)' in visible(links)        # shown as text, not a link
    assert '&lt;/script&gt;&lt;i id=probe&gt;&quot;' in links
    assert 'href="https://example.org/a&quot;&gt;&lt;i id=probe&gt;"' in links


def test_the_reader_gets_the_metadata_manager(monkeypatch, tmp_path, catalogue, pool):
    import shared.manuscript_record as manuscript_record
    fx.install_sidecars(monkeypatch, tmp_path)
    seen = []
    monkeypatch.setattr(manuscript_record, 'read_library_links',
                        lambda sys_id, meta_mgr: seen.append((sys_id, meta_mgr)) or [])
    _get(pool, fx.SYS_DATED)
    assert seen == [(fx.SYS_DATED, catalogue)]
