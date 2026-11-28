# -*- coding: utf-8 -*-
"""The plain page of one manuscript page: /manuscript/<sys_id>/page/<uid> (AI traffic PR 3e).

It shows what GET /api/browse answers for that page, by the same code
(shared/browse_service.py::fetch_browse_bundle, shared/search_serializer.py::serialize_browse_payload).
The page is chosen by the real web/services.py and search engine over a small browse map
(tests/record_page_fixture.py::install_pages); the sidecars are the record page's small real
SQLite files. The checks:

- the visible text equals the API's text for the same page, and the credit is the expected one;
- a long text is cut at the API's cap, and the page says so;
- an unknown locator is 404 with the number of transcribed pages, never another page; with two
  volumes that each have a page 1, each locator shows its own;
- the previous and next pages are the page list's neighbours;
- a page request and an /api/browse call spend the same counters, once each;
- hostile text comes back as text; Hebrew is kept as it is (never normalized);
- the record page links each transcribed page to its page.
"""
from __future__ import annotations

import sqlite3
import time
import unicodedata
from html.parser import HTMLParser

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import shared.shelfmark_bridge as bridge
from tests import record_page_fixture as fx
from tests.mcp_events import CapturedEvents
from tests.test_record_page import visible

NO_TEXT = 'No transcription for this page.'
CUT = 'The text is cut at 4,000 characters, as the API cuts it. Browse shows all of it.'
NO_PAGE = 'No such page'
UNREAD_PAGE = "This page's text could not be read just now."
MIDRASH_HEADING = 'Transcription: automatic (MiDRASH)'
PGP_HEADING = 'Transcription: Princeton Geniza Project'


def page_path(sys_id, uid):
    return f'/manuscript/{sys_id}/page/{uid}'


class _Element(HTMLParser):
    """The text inside the element with the given id, character references decoded."""

    def __init__(self, element_id):
        super().__init__(convert_charrefs=True)
        self.element_id, self.depth, self.parts = element_id, 0, []
        self.tags = []   # every start tag seen: (tag, attrs)

    def handle_starttag(self, tag, attrs):
        self.tags.append((tag, dict(attrs)))
        if self.depth:
            self.depth += 1
        elif dict(attrs).get('id') == self.element_id:
            self.depth = 1

    def handle_endtag(self, tag):
        if self.depth:
            self.depth -= 1

    def handle_data(self, data):
        if self.depth:
            self.parts.append(data)


def element_text(html, element_id='transcription'):
    parser = _Element(element_id)
    parser.feed(html)
    parser.close()
    return ''.join(parser.parts), parser.tags


@pytest.fixture(autouse=True)
def _pages(monkeypatch, tmp_path):
    monkeypatch.setattr(bridge, 'lookup_cudl', lambda text: None)
    fx.install_sidecars(monkeypatch, tmp_path)
    fx.install_pages(monkeypatch)
    for name in ('SEARCH_API_DAILY_LIMIT', 'SEARCH_API_RATE_LIMIT', 'SEARCH_API_MODE',
                 'SEARCH_API_BROWSE_TEXT_CAP', 'MANUSCRIPT_DETAILS_DAILY_LIMIT'):
        monkeypatch.delenv(name, raising=False)
    from web.search_api import _browse_rate_limiter
    _browse_rate_limiter.reset_for_tests()
    yield
    _browse_rate_limiter.reset_for_tests()


@pytest.fixture
def events(monkeypatch):
    captured = CapturedEvents()
    monkeypatch.setattr('web.api_hardening._event_queue', captured)
    monkeypatch.setattr('web.api_hardening._should_sample', lambda: True)
    return captured


@pytest.fixture
def pool():
    from web.record_page import RecordPool
    p = RecordPool(places=12)
    yield p
    p.shutdown()


def _app(pool=None):
    """The record routes and the API's browse route on one app."""
    from web.record_page import register_record_routes
    from web.search_api import init_search_api
    app = FastAPI()
    register_record_routes(app, pool=pool)
    init_search_api(app_override=app)
    return app


def _client(pool=None):
    return TestClient(_app(pool), base_url='http://127.0.0.1:8081')


def _api_and_page(client, sys_id, uid):
    api = client.get('/api/browse', params={'sys_id': sys_id, 'uid': uid})
    page = client.get(page_path(sys_id, uid))
    assert api.status_code == 200, api.text
    return api.json(), page


# ---------------------------------------------------------------- the text is the API's

def test_the_visible_text_is_the_apis_text_with_the_automatic_transcriptions_credit(pool, events):
    with _client(pool) as client:
        envelope, page = _api_and_page(client, fx.SYS, fx.P1)
    assert page.status_code == 200
    assert envelope['text_source'] == 'snippet' and envelope['text'] == fx.TEXTS[fx.P1]
    shown, _ = element_text(page.text)
    assert shown == envelope['text']
    text = visible(page.text)
    assert MIDRASH_HEADING in text
    from shared.export_utils import MIDRASH_CREDIT_LINES
    assert MIDRASH_CREDIT_LINES[0].split('http')[0].strip() in text
    assert PGP_HEADING not in text and CUT not in text and NO_TEXT not in text
    # The page's label and the manuscript's shelfmark, with a link back to its record.
    assert 'L-G Bib.VII.37' in text and 'Page 1, volume IE168665369' in text
    assert f'<a href="/manuscript/{fx.SYS}">L-G Bib.VII.37</a> (system number {fx.SYS})' in page.text
    assert page.headers['cache-control'] == 'no-store'
    assert page.headers['x-robots-tag'] == 'noindex, noarchive'
    assert '<html lang="en">' in page.text and '<meta name="robots" content="noindex">' in page.text
    assert '<script' not in page.text
    props = events.drain()
    page_events = [e['properties'] for e in props if e['properties']['endpoint'] == 'manuscript']
    assert [(e['mode'], e['outcome'], e['status_code'], e['channel'], e['record_complete'])
            for e in page_events] == [('page', 'page', 200, 'page', True)]


def test_an_unread_pgp_transcription_is_said(monkeypatch, pool, events):
    """When PGP's read fails the API falls back to the automatic text with a warning; the page
    shows that text and says PGP's could not be read."""
    def broken(*args):
        raise RuntimeError('pgp.db is locked')

    monkeypatch.setattr('shared.browse_service._pgp_sync', broken)
    with _client(pool) as client:
        envelope, page = _api_and_page(client, fx.SYS_DATED, fx.D1)
    assert {'code': 'enrichment_failed', 'source': 'pgp'} in envelope['warnings']
    assert element_text(page.text)[0] == envelope['text'] == fx.TEXTS[fx.D1]
    text = visible(page.text)
    assert 'The Princeton Geniza Project transcription: Could not be read just now.' in text
    assert MIDRASH_HEADING in text
    [event] = [e['properties'] for e in events.drain() if e['properties']['endpoint'] == 'manuscript']
    assert (event['outcome'], event['record_complete']) == ('page', False)


def test_a_page_of_another_manuscript_is_never_shown(monkeypatch, pool):
    """Should the page selection ever answer with the same locator in another manuscript, the
    route refuses it."""
    from web.services import get_service
    service = get_service()
    other = service.get_browse_page_by_fl('FL168665371', sys_id=fx.SYS)
    assert (other.uid, other.sys_id) == (fx.P1, fx.SYS)
    monkeypatch.setattr(service, 'get_browse_page_by_fl', lambda *a, **k: other)
    with _client(pool) as client:
        page = client.get(page_path(fx.SYS_VOLUMES, fx.P1))
    assert page.status_code == 404 and 'id="transcription"' not in page.text


def test_a_pgp_transcription_is_the_apis_text_with_its_credit(tmp_path, pool):
    """The dated letter has a PGP document: the API's text is PGP's transcription, credited
    to its scholar and its PGP address, and MiDRASH is not credited for it."""
    conn = sqlite3.connect(tmp_path / 'pgp.db')
    conn.execute("UPDATE documents SET transcription_source=? WHERE pgpid=4321",
                 ('S. D. Goitein, unpublished editions.',))
    conn.commit()
    conn.close()
    with _client(pool) as client:
        envelope, page = _api_and_page(client, fx.SYS_DATED, fx.D1)
    assert envelope['text_source'] == 'pgp_transcription'
    assert envelope['text'] == 'THE TRANSCRIPTION TEXT'
    assert element_text(page.text)[0] == envelope['text']
    text = visible(page.text)
    for line in (PGP_HEADING, 'S. D. Goitein, unpublished editions.',
                 'Available at https://geniza.princeton.edu/en/documents/4321/'):
        assert line in text, line
    assert MIDRASH_HEADING not in text and 'MiDRASH' not in text


def test_a_pgp_translation_is_credited_as_a_translation(tmp_path, pool):
    """The API's text for a page is PGP's whatever its document is; when that document is a
    translation, the credit says so (shared/transcription_credits.py), never "Transcription"."""
    conn = sqlite3.connect(tmp_path / 'pgp.db')
    conn.execute("UPDATE documents SET doc_relation='Digital Translation', transcription_source=? "
                 "WHERE pgpid=4321", ('A. Translator',))
    conn.commit()
    conn.close()
    with _client(pool) as client:
        envelope, page = _api_and_page(client, fx.SYS_DATED, fx.D1)
    assert envelope['text_source'] == 'pgp_transcription'
    assert element_text(page.text)[0] == envelope['text']
    text = visible(page.text)
    assert 'Translation' in text and 'A. Translator' in text
    assert PGP_HEADING not in text and MIDRASH_HEADING not in text


def test_a_long_text_is_cut_at_the_cap_and_the_page_says_so(pool):
    with _client(pool) as client:
        envelope, page = _api_and_page(client, fx.SYS_VOLUMES, fx.A2)
        _, short = _api_and_page(client, fx.SYS_VOLUMES, fx.A1)
    assert envelope['text_truncated'] is True
    assert len(fx.LONG_TEXT) > 4000 >= len(envelope['text']) - 1 and envelope['text'].endswith('…')
    assert element_text(page.text)[0] == envelope['text']
    assert CUT in visible(page.text)
    assert CUT not in visible(short.text)


def test_a_page_with_no_text_says_so(pool, events):
    with _client(pool) as client:
        envelope, page = _api_and_page(client, fx.SYS, fx.P2)
    assert envelope['text_source'] == 'none' and envelope['text'] == ''
    assert page.status_code == 200
    text = visible(page.text)
    assert NO_TEXT in text
    assert MIDRASH_HEADING not in text and 'id="transcription"' not in page.text
    outcomes = [e['properties']['outcome'] for e in events.drain()
                if e['properties']['endpoint'] == 'manuscript']
    assert outcomes == ['no_text']


def test_the_text_is_kept_as_it_is(pool):
    """Hebrew inside <bdi>, never normalized: a sequence NFC would reorder comes back as it was."""
    assert unicodedata.normalize('NFC', fx.UNNORMALIZED) != fx.UNNORMALIZED
    with _client(pool) as client:
        page = client.get(page_path(fx.SYS, fx.P1))
    assert fx.UNNORMALIZED in page.text
    assert '<bdi>' + fx.TEXTS[fx.P1][:5] in page.text


# ---------------------------------------------------------------- which page

@pytest.mark.parametrize('uid,why', [
    ('IE801_P000009_FL899', 'an image id the manuscript does not have'),
    ('IE802_P000002_FL811', "volume A's page 1 image id, with another volume and page"),
    (fx.P1, "another manuscript's page"),
    ('IE801_P000001', 'no image id'),
    ('IE801_P000001_FL811 ', 'a page locator with a space after it'),
    ('999', 'a page number'),
    ('1', 'a page number the manuscript has'),
])
def test_an_unknown_locator_is_404_and_never_another_page(pool, events, uid, why):
    with _client(pool) as client:
        page = client.get(page_path(fx.SYS_VOLUMES, uid))
    assert page.status_code == 404, why
    text = visible(page.text)
    assert NO_PAGE in text and 'T-S NS 300.1' in text
    assert 'The manuscript has 3 transcribed pages' in text
    assert f'href="/manuscript/{fx.SYS_VOLUMES}"' in page.text
    for shown in ('VOLUME A, PAGE 1', 'VOLUME B, PAGE 1', fx.LONG_TEXT[:20]):
        assert shown not in page.text, why
    assert 'id="transcription"' not in page.text
    outcomes = [e['properties']['outcome'] for e in events.drain()
                if e['properties']['endpoint'] == 'manuscript']
    assert outcomes == ['no_such_page']


def test_the_engine_answers_another_page_for_a_wrong_locator_and_the_route_refuses_it():
    """The case the route's own check exists for: the page selection returns volume A's page 1
    for IE802_P000002_FL811, because it matches by image id."""
    from web.services import get_service
    chosen = get_service().get_browse_page_by_fl('FL811', sys_id=fx.SYS_VOLUMES)
    assert chosen is not None and chosen.uid == fx.A1


def test_two_volumes_each_with_a_page_1_show_their_own(pool):
    with _client(pool) as client:
        first = client.get(page_path(fx.SYS_VOLUMES, fx.A1))
        second = client.get(page_path(fx.SYS_VOLUMES, fx.B1))
    assert (first.status_code, second.status_code) == (200, 200)
    assert element_text(first.text)[0] == 'VOLUME A, PAGE 1'
    assert element_text(second.text)[0] == 'VOLUME B, PAGE 1'
    assert 'Page 1, volume IE801' in visible(first.text)
    assert 'Page 1, volume IE802' in visible(second.text)


def _neighbours(html):
    _, tags = element_text(html, 'neighbours')
    found = {}
    for tag, attrs in tags:
        if tag == 'a' and attrs.get('rel') in ('prev', 'next'):
            found[attrs['rel']] = attrs['href']
    return found


def test_previous_and_next_are_the_page_lists_neighbours(pool):
    with _client(pool) as client:
        first = client.get(page_path(fx.SYS_VOLUMES, fx.A1))
        middle = client.get(page_path(fx.SYS_VOLUMES, fx.A2))
        last = client.get(page_path(fx.SYS_VOLUMES, fx.B1))
    assert _neighbours(middle.text) == {'prev': page_path(fx.SYS_VOLUMES, fx.A1),
                                        'next': page_path(fx.SYS_VOLUMES, fx.B1)}
    assert _neighbours(first.text) == {'next': page_path(fx.SYS_VOLUMES, fx.A2)}
    assert 'This is the first transcribed page.' in visible(first.text)
    assert _neighbours(last.text) == {'prev': page_path(fx.SYS_VOLUMES, fx.A2)}
    assert 'This is the last transcribed page.' in visible(last.text)
    assert 'The manuscript has 3 transcribed pages' in visible(middle.text)


def test_a_neighbour_with_no_page_of_its_own_is_linked_on_browse(pool):
    """The fixture's third page has a locator the API does not take: its link goes to Browse."""
    with _client(pool) as client:
        page = client.get(page_path(fx.SYS, fx.P2))
    links = _neighbours(page.text)
    assert links['prev'] == page_path(fx.SYS, fx.P1)
    assert links['next'].startswith('/browse?') and 'page=3' in links['next']


TEXT_BLOCK_RULE = '.text bdi{display:block;width:fit-content;max-width:100%}'


def test_the_text_block_sits_under_its_heading_and_reads_in_its_own_direction(pool):
    """The text's <bdi> is a block as wide as its longest line: it finds its own direction
    (a Hebrew text right-aligned, an English translation left-aligned) and stays under its
    heading on a wide screen, instead of the column's far edge (owner, 2026-11-28; checked in
    a browser: on 1000 px, the block starts where the heading does, its lines aligned right)."""
    with _client(pool) as client:
        html = client.get(page_path(fx.SYS, fx.P1)).text
    style = html[html.index('<style>'):html.index('</style>')]
    assert TEXT_BLOCK_RULE in style
    # A long address or locator breaks where it must: on a 375 px phone the links section's
    # Browse address made the page 646 px wide (2026-11-28).
    assert 'a,code{overflow-wrap:anywhere}' in style
    block = html[html.index('<div id="transcription"'):html.index('</div>', html.index('<div id="transcription"'))]
    assert block.count('<bdi>') == 1 and 'class="text"' in block


def test_the_links_onward(pool):
    with _client(pool) as client:
        page = client.get(page_path(fx.SYS, fx.P1))
    html = page.text
    assert f'/api/browse?sys_id={fx.SYS}&amp;uid={fx.P1}' in html
    assert f'/browse?sys_id={fx.SYS}&amp;fl_id=168665371&amp;volume_ie=IE168665369&amp;page=1' in html
    assert f'/api/nli_image_by_sysid/{fx.SYS}?page=0' in html
    assert '/api/nli_image/' not in html     # never the locator's FL id: NLI may no longer know it
    assert 'other scholarly editions' in visible(html)


# ---------------------------------------------------------------- a page's image

def _two_volumes(monkeypatch):
    """SYS_VOLUMES's two IEs, as ie_volume_map.json would give them (genizah_core reads it)."""
    import genizah_core
    volumes = [{'ie_id': 'IE801', 'suffix': 1, 'page_count': 2},
               {'ie_id': 'IE802', 'suffix': 2, 'page_count': 1}]
    real = genizah_core.get_volumes_for_sys_id
    monkeypatch.setattr(genizah_core, 'get_volumes_for_sys_id',
                        lambda sys_id: volumes if sys_id == fx.SYS_VOLUMES else real(sys_id))


def _image_hrefs(html):
    """Every image link on the page, in order (element_text's tags are the whole page's)."""
    _, tags = element_text(html)
    return [attrs['href'] for tag, attrs in tags
            if tag == 'a' and attrs.get('href', '').startswith('/api/nli_image')]


def test_a_pages_image_is_its_place_in_its_volume_never_its_fl_id(monkeypatch, pool):
    """NLI renumbers its images: a locator's FL id can name an image NLI no longer has (its
    manifest for L-G Bib.VII.37 listed FL168665374-5 on 2026-11-28, the locators FL168665371-2),
    and /api/nli_image/<FL> then answers "Image not found". The link asks for the image by the
    place the locator names -- its P number in its own volume's manifest -- as Browse does."""
    _two_volumes(monkeypatch)
    expected = {fx.A1: f'/api/nli_image_by_sysid/{fx.SYS_VOLUMES}?page=0',
                fx.A2: f'/api/nli_image_by_sysid/{fx.SYS_VOLUMES}?page=1',
                fx.B1: f'/api/nli_image_by_sysid/{fx.SYS_VOLUMES}?page=0&suffix=2'}
    with _client(pool) as client:
        record = client.get(f'/manuscript/{fx.SYS_VOLUMES}')
        pages = {uid: client.get(page_path(fx.SYS_VOLUMES, uid)) for uid in expected}
    assert _image_hrefs(record.text) == list(expected.values())
    for uid, href in expected.items():
        assert _image_hrefs(pages[uid].text) == [href], uid


VOLUMES = frozenset({'IE801', 'IE802'})


def _without_cache_buster(url):
    import re
    return re.sub(r'&_cb=\d+', '', url)


def test_a_pages_image_link_is_the_one_browse_asks_for(monkeypatch):
    """The same route, page index and volume suffix as Browse's image
    (web/components/image_resolution.py::resolve_image_url), less its cache-buster: NLI's for
    an NLI-imaged library, Manchester's own for Manchester."""
    from genizah_core import resolve_volume_suffix
    from web.components.image_resolution import resolve_image_url
    from web.transcription_page import page_image_href
    _two_volumes(monkeypatch)
    for uid, p_num, ie in ((fx.A1, 1, 'IE801'), (fx.A2, 2, 'IE801'), (fx.B1, 1, 'IE802')):
        browse = resolve_image_url(sys_id=fx.SYS_VOLUMES, p_num=p_num, nli_circuit_open=False,
                                   volume_suffix=resolve_volume_suffix(fx.SYS_VOLUMES, ie))
        assert browse['active_source'] == 'nli'
        assert (page_image_href(fx.SYS_VOLUMES, uid, library='CUL', volumes=VOLUMES)
                == _without_cache_buster(browse['img_url']))
    manchester = resolve_image_url(sys_id=fx.SYS_VOLUMES, p_num=2, nli_circuit_open=False,
                                   external_provider='manchester', cambridge_images=[{'url': 'x'}])
    assert manchester['active_source'] == 'manchester'
    assert (page_image_href(fx.SYS_VOLUMES, fx.A2, library='Manchester', volumes={'IE801'})
            == _without_cache_buster(manchester['img_url']))


@pytest.mark.parametrize('library, expected', [
    *[(code, f'/api/nli_image_by_sysid/{fx.SYS_VOLUMES}?page=1') for code in
      ('CUL', 'JTS', 'RNL', 'BL', 'AIU', 'NLI')],
    ('Manchester', f'/api/manchester_image/{fx.SYS_VOLUMES}?page=1'),
    # On the live site (2026-11-28) NLI's route answered "Image not found" for these: Oxford's
    # own route leads to an HTML page, and Mosseri's NLI manifest lists no image.
    ('Oxford', None), ('Mosseri', None),
    ('Strasbourg', None), ('', None),        # not measured: Browse picks the source
])
def test_a_pages_image_link_follows_its_library(library, expected):
    from web.transcription_page import page_image_href
    assert page_image_href(fx.SYS_VOLUMES, fx.A2, library=library, volumes={'IE801'}) == expected


def test_a_volume_whose_manifest_cannot_be_told_apart_has_no_image_link(monkeypatch):
    """ie_volume_map.json leaves some volumes out; resolve_volume_suffix then answers 1 for
    each, and two volumes would show one manifest's image (2,326 of the index's 1,043,211 pages
    on 2026-11-28). The link is left out there, and when the page list is not read."""
    from web.transcription_page import page_image_href
    for uid in (fx.A1, fx.B1):        # neither IE is in the map: both answer suffix 1
        assert page_image_href(fx.SYS_VOLUMES, uid, library='CUL', volumes=VOLUMES) is None, uid
    assert page_image_href(fx.SYS_VOLUMES, fx.A1, library='CUL', volumes=None) is None
    assert page_image_href(fx.SYS_VOLUMES, fx.A1, library='CUL', volumes={'IE801', ''}) is not None
    # Manchester's canvases run through all the volumes (Browse adds the earlier ones' pages):
    # a manuscript of two volumes gets no Manchester link, even when the map tells them apart.
    _two_volumes(monkeypatch)
    assert page_image_href(fx.SYS_VOLUMES, fx.A1, library='Manchester', volumes=VOLUMES) is None
    assert page_image_href(fx.SYS_VOLUMES, fx.B1, library='CUL', volumes=VOLUMES) is not None


def test_both_pages_take_the_library_from_the_catalogue(monkeypatch, pool):
    from web.state import state
    _two_volumes(monkeypatch)
    row = state.meta_mgr.csv_bank[fx.SYS_VOLUMES]
    for library, expected in (('Oxford', []), ('JTS', [f'/api/nli_image_by_sysid/{fx.SYS_VOLUMES}?page=0'])):
        monkeypatch.setitem(row, 'library_code', library)
        with _client(pool) as client:
            record = client.get(f'/manuscript/{fx.SYS_VOLUMES}')
            page = client.get(page_path(fx.SYS_VOLUMES, fx.A1))
        assert _image_hrefs(page.text) == expected, library
        assert _image_hrefs(record.text)[:1] == expected, library


def test_a_locator_the_route_does_not_take_has_no_image_link():
    from web.transcription_page import page_image_href
    for uid in ('X_PAGE_3', '', 'IE801_P000000_FL811', 'IE801_P000001'):
        assert page_image_href(fx.SYS_VOLUMES, uid, library='CUL', volumes={'IE801'}) is None, uid


def test_a_manuscript_with_no_transcribed_pages_has_no_such_page(pool):
    with _client(pool) as client:
        page = client.get(page_path(fx.SYS_BARE, 'IE1_P000001_FL1'))
    assert page.status_code == 404
    assert 'The manuscript has no transcribed pages.' in visible(page.text)


@pytest.mark.parametrize('sys_id', ['990000009990205171', 'abc', '970000000010205171'])
def test_an_unknown_manuscript_is_404(pool, events, sys_id):
    with _client(pool) as client:
        page = client.get(page_path(sys_id, fx.A1))
    assert page.status_code == 404
    assert 'No such manuscript' in visible(page.text)
    assert [e['properties']['outcome'] for e in events.drain()] == ['unknown_sys_id']


def test_a_read_that_times_out_is_504(monkeypatch, pool, events):
    searcher = fx.install_pages(monkeypatch)
    real = searcher.get_browse_page_by_fl

    def slow(*args, **kwargs):
        time.sleep(0.6)
        return real(*args, **kwargs)

    monkeypatch.setattr(searcher, 'get_browse_page_by_fl', slow, raising=False)
    monkeypatch.setenv('SEARCH_API_BROWSE_CORE_TIMEOUT', '0.1')
    monkeypatch.setenv('SEARCH_API_BROWSE_CORE_WARMUP_TIMEOUT', '0.1')
    with _client(pool) as client:
        page = client.get(page_path(fx.SYS_VOLUMES, fx.A1))
    assert page.status_code == 504
    assert UNREAD_PAGE in visible(page.text)
    assert 'VOLUME A' not in page.text
    assert [e['properties']['outcome'] for e in events.drain()] == ['timeout']


def test_the_catalogue_still_loading_is_503(monkeypatch, pool):
    fx.install_pages(monkeypatch, loaded=False)
    with _client(pool) as client:
        page = client.get(page_path(fx.SYS_VOLUMES, fx.A1))
    assert page.status_code == 503 and page.headers['retry-after']


# ---------------------------------------------------------------- hostile text

def test_hostile_text_comes_back_as_text(pool):
    with _client(pool) as client:
        page = client.get(page_path(fx.SYS, fx.P1))
        in_path = client.get(f'/manuscript/{fx.SYS}/page/%3Ci%20id%3Dprobe%3E')
        in_sys_id = client.get('/manuscript/%3Ci%20id%3Dprobe%3E/page/IE1_P000001_FL1')
    assert page.status_code == 200 and (in_path.status_code, in_sys_id.status_code) == (404, 404)
    for response in (page, in_path, in_sys_id):
        assert fx.PROBE not in response.text
        _, tags = element_text(response.text)
        assert not any(attrs.get('id') == 'probe' for _, attrs in tags)
    assert fx.HOSTILE in visible(page.text)
    assert element_text(page.text)[0] == fx.TEXTS[fx.P1]
    assert '&amp;amp;' in page.text   # the text's own "&amp;" is shown as those five characters


# ---------------------------------------------------------------- the counters

def _spy(monkeypatch, owner, name, spent, key):
    real = getattr(owner, name).check
    monkeypatch.setattr(getattr(owner, name), 'check',
                        lambda caller: (spent[key].append(caller), real(caller)))


def test_a_page_request_and_an_api_browse_call_spend_the_same_counters_once_each(monkeypatch, pool):
    from web import manuscript_limits, search_api
    spent = {'minute': [], 'day': [], 'details_minute': [], 'details_day': []}
    _spy(monkeypatch, search_api, '_browse_rate_limiter', spent, 'minute')
    _spy(monkeypatch, search_api, '_daily_budget', spent, 'day')
    _spy(monkeypatch, manuscript_limits, 'MINUTE_LIMITER', spent, 'details_minute')
    _spy(monkeypatch, manuscript_limits, 'DAILY_BUDGET', spent, 'details_day')
    with _client(pool) as client:
        assert client.get('/api/browse', params={'sys_id': fx.SYS, 'uid': fx.P1}).status_code == 200
        assert (len(spent['minute']), len(spent['day'])) == (1, 1)
        assert client.get(page_path(fx.SYS, fx.P1)).status_code == 200
        assert (len(spent['minute']), len(spent['day'])) == (2, 2)
        assert client.get(page_path(fx.SYS, 'IE1_P000001_FL1')).status_code == 404
        assert (len(spent['minute']), len(spent['day'])) == (3, 3)
        assert client.get(page_path('990000009990205171', fx.P1)).status_code == 404
        assert (len(spent['minute']), len(spent['day'])) == (4, 4)
    assert spent['minute'] == spent['day']
    assert spent['details_minute'] == spent['details_day'] == []


def test_the_daily_budget_is_shared_with_the_api(monkeypatch, pool):
    monkeypatch.setenv('SEARCH_API_DAILY_LIMIT', '2')
    with _client(pool) as client:
        assert client.get('/api/browse', params={'sys_id': fx.SYS, 'uid': fx.P1}).status_code == 200
        assert client.get(page_path(fx.SYS, fx.P1)).status_code == 200
        refused = client.get(page_path(fx.SYS, fx.P1))
        api_refused = client.get('/api/browse', params={'sys_id': fx.SYS, 'uid': fx.P1})
    assert refused.status_code == 429 and 'Daily request budget for this address reached' in refused.text
    assert refused.headers['cache-control'] == 'no-store' and int(refused.headers['retry-after']) >= 1
    assert api_refused.json()['error']['code'] == 'daily_limit_reached'


def test_the_browse_limiter_is_shared_with_the_api(monkeypatch, pool):
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '1')
    with _client(pool) as client:
        assert client.get(page_path(fx.SYS, fx.P1)).status_code == 200
        api_refused = client.get('/api/browse', params={'sys_id': fx.SYS, 'uid': fx.P1})
        refused = client.get(page_path(fx.SYS, fx.P1))
    assert api_refused.json()['error']['code'] == 'rate_limited'
    assert refused.status_code == 429 and 'Too many requests' in visible(refused.text)


# ---------------------------------------------------------------- the record page links them

def test_the_record_page_links_each_transcribed_page_to_its_page(pool):
    with _client(pool) as client:
        record = client.get(f'/manuscript/{fx.SYS}')
    assert record.status_code == 200
    for uid in (fx.P1, fx.P2):
        assert f'href="{page_path(fx.SYS, uid)}"' in record.text
    # A locator the page route does not take is not linked to a page that would be 404.
    assert f'{page_path(fx.SYS, "X_PAGE_3")}' not in record.text
