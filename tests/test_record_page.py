# -*- coding: utf-8 -*-
"""The plain record page: /manuscript/<sys_id> and /manuscript?shelfmark=<text> (AI traffic PR 3a).

Every outcome is asserted by its status and its words; the shelfmark fixtures also assert how
each input matched (web/services.py::resolve_shelfmark), not only how many records came back.
The sidecars are small real SQLite files read by the real services (tests/record_page_fixture.py).
"""
from __future__ import annotations

import asyncio
import re
import threading
import time
from html.parser import HTMLParser

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import shared.shelfmark_bridge as bridge
from tests import record_page_fixture as fx
from tests.mcp_events import CapturedEvents
from web.state import state

NO_DATE = 'The catalogue records give no date of copying.'
UNREAD = 'Could not be read just now.'
NO_EXACT = 'No manuscript has exactly this shelfmark.'


class _Visible(HTMLParser):
    """The page's visible text: everything outside <script>, <style> and <head>."""

    def __init__(self):
        super().__init__()
        self.parts, self._skip = [], 0

    def handle_starttag(self, tag, attrs):
        if tag in ('script', 'style', 'head'):
            self._skip += 1

    def handle_endtag(self, tag):
        if tag in ('script', 'style', 'head'):
            self._skip -= 1

    def handle_data(self, data):
        if not self._skip:
            self.parts.append(data)


def visible(html):
    parser = _Visible()
    parser.feed(html)
    return re.sub(r'\s+', ' ', ' '.join(parser.parts))


@pytest.fixture(autouse=True)
def _no_bridge(monkeypatch):
    # The CUDL alias index is process-global and may hold the real corpus.
    monkeypatch.setattr(bridge, 'lookup_cudl', lambda text: None)


@pytest.fixture
def events(monkeypatch):
    captured = CapturedEvents()
    monkeypatch.setattr('web.api_hardening._event_queue', captured)
    monkeypatch.setattr('web.api_hardening._should_sample', lambda: True)
    return captured


@pytest.fixture
def catalogue(monkeypatch):
    mm = fx.manager()
    monkeypatch.setattr(state, 'meta_mgr', mm)
    monkeypatch.setattr(state, 'searcher', fx.searcher())
    return mm


@pytest.fixture
def sidecars(monkeypatch, tmp_path):
    return fx.install_sidecars(monkeypatch, tmp_path)


@pytest.fixture
def pool():
    from web.record_page import RecordPool
    p = RecordPool(places=12)
    yield p
    p.shutdown()


def _client(pool=None, **kwargs):
    from web.record_page import register_record_routes
    app = FastAPI()
    register_record_routes(app, pool=pool, **kwargs)
    return TestClient(app, base_url='http://127.0.0.1:8081')


# ---------------------------------------------------------------- how a shelfmark matched

def test_resolve_shelfmark_says_how_each_input_matched(catalogue):
    from web.services import resolve_shelfmark
    exact = resolve_shelfmark('T-S 12.123')
    assert (exact.kind, [m.sys_id for m in exact.manuscripts], exact.total) == ('exact', [fx.SYS_DATED], 1)
    form = resolve_shelfmark('Cambridge University Library, Ms. T-S K 08.026')
    assert (form.kind, [m.sys_id for m in form.manuscripts]) == ('catalogue_form', ['990000000080205171'])
    several = resolve_shelfmark('T-S AS 99.1')
    assert several.kind == 'exact' and several.total == 2
    assert sorted(m.sys_id for m in several.manuscripts) == ['990000000050205171', '990000000060205171']
    lone = resolve_shelfmark('ZZ 12.3')
    assert (lone.kind, [m.sys_id for m in lone.manuscripts]) == ('suggestions', ['990000000070205171'])
    none = resolve_shelfmark('QQ 999')
    assert (none.kind, none.manuscripts, none.total) == ('none', [], 0)


def test_the_count_is_the_full_count_not_the_cut_list(catalogue):
    """One shown out of two is still two manuscripts, never one to open."""
    from web.services import resolve_shelfmark
    cut = resolve_shelfmark('T-S AS 99.1', limit=1)
    assert (cut.kind, len(cut.manuscripts), cut.total) == ('exact', 1, 2)


def test_a_manuscript_known_only_from_the_nli_cache_is_never_offered(catalogue, sidecars, pool):
    """The resolver's index also holds the NLI cache's shelfmarks. A manuscript found only
    there has no catalogue row, so its record page would be 404: the lookup must not redirect
    to it, nor list it (review on PR #164)."""
    from web.services import resolve_shelfmark
    cached_only = '990000000110205171'
    catalogue.nli_cache = {cached_only: {'shelfmark': 'T-S 77.77', 'title': 'Only in the NLI cache'}}
    assert cached_only not in catalogue.csv_bank
    match = resolve_shelfmark('T-S 77.77')
    assert cached_only not in [m.sys_id for m in match.manuscripts]
    assert (match.kind, match.total) == ('none', 0)
    with _client(pool) as client:
        response = client.get('/manuscript', params={'shelfmark': 'T-S 77.77'}, follow_redirects=False)
        suggested = client.get('/manuscript', params={'shelfmark': 'T-S 77.7'}, follow_redirects=False)
    assert response.status_code == 404 and NO_EXACT in visible(response.text)
    for page in (response, suggested):
        assert f'/manuscript/{cached_only}' not in page.text


def test_cached_only_hits_never_crowd_catalogue_records_out_of_the_limit(catalogue):
    """The resolver cuts its answer at the limit before the NLI-cache-only hits are dropped:
    they must not fill the cut and push the catalogue's own records out, nor stay in the
    count (second review on PR #164)."""
    from web.services import resolve_shelfmark
    catalogue.nli_cache = {
        '990000000120205171': {'shelfmark': 'T-S AS 99.1', 'title': 'A cached-only record'},
        '990000000130205171': {'shelfmark': 'ZZ 12.30', 'title': 'A cached-only suggestion'},
    }
    several = resolve_shelfmark('T-S AS 99.1', limit=1)
    assert (several.kind, several.total) == ('exact', 2)
    assert [m.sys_id for m in several.manuscripts] == ['990000000050205171']
    similar = resolve_shelfmark('ZZ 12.3', limit=1)
    assert (similar.kind, [m.sys_id for m in similar.manuscripts]) == ('suggestions', ['990000000070205171'])


def test_search_by_shelfmark_still_opens_a_lone_suggestion(catalogue):
    """Browse's own lookup keeps its behaviour: a lone suggestion counts as exact there."""
    from web.services import GenizahService
    found, exact = GenizahService().search_by_shelfmark('ZZ 12.3')
    assert exact is True and [m.sys_id for m in found] == ['990000000070205171']


# ---------------------------------------------------------------- the outcomes table

def test_one_manuscript_redirects_to_its_record(catalogue, sidecars, pool, events):
    with _client(pool) as client:
        response = client.get('/manuscript', params={'shelfmark': 'T-S 12.123'}, follow_redirects=False)
    assert response.status_code == 302
    assert response.headers['location'] == f'/manuscript/{fx.SYS_DATED}'
    [event] = events.drain()
    props = event['properties']
    assert (props['outcome'], props['shelfmark_match']) == ('redirect', 'exact')


def test_a_catalogue_form_redirects_too(catalogue, sidecars, pool, events):
    with _client(pool) as client:
        response = client.get('/manuscript', params={'shelfmark': 'Cambridge University Library, Ms. T-S K 08.026'},
                              follow_redirects=False)
    assert response.status_code == 302
    assert response.headers['location'] == '/manuscript/990000000080205171'
    assert events.drain()[0]['properties']['shelfmark_match'] == 'catalogue_form'


def test_several_manuscripts_answer_200_with_every_candidate(catalogue, sidecars, pool, events):
    with _client(pool) as client:
        response = client.get('/manuscript', params={'shelfmark': 'T-S AS 99.1'})
    assert response.status_code == 200
    text = visible(response.text)
    assert '2 manuscripts have this shelfmark.' in text
    for sys_id, title in (('990000000050205171', 'First of two'), ('990000000060205171', 'Second of two')):
        assert f'href="/manuscript/{sys_id}"' in response.text
        assert title in text
    assert 'Cambridge University Library' in text
    props = events.drain()[0]['properties']
    assert (props['outcome'], props['shelfmark_match']) == ('candidates', 'exact')


def test_a_lone_suggestion_is_listed_never_opened(catalogue, sidecars, pool, events):
    with _client(pool) as client:
        response = client.get('/manuscript', params={'shelfmark': 'ZZ 12.3'}, follow_redirects=False)
    assert response.status_code == 404
    text = visible(response.text)
    assert NO_EXACT in text
    assert 'ZZ 12.34' in text and 'href="/manuscript/990000000070205171"' in response.text
    props = events.drain()[0]['properties']
    assert (props['outcome'], props['shelfmark_match']) == ('suggestions', 'none')


def test_nothing_found_says_so_and_how_to_search(catalogue, sidecars, pool, events):
    with _client(pool) as client:
        response = client.get('/manuscript', params={'shelfmark': 'QQ 999'})
    assert response.status_code == 404
    text = visible(response.text)
    assert NO_EXACT in text
    assert 'href="/search"' in response.text
    assert "search_mode" in text and 'shelfmark' in text
    props = events.drain()[0]['properties']
    assert (props['outcome'], props['shelfmark_match']) == ('not_found', 'none')


def test_an_unknown_sys_id_is_404(catalogue, sidecars, pool, events):
    with _client(pool) as client:
        missing = client.get('/manuscript/990000009990205171')
    assert missing.status_code == 404
    assert 'The catalogue has no manuscript with the system number 990000009990205171.' in visible(missing.text)
    outcomes = [e['properties']['outcome'] for e in events.drain()]
    assert outcomes == ['unknown_sys_id']


# ---------------------------------------------------------------- a shelfmark in the path

def _lookup(shelfmark):
    from urllib.parse import quote
    return '/manuscript?shelfmark=' + quote(shelfmark, safe='')


@pytest.mark.parametrize('path,shelfmark', [
    ('/manuscript/ARAB-YEVR%20260', 'ARAB-YEVR 260'),
    ('/manuscript/L-G%20Bib.VII.37', 'L-G Bib.VII.37'),
    ('/manuscript/T-S 12.123', 'T-S 12.123'),
    # A slash inside the shelfmark, sent encoded or not, is part of the shelfmark.
    ('/manuscript/L-G%20Bib.%202%2F34', 'L-G Bib. 2/34'),
    ('/manuscript/L-G Bib. 2/34', 'L-G Bib. 2/34'),
    # Digits first are a system number only in the corpus's own form (99...): these are shelfmarks.
    ('/manuscript/3381/49', '3381/49'),
    ('/manuscript/151%2F2', '151/2'),
    ('/manuscript/12345', '12345'),
])
def test_a_shelfmark_in_the_path_redirects_to_its_lookup(catalogue, sidecars, pool, events, path, shelfmark):
    """Agents put a shelfmark where the system number goes; it was a 404 "No such manuscript"."""
    with _client(pool) as client:
        response = client.get(path, follow_redirects=False)
    assert response.status_code == 307, (path, response.status_code, response.text[:200])
    assert response.headers['location'] == _lookup(shelfmark)
    assert response.headers['cache-control'] == 'no-store'
    # A slash makes it an address of more than one segment, answered by a route that counts nothing.
    outcomes = [e['properties']['outcome'] for e in events.drain()]
    assert outcomes == ([] if '/' in shelfmark else ['shelfmark_in_path'])


def test_a_shelfmark_in_the_path_lands_on_its_record(catalogue, sidecars, pool):
    with _client(pool) as client:
        response = client.get('/manuscript/L-G%20Bib.VI.26')
    assert response.status_code == 200
    assert str(response.url).endswith(f'/manuscript/{fx.SYS}')
    assert 'L-G Bib.VI.26' in visible(response.text)


@pytest.mark.parametrize('path,target', [
    (f'/manuscripts/{fx.SYS}', f'/manuscript/{fx.SYS}'),
    (f'/manuscripts/{fx.SYS}/text', f'/manuscript/{fx.SYS}/text'),
    (f'/manuscripts/{fx.SYS}/page/IE1_P1_FL1', f'/manuscript/{fx.SYS}/page/IE1_P1_FL1'),
    ('/manuscripts/ARAB-YEVR%20260', _lookup('ARAB-YEVR 260')),
    ('/manuscripts/4028/50', _lookup('4028/50')),
    ('/manuscripts?q=L-G%20Bib.VII.37', _lookup('L-G Bib.VII.37')),
    ('/manuscripts?search=L-G%20Bib.%20V%2037', _lookup('L-G Bib. V 37')),
    (f'/manuscripts?sys_id={fx.SYS}', f'/manuscript/{fx.SYS}'),
    ('/manuscripts', '/manuscript'),
    (f'/manuscript/{fx.SYS}/', f'/manuscript/{fx.SYS}'),
])
def test_a_guessed_record_address_redirects_to_the_record_page(catalogue, pool, path, target):
    with _client(pool) as client:
        response = client.get(path, follow_redirects=False)
    assert response.status_code == 307, (path, response.status_code, response.text[:200])
    assert response.headers['location'] == target


@pytest.mark.parametrize('path', [
    f'/manuscript/{fx.SYS}/pages', f'/manuscript/{fx.SYS}/page/IE1/more', f'/manuscripts/{fx.SYS}/pages'])
def test_a_system_number_with_an_unknown_rest_is_still_404(catalogue, pool, path):
    """Never a redirect to an address the record does not have, and never a loop."""
    with _client(pool) as client:
        response = client.get(path, follow_redirects=False)
    assert response.status_code == 404


def test_an_address_without_a_shelfmark_says_what_to_send(catalogue, pool):
    with _client(pool) as client:
        response = client.get('/manuscript')
    assert response.status_code == 400
    assert '/manuscript?shelfmark=' in visible(response.text)


# ---------------------------------------------------------------- still loading

class _HalfReadFile:
    """libraries.csv that stops after its first rows until released: the real loader is
    left really half read, with the requested row already in csv_bank."""

    def __init__(self, lines, stop_after, release):
        self._lines, self._stop_after, self._release = lines, stop_after, release
        self.reached = threading.Event()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def __iter__(self):
        for i, line in enumerate(self._lines):
            if i == self._stop_after:
                self.reached.set()
                self._release.wait(30)
            yield line


def test_both_routes_answer_503_while_the_catalogue_is_half_read(monkeypatch, tmp_path, sidecars, pool):
    import shared.metadata_manager as metadata_manager
    import shared.shelfmark_bridge as shelfmark_bridge
    from shared.config import Config
    lines = ['system_number,oxford_part_id,call_numbers,library_code,a,b,c,titles\n',
             f'{fx.SYS_DATED},,T-S 12.123,CUL,,,,A dated letter\n',
             f'{fx.SYS},,L-G Bib.VI.26,CUL,,,,Bible\n',
             '990000000990205171,,T-S 1.1,CUL,,,,Last\n']
    release = threading.Event()
    half = _HalfReadFile(lines, stop_after=3, release=release)
    csv_path = tmp_path / 'libraries.csv'
    csv_path.write_text(''.join(lines), encoding='utf-8')
    monkeypatch.setattr(Config, 'LIBRARIES_CSV', str(csv_path))
    monkeypatch.setattr(metadata_manager, 'open', lambda *a, **k: half, raising=False)
    monkeypatch.setattr(shelfmark_bridge, 'defer_alias_index', lambda getter: None)
    mm = fx.manager(rows={}, loaded=False)
    monkeypatch.setattr(state, 'meta_mgr', mm)
    monkeypatch.setattr(state, 'searcher', fx.searcher())
    loader = threading.Thread(target=mm.load_catalogue_now, daemon=True)
    loader.start()
    try:
        assert half.reached.wait(10)
        assert fx.SYS_DATED in mm.csv_bank and not mm.catalogue_loaded()
        with _client(pool) as client:
            record = client.get(f'/manuscript/{fx.SYS_DATED}')
            lookup = client.get('/manuscript', params={'shelfmark': 'T-S 12.123'}, follow_redirects=False)
        for response in (record, lookup):
            assert response.status_code == 503
            assert int(response.headers['Retry-After']) >= 1
            assert 'The catalogue is still loading.' in visible(response.text)
    finally:
        release.set()
        loader.join(10)
    assert mm.catalogue_loaded()
    with _client(pool) as client:
        assert client.get(f'/manuscript/{fx.SYS_DATED}').status_code == 200


# ---------------------------------------------------------------- the record

def test_the_record_shows_every_part_as_visible_text(catalogue, sidecars, pool, events):
    with _client(pool) as client:
        response = client.get(f'/manuscript/{fx.SYS}')
    assert response.status_code == 200
    assert '<script' not in response.text.lower()
    text = visible(response.text)
    for fact in (fx.SYS, 'L-G Bib.VI.26', 'Ms. Bib. VI 26', 'Bible [Text]', 'Cambridge University Library',
                 'Bible: Texts', 'Vellum', 'Babylonian', '23.3', 'Rubbed',
                 'CUL Genizah Research Unit (10/2015) Catalog', 'Davis II Catalog',
                 'Simple Babylonian vocalisation.', '1 column; 31 lines',
                 'Psalms 44:5', 'Kahle, Paul', NO_DATE, '1r', '1v'):
        assert fact in text, fact
    assert f'href="/browse?sys_id={fx.SYS}"' in response.text
    assert UNREAD not in text
    assert events.drain()[0]['properties']['record_complete'] is True


def test_pages_and_images_are_two_lists_and_only_a_page_locator_gives_an_image(catalogue, sidecars, pool):
    with _client(pool) as client:
        html = client.get(f'/manuscript/{fx.SYS}').text
    text = visible(html)
    assert '3 transcribed pages' in text and '2 images are recorded' in text
    for uid in ('IE168653005_P000001_FL168653008', 'IE168653005_P000002_FL168653009', 'X_PAGE_3'):
        assert uid in text
    # The image at the place each locator names (its P number in its volume), as Browse asks for
    # it -- never by the locator's FL id, which NLI may have renumbered (tests/test_record_page_text.py).
    assert (f'href="/api/nli_image_by_sysid/{fx.SYS}?page=0"' in html
            and f'href="/api/nli_image_by_sysid/{fx.SYS}?page=1"' in html)
    assert '/api/nli_image/' not in html
    # Two image links: one for each page whose own locator names its place, none worked out
    # from a position in another list (the third page and the recorded images get none).
    assert html.count('href="/api/nli_image_by_sysid/') == 2
    pages = html[html.index('id="pages"'):html.index('</section>', html.index('id="pages"'))]
    images = html[html.index('id="images"'):html.index('</section>', html.index('id="images"'))]
    assert '/api/nli_image' not in images
    assert 'IE168653005_P' not in images and '1r' not in pages


def test_the_dated_record_shows_its_date_and_not_the_sentence(catalogue, sidecars, pool):
    with _client(pool) as client:
        text = visible(client.get(f'/manuscript/{fx.SYS_DATED}').text)
    assert '1150' in text and 'Fustat' in text
    assert NO_DATE not in text
    # Its PGP document: the one get_document_for_fragment selects, without its transcription.
    assert 'A merchant writes about pepper.' in text and '5 Elul 1150' in text
    assert 'THE TRANSCRIPTION TEXT' not in text and 'EDITION TEXT' not in text
    assert 'S. D. Goitein' in text


MIDRASH = ('Transcription: automatic (MiDRASH)',
           'Data Source: MiDRASH Automatic Transcriptions (Stoekl Ben Ezra et al., 2025)',
           'Dataset: https://doi.org/10.5281/zenodo.17734473')


def _section(html, name):
    start = html.index(f'id="{name}"')
    return visible(html[start:html.index('</section>', start)])


def test_the_transcribed_pages_credit_midrash(catalogue, sidecars, pool):
    """The search index's texts are the MiDRASH automatic transcriptions: listed, they are
    credited as every surface credits them (shared/transcription_credits.py)."""
    with _client(pool) as client:
        listed = client.get(f'/manuscript/{fx.SYS}').text
        no_pages = client.get(f'/manuscript/{fx.SYS_BARE}').text
    pages = _section(listed, 'pages')
    for line in MIDRASH:
        assert line in pages, line
    assert 'Citation: Stoekl Ben Ezra, D., Bambaci, L.' in pages
    assert 'href="https://doi.org/10.5281/zenodo.17734473"' in listed
    for line in MIDRASH:
        assert line not in visible(no_pages)   # no pages listed, no transcription to credit


def test_unread_pages_credit_nobody(monkeypatch, catalogue, sidecars, pool):
    monkeypatch.setattr(state, 'searcher', None)
    with _client(pool) as client:
        text = visible(client.get(f'/manuscript/{fx.SYS}').text)
    assert 'MiDRASH' not in text


def test_pgp_and_fgp_editions_carry_their_proper_credit(catalogue, sidecars, pool):
    """Each edition or translation is credited as the version chooser credits it: the
    provider's heading, then the scholar or the FGP credit, and PGP's own address."""
    with _client(pool) as client:
        html = client.get(f'/manuscript/{fx.SYS_DATED}').text
    editions = _section(html, 'editions')
    assert 'Transcription: Princeton Geniza Project' in editions
    assert 'S. D. Goitein' in editions
    assert 'Available at https://geniza.princeton.edu/en/documents/4321/' in editions
    assert 'Translation into English' in editions and 'A. Translator' in editions
    assert 'Transcription: Friedberg Genizah Project' in editions and 'Edited by FGP editor E.' in editions
    assert 'Translation into Hebrew' in editions and 'Translated by FGP translator T.' in editions
    assert 'MiDRASH' not in editions
    for text in ('EDITION TEXT', 'TRANSLATION TEXT', 'FGP TEXT'):
        assert text not in visible(html)   # credits only, never the texts


def test_a_failed_pgp_address_lookup_leaves_the_editions_unread(monkeypatch, tmp_path, catalogue, pool):
    """The PGP sources are read, but the lookup of their documents' addresses fails in the
    database (no documents table): the credits would be incomplete, so the part is unread
    rather than listed without its addresses (third review on PR #164)."""
    fx.install_sidecars(monkeypatch, tmp_path, pgp_drop=('documents',))
    with _client(pool) as client:
        html = client.get(f'/manuscript/{fx.SYS_DATED}').text
    editions = _section(html, 'editions')
    assert 'Princeton Geniza Project editions: ' + UNREAD in editions
    assert 'S. D. Goitein' not in editions
    assert 'Edited by FGP editor E.' in editions   # FGP's own part was read


def test_a_placeholder_date_read_through_the_real_reader_is_no_date(catalogue, sidecars, pool):
    with _client(pool) as client:
        text = visible(client.get(f'/manuscript/{fx.SYS_PLACEHOLDER}').text)
    assert NO_DATE in text
    assert '-99' not in text


def test_a_failed_read_is_unread_not_absent(monkeypatch, tmp_path, catalogue, pool, events):
    """The catalogue table is missing, so its query raises sqlite3.OperationalError inside the
    database call. The part says so, the no-date sentence is absent, the rest is there."""
    fx.install_sidecars(monkeypatch, tmp_path, fjms_drop=('catalog',))
    with _client(pool) as client:
        response = client.get(f'/manuscript/{fx.SYS}')
    assert response.status_code == 200
    text = visible(response.text)
    assert UNREAD in text
    assert NO_DATE not in text
    for fact in ('L-G Bib.VI.26', 'Bible: Texts', 'Kahle, Paul', '1r', 'IE168653005_P000001_FL168653008'):
        assert fact in text, fact
    assert events.drain()[0]['properties']['record_complete'] is False


def test_a_failed_image_read_is_unread(monkeypatch, tmp_path, catalogue, pool):
    fx.install_sidecars(monkeypatch, tmp_path, nli_drop=('nli_images',))
    with _client(pool) as client:
        text = visible(client.get(f'/manuscript/{fx.SYS}').text)
    images = text[text.index('Images recorded'):]
    assert UNREAD in images
    assert NO_DATE in text  # the catalogue itself was read


def test_a_record_in_no_sidecar_is_still_a_page(catalogue, sidecars, pool):
    with _client(pool) as client:
        response = client.get(f'/manuscript/{fx.SYS_BARE}')
    assert response.status_code == 200
    text = visible(response.text)
    assert 'ENA 2554.1' in text
    assert 'No transcribed pages' in text


def test_the_page_is_not_cached_not_indexed_and_points_to_browse(catalogue, sidecars, pool):
    with _client(pool) as client:
        record = client.get(f'/manuscript/{fx.SYS}')
        lookup = client.get('/manuscript', params={'shelfmark': 'QQ 999'})
    for response in (record, lookup):
        assert response.headers['cache-control'] == 'no-store'
        assert 'noindex' in response.headers['x-robots-tag']
        assert response.headers['content-type'].startswith('text/html')
    assert (f'<link rel="canonical" href="https://genizahsearch.com/browse?sys_id={fx.SYS}">'
            in record.text)


def test_the_record_links_onward_with_exact_parameters(catalogue, sidecars, pool, monkeypatch):
    import web.record_page as record_page
    monkeypatch.setattr(record_page, 'mcp_enabled', lambda: True)
    with _client(pool) as client:
        html = client.get(f'/manuscript/{fx.SYS}').text
    assert f'/api/browse?sys_id={fx.SYS}&amp;uid=IE168653005_P000001_FL168653008' in html
    assert f'/api/chatgpt/manuscript-details?sys_id={fx.SYS}&amp;section=fjms_catalog' in html
    assert 'https://genizahsearch.com/mcp' in html


# ---------------------------------------------------------------- where each part comes from

NLI_LINE = ("From the National Library of Israel's catalogue: the system number, shelfmark, "
            "call numbers and title.")
FGP_LINE = "From the Friedberg Genizah Project's catalogue database."
COPIES = ('These are copies, each made at its own time, and a source may have changed since. '
          'For the current record, check the source itself: the National Library of Israel, '
          'the Friedberg Genizah Project or the Princeton Geniza Project.')
KTIV = ('https://www.nli.org.il/he/discover/manuscripts/hebrew-manuscripts/itempage'
        '?vid=KTIV&amp;scope=KTIV&amp;docId=PNX_MANUSCRIPTS')
NLI_IIIF = 'https://iiif.nli.org.il/IIIFv21'


def _section_html(html, name):
    start = html.index(f'id="{name}"')
    return html[start:html.index('</section>', start)]


def test_each_part_names_where_it_comes_from(catalogue, sidecars, pool):
    """NLI's catalogue gives the identification (the title too); the Friedberg Genizah
    Project's database the domains, catalogue records, descriptions, full texts and
    bibliography; NLI's cross-reference the images. The page says so, part by part, and that
    each is a copy that may have changed since."""
    with _client(pool) as client:
        html = client.get(f'/manuscript/{fx.SYS}').text
    text = visible(html)
    assert COPIES in text and text.index(COPIES) < text.index('Identification')
    identification = _section_html(html, 'identification')
    assert NLI_LINE in visible(identification)
    assert f'href="{KTIV}{fx.SYS}"' in identification
    for name in ('domains', 'catalogue', 'descriptions', 'full-texts', 'bibliography'):
        assert FGP_LINE in _section(html, name), name
    for name in ('identification', 'document', 'editions', 'pages', 'images', 'links'):
        assert FGP_LINE not in _section(html, name), name
    assert "recorded for this manuscript in the National Library of Israel's cross-reference" in _section(html, 'images')
    assert 'the library cross-reference' not in text


def test_an_unread_part_still_names_its_source(monkeypatch, tmp_path, catalogue, pool):
    fx.install_sidecars(monkeypatch, tmp_path, fjms_drop=('catalog',))
    with _client(pool) as client:
        html = client.get(f'/manuscript/{fx.SYS}').text
    catalogue_part = _section(html, 'catalogue')
    assert UNREAD in catalogue_part and FGP_LINE in catalogue_part


def test_the_record_links_nlis_marc_record_and_iiif_manifest(catalogue, sidecars, pool):
    with _client(pool) as client:
        links = _section_html(client.get(f'/manuscript/{fx.SYS}').text, 'links')
    assert ("The National Library of Israel's catalogue record, as MARC XML: "
            f'{NLI_IIIF}/marc/bib/{fx.SYS}') in visible(links)
    assert f'href="{NLI_IIIF}/marc/bib/{fx.SYS}"' in links
    assert ("The National Library of Israel's IIIF manifest of its images: "
            f'{NLI_IIIF}/DOCID/PNX_MANUSCRIPTS{fx.SYS}-1/manifest') in visible(links)
    assert links.count('/manifest"') == 1


def test_each_volume_has_its_own_manifest(monkeypatch, catalogue, sidecars, pool):
    import genizah_core
    volumes = [{'ie_id': 'IE168653005', 'suffix': 1, 'page_count': 2},
               {'ie_id': 'IE900000001', 'suffix': 2, 'page_count': 3}]
    real = genizah_core.get_volumes_for_sys_id
    monkeypatch.setattr(genizah_core, 'get_volumes_for_sys_id',
                        lambda sys_id: volumes if sys_id == fx.SYS else real(sys_id))
    with _client(pool) as client:
        links = visible(_section_html(client.get(f'/manuscript/{fx.SYS}').text, 'links'))
    for volume in volumes:
        assert ("The National Library of Israel's IIIF manifest of its images, volume "
                f"{volume['ie_id']}: {NLI_IIIF}/DOCID/PNX_MANUSCRIPTS{fx.SYS}-{volume['suffix']}/manifest") in links


SYNTHETIC = '990000038099000000'   # a synthetic number: metadata only, no NLI record


def test_a_synthetic_record_claims_nothing_from_nli(monkeypatch, catalogue, sidecars, pool):
    """libraries.csv holds 108 synthetic numbers (2026-11-28): NLI has no record, manifest or
    MARC for them, so the page neither credits NLI with their identification nor links NLI's
    files, nor an NLI image."""
    from shared.synthetic_sys_id import is_synthetic_sys_id
    from web.transcription_page import page_image_href
    assert is_synthetic_sys_id(SYNTHETIC)
    monkeypatch.setitem(catalogue.csv_bank, SYNTHETIC, dict(catalogue.csv_bank[fx.SYS]))
    with _client(pool) as client:
        synthetic = client.get(f'/manuscript/{SYNTHETIC}')
        corpus = client.get(f'/manuscript/{fx.SYS}')
    assert synthetic.status_code == 200 and 'L-G Bib.VI.26' in visible(synthetic.text)
    synthetic_all = synthetic.text + visible(synthetic.text)
    corpus_all = corpus.text + visible(corpus.text)
    for marker in (NLI_LINE, 'itempage?vid=KTIV', '/marc/bib/', '/manifest', 'nli_image_by_sysid'):
        assert marker not in synthetic_all, marker
        assert marker in corpus_all, marker     # the same row under a corpus number has each
    assert COPIES in visible(synthetic.text)
    assert page_image_href(SYNTHETIC, 'IE168653005_P000001_FL168653008', library='CUL',
                           volumes={'IE168653005'}) is None


def test_an_oxford_record_has_no_marc_link(monkeypatch, catalogue, sidecars, pool):
    """NLI's MARC address answered "Identifier does not exist in repository" for 3 of 5
    Oxford manuscripts checked (2026-11-28); its manifest answered for each."""
    monkeypatch.setitem(catalogue.csv_bank[fx.SYS], 'library_code', 'Oxford')
    with _client(pool) as client:
        links = _section_html(client.get(f'/manuscript/{fx.SYS}').text, 'links')
    assert '/marc/bib/' not in links
    assert f'{NLI_IIIF}/DOCID/PNX_MANUSCRIPTS{fx.SYS}-1/manifest' in links


# ---------------------------------------------------------------- the deadline and the pool

def test_a_slow_read_misses_the_deadline_and_keeps_its_place(monkeypatch, catalogue, sidecars):
    """A read that sleeps two seconds: the page comes inside the limit with that part unread,
    and the pool still counts the read as running. Then, with every place taken, a further
    request gets its page within the deadline, its parts unread."""
    import shared.manuscript_record as manuscript_record
    from web.record_page import RECORD_DEADLINE_SECONDS, RecordPool
    gate = threading.Event()
    real = manuscript_record.read_domains

    def slow_domains(sys_id):
        gate.wait(2)
        return real(sys_id)

    monkeypatch.setattr(manuscript_record, 'read_domains', slow_domains)
    pool = RecordPool(places=len(manuscript_record.PART_NAMES))
    try:
        with _client(pool) as client:
            started = time.monotonic()
            first = client.get(f'/manuscript/{fx.SYS}')
            took = time.monotonic() - started
            assert first.status_code == 200
            assert took < RECORD_DEADLINE_SECONDS + 0.5, took
            text = visible(first.text)
            assert text.count(UNREAD) == 1 and 'Vellum' in text
            assert pool.running >= 1   # the sleeping read still holds its place
            for _ in range(150):       # ...until it really ends
                if pool.running == 0:
                    break
                time.sleep(0.02)
            assert pool.running == 0

            # Take every place with calls that outlive their own deadline.
            hold = threading.Event()

            async def occupy(n):
                await asyncio.gather(*(pool.call(hold.wait, 5, deadline=time.monotonic() + 0.05)
                                       for _ in range(n)), return_exceptions=True)

            asyncio.run(occupy(pool.places - pool.running))
            assert pool.running == pool.places
            try:
                started = time.monotonic()
                second = client.get(f'/manuscript/{fx.SYS}')
                took = time.monotonic() - started
            finally:
                hold.set()
            assert second.status_code == 200
            assert took < RECORD_DEADLINE_SECONDS + 0.5, took
            text = visible(second.text)
            assert text.count(UNREAD) == len(manuscript_record.PART_NAMES)
            assert 'L-G Bib.VI.26' in text   # the catalogue's own facts come from memory
    finally:
        gate.set()
        pool.shutdown()


def test_a_place_is_given_back_only_when_the_call_ends():
    from web.record_page import PartUnread, RecordPool
    pool = RecordPool(places=1)
    gate = threading.Event()

    async def run():
        with pytest.raises(PartUnread) as late:
            await pool.call(gate.wait, 5, deadline=time.monotonic() + 0.2)
        assert late.value.reason == 'late'
        assert pool.running == 1
        with pytest.raises(PartUnread) as busy:
            await pool.call(lambda: 'never', deadline=time.monotonic() + 0.2)
        assert busy.value.reason == 'no_place'
        gate.set()
        for _ in range(50):
            if pool.running == 0:
                break
            await asyncio.sleep(0.02)
        assert pool.running == 0
        return await pool.call(lambda: 'ran', deadline=time.monotonic() + 1)

    try:
        assert asyncio.run(run()) == 'ran'
    finally:
        pool.shutdown()


# ---------------------------------------------------------------- escaping

@pytest.mark.parametrize('marker', ['"><i id=probe>', '</script><i id=probe>', fx.SYS + '"><i id=probe>'])
def test_hostile_text_never_comes_back_as_markup(catalogue, sidecars, pool, marker):
    from urllib.parse import quote
    with _client(pool) as client:
        in_path = client.get('/manuscript/' + quote(marker, safe=''))
        in_shelfmark = client.get('/manuscript', params={'shelfmark': marker})
    for response in (in_path, in_shelfmark):
        assert fx.PROBE not in response.text
    assert in_shelfmark.status_code == 404
    assert '&lt;i id=probe&gt;' in in_shelfmark.text   # shown, as text
    if '/' not in marker:   # a slash makes another path, which this route never sees
        assert in_path.status_code == 404 and '&lt;i id=probe&gt;' in in_path.text


def test_hostile_catalogue_text_comes_back_as_text(catalogue, sidecars, pool):
    with _client(pool) as client:
        response = client.get(f'/manuscript/{fx.SYS}')
    assert response.status_code == 200
    assert fx.PROBE not in response.text
    assert '&lt;/script&gt;&lt;i id=probe&gt;&quot;' in response.text
    assert 'Vellum' in visible(response.text)


# ---------------------------------------------------------------- registration and analytics

def test_init_api_routes_registers_the_two_routes():
    from web.api import init_api_routes
    app = FastAPI()
    init_api_routes(app_override=app)
    paths = {getattr(route, 'path', None) for route in app.routes}
    assert {'/manuscript', '/manuscript/{sys_id}'} <= paths


def test_capture_api_event_carries_the_three_new_properties(events):
    from web.api_hardening import capture_api_event
    capture_api_event(endpoint='manuscript', mode='record', latency_seconds=0.01, result_count=None,
                      status_code=200, error_code=None, client_ip='203.0.113.1',
                      outcome='record', shelfmark_match=None, record_complete=True)
    capture_api_event(endpoint='search', mode='text', latency_seconds=0.01, result_count=1,
                      status_code=200, error_code=None, client_ip='203.0.113.1')
    first, second = (e['properties'] for e in events.drain())
    assert (first['outcome'], first['shelfmark_match'], first['record_complete']) == ('record', None, True)
    assert (second['outcome'], second['shelfmark_match'], second['record_complete']) == (None, None, None)


def test_both_record_routes_report_the_callers_ua_family(catalogue, sidecars, pool, events):
    chatgpt = ('Mozilla/5.0 AppleWebKit/537.36 (KHTML, like Gecko); compatible; ChatGPT-User/1.0; '
               '+https://openai.com/bot')
    with _client(pool) as client:
        client.get(f'/manuscript/{fx.SYS}', headers={'User-Agent': chatgpt})
        client.get('/manuscript', params={'shelfmark': 'T-S 12.123'}, headers={'User-Agent': 'curl/8.7.1'},
                   follow_redirects=False)
    assert [(e['properties']['mode'], e['properties']['ua_family']) for e in events.drain()] == [
        ('record', 'chatgpt-user'), ('shelfmark', 'curl')]
