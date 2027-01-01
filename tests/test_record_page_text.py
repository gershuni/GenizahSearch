# -*- coding: utf-8 -*-
"""The plain page of one manuscript page: /manuscript/<sys_id>/page/<uid> (AI traffic PR 3e).

It shows every text of the page: the scholarly editions and translations the version chooser
offers for it (shared/page_texts.py), then the automatic transcription, which is the text
GET /api/browse answers for a page with no PGP transcription. The page is chosen by the real
web/services.py and search engine over a small browse map
(tests/record_page_fixture.py::install_pages); the sidecars are the record page's small real
SQLite files. The checks:

- the automatic text equals the API's text for the same page, and each text has its credit;
- every version is shown, in order; a text of a join, of a whole document, or a part of a
  longer text says so;
- a long text is cut at the most the API gives for one request (10,000 characters), and the
  page says so;
- an unknown locator is 404 with the number of transcribed pages, never another page; with two
  volumes that each have a page 1, each locator shows its own;
- the previous and next pages are the page list's neighbours;
- a page spends one /api/browse request for each text it shows, on the API's own counters;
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
CUT = ('The text is cut at 10,000 characters, the most the API gives in one request. '
       'Browse shows all of it.')
NO_PAGE = 'No such page'
UNREAD_PAGE = "This page's text could not be read just now."
MIDRASH_HEADING = 'Transcription: automatic (MiDRASH)'
PGP_HEADING = 'Transcription: Princeton Geniza Project'
FGP_HEADING = 'Transcription: Friedberg Genizah Project'
AUTOMATIC = 'text-automatic'
PGP_UNREAD = 'The Princeton Geniza Project editions and translations: Could not be read just now.'
FGP_UNREAD = 'The Friedberg Genizah Project editions and translations: Could not be read just now.'
WHOLE_DOCUMENT = 'This is the text of the whole document, not of this page alone.'
PART = 'This is the part of a longer text that is given for this page.'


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


def element_text(html, element_id=AUTOMATIC):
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
    assert 'L-G Bib.VI.26' in text and 'Page 1, volume IE168653005' in text
    assert f'<a href="/manuscript/{fx.SYS}">L-G Bib.VI.26</a> (system number {fx.SYS})' in page.text
    assert page.headers['cache-control'] == 'no-store'
    assert page.headers['x-robots-tag'] == 'noindex, noarchive'
    assert '<html lang="en">' in page.text and '<meta name="robots" content="noindex">' in page.text
    assert '<script' not in page.text
    props = events.drain()
    page_events = [e['properties'] for e in props if e['properties']['endpoint'] == 'manuscript']
    assert [(e['mode'], e['outcome'], e['status_code'], e['channel'], e['record_complete'])
            for e in page_events] == [('page', 'page', 200, 'page', True)]


def test_the_page_reports_the_callers_ua_family(pool, events):
    with _client(pool) as client:
        assert client.get(page_path(fx.SYS, fx.P1), headers={'User-Agent': 'curl/8.7.1'}).status_code == 200
    [event] = [e['properties'] for e in events.drain() if e['properties']['endpoint'] == 'manuscript']
    assert (event['mode'], event['ua_family']) == ('page', 'curl')


def test_unread_scholarly_texts_are_said(monkeypatch, pool, events):
    """When a provider's texts cannot be read, the page shows the others and says which could
    not be read; it never reads the failure as "no edition"."""
    def broken(*args, **kwargs):
        raise sqlite3.OperationalError('pgp.db is locked')

    monkeypatch.setattr('shared.page_texts.read_pgp_sources', broken)
    with _client(pool) as client:
        page = client.get(page_path(fx.SYS_DATED, fx.D1))
    text = visible(page.text)
    assert PGP_UNREAD in text and FGP_UNREAD not in text
    assert PGP_HEADING not in text and 'EDITION TEXT' not in text
    assert element_text(page.text, 'text-fgp-7')[0] == 'FGP TEXT'
    assert element_text(page.text)[0] == fx.TEXTS[fx.D1] and MIDRASH_HEADING in text
    [event] = [e['properties'] for e in events.drain() if e['properties']['endpoint'] == 'manuscript']
    assert (event['outcome'], event['record_complete']) == ('page', False)


def test_fgp_not_open_is_unread_and_fgp_switched_off_or_not_installed_is_no_texts(monkeypatch, tmp_path, pool):
    """Three states that all show no FGP text, and only one of them is a failure: a sidecar
    that is there and did not open. Where FGP is switched off, or its sidecar is not installed
    (the switch serves it only where the file is), it has no texts, and nothing is "unread"."""
    import shared.fgp_service as fgp_mod
    service = fgp_mod.get_fgp_service()
    monkeypatch.setattr(service, 'is_available', lambda: False, raising=False)
    with _client(pool) as client:
        monkeypatch.setattr(service, '_db_path', str(tmp_path / 'fjms.db'), raising=False)   # a file that is there
        closed = client.get(page_path(fx.SYS_DATED, fx.D1))
        monkeypatch.setattr(service, '_db_path', str(tmp_path / 'no-such.db'), raising=False)
        absent = client.get(page_path(fx.SYS_DATED, fx.D1))
        monkeypatch.undo()
    assert FGP_UNREAD in visible(closed.text) and PGP_HEADING in visible(closed.text)
    text = visible(absent.text)
    assert FGP_UNREAD not in text and FGP_HEADING not in text and 'FGP TEXT' not in absent.text
    assert PGP_HEADING in text


def test_fgp_switched_off_is_no_texts(monkeypatch, pool):
    monkeypatch.setenv('WEB_FGP_ENABLED', '0')
    with _client(pool) as client:
        off = client.get(page_path(fx.SYS_DATED, fx.D1))
    text = visible(off.text)
    assert FGP_UNREAD not in text and FGP_HEADING not in text and 'FGP TEXT' not in off.text
    assert PGP_HEADING in text


def test_a_page_of_another_manuscript_is_never_shown(monkeypatch, pool):
    """Should the page selection ever answer with the same locator in another manuscript, the
    route refuses it."""
    from web.services import get_service
    service = get_service()
    other = service.get_browse_page_by_fl('FL168653008', sys_id=fx.SYS)
    assert (other.uid, other.sys_id) == (fx.P1, fx.SYS)
    monkeypatch.setattr(service, 'get_browse_page_by_fl', lambda *a, **k: other)
    with _client(pool) as client:
        page = client.get(page_path(fx.SYS_VOLUMES, fx.P1))
    assert page.status_code == 404 and 'class="text"' not in page.text


def _texts(html):
    """(element id, its text) for every text block on the page, in order."""
    _, tags = element_text(html)
    ids = [attrs['id'] for tag, attrs in tags if tag == 'div' and attrs.get('class') == 'text']
    return [(element_id, element_text(html, element_id)[0]) for element_id in ids]


def test_every_version_is_shown_each_with_its_credit(pool, events):
    """The dated letter has a PGP edition and translation, an FGP edition and translation, and
    the automatic transcription: all five, the editions first, then the translations, then
    the automatic one, each under its own credit."""
    with _client(pool) as client:
        page = client.get(page_path(fx.SYS_DATED, fx.D1))
    assert page.status_code == 200
    assert _texts(page.text) == [
        ('text-pgp-1', 'EDITION TEXT'), ('text-fgp-7', 'FGP TEXT'),
        ('text-pgp-2', 'TRANSLATION TEXT'), ('text-fgp-8', 'FGP TRANSLATION TEXT'),
        (AUTOMATIC, fx.TEXTS[fx.D1])]
    text = visible(page.text)
    order = [PGP_HEADING, 'S. D. Goitein', 'Available at https://geniza.princeton.edu/en/documents/4321/',
             'EDITION TEXT', FGP_HEADING + ' [1r]', 'Edited by FGP editor E.', 'FGP TEXT',
             'Translation into English', 'A. Translator', 'TRANSLATION TEXT',
             'Translation into Hebrew', 'Translated by FGP translator T.', 'FGP TRANSLATION TEXT',
             MIDRASH_HEADING, fx.TEXTS[fx.D1]]
    # The list of the page's texts names each heading once, the automatic one last: the texts
    # themselves follow it.
    after_the_list = text.index(MIDRASH_HEADING) + 1
    places = [text.index(line, after_the_list) for line in order]
    assert places == sorted(places), list(zip(order, places))
    assert 'This page has 5 texts, each with its credit:' in text
    for element_id in ('text-pgp-1', 'text-fgp-7', 'text-pgp-2', 'text-fgp-8', AUTOMATIC):
        assert f'<a href="#{element_id}">' in page.text
    # One page, one fragment: nothing here is called a text of something larger.
    assert WHOLE_DOCUMENT not in text and PART not in text and 'fragments' not in text
    [event] = [e['properties'] for e in events.drain() if e['properties']['endpoint'] == 'manuscript']
    assert (event['outcome'], event['record_complete']) == ('page', True)


def test_the_versions_are_the_choosers_for_the_page(pool):
    """The page shows what Browse's version chooser offers for that page: the same rule
    (shared/fgp_service.py::filter_sources_for_page), asked the same way."""
    from shared.document_service import get_all_sources_for_fragment
    from shared.fgp_service import (
        filter_sources_for_page, get_fgp_sources_for_fragment, group_transcription_sources,
    )
    raw = get_all_sources_for_fragment(fx.SYS_DATED) + get_fgp_sources_for_fragment(fx.SYS_DATED)
    groups = group_transcription_sources(
        filter_sources_for_page([dict(s) for s in raw], 1, '', '', page_text=fx.TEXTS[fx.D1]))
    offered = sorted(s['content'] for name in groups for s in groups[name])
    with _client(pool) as client:
        page = client.get(page_path(fx.SYS_DATED, fx.D1))
    assert sorted(text for element_id, text in _texts(page.text) if element_id != AUTOMATIC) == offered


def _pgp(tmp_path, *statements):
    conn = sqlite3.connect(tmp_path / 'pgp.db')
    for statement, values in statements:
        conn.execute(statement, values)
    conn.commit()
    conn.close()


def test_the_text_of_a_join_names_its_fragments(tmp_path, pool):
    """PGP edits a document, and a document can be made of several fragments: its text is then
    not this fragment's alone. The page names them, in PGP's order: this manuscript, one with a
    record here (linked), and one the catalogue here does not have (named)."""
    _pgp(tmp_path,
         ("INSERT INTO document_fragments VALUES (2, 4321, ?, 'L-G Bib.VI.26', 2, NULL)", (fx.SYS,)),
         ("INSERT INTO document_fragments VALUES (3, 4321, NULL, ?, 3, NULL)", ('ZZ 9 ' + fx.PROBE,)))
    with _client(pool) as client:
        page = client.get(page_path(fx.SYS_DATED, fx.D1))
        record = client.get(f'/manuscript/{fx.SYS_DATED}')
    text = visible(page.text)
    said = ('The Princeton Geniza Project gives this text for one document made of 3 fragments: '
            f'T-S 12.123 (this manuscript) + L-G Bib.VI.26 + ZZ 9 {fx.PROBE}')
    assert text.count(said) == 2      # under PGP's edition and under its translation
    assert text.count('It is the text of the document, and may include what is written on the other '
                      'fragments.') == 2
    assert f'<a href="/manuscript/{fx.SYS}"><bdi>L-G Bib.VI.26</bdi></a>' in page.text
    assert fx.PROBE not in page.text
    # FGP's texts and the automatic one are this manuscript's own: no such line under them.
    for element_id in ('text-fgp-7', 'text-fgp-8', AUTOMATIC):
        at = page.text.index(f'id="{element_id}"')
        assert 'fragments' not in page.text[page.text.rindex('<article>', 0, at):at], element_id
    # The record says it of the document.
    assert ('The document is made of 3 fragments: T-S 12.123 (this manuscript) + L-G Bib.VI.26 + '
            f'ZZ 9 {fx.PROBE}') in visible(record.text)
    assert fx.PROBE not in record.text


def _link_document_to_the_volumes(tmp_path, content, sections=None, page_info=None):
    """A PGP document of SYS_VOLUMES (three pages) with one edition."""
    _pgp(tmp_path,
         ("INSERT INTO documents (pgpid, shelfmark_combined, pgp_url, doc_relation) VALUES (77, ?, ?, ?)",
          ('T-S NS 300.1', 'https://geniza.princeton.edu/en/documents/77/', 'Digital Edition')),
         ("INSERT INTO document_fragments VALUES (9, 77, ?, 'T-S NS 300.1', 1, ?)", (fx.SYS_VOLUMES, page_info)),
         ("INSERT INTO document_sources VALUES (9, 77, 'An Editor', 'Digital Edition', 'Hebrew', ?, NULL, 1, ?)",
          (content, sections)))


def test_a_text_of_the_whole_document_says_so(tmp_path, pool):
    """A text with no division by side is the whole document's: on a manuscript of several
    pages the page says it is not that page's alone."""
    _link_document_to_the_volumes(tmp_path, 'THE WHOLE DOCUMENT', page_info='recto and verso')
    with _client(pool) as client:
        pages = [client.get(page_path(fx.SYS_VOLUMES, uid)) for uid in (fx.A1, fx.A2)]
    for page in pages:
        assert element_text(page.text, 'text-pgp-9')[0] == 'THE WHOLE DOCUMENT'
        text = visible(page.text)
        assert PGP_HEADING + ' [recto and verso]' in text
        assert WHOLE_DOCUMENT in text and PART not in text


def test_a_text_of_one_side_is_not_called_the_whole_document(tmp_path, pool):
    _link_document_to_the_volumes(tmp_path, 'THE RECTO DOCUMENT', page_info='recto')
    with _client(pool) as client:
        first = client.get(page_path(fx.SYS_VOLUMES, fx.A1))
        second = client.get(page_path(fx.SYS_VOLUMES, fx.A2))
    assert element_text(first.text, 'text-pgp-9')[0] == 'THE RECTO DOCUMENT'
    assert PGP_HEADING + ' [recto]' in visible(first.text)
    assert WHOLE_DOCUMENT not in visible(first.text) and PART not in visible(first.text)
    assert 'THE RECTO DOCUMENT' not in second.text and PGP_HEADING not in visible(second.text)


def test_a_part_of_a_longer_text_says_so_and_links_the_whole(tmp_path, pool):
    """Where PGP divides a text by page, the page shows its own part and says there is more."""
    import json
    sections = json.dumps([{'canvas_num': 1, 'label': 'recto', 'text': 'PAGE ONE PART'},
                           {'canvas_num': 2, 'label': 'verso', 'text': 'PAGE TWO PART'}])
    _link_document_to_the_volumes(tmp_path, 'recto\nPAGE ONE PART\nverso\nPAGE TWO PART', sections)
    with _client(pool) as client:
        first = client.get(page_path(fx.SYS_VOLUMES, fx.A1))
        second = client.get(page_path(fx.SYS_VOLUMES, fx.A2))
    assert element_text(first.text, 'text-pgp-9')[0] == 'PAGE ONE PART'
    assert element_text(second.text, 'text-pgp-9')[0] == 'PAGE TWO PART'
    for page in (first, second):
        text = visible(page.text)
        assert PART in text and WHOLE_DOCUMENT not in text
        assert f'<a href="/manuscript/{fx.SYS_VOLUMES}/text">The whole manuscript&#x27;s text</a>' in page.text


def test_a_long_text_is_cut_at_the_most_the_api_gives_and_the_page_says_so(monkeypatch, pool):
    """The page cuts a text where /api/browse cuts it at its highest ``text_cap`` (10,000), by
    the same code: more of a text than the API's default of 4,000, never more than one API
    request can give. The API's own default, and the variable that moves it, do not move it."""
    from web.search_api import MAX_BROWSE_TEXT_CAP
    assert MAX_BROWSE_TEXT_CAP == 10000
    monkeypatch.setenv('SEARCH_API_BROWSE_TEXT_CAP', '500')
    with _client(pool) as client:
        most = client.get('/api/browse', params={'sys_id': fx.SYS_VOLUMES, 'uid': fx.A2, 'text_cap': 10000}).json()
        default, page = _api_and_page(client, fx.SYS_VOLUMES, fx.A2)
        _, short = _api_and_page(client, fx.SYS_VOLUMES, fx.A1)
    assert most['text_truncated'] is True
    assert len(fx.LONG_TEXT) > 10000 >= len(most['text']) - 1 and most['text'].endswith('…')
    assert len(default['text']) <= 501
    assert element_text(page.text)[0] == most['text']
    assert CUT in visible(page.text)
    assert CUT not in visible(short.text)


def test_a_page_with_no_text_says_so(pool, events):
    with _client(pool) as client:
        envelope, page = _api_and_page(client, fx.SYS, fx.P2)
    assert envelope['text_source'] == 'none' and envelope['text'] == ''
    assert page.status_code == 200
    text = visible(page.text)
    assert NO_TEXT in text
    assert MIDRASH_HEADING not in text and 'class="text"' not in page.text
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
    assert 'class="text"' not in page.text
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
    heading on a wide screen, instead of the column's far edge (checked in
    a browser: on 1000 px, the block starts where the heading does, its lines aligned right)."""
    with _client(pool) as client:
        html = client.get(page_path(fx.SYS, fx.P1)).text
    style = html[html.index('<style>'):html.index('</style>')]
    assert TEXT_BLOCK_RULE in style
    # A long address or locator breaks where it must: on a 375 px phone the links section's
    # Browse address made the page 646 px wide (2026-11-28).
    assert 'a,code{overflow-wrap:anywhere}' in style
    block = html[html.index('<div id="text-automatic"'):html.index('</div>', html.index('<div id="text-automatic"'))]
    assert block.count('<bdi>') == 1 and 'class="text"' in block


def test_the_links_onward(pool):
    with _client(pool) as client:
        page = client.get(page_path(fx.SYS, fx.P1))
    html = page.text
    assert f'/api/browse?sys_id={fx.SYS}&amp;uid={fx.P1}' in html
    assert f'/browse?sys_id={fx.SYS}&amp;fl_id=168653008&amp;volume_ie=IE168653005&amp;page=1' in html
    assert f'/api/nli_image_by_sysid/{fx.SYS}?page=0' in html
    assert '/api/nli_image/' not in html     # never the locator's FL id: NLI may no longer know it
    assert f'<a href="/manuscript/{fx.SYS}/text">/manuscript/{fx.SYS}/text</a>' in html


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
    """NLI renumbers its images: a locator's FL id can name an image NLI no longer has (none of
    93 sampled locators' ids was in NLI's manifests on 2026-11-28), and /api/nli_image/<FL> then
    answers "Image not found". The link asks for the image by the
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
    return re.sub(r'&(?:_cb|a)=\d+', '', url)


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


def test_a_page_spends_one_browse_request_for_each_text_it_shows(monkeypatch, pool):
    """The API gives one text a request, so a page that shows five spends five, on the API's own
    counters: the first before anything is read, the others once the page knows its texts."""
    from web import search_api
    spent = {'minute': [], 'day': []}
    _spy(monkeypatch, search_api, '_browse_rate_limiter', spent, 'minute')
    _spy(monkeypatch, search_api, '_daily_budget', spent, 'day')
    with _client(pool) as client:
        page = client.get(page_path(fx.SYS_DATED, fx.D1))
        assert len(_texts(page.text)) == 5
        assert (len(spent['minute']), len(spent['day'])) == (5, 5)
        assert client.get(page_path(fx.SYS, fx.P2)).status_code == 200     # no text: the request's own
        assert (len(spent['minute']), len(spent['day'])) == (6, 6)


NO_DAILY = ('each text shown counts as one request, and this address has reached its daily request '
            'budget.')
NO_MINUTE = ('each text shown counts as one request, and this address has used its requests for this '
             'minute; ask again in a minute.')


@pytest.mark.parametrize('variable,reason', [('SEARCH_API_DAILY_LIMIT', NO_DAILY),
                                             ('SEARCH_API_RATE_LIMIT', NO_MINUTE)])
def test_a_page_shows_only_the_texts_its_caller_has_requests_for(monkeypatch, pool, variable, reason):
    """Sequential /api/browse calls give one text each and then 429. A caller with three requests
    left gets the first three of the page's five texts, in order, and is told that two are not
    shown and why; its next request is refused. Never five texts for three requests."""
    monkeypatch.setenv(variable, '3')
    with _client(pool) as client:
        page = client.get(page_path(fx.SYS_DATED, fx.D1))
        refused = client.get(page_path(fx.SYS, fx.P1))
    assert page.status_code == 200
    assert _texts(page.text) == [('text-pgp-1', 'EDITION TEXT'), ('text-fgp-7', 'FGP TEXT'),
                                 ('text-pgp-2', 'TRANSLATION TEXT')]
    text = visible(page.text)
    assert 'This page has 5 texts, each with its credit; 3 are shown here:' in text
    assert '2 more texts are not shown: ' + reason in text
    for hidden in ('FGP TRANSLATION TEXT', fx.TEXTS[fx.D1], 'href="#text-fgp-8"', 'href="#text-automatic"'):
        assert hidden not in page.text, hidden
    assert refused.status_code == 429


def test_a_caller_with_one_request_gets_one_text(monkeypatch, pool):
    monkeypatch.setenv('SEARCH_API_DAILY_LIMIT', '1')
    with _client(pool) as client:
        page = client.get(page_path(fx.SYS_DATED, fx.D1))
    assert [element_id for element_id, _ in _texts(page.text)] == ['text-pgp-1']
    text = visible(page.text)
    assert 'This page has 5 texts, each with its credit; 1 is shown here:' in text
    assert '4 more texts are not shown: ' + NO_DAILY in text


def test_a_page_whose_texts_are_all_paid_for_says_nothing_of_requests(pool):
    with _client(pool) as client:
        page = client.get(page_path(fx.SYS_DATED, fx.D1))
    assert len(_texts(page.text)) == 5 and 'id="withheld"' not in page.text
    assert 'counts as one request' not in visible(page.text) and 'shown here' not in visible(page.text)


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
