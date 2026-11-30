# -*- coding: utf-8 -*-
"""The plain page of a whole manuscript's text: /manuscript/<sys_id>/text (2026-11-29).

Its texts in one order: the scholarly editions and translations, each once and whole
(shared/page_texts.py::read_manuscript_versions), then the automatic transcription of each
transcribed page. The fixtures are the page-text tests' (tests/record_page_fixture.py): the
real page list and sidecar services over small SQLite files. The checks:

- every text is there once, in order, each with its credit; a page with no text says so;
- a text of a join names its fragments;
- fifty texts at a time: ``from`` names the first, the page links the ones before and after,
  a number past the end is 404 and anything else that is no number from 1 is 400;
- all or nothing: an unread provider, page list or page text is 503, never a partial page;
- it spends one /api/browse request for each text it shows, on the API's own counters, and
  stops after the last text its caller has a request for;
- hostile text comes back as text; the page is not cached, not indexed and has no script.
"""
from __future__ import annotations

import sqlite3

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import shared.shelfmark_bridge as bridge
from tests import record_page_fixture as fx
from tests.mcp_events import CapturedEvents
from tests.test_record_page import visible
from tests.test_record_page_text import (
    CUT, FGP_HEADING, MIDRASH_HEADING, PGP_HEADING, _spy, _texts, element_text, page_path,
)

NO_EDITION = 'No edition or translation is recorded.'
NO_PAGES = 'The manuscript has no transcribed pages.'
NO_TEXT = 'No transcription for this page.'
TRY_AGAIN = "The manuscript's text could not be read just now."


def text_path(sys_id, start=None):
    return f'/manuscript/{sys_id}/text' + (f'?from={start}' if start is not None else '')


@pytest.fixture(autouse=True)
def _pages(monkeypatch, tmp_path):
    monkeypatch.setattr(bridge, 'lookup_cudl', lambda text: None)
    fx.install_sidecars(monkeypatch, tmp_path)
    fx.install_pages(monkeypatch)
    for name in ('SEARCH_API_DAILY_LIMIT', 'SEARCH_API_RATE_LIMIT', 'SEARCH_API_MODE',
                 'SEARCH_API_BROWSE_TEXT_CAP', 'MANUSCRIPT_DETAILS_DAILY_LIMIT', 'WEB_FGP_ENABLED'):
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


def _client(pool):
    from web.record_page import register_record_routes
    app = FastAPI()
    register_record_routes(app, pool=pool)
    return TestClient(app, base_url='http://127.0.0.1:8081')


def _outcomes(events):
    return [(e['properties']['mode'], e['properties']['outcome'], e['properties']['status_code'])
            for e in events.drain() if e['properties']['endpoint'] == 'manuscript']


def test_the_whole_text_reports_the_callers_ua_family(pool, events):
    with _client(pool) as client:
        assert client.get(text_path(fx.SYS_BARE), headers={'User-Agent': 'openai-mcp/1.0.0'}).status_code == 200
    assert [(e['properties']['mode'], e['properties']['ua_family']) for e in events.drain()
            if e['properties']['endpoint'] == 'manuscript'] == [('text', 'openai-mcp')]


# ---------------------------------------------------------------- every text, once, in order

def test_every_text_of_the_manuscript_once_in_order_each_with_its_credit(pool, events):
    with _client(pool) as client:
        page = client.get(text_path(fx.SYS_DATED))
    assert page.status_code == 200
    assert _texts(page.text) == [
        ('text-pgp-1', 'EDITION TEXT'), ('text-fgp-7', 'FGP TEXT'),
        ('text-pgp-2', 'TRANSLATION TEXT'), ('text-fgp-8', 'FGP TRANSLATION TEXT'),
        ('text-' + fx.D1, fx.TEXTS[fx.D1])]
    text = visible(page.text)
    order = ['T-S 12.123 : the whole text', 'Texts shown 1 to 5 of 5', 'Scholarly editions and translations',
             PGP_HEADING, 'S. D. Goitein', 'EDITION TEXT', FGP_HEADING + ' [1r]', 'Edited by FGP editor E.',
             'FGP TEXT', 'Translation into English', 'A. Translator', 'TRANSLATION TEXT',
             'Translation into Hebrew', 'Translated by FGP translator T.', 'FGP TRANSLATION TEXT',
             'Automatic transcription, page by page', MIDRASH_HEADING, 'Page 1, volume IE700', fx.TEXTS[fx.D1]]
    places = [text.index(line) for line in order]
    assert places == sorted(places), list(zip(order, places))
    assert text.count(MIDRASH_HEADING) == 1           # the automatic texts' credit, once
    assert f'<a href="/manuscript/{fx.SYS_DATED}">T-S 12.123</a> (system number {fx.SYS_DATED})' in page.text
    assert f'<a href="{page_path(fx.SYS_DATED, fx.D1)}">this page alone, with every text of it</a>' in page.text
    assert page.headers['cache-control'] == 'no-store'
    assert page.headers['x-robots-tag'] == 'noindex, noarchive'
    assert '<meta name="robots" content="noindex">' in page.text and '<script' not in page.text
    assert 'rel="next"' not in page.text and 'rel="prev"' not in page.text
    assert _outcomes(events) == [('text', 'text', 200)]


def test_a_manuscript_with_no_edition_has_its_pages_and_says_so(pool):
    with _client(pool) as client:
        page = client.get(text_path(fx.SYS_VOLUMES))
    text = visible(page.text)
    assert NO_EDITION in text and 'Texts shown 1 to 3 of 3' in text
    assert [element_id for element_id, _ in _texts(page.text)] == ['text-' + uid for uid in (fx.A1, fx.A2, fx.B1)]
    assert element_text(page.text, 'text-' + fx.A1)[0] == 'VOLUME A, PAGE 1'
    assert element_text(page.text, 'text-' + fx.B1)[0] == 'VOLUME B, PAGE 1'
    places = [text.index(label) for label in ('Page 1, volume IE801', 'Page 2, volume IE801', 'Page 1, volume IE802')]
    assert places == sorted(places)
    # A long page is cut as its own page cuts it, and says so.
    with _client(pool) as client:
        own = client.get(page_path(fx.SYS_VOLUMES, fx.A2))
    cut = element_text(page.text, 'text-' + fx.A2)[0]
    assert cut == element_text(own.text)[0] and 9000 < len(cut) <= 10001 and cut.endswith('…')
    assert text.count(CUT) == 1


def test_a_page_with_no_text_and_a_page_with_no_page_of_its_own(pool):
    """The fixture's second page has no text; its third has a locator the page route does not
    take, so it is linked on Browse only."""
    with _client(pool) as client:
        page = client.get(text_path(fx.SYS))
    text = visible(page.text)
    assert 'Texts shown 1 to 3 of 3' in text and text.count(NO_TEXT) == 2
    assert [element_id for element_id, _ in _texts(page.text)] == ['text-' + fx.P1]
    assert f'href="{page_path(fx.SYS, fx.P2)}"' in page.text
    assert page_path(fx.SYS, 'X_PAGE_3') not in page.text
    assert f'/browse?sys_id={fx.SYS}&amp;volume_ie=IE168653005&amp;page=3' in page.text


def test_a_manuscript_with_nothing_says_so(pool, events):
    with _client(pool) as client:
        page = client.get(text_path(fx.SYS_BARE))
    assert page.status_code == 200
    text = visible(page.text)
    assert NO_EDITION in text and NO_PAGES in text and 'Texts shown none' in text
    assert _texts(page.text) == []
    assert _outcomes(events) == [('text', 'no_text', 200)]


def test_the_text_of_a_join_names_its_fragments(tmp_path, pool):
    conn = sqlite3.connect(tmp_path / 'pgp.db')
    conn.execute("INSERT INTO document_fragments VALUES (2, 4321, ?, 'L-G Bib.VI.26', 2, NULL)", (fx.SYS,))
    conn.commit()
    conn.close()
    with _client(pool) as client:
        page = client.get(text_path(fx.SYS_DATED))
    text = visible(page.text)
    assert text.count('The Princeton Geniza Project gives this text for one document made of 2 fragments: '
                      'T-S 12.123 (this manuscript) + L-G Bib.VI.26') == 2
    assert f'<a href="/manuscript/{fx.SYS}"><bdi>L-G Bib.VI.26</bdi></a>' in page.text
    # The page's own notes are not this page's: nothing here is "of this page alone".
    assert 'not of this page alone' not in text and 'given for this page' not in text


def test_hostile_text_comes_back_as_text(pool):
    with _client(pool) as client:
        page = client.get(text_path(fx.SYS))
        in_path = client.get('/manuscript/%3Ci%20id%3Dprobe%3E/text')
        in_query = client.get(text_path(fx.SYS, '%3Ci%20id%3Dprobe%3E'))
    assert (page.status_code, in_path.status_code, in_query.status_code) == (200, 404, 400)
    for response in (page, in_path, in_query):
        assert fx.PROBE not in response.text
    assert element_text(page.text, 'text-' + fx.P1)[0] == fx.TEXTS[fx.P1]
    assert fx.UNNORMALIZED in page.text            # never normalized


# ---------------------------------------------------------------- fifty at a time

@pytest.fixture
def two_at_a_time(monkeypatch):
    monkeypatch.setattr('web.manuscript_text_page.TEXTS_PER_REQUEST', 2)


def _rels(html):
    _, tags = element_text(html)
    return {attrs['rel']: attrs['href'] for tag, attrs in tags if tag == 'a' and attrs.get('rel') in ('prev', 'next')}


def test_from_names_the_first_text_and_the_page_links_the_others(two_at_a_time, pool):
    with _client(pool) as client:
        first, second, third = (client.get(text_path(fx.SYS_DATED, start)) for start in (None, 3, 5))
    assert [element_id for element_id, _ in _texts(first.text)] == ['text-pgp-1', 'text-fgp-7']
    assert 'Texts shown 1 to 2 of 5' in visible(first.text)
    assert _rels(first.text) == {'next': text_path(fx.SYS_DATED, 3)}
    assert 'The pages follow the scholarly texts.' in visible(first.text)
    assert [element_id for element_id, _ in _texts(second.text)] == ['text-pgp-2', 'text-fgp-8']
    assert _rels(second.text) == {'prev': text_path(fx.SYS_DATED), 'next': text_path(fx.SYS_DATED, 5)}
    assert [element_id for element_id, _ in _texts(third.text)] == ['text-' + fx.D1]
    assert 'Texts shown 5 to 5 of 5' in visible(third.text)
    assert _rels(third.text) == {'prev': text_path(fx.SYS_DATED, 3)}
    assert 'The 4 scholarly texts are at the start:' in visible(third.text)
    assert PGP_HEADING not in visible(third.text) and MIDRASH_HEADING in visible(third.text)


def test_every_text_is_reached_exactly_once_by_following_next(two_at_a_time, pool):
    seen, path = [], text_path(fx.SYS_DATED)
    with _client(pool) as client:
        while path:
            page = client.get(path)
            assert page.status_code == 200
            seen += [element_id for element_id, _ in _texts(page.text)]
            path = _rels(page.text).get('next')
    assert seen == ['text-pgp-1', 'text-fgp-7', 'text-pgp-2', 'text-fgp-8', 'text-' + fx.D1]


@pytest.mark.parametrize('start,status,outcome', [
    (6, 404, 'no_such_text'), (999999999, 404, 'no_such_text'),
    (0, 400, 'bad_request'), (-1, 400, 'bad_request'), ('abc', 400, 'bad_request'),
    ('1.5', 400, 'bad_request'), ('٣', 400, 'bad_request'), ('1' * 12, 400, 'bad_request'),
])
def test_a_start_the_manuscript_does_not_have_is_refused(pool, events, start, status, outcome):
    with _client(pool) as client:
        page = client.get(text_path(fx.SYS_DATED, start))
    assert page.status_code == status
    assert 'class="text"' not in page.text
    assert f'href="{text_path(fx.SYS_DATED)}"' in page.text
    if status == 404:
        assert 'has 5 texts here.' in visible(page.text)
    assert _outcomes(events) == [('text', outcome, status)]


# ---------------------------------------------------------------- all or nothing

@pytest.mark.parametrize('broken', ['shared.page_texts.read_pgp_sources', 'shared.page_texts.read_fgp_sources',
                                    'shared.manuscript_record.read_pages',
                                    'web.manuscript_text_page._read_page_texts'])
def test_a_source_that_cannot_be_read_is_503_never_a_partial_page(monkeypatch, pool, events, broken):
    """The texts are numbered over every source: with one unread the page would show a
    numbering the next request does not repeat, and editions would be passed off as "none"."""
    def fail(*args, **kwargs):
        raise sqlite3.OperationalError('database is locked')

    monkeypatch.setattr(broken, fail)
    with _client(pool) as client:
        page = client.get(text_path(fx.SYS_DATED))
    assert page.status_code == 503 and page.headers['retry-after']
    assert TRY_AGAIN in visible(page.text) and 'class="text"' not in page.text
    assert NO_EDITION not in page.text and NO_PAGES not in page.text
    assert _outcomes(events) == [('text', 'text_unread', 503)]


def test_fgp_switched_off_is_no_fgp_text_not_an_unread_one(monkeypatch, pool):
    monkeypatch.setenv('WEB_FGP_ENABLED', '0')
    with _client(pool) as client:
        page = client.get(text_path(fx.SYS_DATED))
    assert page.status_code == 200
    assert [element_id for element_id, _ in _texts(page.text)] == ['text-pgp-1', 'text-pgp-2', 'text-' + fx.D1]


@pytest.mark.parametrize('sys_id', ['990000009990205171', 'abc', '970000000010205171'])
def test_an_unknown_manuscript_is_404(pool, events, sys_id):
    with _client(pool) as client:
        page = client.get(text_path(sys_id))
    assert page.status_code == 404 and 'No such manuscript' in visible(page.text)
    assert _outcomes(events) == [('text', 'unknown_sys_id', 404)]


def test_the_catalogue_still_loading_is_503(monkeypatch, pool):
    fx.install_pages(monkeypatch, loaded=False)
    with _client(pool) as client:
        page = client.get(text_path(fx.SYS_DATED))
    assert page.status_code == 503 and page.headers['retry-after']


# ---------------------------------------------------------------- the counters

def test_the_page_spends_one_browse_request_for_each_text_it_shows(monkeypatch, pool):
    from web import manuscript_limits, search_api
    spent = {'minute': [], 'day': [], 'details_minute': [], 'details_day': []}
    _spy(monkeypatch, search_api, '_browse_rate_limiter', spent, 'minute')
    _spy(monkeypatch, search_api, '_daily_budget', spent, 'day')
    _spy(monkeypatch, manuscript_limits, 'MINUTE_LIMITER', spent, 'details_minute')
    _spy(monkeypatch, manuscript_limits, 'DAILY_BUDGET', spent, 'details_day')
    with _client(pool) as client:
        assert len(_texts(client.get(text_path(fx.SYS_DATED)).text)) == 5
        assert (len(spent['minute']), len(spent['day'])) == (5, 5)
        assert len(_texts(client.get(text_path(fx.SYS)).text)) == 1      # two of its three pages have no text
        assert (len(spent['minute']), len(spent['day'])) == (6, 6)
        assert client.get(text_path(fx.SYS_BARE)).status_code == 200     # nothing shown: the request's own
        assert client.get(text_path('990000009990205171')).status_code == 404
        assert client.get(text_path(fx.SYS_DATED, 99)).status_code == 404
        assert (len(spent['minute']), len(spent['day'])) == (9, 9)
    assert spent['details_minute'] == spent['details_day'] == []


STOPPED = ('The page stops here: each text shown counts as one request, and this address has '
           'reached its daily request budget.')


def test_the_page_stops_after_the_last_text_its_caller_has_a_request_for(monkeypatch, pool):
    """Sequential /api/browse calls give one text each and then 429: a caller with three requests
    left gets texts 1 to 3 of the five, is told why the page stops, and the next address begins
    at text 4. Never a window of fifty texts for one request."""
    from web.search_api import _daily_budget
    monkeypatch.setenv('SEARCH_API_DAILY_LIMIT', '3')
    with _client(pool) as client:
        page = client.get(text_path(fx.SYS_DATED))
        refused = client.get(text_path(fx.SYS_DATED, 4))
        _daily_budget.reset_for_tests()                 # a day later
        rest = client.get(text_path(fx.SYS_DATED, 4))
    assert [element_id for element_id, _ in _texts(page.text)] == ['text-pgp-1', 'text-fgp-7', 'text-pgp-2']
    text = visible(page.text)
    assert 'Texts shown 1 to 3 of 5' in text and STOPPED in text
    assert _rels(page.text) == {'next': text_path(fx.SYS_DATED, 4)}
    for hidden in ('FGP TRANSLATION TEXT', fx.TEXTS[fx.D1]):
        assert hidden not in page.text
    assert refused.status_code == 429
    assert [element_id for element_id, _ in _texts(rest.text)] == ['text-fgp-8', 'text-' + fx.D1]
    assert 'Texts shown 4 to 5 of 5' in visible(rest.text) and 'id="withheld"' not in rest.text


def test_a_page_with_no_text_costs_nothing_and_is_not_held_back(monkeypatch, pool):
    """The fixture's three pages hold one text between them: a caller with one request gets the
    whole window, the two empty pages included, and nothing is said of requests."""
    monkeypatch.setenv('SEARCH_API_DAILY_LIMIT', '1')
    with _client(pool) as client:
        page = client.get(text_path(fx.SYS))
    text = visible(page.text)
    assert 'Texts shown 1 to 3 of 3' in text and text.count(NO_TEXT) == 2
    assert [element_id for element_id, _ in _texts(page.text)] == ['text-' + fx.P1]
    assert 'id="withheld"' not in page.text


def test_the_minute_limiter_stops_the_page_too(monkeypatch, pool):
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '2')
    with _client(pool) as client:
        page = client.get(text_path(fx.SYS_VOLUMES))
    assert [element_id for element_id, _ in _texts(page.text)] == ['text-' + fx.A1, 'text-' + fx.A2]
    text = visible(page.text)
    assert 'Texts shown 1 to 2 of 3' in text
    assert ('The page stops here: each text shown counts as one request, and this address has used its '
            'requests for this minute; ask again in a minute.') in text
    assert _rels(page.text) == {'next': text_path(fx.SYS_VOLUMES, 3)}


def test_a_spent_counter_refuses_the_page(monkeypatch, pool, events):
    monkeypatch.setenv('SEARCH_API_DAILY_LIMIT', '1')
    with _client(pool) as client:
        assert client.get(page_path(fx.SYS, fx.P1)).status_code == 200
        refused = client.get(text_path(fx.SYS_DATED))
    assert refused.status_code == 429 and 'class="text"' not in refused.text
    assert int(refused.headers['retry-after']) >= 1
    assert _outcomes(events)[-1] == ('text', 'daily_limit_reached', 429)


# ---------------------------------------------------------------- the record links it

def test_the_record_and_each_page_link_the_whole_text(pool):
    with _client(pool) as client:
        record = client.get(f'/manuscript/{fx.SYS_DATED}')
        page = client.get(page_path(fx.SYS_DATED, fx.D1))
    href = f'href="{text_path(fx.SYS_DATED)}"'
    assert record.text.count(href) == 3        # under the editions, the pages and the other ways
    assert href in page.text
    assert 'Browse shows their texts' not in record.text
