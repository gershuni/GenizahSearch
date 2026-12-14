# -*- coding: utf-8 -*-
"""Whether a plain manuscript page may be indexed (web/manuscript_indexing.py).

- The sources: every source a plain page shows has an entry with its credit (name, link, the
  licence where one is recorded), and none is excluded; tests remove entries (``_only``) to see
  a page or the site with a source that has none.
- The page: indexable only with the switch on, every part read, a text shown and none held
  back, every source shown with an entry and not excluded, and each credit shown where it
  belongs: before each text, in the text's own block (a scholarly text's article, the automatic
  transcriptions' section), and on the record in the section that shows the source. Such a
  page says ``noarchive`` (no ``noindex``) and is canonical to itself; every other page keeps
  the head it had, byte for byte.
- The site: robots.txt, llms.txt and the sitemap change only once some page could pass
  (``robots_stage``): with every entry there, the records and the whole texts open together
  (``Disallow: /manuscript/*/page/`` alone); without an entry for NLI's catalogue data the whole
  texts open alone (``Allow: /manuscript/*/text`` inside ``Disallow: /manuscript``); without one
  for the shelfmark and system number nothing opens. The sitemap lists what robots.txt opens,
  as many files as MANUSCRIPT_SITEMAP_CHUNKS releases.

robots.txt is read here by a small matcher written to RFC 9309 (groups by product token,
``*`` and ``$`` in rules, the longest match wins, allow on a tie), since the standard
library's parser reads ``*`` in a rule as a literal character.
"""
from __future__ import annotations

import dataclasses
import re
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import shared.shelfmark_bridge as bridge
import web.manuscript_indexing as indexing
from shared.export_utils import MIDRASH_CREDIT_LINES
from tests import record_page_fixture as fx

REPO = Path(__file__).resolve().parents[1]
RECORD = f'/manuscript/{fx.SYS}'
WHOLE = f'/manuscript/{fx.SYS_DATED}/text'
ONLY_AUTOMATIC = f'/manuscript/{fx.SYS_VOLUMES}/text'     # three pages, no edition
PAGE = f'/manuscript/{fx.SYS_DATED}/page/{fx.D1}'
SITE = 'https://genizahsearch.com'
NOINDEX_META = '<meta name="robots" content="noindex">'
OPEN_META = '<meta name="robots" content="noarchive">'
MIDRASH_CREDIT = ('<div class="credit"><p><strong>Transcription: automatic (MiDRASH)</strong></p>'
                  + ''.join(f'<p>{line}</p>' for line in MIDRASH_CREDIT_LINES[:2])
                  + '<p>Citation: Stoekl Ben Ezra, D., Bambaci, L., Kiessling, B., Lapin, H., Ezer, N., '
                    'Lolli, E., Rustow, M., Dershowitz, N., Kurar Barakat, B., Gogawale, S., Shmidman, A., '
                    'Lavee, M., Siew, T., Raziel Kretzmer, V., Vasyutinsky Shapira, D., Olszowy-Schlanger, J., '
                    '&amp; Gila, Y. (2025). MiDRASH Automatic Transcriptions. Zenodo. '
                    '<a href="https://doi.org/10.5281/zenodo.17734473">https://doi.org/10.5281/zenodo.17734473</a></p>'
                    '<p>Licence: CC BY 4.0, <a href="https://creativecommons.org/licenses/by/4.0/">'
                    'https://creativecommons.org/licenses/by/4.0/</a></p></div>')
PAGE_TEXT = '<article><h3>Page 1</h3><div id="text-P1" class="text"><bdi>THE TEXT</bdi></div></article>'
NLI_CREDIT = ('<p class="credit">The shelfmark and system number are from the National Library of '
              'Israel&#39;s catalogue. Its current record there: '
              '<a href="https://www.nli.org.il/he/discover/x">https://www.nli.org.il/he/discover/x</a></p>')
MIDRASH_BODY = (f'<h1>T-S 1.1: the whole text</h1>{NLI_CREDIT}<section id="editions"><h2>Editions</h2></section>'
                f'<section id="pages"><h2>Automatic</h2>{MIDRASH_CREDIT}{PAGE_TEXT}</section>')
TEXT_PLACEMENTS = (indexing.Placement('identifiers', None), indexing.Placement('midrash', 'text-P1', 'section'))


FULL = dict(indexing.SOURCES)


def _only(monkeypatch, *keys):
    """A registry with entries for *keys* and the automatic transcriptions only: every other
    source has none, as if the pages showed a source the registry did not know."""
    monkeypatch.setattr(indexing, 'SOURCES', {key: source for key, source in FULL.items()
                                              if key in keys or key == 'midrash'})


def _credit(monkeypatch, key, **changes):
    """*key*'s entry with its credit changed (``exclude=True``, a test name or link)."""
    sources = dict(indexing.SOURCES)
    sources[key] = dataclasses.replace(FULL[key], credit=dataclasses.replace(FULL[key].credit, **changes))
    monkeypatch.setattr(indexing, 'SOURCES', sources)


@pytest.fixture
def switch(monkeypatch):
    from web import feature_flags

    def turn(on=True):
        """True, False, or 'withdraw' (the switch's three states)."""
        mode = {True: 'on', False: 'off'}.get(on, on)
        monkeypatch.setattr(feature_flags, 'MANUSCRIPT_INDEXING_MODE', mode, raising=False)
    turn(True)
    return turn


@pytest.fixture(autouse=True)
def _pages(monkeypatch, tmp_path):
    monkeypatch.setattr(bridge, 'lookup_cudl', lambda text: None)
    fx.install_sidecars(monkeypatch, tmp_path)
    fx.install_pages(monkeypatch)
    for name in ('SEARCH_API_DAILY_LIMIT', 'SEARCH_API_RATE_LIMIT', 'SEARCH_API_MODE', 'WEB_FGP_ENABLED',
                 'SEARCH_API_BROWSE_TEXT_CAP', 'MANUSCRIPT_DETAILS_DAILY_LIMIT', indexing.SITEMAP_CHUNKS_ENV):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(indexing, '_sitemap_ids', {})
    monkeypatch.setattr(indexing, '_sitemap_built', {})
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


def _site():
    from web.api import init_api_routes
    app = FastAPI()
    init_api_routes(app_override=app)
    return TestClient(app)


def _canonical(html):
    return re.search(r'<link rel="canonical" href="([^"]+)">', html).group(1)


# ---------------------------------------------------------------- the sources

def test_every_source_has_an_entry_and_none_is_excluded():
    assert indexing.excluded_sources() == []
    assert all(indexing.opened(key) and indexing.allowed(key) for key in indexing.SOURCES)
    midrash = indexing.SOURCES['midrash'].credit
    assert (midrash.licence, midrash.licence_url) == ('CC BY 4.0', 'https://creativecommons.org/licenses/by/4.0/')
    assert midrash.link == 'https://doi.org/10.5281/zenodo.17734473'


def test_the_switch_is_off_by_default(monkeypatch):
    from web import feature_flags
    monkeypatch.delenv('MANUSCRIPT_INDEXING_ENABLED', raising=False)
    assert feature_flags.manuscript_indexing_mode() == 'off'
    source = (REPO / 'web' / 'feature_flags.py').read_text(encoding='utf-8')
    assert 'MANUSCRIPT_INDEXING_MODE = manuscript_indexing_mode()' in source
    monkeypatch.delattr(feature_flags, 'MANUSCRIPT_INDEXING_MODE')
    assert indexing.mode() == 'off' and indexing.robots_stage() == 'closed'


# ---------------------------------------------------------------- the predicate

def test_with_the_switch_off_nothing_is_indexable(switch, monkeypatch):
    switch(False)
    decision = indexing.decide({'midrash', 'identifiers'}, MIDRASH_BODY, complete=True, texts=1,
                               placements=TEXT_PLACEMENTS)
    assert not decision.indexable and decision.reasons == ['the switch is off']


def test_a_source_with_no_entry_or_excluded_keeps_the_page_out(switch, monkeypatch):
    def text_page():
        return indexing.decide({'midrash', 'identifiers'}, MIDRASH_BODY, complete=True, texts=1,
                               placements=TEXT_PLACEMENTS)
    assert text_page().indexable
    _credit(monkeypatch, 'identifiers', exclude=True)
    excluded = text_page()
    assert not excluded.indexable and excluded.excluded == ['identifiers'] and excluded.uncredited == []
    _only(monkeypatch)
    missing = text_page()
    assert not missing.indexable and missing.missing == ['identifiers']
    unknown = indexing.decide({'midrash', 'a source nobody listed'}, MIDRASH_BODY, complete=True,
                              placements=TEXT_PLACEMENTS)
    assert not unknown.indexable and unknown.missing == ['a source nobody listed']


def _text_page(body, placements=TEXT_PLACEMENTS, *, complete=True, texts=1):
    return indexing.decide({'midrash', 'identifiers'}, body, complete=complete, texts=texts, placements=placements)


def test_every_credit_must_be_in_the_served_html(switch, monkeypatch):
    _only(monkeypatch, 'identifiers')
    assert _text_page(MIDRASH_BODY).indexable
    no_licence = MIDRASH_BODY.replace(MIDRASH_CREDIT[MIDRASH_CREDIT.index('<p>Licence'):], '')
    assert _text_page(no_licence).uncredited == ['midrash']
    # The licence's address as plain text, not a link, is not the licence linked.
    unlinked = MIDRASH_BODY.replace('<a href="https://creativecommons.org/licenses/by/4.0/">', '<span>')
    assert not _text_page(unlinked).indexable
    # Inside a script the credit is not shown to a reader.
    hidden = MIDRASH_BODY.replace(MIDRASH_CREDIT, '<script>' + MIDRASH_CREDIT + '</script>')
    assert not _text_page(hidden).indexable
    # A source shown with no place for its credit is not credited.
    assert _text_page(MIDRASH_BODY, placements=TEXT_PLACEMENTS[:1]).uncredited == ['midrash']
    # Its name, and an address beginning with its link, both inside the credit.
    no_name = MIDRASH_BODY.replace('National Library of Israel', 'a library')
    assert _text_page(no_name).uncredited == ['identifiers']
    no_link = MIDRASH_BODY.replace('href="https://www.nli.org.il/he/discover/x"', 'href="https://example.org/"')
    assert _text_page(no_link).uncredited == ['identifiers']


def test_a_credit_counts_only_beside_the_text_it_covers(switch, monkeypatch):
    """Found somewhere on the page is not enough: before the text, in the text's own block."""
    _only(monkeypatch, 'identifiers')
    elsewhere = ('<h1>T-S 1.1</h1>' + NLI_CREDIT + '<section id="editions">' + MIDRASH_CREDIT + '</section>'
                 '<section id="pages"><h2>Automatic</h2>' + PAGE_TEXT + '</section>')
    assert _text_page(elsewhere).uncredited == ['midrash']
    after = ('<h1>T-S 1.1</h1>' + NLI_CREDIT + '<section id="pages"><h2>Automatic</h2>' + PAGE_TEXT
             + MIDRASH_CREDIT + '</section>')
    assert _text_page(after).uncredited == ['midrash']
    missing_text = MIDRASH_BODY.replace('id="text-P1"', 'id="text-P9"')
    assert _text_page(missing_text).uncredited == ['midrash']
    # Each scholarly text in its own article: one article's credit does not cover another's text.
    _credit(monkeypatch, 'pgp_editions')
    first = ('<article><h3><span class="credit">Transcription: Princeton Geniza Project</span></h3>'
             '<div class="credit"><p>Available at <a href="https://geniza.princeton.edu/en/documents/1/">'
             'https://geniza.princeton.edu/en/documents/1/</a></p></div>'
             '<div id="text-pgp-1" class="text">ONE</div></article>')
    second = ('<article><h3><span class="credit">Something else</span></h3>'
              '<div id="text-pgp-2" class="text">TWO</div></article>')
    body = f'<h1>T-S 1.1</h1>{NLI_CREDIT}<section id="editions">{first}{second}</section>'
    both = (indexing.Placement('identifiers', None), indexing.Placement('pgp_editions', 'text-pgp-1', 'article'),
            indexing.Placement('pgp_editions', 'text-pgp-2', 'article'))
    shown = {'identifiers', 'pgp_editions'}
    assert indexing.decide(shown, body, complete=True, texts=2, placements=both).uncredited == ['pgp_editions']
    assert indexing.decide(shown, body, complete=True, texts=1, placements=both[:2]).indexable


def test_an_incomplete_page_or_one_without_texts_stays_out(switch, monkeypatch):
    _only(monkeypatch, 'identifiers')
    assert not _text_page(MIDRASH_BODY, complete=False).indexable
    assert not _text_page(MIDRASH_BODY, texts=0).indexable


def test_robots_open_needs_the_identifiers_and_a_source_of_text(switch, monkeypatch):
    assert indexing.robots_open() and indexing.robots_stage() == 'all'   # every source has its entry
    _only(monkeypatch)
    assert not indexing.robots_open() and indexing.robots_stage() == 'closed'
    _only(monkeypatch, 'identifiers')
    assert indexing.robots_open() and indexing.robots_stage() == 'texts'
    _only(monkeypatch, 'identifiers', 'nli_catalogue')
    assert indexing.robots_stage() == 'all'
    switch(False)
    assert not indexing.robots_open()
    switch(True)
    monkeypatch.setattr(indexing, 'SOURCES', {key: source for key, source in FULL.items()
                                              if key not in indexing.TEXT_SOURCES})
    assert not indexing.robots_open()


# ---------------------------------------------------------------- the pages

def _head(response):
    return (response.headers['x-robots-tag'], response.headers['cache-control'],
            NOINDEX_META in response.text, OPEN_META in response.text, _canonical(response.text))


def test_with_the_switch_on_and_no_entry_for_the_identifiers_every_page_is_unchanged(switch, client, monkeypatch):
    """Byte for byte: the switch alone changes nothing while the source every page shows has no
    entry."""
    _only(monkeypatch)
    paths = (RECORD, WHOLE, ONLY_AUTOMATIC, PAGE, WHOLE + '?from=2')
    switch(True)
    on = [client.get(path) for path in paths]
    switch(False)
    from web.search_api import _browse_rate_limiter
    _browse_rate_limiter.reset_for_tests()
    off = [client.get(path) for path in paths]
    for a, b in zip(on, off):
        assert (a.status_code, a.content, a.headers['x-robots-tag']) == (b.status_code, b.content, b.headers['x-robots-tag'])
        assert a.headers['x-robots-tag'] == 'noindex, noarchive' and NOINDEX_META in a.text


def test_a_record_with_every_source_credited_is_indexable_and_canonical_to_itself(switch, client, monkeypatch):
    response = client.get(RECORD)
    assert response.status_code == 200
    assert _head(response) == ('noarchive', 'no-store', False, True, SITE + RECORD)


def test_a_record_with_a_part_unread_is_not(switch, client, monkeypatch):
    from web.state import state
    monkeypatch.setattr(state, 'searcher', None)         # the page list cannot be read
    response = client.get(RECORD)
    assert response.status_code == 200
    assert _head(response) == ('noindex, noarchive', 'no-store', True, False, f'{SITE}/browse?sys_id={fx.SYS}')


def test_a_record_whose_automatic_transcriptions_credit_lacks_its_licence_is_not(switch, client, monkeypatch):
    import web.record_page as record_page
    monkeypatch.setattr(record_page, 'licence_html', lambda credit: '')
    response = client.get(RECORD)
    assert _head(response)[0] == 'noindex, noarchive'


def test_the_whole_text_of_automatic_transcriptions_needs_only_their_entries(switch, client, monkeypatch):
    """With entries for the identifiers and the automatic transcriptions only, a whole text with
    no edition passes, and one with editions does not."""
    _only(monkeypatch, 'identifiers')
    response = client.get(ONLY_AUTOMATIC)
    assert response.status_code == 200
    assert _head(response) == ('noarchive', 'no-store', False, True, SITE + ONLY_AUTOMATIC)
    # The PGP and FGP texts of the dated letter have no entry here.
    with_editions = client.get(WHOLE)
    assert _head(with_editions)[0] == 'noindex, noarchive'


def test_a_whole_text_that_held_texts_back_is_not_indexable(switch, client, monkeypatch):
    _only(monkeypatch, 'identifiers')
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '2')     # three texts, two requests
    response = client.get(ONLY_AUTOMATIC)
    assert response.status_code == 200 and 'id="withheld"' in response.text
    assert _head(response)[0] == 'noindex, noarchive'


def test_a_whole_text_with_no_text_is_not(switch, client, monkeypatch):
    response = client.get(f'/manuscript/{fx.SYS_BARE}/text')
    assert response.status_code == 200
    assert _head(response)[0] == 'noindex, noarchive'


def test_a_later_window_of_the_whole_text_is_canonical_to_itself(switch, client, monkeypatch):
    response = client.get(WHOLE + '?from=2')
    assert response.status_code == 200
    assert _head(response) == ('noarchive', 'no-store', False, True, SITE + WHOLE + '?from=2')
    assert _head(client.get(WHOLE))[4] == SITE + WHOLE


def test_one_pages_own_page_is_never_indexed(switch, client, monkeypatch):
    response = client.get(PAGE)
    assert response.status_code == 200
    assert _head(response) == ('noindex, noarchive', 'no-store', True, False, f'{SITE}/browse?sys_id={fx.SYS_DATED}')


def test_the_noindex_fallback_keeps_a_header_the_page_set():
    """web/main.py adds noindex only to a /manuscript response that has no X-Robots-Tag of
    its own, so an indexable page's header reaches the crawler."""
    source = (REPO / 'web' / 'main.py').read_text(encoding='utf-8')
    body = re.search(r'async def _mark_non_document_paths_noindex.*?(?=\n@|\nasync def |\nclass |\ndef )',
                     source, re.S).group(0)
    assert "response.headers.setdefault('X-Robots-Tag', 'noindex, noarchive')" in body
    from web.crawler_visibility import should_mark_noindex
    assert should_mark_noindex(RECORD) and should_mark_noindex(WHOLE)


# ---------------------------------------------------------------- robots.txt (RFC 9309)

def _groups(text):
    groups = []
    for block in text.split('\n\n'):
        lines = [line for line in block.splitlines() if line and not line.startswith('#')]
        agents = [line.split(':', 1)[1].strip().lower() for line in lines if line.startswith('User-agent:')]
        rules = [tuple(part.strip() for part in line.split(':', 1)) for line in lines
                 if line.startswith(('Allow:', 'Disallow:'))]
        if agents:
            groups.append((agents, rules))
    return groups


def _rule_regex(path):
    anchored = path.endswith('$')
    pattern = ''.join('.*' if ch == '*' else re.escape(ch) for ch in path.rstrip('$'))
    return re.compile(pattern + ('$' if anchored else ''))


def allowed(text, agent, path):
    groups = _groups(text)
    rules = next((r for agents, r in groups if agent.lower() in agents), None)
    if rules is None:
        rules = next((r for agents, r in groups if '*' in agents), [])
    best = None
    for kind, rule in rules:
        if rule and _rule_regex(rule).match(path):
            key = (len(rule), kind == 'Allow')
            if best is None or key > best[0]:
                best = (key, kind)
    return best is None or best[1] == 'Allow'


def test_the_matcher_reads_the_wildcard_as_rfc_9309_does():
    text = 'User-agent: *\nDisallow: /manuscript/*/page/\nDisallow: /api/\n'
    assert allowed(text, 'Googlebot', '/manuscript/99/text')
    assert not allowed(text, 'Googlebot', '/manuscript/99/page/IE1_P1_FL1')
    assert not allowed(text, 'Googlebot', '/api/search')


def test_the_matcher_lets_the_longer_allow_through_a_shorter_disallow():
    text = 'User-agent: *\nDisallow: /manuscript\nAllow: /manuscript/*/text\n'
    assert allowed(text, 'Googlebot', '/manuscript/99/text')
    assert allowed(text, 'Googlebot', '/manuscript/99/text?from=51')
    assert not allowed(text, 'Googlebot', '/manuscript/99')
    assert not allowed(text, 'Googlebot', '/manuscript?shelfmark=T-S%2012.123')
    assert not allowed(text, 'Googlebot', '/manuscript/99/page/IE1_P1_FL1')


def test_robots_txt_opens_the_whole_texts_first_and_the_records_last(switch, monkeypatch):
    _only(monkeypatch)
    closed = _site().get('/robots.txt').text
    switch(False)
    assert _site().get('/robots.txt').text == closed      # the switch alone changes nothing
    general = closed.split('\n\n', 1)[0]
    assert 'Disallow: /manuscript\n' in general + '\n' and '/manuscript/*' not in closed
    switch(True)
    _only(monkeypatch, 'identifiers')
    texts = _site().get('/robots.txt').text
    # Two groups carry the stage's lines: the general one and the one that repeats it for the
    # crawlers kept off /browse (web/crawler_visibility.py::BROWSE_LIMITED_ROBOTS_AGENTS).
    assert texts == closed.replace('Disallow: /manuscript\n', 'Disallow: /manuscript\nAllow: /manuscript/*/text\n', 2)
    _only(monkeypatch, 'identifiers', 'nli_catalogue')
    opened = _site().get('/robots.txt').text
    assert opened == closed.replace('Disallow: /manuscript\n', 'Disallow: /manuscript/*/page/\n', 2)
    for agent in ('Googlebot', 'bingbot', 'GPTBot', 'SomeNewCrawler'):
        # The whole texts first: the records and one page's own page stay closed.
        assert allowed(texts, agent, WHOLE) and allowed(texts, agent, WHOLE + '?from=51')
        assert not allowed(texts, agent, RECORD) and not allowed(texts, agent, PAGE)
        # Then the records too; one page's own page stays closed.
        assert allowed(opened, agent, RECORD) and allowed(opened, agent, WHOLE)
        assert not allowed(opened, agent, PAGE)
        for robots in (texts, opened):
            assert not allowed(robots, agent, '/api/search') and allowed(robots, agent, '/browse')
    for agent in ('GoogleOther', 'Meta-WebIndexer', 'ElevenlabsCrawler'):
        # The same stages, and /browse refused throughout.
        assert allowed(texts, agent, WHOLE) and not allowed(texts, agent, RECORD)
        assert allowed(opened, agent, RECORD) and not allowed(opened, agent, PAGE)
        for robots in (closed, texts, opened):
            assert not allowed(robots, agent, '/browse') and not allowed(robots, agent, '/api/search')
    for robots in (closed, texts, opened):
        for agent in ('ChatGPT-User', 'Claude-User', 'Perplexity-User'):
            assert allowed(robots, agent, PAGE) and allowed(robots, agent, RECORD)
        for agent in ('archive.org_bot', 'ia_archiver'):
            assert not allowed(robots, agent, RECORD) and not allowed(robots, agent, WHOLE)
        assert not allowed(robots, 'SemrushBot', WHOLE)
    assert not allowed(closed, 'Googlebot', RECORD) and not allowed(closed, 'Googlebot', WHOLE)


CLOSED_SENTENCE = ("- robots.txt closes user-account and admin paths and /api/ to crawlers, and\n"
                   "  opens /manuscript only to fetchers that act on a person's request.\n")


def test_llms_txt_says_what_robots_txt_does(switch, monkeypatch):
    _only(monkeypatch)
    closed = _site().get('/llms.txt').text
    assert CLOSED_SENTENCE in closed
    _only(monkeypatch, 'identifiers')
    texts = _site().get('/llms.txt').text
    assert texts.replace(indexing.llms_robots_lines(), '') == closed.replace(CLOSED_SENTENCE, '')
    assert ("It opens each manuscript's whole text (/manuscript/<sys_id>/text) to every crawler, and "
            "the rest of /manuscript only to fetchers that act on a person's request.") in ' '.join(texts.split())
    _only(monkeypatch, 'identifiers', 'nli_catalogue')
    opened = _site().get('/llms.txt').text
    assert opened.replace(indexing.llms_robots_lines(), '') == closed.replace(CLOSED_SENTENCE, '')
    assert ("It opens /manuscript to every crawler except one page's own page "
            "(/manuscript/<sys_id>/page/<uid>)") in ' '.join(opened.split())


# ---------------------------------------------------------------- the sitemap

def _index_entries(client):
    return re.findall(r'<loc>([^<]+)</loc>', client.get('/sitemap.xml').text)


def test_the_sitemap_lists_what_robots_txt_opens_in_released_steps(switch, monkeypatch):
    _only(monkeypatch)
    site = _site()
    browse_only = _index_entries(site)
    assert browse_only and not any('sitemap-manuscript-' in entry for entry in browse_only)
    monkeypatch.setenv(indexing.SITEMAP_CHUNKS_ENV, '3')
    assert _index_entries(site) == browse_only                # the switch is on; no page can pass
    assert site.get('/sitemap-manuscript-texts-0.xml').status_code == 404
    _only(monkeypatch, 'identifiers')
    monkeypatch.delenv(indexing.SITEMAP_CHUNKS_ENV)
    assert _index_entries(site) == browse_only                # no step released
    assert site.get('/sitemap-manuscript-texts-0.xml').status_code == 404
    monkeypatch.setenv(indexing.SITEMAP_CHUNKS_ENV, '3')
    assert _index_entries(site) == browse_only + [f'{SITE}/sitemap-manuscript-texts-0.xml']
    texts = site.get('/sitemap-manuscript-texts-0.xml')
    from web.sitemap_cache import SITEMAP_CACHE_CONTROL
    assert texts.status_code == 200 and texts.headers['content-type'].startswith('application/xml')
    assert texts.headers['cache-control'] == SITEMAP_CACHE_CONTROL and texts.headers['content-encoding'] == 'gzip'
    assert re.findall(r'<loc>([^<]+)</loc>', texts.text) == [
        f'{SITE}/manuscript/{sys_id}/text' for sys_id in sorted(fx.PAGE_MAP)]
    plain = site.get('/sitemap-manuscript-texts-0.xml', headers={'Accept-Encoding': 'identity'})
    assert 'content-encoding' not in plain.headers and plain.text == texts.text
    assert site.get('/sitemap-manuscript-texts-1.xml').status_code == 404
    assert site.get('/sitemap-manuscript-records-0.xml').status_code == 404   # the records stay closed
    _only(monkeypatch, 'identifiers', 'nli_catalogue')
    assert _index_entries(site)[-2:] == [f'{SITE}/sitemap-manuscript-texts-0.xml',
                                         f'{SITE}/sitemap-manuscript-records-0.xml']
    records = re.findall(r'<loc>([^<]+)</loc>', site.get('/sitemap-manuscript-records-0.xml').text)
    assert records == [f'{SITE}/manuscript/{sys_id}' for sys_id in sorted(fx.PAGE_CATALOGUE)]
    monkeypatch.setenv(indexing.SITEMAP_CHUNKS_ENV, '0')     # a step taken back: a kept file is not sent
    assert site.get('/sitemap-manuscript-texts-0.xml').status_code == 404


def test_the_sitemap_waits_for_the_catalogue(switch, monkeypatch):
    monkeypatch.setenv(indexing.SITEMAP_CHUNKS_ENV, '1')
    from web.state import state
    monkeypatch.setattr(state, 'meta_mgr', fx.manager(fx.PAGE_CATALOGUE, loaded=False))
    assert indexing.sitemap_index_entries() == []
    assert indexing._sitemap_ids == {}


def _small_files(monkeypatch):
    """Browse files of two manuscripts and records files of four, as the real 20,000 and 40,000:
    the fixture's 11 manuscripts fill six Browse files and three records files."""
    import web.sitemap_cache as sitemap_cache
    monkeypatch.setattr(sitemap_cache, 'CHUNK_SIZE', 2)
    monkeypatch.setattr(indexing, 'SITEMAP_CHUNK', 4)
    assert len(fx.PAGE_CATALOGUE) == 11


def _listed(client):
    """(the index's Browse files by number, the manuscripts they list, the manuscripts the
    records files list): every file the index names, fetched."""
    browse_files, browse_ids, record_ids = [], [], []
    for entry in _index_entries(client):
        path = entry[len(SITE):]
        found = re.fullmatch(r'/sitemap-manuscripts-(\d+)\.xml', path)
        if found:
            browse_files.append(int(found.group(1)))
            browse_ids += sorted(set(re.findall(r'/browse\?sys_id=(\d+)', client.get(path).text)))
        elif path.startswith('/sitemap-manuscript-records-'):
            record_ids += re.findall(r'/manuscript/(\d+)</loc>', client.get(path).text)
    return browse_files, browse_ids, record_ids


def test_each_released_records_file_takes_its_manuscripts_out_of_the_browse_files_listed(switch, monkeypatch):
    """Each manuscript is listed once, by its record page or by Browse: a records file holds the
    manuscripts of two Browse files, in the same order, so each one released takes two Browse
    files out of the index, and the last records file the last, shorter Browse file. The files
    left out are still served."""
    _small_files(monkeypatch)
    every = sorted(fx.PAGE_CATALOGUE)
    site = _site()
    assert _listed(site) == ([0, 1, 2, 3, 4, 5], every, [])           # nothing released
    for released, browse_files in ((1, [2, 3, 4, 5]), (2, [4, 5]), (3, []), (9, [])):
        monkeypatch.setenv(indexing.SITEMAP_CHUNKS_ENV, str(released))
        files, browse_ids, record_ids = _listed(site)
        assert files == browse_files, released
        assert record_ids == every[:released * 4] and browse_ids == every[released * 4:], released
    left_out = site.get('/sitemap-manuscripts-0.xml')
    assert left_out.status_code == 200 and every[0] in left_out.text
    entries = _index_entries(site)
    assert entries[0] == f'{SITE}/sitemap-static.xml' and entries[1] == f'{SITE}/sitemap-manuscript-texts-0.xml'


@pytest.mark.parametrize('state_name', ['off', 'withdraw', 'texts only', 'records excluded',
                                        'another manuscript in the catalogue'])
def test_browse_keeps_every_file_while_a_record_cannot_be_indexed_in_its_place(switch, monkeypatch, state_name):
    """With the switch off or withdrawn, without the records open, with NLI's catalogue data
    excluded (robots.txt still opens the records, and the sitemap still lists them, but every
    record says noindex), or with a catalogue whose records list differs from Browse's (a LOCAL
    number), the index lists every Browse file, as before."""
    _small_files(monkeypatch)
    monkeypatch.setenv(indexing.SITEMAP_CHUNKS_ENV, '9')
    if state_name == 'off':
        switch(False)
    elif state_name == 'withdraw':
        switch('withdraw')
    elif state_name == 'texts only':
        _only(monkeypatch, 'identifiers')
    elif state_name == 'records excluded':
        _credit(monkeypatch, 'nli_catalogue', exclude=True)
        assert indexing.robots_stage() == 'all'
    else:
        from web.state import state
        rows = {**fx.PAGE_CATALOGUE, '970000000010205171': ('My Library 1', 'LOCAL', '', ['My Library 1'])}
        monkeypatch.setattr(state, 'meta_mgr', fx.manager(rows))
    from web.state import state
    assert _listed(_site())[0] == [0, 1, 2, 3, 4, 5]
    assert indexing.records_cover(sorted(state.meta_mgr.csv_bank)) == 0


def test_the_index_reads_the_catalogue_once_a_request(switch, monkeypatch):
    """The catalogue may finish loading during a request. The index answers from its one read:
    nothing listed and nothing kept, never a manuscript listed twice or left out for a day; the
    next request lists every manuscript once."""
    _small_files(monkeypatch)
    monkeypatch.setenv(indexing.SITEMAP_CHUNKS_ENV, '1')
    from web.sitemap_cache import LOADING_CACHE_CONTROL
    from web.state import state
    site = _site()
    reads = []

    def loaded():
        reads.append(1)
        return len(reads) > 1                 # loading finishes right after the first read

    monkeypatch.setattr(state.meta_mgr, 'catalogue_loaded', loaded)
    first = site.get('/sitemap.xml')
    assert reads and re.findall(r'<loc>([^<]+)</loc>', first.text) == [f'{SITE}/sitemap-static.xml']
    assert first.headers['cache-control'] == LOADING_CACHE_CONTROL
    every = sorted(fx.PAGE_CATALOGUE)
    assert _listed(site) == ([2, 3, 4, 5], every[4:], every[:4])


def test_no_browse_file_is_left_out_while_the_catalogue_is_read(switch, monkeypatch):
    monkeypatch.setenv(indexing.SITEMAP_CHUNKS_ENV, '9')
    from web.state import state
    monkeypatch.setattr(state, 'meta_mgr', fx.manager(fx.PAGE_CATALOGUE, loaded=False))
    assert indexing.records_cover([]) == 0
    assert indexing.records_cover(sorted(fx.PAGE_CATALOGUE)) == 0
    assert _index_entries(_site()) == [f'{SITE}/sitemap-static.xml']


def test_the_plain_pages_sitemaps_carry_no_session():
    from web.framework_patches import _is_crawler_file_path
    for path in ('/sitemap-manuscript-texts-0.xml', '/sitemap-manuscript-records-12.xml'):
        assert _is_crawler_file_path(path)
    assert not _is_crawler_file_path('/sitemap-manuscript-other-0.xml')


# ---------------------------------------------------------------- the way back (review findings)

GOOGLEBOT = 'Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)'
BROWSER = 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/149.0 Safari/537.36'


def test_withdrawing_keeps_every_opened_address_fetchable_and_every_page_noindex(switch, client, monkeypatch):
    """The only way back from on: robots.txt keeps its widest opened form (every plain page
    but one page's own page), so a crawler can still fetch each page that was open and read its
    noindex; the pages say noindex; the sitemap lists no plain page."""
    _only(monkeypatch, 'identifiers')
    monkeypatch.setenv(indexing.SITEMAP_CHUNKS_ENV, '3')
    assert _head(client.get(ONLY_AUTOMATIC))[0] == 'noarchive'           # on: indexable
    switch('withdraw')
    robots = _site().get('/robots.txt').text
    for agent in ('Googlebot', 'bingbot'):
        assert allowed(robots, agent, ONLY_AUTOMATIC) and allowed(robots, agent, RECORD)
        assert not allowed(robots, agent, PAGE)
    for path in (ONLY_AUTOMATIC, RECORD, WHOLE):
        response = client.get(path, headers={'User-Agent': GOOGLEBOT})
        assert response.status_code == 200
        assert _head(response)[:4] == ('noindex, noarchive', 'no-store', True, False)
    assert not any('sitemap-manuscript-' in entry for entry in _index_entries(_site()))
    assert _site().get('/sitemap-manuscript-texts-0.xml').status_code == 404
    assert "noindex" in ' '.join(_site().get('/llms.txt').text.split())


def test_withdrawing_needs_no_entry(switch, monkeypatch):
    """Whatever the registry holds by then, withdrawing keeps the widest form open."""
    _only(monkeypatch)
    switch('withdraw')
    assert indexing.robots_stage() == 'withdraw'
    robots = _site().get('/robots.txt').text
    assert allowed(robots, 'Googlebot', RECORD) and not allowed(robots, 'Googlebot', PAGE)


def test_off_is_closed_whatever_came_before(switch, monkeypatch):
    """Off is today's policy, byte for byte: the way back from on is withdraw, not off."""
    switch(False)
    assert indexing.robots_stage() == 'closed'
    assert 'Disallow: /manuscript\n' in _site().get('/robots.txt').text


def test_the_switch_reads_its_three_states(monkeypatch):
    from web import feature_flags
    for raw, mode in (('', 'off'), ('0', 'off'), ('false', 'off'), ('1', 'on'), ('true', 'on'),
                      ('ON', 'on'), ('withdraw', 'withdraw'), (' Withdraw ', 'withdraw'),
                      ('withdrawn', 'withdraw'), ('something else', 'off')):
        monkeypatch.setenv('MANUSCRIPT_INDEXING_ENABLED', raw)
        assert feature_flags.manuscript_indexing_mode() == mode, raw
    monkeypatch.delenv('MANUSCRIPT_INDEXING_ENABLED')
    assert feature_flags.manuscript_indexing_mode() == 'off'


def test_an_excluded_entry_keeps_robots_open_while_its_pages_leave(switch, client, monkeypatch):
    """A source excluded while the switch stays on: its entry is marked excluded, never
    deleted. Its pages say noindex; robots.txt stays as it was, so they can be read."""
    _only(monkeypatch, 'identifiers')
    _credit(monkeypatch, 'identifiers', exclude=True)
    assert indexing.robots_stage() == 'texts'
    assert allowed(_site().get('/robots.txt').text, 'Googlebot', ONLY_AUTOMATIC)
    assert _head(client.get(ONLY_AUTOMATIC))[0] == 'noindex, noarchive'


def test_a_page_that_stops_qualifying_stays_fetchable(switch, client, monkeypatch):
    """A page whose sources change (the dated letter has PGP and FGP texts, with no terms) says
    noindex while robots.txt keeps it fetchable."""
    _only(monkeypatch, 'identifiers')
    robots = _site().get('/robots.txt').text
    assert allowed(robots, 'Googlebot', WHOLE)
    response = client.get(WHOLE, headers={'User-Agent': GOOGLEBOT})
    assert response.status_code == 200 and response.headers['x-robots-tag'] == 'noindex, noarchive'


def test_every_automatic_text_must_stand_in_its_credited_block(switch, monkeypatch):
    """Two automatic texts, one credit above them in their section: a text outside that section
    is not credited by it, though the page has every string the credit needs."""
    _only(monkeypatch, 'identifiers')
    second = '<article><h3>Page 2</h3><div id="text-P2" class="text"><bdi>MORE</bdi></div></article>'
    placements = TEXT_PLACEMENTS + (indexing.Placement('midrash', 'text-P2', 'section'),)
    inside = MIDRASH_BODY.replace('</section>' + '', '', 0).replace(PAGE_TEXT, PAGE_TEXT + second)
    assert _text_page(inside, placements, texts=2).indexable
    outside = MIDRASH_BODY + '<div>' + second + '</div>'
    assert _text_page(outside, placements, texts=2).uncredited == ['midrash']


@pytest.mark.parametrize('wrap', [
    ('<div hidden>', '</div>'),
    ('<div style="display:none">', '</div>'),
    ('<div style="visibility: hidden">', '</div>'),
    ('<div aria-hidden="true">', '</div>'),
    ('<template>', '</template>'),
    ('<noscript>', '</noscript>'),
])
def test_a_credit_a_reader_cannot_see_does_not_count(switch, monkeypatch, wrap):
    _only(monkeypatch, 'identifiers')
    hidden = MIDRASH_BODY.replace(MIDRASH_CREDIT, wrap[0] + MIDRASH_CREDIT + wrap[1])
    assert _text_page(hidden).uncredited == ['midrash']


def test_credit_words_inside_a_transcription_do_not_count(switch, monkeypatch):
    """A text that quotes the credit (an earlier page's transcription) is not the credit."""
    _only(monkeypatch, 'identifiers')
    quoted = ('<article><h3>Page 0</h3><div id="text-P0" class="text"><bdi>' + MIDRASH_CREDIT
              + '</bdi></div></article>')
    body = MIDRASH_BODY.replace(MIDRASH_CREDIT + PAGE_TEXT, quoted + PAGE_TEXT)
    assert _text_page(body).uncredited == ['midrash']


def test_a_quota_cut_whole_text_asks_a_search_engine_to_come_back(switch, client, monkeypatch):
    """A whole text cut short by the caller's limits is not the page: a search engine is told
    to come back (429, Retry-After), never handed a partial page marked noindex."""
    _only(monkeypatch, 'identifiers')
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '2')     # three texts, two requests
    response = client.get(ONLY_AUTOMATIC, headers={'User-Agent': GOOGLEBOT})
    assert response.status_code == 429 and int(response.headers['retry-after']) > 0
    assert response.headers['x-robots-tag'] == 'noindex, noarchive' and 'THE AUTOMATIC' not in response.text
    assert response.headers['cache-control'] == 'no-store'


def test_a_person_still_gets_the_partial_page(switch, client, monkeypatch):
    _only(monkeypatch, 'identifiers')
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '2')
    for user_agent in (BROWSER, 'Claude-User/1.0', ''):
        from web.search_api import _browse_rate_limiter
        _browse_rate_limiter.reset_for_tests()
        response = client.get(ONLY_AUTOMATIC, headers={'User-Agent': user_agent})
        assert response.status_code == 200 and 'id="withheld"' in response.text, user_agent
        assert response.headers['x-robots-tag'] == 'noindex, noarchive'


@pytest.mark.parametrize('mode', [False, 'withdraw'])
def test_off_or_withdrawing_a_search_engine_gets_the_partial_page_as_before(switch, client, monkeypatch, mode):
    _only(monkeypatch, 'identifiers')
    switch(mode)
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '2')
    response = client.get(ONLY_AUTOMATIC, headers={'User-Agent': GOOGLEBOT})
    assert response.status_code == 200 and 'id="withheld"' in response.text
    assert response.headers['x-robots-tag'] == 'noindex, noarchive'


def test_a_record_read_in_part_asks_a_search_engine_to_come_back(switch, client, monkeypatch):
    """The same for a record a part of which could not be read just now (503, Retry-After); a
    person gets the record with that part's "Could not be read just now", as before."""
    from web.state import state
    monkeypatch.setattr(state, 'searcher', None)         # the page list cannot be read
    crawler = client.get(RECORD, headers={'User-Agent': GOOGLEBOT})
    assert crawler.status_code == 503 and int(crawler.headers['retry-after']) > 0
    assert crawler.headers['x-robots-tag'] == 'noindex, noarchive'
    person = client.get(RECORD, headers={'User-Agent': BROWSER})
    assert person.status_code == 200 and 'Could not be read just now' in person.text


def test_a_page_that_could_not_pass_anyway_is_not_retried(switch, client, monkeypatch):
    """Retry only where the cut is all that keeps the page out: the dated letter's PGP and FGP
    texts have no terms, so its cut page is the partial page with noindex, as before."""
    _only(monkeypatch, 'identifiers')
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '2')
    response = client.get(WHOLE, headers={'User-Agent': GOOGLEBOT})
    assert response.status_code == 200 and response.headers['x-robots-tag'] == 'noindex, noarchive'


# ---------------------------------------------------------------- a credit is the attribution, never the data

FJMS_LINE = "From the Friedberg Genizah Project's catalogue database."


def _fjms_terms(monkeypatch):
    """The FJMS catalogue's credit asks for its whole line (and any address)."""
    _credit(monkeypatch, 'fjms_catalogue', name=FJMS_LINE, link='')


def _only_fjms_part(monkeypatch, name, value):
    """The record's FJMS parts all empty but *name*, which reads *value*."""
    import shared.manuscript_record as manuscript_record
    empty = {'read_domains': [], 'read_catalogue': {}, 'read_catalogue_refs': [], 'read_bibliography': []}
    empty[name] = value
    for reader, found in empty.items():
        monkeypatch.setattr(manuscript_record, reader, lambda sys_id, found=found: found)


@pytest.mark.parametrize('reader, value, section', [
    ('read_catalogue', {'records': [{'unit_catalog_rec_id': 1, 'title': FJMS_LINE, 'source_name': 'A catalogue'}]},
     'catalogue'),
    ('read_bibliography', [{'article_name': FJMS_LINE, 'title_year': '1990'}], 'bibliography'),
])
def test_catalogue_data_quoting_a_credit_is_not_the_credit(switch, client, monkeypatch, reader, value, section):
    """The record's catalogue title, or a bibliography entry, that holds the credit's words is
    the source's data, not its credit: without the credit line the record is not indexable."""
    from tests.test_record_page import visible
    _fjms_terms(monkeypatch)
    _only_fjms_part(monkeypatch, reader, value)
    credited = client.get(RECORD)
    assert credited.status_code == 200 and _head(credited)[0] == 'noarchive'
    import web.record_page as record_page
    monkeypatch.setattr(record_page, '_fgp_line', lambda: '')
    uncredited = client.get(RECORD)
    section_html = uncredited.text[uncredited.text.index(f'id="{section}"'):]
    assert FJMS_LINE in visible(section_html[:section_html.index('</section>')])   # the data says it
    assert _head(uncredited)[0] == 'noindex, noarchive'


def _pgp_version(key, citation, *, where='', fragments=()):
    from shared.page_texts import Version
    from shared.transcription_credits import KIND_PGP, TranscriptionCredit
    credit = TranscriptionCredit(kind=KIND_PGP, heading='Transcription: Princeton Geniza Project',
                                 citation_lines=[citation])
    return Version(key=key, provider='pgp', translation=False, credit=credit, text='EDITION TEXT',
                   where=where, fragments=list(fragments))


@pytest.mark.parametrize('kind', ['where', 'fragments'])
def test_a_scholarly_texts_own_metadata_quoting_a_credit_is_not_the_credit(switch, monkeypatch, kind):
    """In a scholarly text's article, its place ([recto]) and the fragments it names are the
    source's data; only its credit (heading, citation rows) counts."""
    from web import transcription_page as tp
    _credit(monkeypatch, 'pgp_editions', name='A. Credited Scholar', link='')
    credited = _pgp_version('pgp:1', 'A. Credited Scholar')
    if kind == 'where':
        quoting = _pgp_version('pgp:2', 'Someone Else', where='A. Credited Scholar')
    else:
        quoting = _pgp_version('pgp:2', 'Someone Else',
                               fragments=[{'shelfmark': 'A. Credited Scholar', 'sys_id': None},
                                          {'shelfmark': 'T-S 1.2', 'sys_id': None}])
    body = ('<h1>T-S 1.1</h1><section id="editions">'
            + tp.version_html(fx.SYS, credited, text_cap=10000, on_page=False)
            + tp.version_html(fx.SYS, quoting, text_cap=10000, on_page=False) + '</section>')
    assert 'A. Credited Scholar' in body.split('id="text-pgp-1"', 1)[1]          # the data says it
    shown = {'pgp_editions'}
    first = (indexing.Placement('pgp_editions', 'text-pgp-1', 'article'),)
    both = first + (indexing.Placement('pgp_editions', 'text-pgp-2', 'article'),)
    assert indexing.decide(shown, body, complete=True, texts=1, placements=first).indexable
    assert indexing.decide(shown, body, complete=True, texts=2, placements=both).uncredited == ['pgp_editions']


def test_only_a_marked_attribution_counts_and_the_other_rules_hold_inside_it(switch, monkeypatch):
    _only(monkeypatch, 'identifiers')
    unmarked = MIDRASH_BODY.replace('<div class="credit">', '<div>')
    assert _text_page(unmarked).uncredited == ['midrash']
    hidden_inside = MIDRASH_BODY.replace('<p>Licence: CC BY 4.0', '<p hidden>Licence: CC BY 4.0')
    assert _text_page(hidden_inside).uncredited == ['midrash']
    styled_inside = MIDRASH_BODY.replace('<p>Licence: CC BY 4.0', '<p style="display: none">Licence: CC BY 4.0')
    assert _text_page(styled_inside).uncredited == ['midrash']
    # The licence linked outside the marked credit is not the credit's link.
    link = ('<a href="https://creativecommons.org/licenses/by/4.0/">'
            'https://creativecommons.org/licenses/by/4.0/</a>')
    moved = MIDRASH_BODY.replace(link, 'https://creativecommons.org/licenses/by/4.0/').replace(
        '<section id="pages">', '<section id="pages"><p>' + link + '</p>')
    assert _text_page(moved).uncredited == ['midrash']


def test_every_credit_the_registry_asks_for_is_rendered_marked():
    """The renderers write each credit line inside the attribution marker: the automatic
    transcriptions' credit, a scholarly text's heading and citation, an edition's line on the
    record, and the record's source lines (NLI's catalogue, the FJMS catalogue, the Bodleian)."""
    import web.record_page as rp
    from shared import manuscript_record
    from web import transcription_page as tp
    credit = manuscript_record.automatic_transcription_credit()
    assert rp._credit_html(credit).startswith('<div class="credit">')
    assert tp.automatic_html('TEXT', text_cap=100).count('class="credit"') == 2   # heading, then rows
    assert rp._fgp_line().startswith('<p class="credit">')
    assert rp._nli_catalogue_line(fx.SYS).startswith('<p class="credit">')
    edition = rp._edition_line({'source_scholar': 'S. D. Goitein', 'page_info': 'recto', 'pgp_url': 'https://x/1'}, 'pgp')
    assert edition.count('class="credit"') == 2 and 'recto' not in ''.join(
        re.findall(r'<span class="credit">(.*?)</span>', edition))


# ---------------------------------------------------------------- the credit rule
#
# A plain page may be indexed when every source it shows is credited on it in a reasonable way:
# the source's name and a link to it, and its licence where the repository records one, inside
# the page's marked credit (class="credit"). Every source the two pages can show has an entry,
# none excluded by default; a page that shows a source without its credit is not indexable; a
# source marked excluded keeps every page that shows it out, while robots.txt stays as it is.

RULE_NLI = ('National Library of Israel', 'https://www.nli.org.il/', '')
RULE_FGP = ('Friedberg Genizah Project', 'https://fjms.genizah.org/', '')
RULE_PGP = ('Princeton Geniza Project', 'https://geniza.princeton.edu/', '')
RULE_CREDITS = {
    'identifiers': RULE_NLI,
    'nli_catalogue': RULE_NLI,
    'fjms_catalogue': RULE_FGP,
    'pgp_document': RULE_PGP,
    'pgp_editions': RULE_PGP,
    'fgp_editions': RULE_FGP,
    'midrash': ('MiDRASH', 'https://doi.org/10.5281/zenodo.17734473', 'CC BY 4.0'),
    'bodleian_catalogue': ('Bodleian Libraries', 'https://hebrew.bodleian.ox.ac.uk/', ''),
    'nli_crossref': RULE_NLI,
}


def _spy(monkeypatch, name):
    """The decisions web/manuscript_indexing.py's *name* returns, in order."""
    seen, original = [], getattr(indexing, name)

    def spy(*args, **kwargs):
        seen.append(original(*args, **kwargs))
        return seen[-1]
    monkeypatch.setattr(indexing, name, spy)
    return seen


def _exclude(monkeypatch, *keys):
    sources = {key: (dataclasses.replace(source, credit=dataclasses.replace(source.credit, exclude=True))
                     if key in keys else source) for key, source in indexing.SOURCES.items()}
    monkeypatch.setattr(indexing, 'SOURCES', sources)


def test_every_source_the_pages_show_has_its_credit_and_none_is_excluded():
    assert {key: (s.credit.name, s.credit.link, s.credit.licence) for key, s in indexing.SOURCES.items()} == RULE_CREDITS
    assert not any(source.credit.exclude for source in indexing.SOURCES.values())
    for key in ('identifiers', 'pgp_editions', 'fgp_editions', 'bodleian_catalogue'):
        assert indexing.SOURCES[key].credit.name_he, key          # the name the Hebrew UI has
    assert indexing.SOURCES['midrash'].credit.licence_url == 'https://creativecommons.org/licenses/by/4.0/'
    for source in indexing.SOURCES.values():
        assert source.credit.recorded                              # where the repository names it


def test_a_record_with_every_source_credited_is_indexable(switch, client, monkeypatch):
    decisions = _spy(monkeypatch, 'for_record')
    response = client.get(RECORD)
    assert response.status_code == 200
    assert decisions[-1].reasons == [] and decisions[-1].indexable
    assert _head(response) == ('noarchive', 'no-store', False, True, SITE + RECORD)


def test_a_whole_text_with_its_editions_credited_is_indexable(switch, client, monkeypatch):
    """The dated letter's PGP and FGP editions and translations, and its automatic
    transcription, each credited: the page is indexable; so is a whole text of automatic
    transcriptions only."""
    decisions = _spy(monkeypatch, 'for_whole_text')
    for path in (WHOLE, ONLY_AUTOMATIC):
        response = client.get(path)
        assert response.status_code == 200
        assert decisions[-1].reasons == [], (path, decisions[-1].reasons)
        assert _head(response) == ('noarchive', 'no-store', False, True, SITE + path)


def test_a_source_shown_without_its_credit_keeps_the_page_out(switch, client, monkeypatch):
    import web.record_page as record_page
    decisions = _spy(monkeypatch, 'for_record')
    monkeypatch.setattr(record_page, '_fgp_line', lambda: '')     # the FJMS catalogue's credit line
    response = client.get(RECORD)
    assert decisions[-1].uncredited == ['fjms_catalogue'] and not decisions[-1].indexable
    assert _head(response)[0] == 'noindex, noarchive'
    # A scholarly text whose credit names neither its project nor its address, on the whole text.
    texts = _spy(monkeypatch, 'for_whole_text')
    monkeypatch.setattr(record_page, 'source_note', lambda key, credit: '')
    response = client.get(WHOLE)
    assert 'fgp_editions' in texts[-1].uncredited and _head(response)[0] == 'noindex, noarchive'


def test_an_excluded_source_keeps_every_page_that_shows_it_out(switch, client, monkeypatch):
    _exclude(monkeypatch, 'pgp_editions')
    decisions = _spy(monkeypatch, 'for_whole_text')
    response = client.get(WHOLE)
    assert decisions[-1].excluded == ['pgp_editions'] and _head(response)[0] == 'noindex, noarchive'
    assert _head(client.get(ONLY_AUTOMATIC))[0] == 'noarchive'     # no PGP text there
    assert allowed(_site().get('/robots.txt').text, 'Googlebot', WHOLE)   # still fetchable
    assert fx.SYS_DATED in WHOLE


def _shown(monkeypatch):
    """The sources each record page shows, in order (web/manuscript_indexing.py::record_sources)."""
    seen, original = [], indexing.record_sources

    def spy(record):
        seen.append(original(record))
        return seen[-1]
    monkeypatch.setattr(indexing, 'record_sources', spy)
    return seen


def test_a_record_with_its_pgp_document_and_editions_credited_is_indexable(switch, client, monkeypatch):
    """The dated letter's record: its PGP document and the PGP and FGP edition lines, each with
    its project named and linked, beside the catalogue, the page list and the images."""
    shown = _shown(monkeypatch)
    path = f'/manuscript/{fx.SYS_DATED}'
    response = client.get(path)
    assert {'pgp_document', 'pgp_editions', 'fgp_editions'} <= shown[-1][0]
    assert _head(response) == ('noarchive', 'no-store', False, True, SITE + path)


def test_an_oxford_leaf_with_its_bodleian_part_credited_is_indexable(switch, client, monkeypatch, tmp_path):
    import json

    from shared.codicological import CodicologicalManager
    from shared.config import Config
    from tests.test_record_page_oxford_part import LEAF_1, OXFORD_PARTS, OXFORD_ROWS
    from web.state import state
    oxford = tmp_path / 'oxford.json'
    oxford.write_text(json.dumps(OXFORD_PARTS), encoding='utf-8')
    monkeypatch.setattr(Config, 'OXFORD_DB', str(oxford))
    manager = fx.manager({**fx.CATALOGUE, **OXFORD_ROWS})
    manager.codico_mgr = CodicologicalManager()
    assert manager.codico_mgr.load(csv_bank=manager.csv_bank)
    monkeypatch.setattr(state, 'meta_mgr', manager)
    monkeypatch.setattr(state, 'searcher', fx.searcher())
    shown = _shown(monkeypatch)
    path = f'/manuscript/{LEAF_1}'
    response = client.get(path)
    assert 'bodleian_catalogue' in shown[-1][0]
    assert _head(response) == ('noarchive', 'no-store', False, True, SITE + path)
    import web.record_page as record_page
    monkeypatch.setattr(record_page, '_site', lambda key: 'https://example.org/' if key == 'bodleian_catalogue'
                        else indexing.CREDITS[key].link)
    assert _head(client.get(path))[0] == 'noindex, noarchive'      # the part's credit not linked to it
