# -*- coding: utf-8 -*-
"""The search page's empty results area (web/pages/search_empty_state.py, GS-104 (a)).

It said "Ready to search." before any search and after a search that found nothing alike.
The decision is pure and tested first; then the real /search page (the NiceGUI User
simulation of tests/test_web_variant_settings_per_visitor.py: no browser, no index, the
research queue a recorder whose searches find nothing).
"""
from __future__ import annotations

import asyncio
import pytest

from web.pages.search_empty_state import (
    HIDDEN, IDLE, NO_RESULTS, ZERO_IN_SCOPE, bidi_query_html, empty_state_kind, retry_modes,
    run_query_and_mode,
)
from web.pages.search_state import SearchUIState
from web.translations import using_language

RUN = {'query': 'שלום', 'mode': 'literal', 'page_mode': 'exact'}


@pytest.fixture(autouse=True)
def _english_ui():
    with using_language('en'):
        yield


# --- which state -------------------------------------------------------------------------

def _kind(**kw):
    args = dict(last_run=RUN, search_finished=True, raw_count=0, zero_result_refine=False, chain_length=0)
    args.update(kw)
    return empty_state_kind(**args)


def test_nothing_searched_yet_is_ready_to_search():
    assert _kind(last_run=None, search_finished=False) == IDLE


def test_a_finished_search_that_found_nothing_is_no_results():
    assert _kind() == NO_RESULTS


def test_a_search_that_did_not_finish_is_not_called_empty():
    # Refused, never started (a filter lookup gave no answer), or cleared: as before.
    assert _kind(search_finished=False) == IDLE
    assert _kind(last_run=None) == IDLE


def test_rows_every_filter_hides_are_not_no_results():
    assert _kind(raw_count=12) == HIDDEN


def test_a_search_within_results_that_found_nothing_keeps_its_own_state():
    assert _kind(zero_result_refine=True, chain_length=2) == ZERO_IN_SCOPE


def test_a_stale_zero_result_flag_without_a_chain_is_ignored():
    """GS-104: the flag outliving its chain brought "0 results within current scope" back on
    a later plain search that found nothing."""
    assert _kind(zero_result_refine=True, chain_length=0) == NO_RESULTS


def test_search_finished_follows_progress_and_running():
    ss = SearchUIState()
    assert not ss.search_finished()
    ss.progress = 1.0
    assert ss.search_finished()
    ss.is_running = True
    assert not ss.search_finished()


# --- the run's query and mode -----------------------------------------------------------------

def test_the_run_names_its_page_mode():
    assert run_query_and_mode(RUN) == ('שלום', 'exact')
    assert run_query_and_mode({'query': 'x', 'mode': 'literal'}) == ('x', 'exact')   # saved before page_mode
    assert run_query_and_mode({'query': 'x', 'mode': 'fuzzy'}) == ('x', 'fuzzy')
    assert run_query_and_mode(None) == ('', None)


# --- what it offers ---------------------------------------------------------------------------

@pytest.mark.parametrize('mode,offered', [
    ('exact', ('fuzzy', 'variants', 'responsa', 'Catalog')),
    ('variants', ('fuzzy', 'responsa', 'Catalog')),
    ('variants_extended', ('fuzzy', 'responsa', 'Catalog')),
    ('variants_maximum', ('fuzzy', 'responsa', 'Catalog')),
    ('fuzzy', ('variants', 'responsa', 'Catalog')),
])
def test_a_text_search_offers_the_other_modes(mode, offered):
    assert retry_modes(mode, 'שלום', catalog_offered=True) == offered


def test_the_catalogue_only_where_it_is_offered():
    assert retry_modes('exact', 'שלום', catalog_offered=False) == ('fuzzy', 'variants', 'responsa')


@pytest.mark.parametrize('mode', ['responsa', 'Regex', 'Title', 'Shelfmark', 'Catalog', 'pgp_tags', None])
def test_no_retries_after_a_mode_whose_query_is_not_a_plain_word(mode):
    assert retry_modes(mode, 'שלום', catalog_offered=True) == ()


def test_no_retries_for_an_empty_query():
    assert retry_modes('exact', '  ', catalog_offered=True) == ()


# --- the order follows the query (shared/empty_search_offers.py) ---------------------------

from shared.empty_search_offers import (  # noqa: E402
    PASSAGE_FIRST_WORDS, PASSAGE_MIN_LETTERS, offer_order, passage_letters, query_script, word_count,
)

#: 7 long words (50 letters); and a pasted verse of 12 words (43 letters).
SEVEN_WORDS = ' '.join(['ירושלים'] * 6 + ['בירושלים'])
EIGHT_WORDS = 'ויאמר אלהים יהי אור ויהי אור וירא אלהים את האור כי טוב'


@pytest.mark.parametrize('query,script', [
    ('שלום', 'hebrew'), ('שָׁלוֹם 123', 'hebrew'), ('', 'hebrew'),
    ('Saadia', 'other'), ('Fusṭāṭ', 'other'), ('λόγος', 'other'), ('كتاب', 'other'),
    ('שלום letter', 'other'),
])
def test_the_script_of_a_query(query, script):
    assert query_script(query) == script


@pytest.mark.parametrize('query', ['Saadia', 'λόγος', 'كتاب'])
def test_a_query_in_another_script_offers_the_catalogue_first(query):
    assert offer_order('exact', query, catalog_offered=True) == ('Catalog', 'fuzzy', 'variants')
    assert offer_order('fuzzy', query, catalog_offered=True) == ('Catalog', 'variants')
    assert offer_order('exact', query, catalog_offered=False) == ('fuzzy', 'variants')


def test_a_hebrew_query_offers_fuzzy_first_and_the_catalogue_last():
    assert offer_order('exact', 'שלום', catalog_offered=True) == ('fuzzy', 'variants', 'responsa', 'Catalog')
    assert offer_order('variants_maximum', 'שלום', catalog_offered=True) == ('fuzzy', 'responsa', 'Catalog')


def test_letters_are_counted_as_parallels_search_counts_them():
    # Niqqud, punctuation, digits, Latin and spaces are not letters there; finals are.
    assert passage_letters('שָׁלוֹם, עולם! 12 ab') == 8
    assert PASSAGE_MIN_LETTERS == 40     # /parallels has no length parameter: Normal
    assert word_count('  a  b\tc ') == 3


def test_a_short_query_offers_no_passage_search():
    assert offer_order('exact', 'שלום עולם', catalog_offered=True, parallels_offered=True) == (
        'fuzzy', 'variants', 'responsa', 'Catalog')


def test_a_long_query_offers_parallels_after_fuzzy():
    assert word_count(SEVEN_WORDS) == PASSAGE_FIRST_WORDS - 1
    assert passage_letters(SEVEN_WORDS) >= PASSAGE_MIN_LETTERS
    assert offer_order('exact', SEVEN_WORDS, catalog_offered=True, parallels_offered=True) == (
        'fuzzy', 'parallels', 'variants', 'responsa', 'Catalog')
    # Not where letter-level parallels are not served.
    assert offer_order('exact', SEVEN_WORDS, catalog_offered=True, parallels_offered=False) == (
        'fuzzy', 'variants', 'responsa', 'Catalog')
    # After a Fuzzy search, in Fuzzy's place.
    assert offer_order('fuzzy', SEVEN_WORDS, catalog_offered=True, parallels_offered=True) == (
        'parallels', 'variants', 'responsa', 'Catalog')


def test_a_pasted_passage_of_eight_words_offers_parallels_first():
    assert word_count(EIGHT_WORDS) >= PASSAGE_FIRST_WORDS
    assert passage_letters(EIGHT_WORDS) >= PASSAGE_MIN_LETTERS
    assert offer_order('exact', EIGHT_WORDS, catalog_offered=True, parallels_offered=True) == (
        'parallels', 'fuzzy', 'variants', 'responsa', 'Catalog')


def test_eight_short_words_are_not_a_passage():
    query = 'א ב ג ד ה ו ז ח'
    assert offer_order('exact', query, catalog_offered=False, parallels_offered=True) == (
        'fuzzy', 'variants')


def test_no_passage_link_after_another_mode():
    assert offer_order('responsa', EIGHT_WORDS, catalog_offered=True, parallels_offered=True) == ()


# --- mixed direction ----------------------------------------------------------------------

def test_the_query_is_isolated_and_escaped():
    out = bidi_query_html('No results for {query} in Exact.', 'שלום <b>')
    assert out.startswith('No results for <bdi dir="auto"')
    assert '>שלום &lt;b&gt;</bdi> in Exact.' in out


def test_the_hebrew_sentence_has_both_placeholders():
    from shared.genizah_translations import TRANSLATIONS
    he = TRANSLATIONS['No results for {query} in {mode}.']
    assert '{query}' in he and '{mode}' in he
    for key in ('Search again in:', 'The filters hide all {count} results.'):
        assert TRANSLATIONS[key]


# --- the real /search page -----------------------------------------------------------------

from tests.test_web_translations_search import (  # noqa: E402
    _serve_editions_and_translations, _stub_engine, source_choices,
)
from tests.test_web_variant_settings_per_visitor import (  # noqa: E402,F401  (server is a fixture)
    _element, _fire, run, server, submit, wait_for_payloads,
)


def _empty_state(user):
    from nicegui import ui
    return _element(user, ui.column, lambda e: 'search-empty-state' in e.classes)


def _empty_state_parts(user):
    """(texts of its labels and buttons, its HTML sentence, its buttons by text)."""
    from nicegui import ui
    with user._client:
        box = _empty_state(user)
        texts, html_parts, buttons = [], [], {}
        for e in box.descendants():
            if isinstance(e, ui.button) and e.visible:
                texts.append(e.text)
                buttons[e.text] = e
            elif isinstance(e, ui.label):
                texts.append(e.text)
            elif isinstance(e, ui.html):
                html_parts.append(e.content)
        return texts, html_parts, buttons


def _all_label_texts(user):
    from nicegui import ui
    with user._client:
        return [e.text for e in user._client.elements.values() if isinstance(e, ui.label)]


def _fake_catalogue(monkeypatch, total):
    import shared.catalog_text_service as catalog_text_service
    from shared.catalog_text_service import CatalogResult

    class _FakeCatalogService:
        def search(self, query, **opts):
            return CatalogResult(query=query, terms=(), hits=(), total=total, include_translations=True)
    monkeypatch.setattr(catalog_text_service, 'get_catalog_text_service', lambda: _FakeCatalogService())


@pytest.mark.usefixtures('server')
def test_an_empty_search_names_its_query_and_mode_and_offers_the_others(server, monkeypatch):  # noqa: F811
    _stub_engine(monkeypatch)
    _serve_editions_and_translations(monkeypatch)
    _fake_catalogue(monkeypatch, 5)
    seen = {}

    async def driver(a):
        await a.open('/search')
        submit(a, 'שלום')
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(0.5)
        seen['all'] = _all_label_texts(a)
        seen['texts'], seen['html'], buttons = _empty_state_parts(a)
        _fire(a, buttons['Variants'], 'click')
        await wait_for_payloads(server.queue, 2)
        seen['second'] = server.queue.payloads[1]['arguments']

    run(driver, count=1)
    from web.pages.search_empty_state import IDLE_TEXT_LEAD
    assert IDLE_TEXT_LEAD not in seen['all'] and 'Ready to search.' not in seen['all']
    assert seen['html'] and 'No results for <bdi dir="auto"' in seen['html'][0]
    assert '>שלום</bdi> in Exact.' in seen['html'][0]
    assert seen['texts'] == ['Search again in:', 'Fuzzy', 'Variants', 'Advanced: \u200f#שלום',
                             '5 shelfmarks whose catalogue records mention שלום'], seen['texts']
    # One empty state: the catalogue's count is on its button, not a second "no matches" notice.
    assert 'No matches in the transcriptions.' not in seen['all']
    assert seen['second']['mode'] == 'variants' and seen['second']['query_str'] == 'שלום', seen['second']


@pytest.mark.usefixtures('server')
def test_the_catalogue_button_goes_when_the_catalogue_holds_nothing_either(server, monkeypatch):  # noqa: F811
    _stub_engine(monkeypatch)
    _serve_editions_and_translations(monkeypatch)
    _fake_catalogue(monkeypatch, 0)
    seen = {}

    async def driver(a):
        await a.open('/search')
        submit(a, 'שלום')
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(0.5)
        seen['texts'], _html, _buttons = _empty_state_parts(a)

    run(driver, count=1)
    assert seen['texts'] == ['Search again in:', 'Fuzzy', 'Variants', 'Advanced: \u200f#שלום'], seen['texts']


@pytest.mark.usefixtures('server')
def test_without_the_catalogue_no_catalogue_button(server, monkeypatch):  # noqa: F811
    import web.pages.search as search_page
    _stub_engine(monkeypatch)
    monkeypatch.setattr(search_page, 'catalog_available', lambda: False)
    seen = {}

    async def driver(a):
        await a.open('/search')
        submit(a, 'שלום')
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(0.5)
        seen['texts'], _html, buttons = _empty_state_parts(a)
        _fire(a, buttons['Fuzzy'], 'click')
        await wait_for_payloads(server.queue, 2)
        seen['second'] = server.queue.payloads[1]['arguments']

    run(driver, count=1)
    assert seen['texts'] == ['Search again in:', 'Fuzzy', 'Variants', 'Advanced: \u200f#שלום'], seen['texts']
    assert seen['second']['mode'] == 'fuzzy' and seen['second']['query_str'] == 'שלום', seen['second']


@pytest.mark.usefixtures('server')
def test_a_narrowed_empty_search_offers_the_other_choices_in_the_empty_state(server, monkeypatch):  # noqa: F811
    """Moved from the notice under the count: the other Transcriptions choices (All first),
    each re-running the same search with it, now in the one empty state."""
    from nicegui import ui

    import web.pages.search as search_page
    _stub_engine(monkeypatch)
    _serve_editions_and_translations(monkeypatch)
    monkeypatch.setattr(search_page, 'catalog_available', lambda: False)
    seen = {}

    async def driver(a):
        await a.open('/search')
        select = _element(a, ui.select, lambda e: set(e.options) == set(source_choices(True)))
        with a._client:
            select.value = 'editions'
        submit(a, 'שלום')
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(0.3)
        seen['texts'], _html, _buttons = _empty_state_parts(a)
        with a._client:
            link = next(e for e in _empty_state(a).descendants()
                        if isinstance(e, ui.label) and e.text == 'Automatic only')
        _fire(a, link, 'click')
        await wait_for_payloads(server.queue, 2)
        seen['second_sources'] = server.queue.payloads[1]['arguments'].get('sources')

    run(driver, count=1)
    assert seen['texts'] == [
        'No matches with this choice of transcriptions.', 'Try:',
        'All', 'Scholarly and translations', 'Translations only', 'Automatic only',
        'Search again in:', 'Fuzzy', 'Variants', 'Advanced: \u200f#שלום',
    ], seen['texts']
    assert seen['second_sources'] == 'automatic', seen



# --- a re-run keeps the query a text query in the mode asked for ---------------------------

def _rerun_payload(server, monkeypatch, typed, button, catalogue=False):  # noqa: F811
    """Submit *typed* (an explicitly prefixed text search that finds nothing), click the
    empty state's *button*; the second search's arguments. *catalogue*: served (so an English
    query would be routed to it, or to the English-query prompt)."""
    import web.pages.search as search_page
    _stub_engine(monkeypatch)
    _serve_editions_and_translations(monkeypatch)
    if catalogue:
        _fake_catalogue(monkeypatch, 3)
    else:
        monkeypatch.setattr(search_page, 'catalog_available', lambda: False)
    seen = {}

    async def driver(a):
        await a.open('/search')
        submit(a, typed)
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(0.4)
        seen['first'] = server.queue.payloads[0]['arguments']
        _texts, _html, buttons = _empty_state_parts(a)
        _fire(a, buttons[button], 'click')
        await wait_for_payloads(server.queue, 2)
        seen['second'] = server.queue.payloads[1]['arguments']

    run(driver, count=1)
    return seen


@pytest.mark.usefixtures('server')
@pytest.mark.parametrize('button,mode', [('Fuzzy', 'fuzzy'), ('Variants', 'variants')])
def test_a_shelfmark_shaped_text_query_reruns_as_text(server, monkeypatch, button, mode):  # noqa: F811
    seen = _rerun_payload(server, monkeypatch, '=T-S 12.123', button)
    assert seen['first']['query_str'] == 'T-S 12.123', seen
    assert (seen['second']['mode'], seen['second']['query_str']) == (mode, 'T-S 12.123'), seen


@pytest.mark.usefixtures('server')
def test_an_english_text_query_reruns_as_text_not_the_catalogue_or_the_prompt(server, monkeypatch):  # noqa: F811
    seen = _rerun_payload(server, monkeypatch, '=hello', 'Fuzzy', catalogue=True)
    assert (seen['second']['mode'], seen['second']['query_str']) == ('fuzzy', 'hello'), seen


@pytest.mark.usefixtures('server')
@pytest.mark.parametrize('button,mode', [('Fuzzy', 'fuzzy'), ('Variants', 'variants')])
def test_a_query_beginning_with_a_sign_character_keeps_it(server, monkeypatch, button, mode):  # noqa: F811
    seen = _rerun_payload(server, monkeypatch, '=?abc', button)
    assert seen['first']['query_str'] == '?abc', seen
    assert (seen['second']['mode'], seen['second']['query_str']) == (mode, '?abc'), seen


def test_the_box_text_of_a_rerun():
    from web.pages.search_input_notice import rerun_box_text
    assert rerun_box_text('שלום', 'fuzzy') == 'שלום'
    assert rerun_box_text('T-S 12.123', 'variants') == 'T-S 12.123'   # as_text does the rest
    assert rerun_box_text('?abc', 'variants') == '? ?abc'
    assert rerun_box_text('~abc', 'fuzzy') == '~ ~abc'
    assert rerun_box_text('%x', 'Catalog') == '% %x'
    assert rerun_box_text('Rashi', 'fuzzy') == 'Rashi'                # R is a sign only before a space
    assert rerun_box_text('R x', 'fuzzy') == '~ R x'
    assert rerun_box_text('#שלום עולם', 'responsa') == '#שלום עולם'   # Advanced reads no sign


# --- a box already in Regex mode: its pattern is never cleaned or re-read for a sign -------

PATTERNS_AFTER_A_MARK = ['​?שלום', '‏=שלום', '​$x', '​#x', '​%x', '​/x', '=שלום']


def _regex_box_payload(server, monkeypatch, pattern, *, live_shortcut):  # noqa: F811
    """The search box put in Regex mode -- by the live shortcut ("/ " typed before the
    pattern) or by choosing Regex in the mode selector -- then searched; the run's arguments."""
    from nicegui import ui

    from tests.test_web_variant_settings_per_visitor import SEARCH_BOX
    _stub_engine(monkeypatch)
    seen = {}

    async def driver(a):
        await a.open('/search')
        box = _element(a, ui.input, lambda e: SEARCH_BOX in e.props)
        if live_shortcut:
            _fire(a, box, 'keyup.space', '/ ' + pattern)
        else:
            select = _element(a, ui.select, lambda e: 'Regex' in (e.options or {}) and 'exact' in e.options)
            with a._client:
                select.value = 'Regex'
            _fire(a, box, 'update:model-value', pattern)   # typed by hand: no shortcut in it
        with a._client:
            seen['box'] = box.value
        _fire(a, box, 'keydown.enter')
        await wait_for_payloads(server.queue, 1)
        seen['run'] = server.queue.payloads[0]['arguments']

    run(driver, count=1)
    return seen


@pytest.mark.usefixtures('server')
@pytest.mark.parametrize('live_shortcut', [True, False], ids=['live-shortcut', 'mode-selector'])
@pytest.mark.parametrize('pattern', PATTERNS_AFTER_A_MARK)
def test_a_regex_box_runs_its_pattern_character_for_character(server, monkeypatch, pattern, live_shortcut):  # noqa: F811
    seen = _regex_box_payload(server, monkeypatch, pattern, live_shortcut=live_shortcut)
    assert seen['box'] == pattern, seen
    assert (seen['run']['mode'], seen['run']['query_str']) == ('Regex', pattern), seen


def _live_switch_in_regex_mode(server, monkeypatch, typed):  # noqa: F811
    """Regex chosen in the mode selector, then *typed* arrives in the box (a paste: the
    model update, then a space key); the box's text and the selected mode after it."""
    from nicegui import ui

    from tests.test_web_variant_settings_per_visitor import SEARCH_BOX
    _stub_engine(monkeypatch)
    seen = {}

    async def driver(a):
        await a.open('/search')
        box = _element(a, ui.input, lambda e: SEARCH_BOX in e.props)
        select = _element(a, ui.select, lambda e: 'Regex' in (e.options or {}) and 'exact' in e.options)
        with a._client:
            select.value = 'Regex'
        _fire(a, box, 'update:model-value', typed)
        _fire(a, box, 'keyup.space')
        with a._client:
            seen['box'], seen['mode'] = box.value, select.value

    run(driver, count=1)
    return seen


@pytest.mark.usefixtures('server')
@pytest.mark.parametrize('pattern', ['‏= שלום', '​? x', '‫$ x‬'])
def test_a_pasted_pattern_in_regex_mode_is_not_taken_for_a_shortcut(server, monkeypatch, pattern):  # noqa: F811
    """In Regex mode the live shortcut reads the box's text as it is: an invisible character
    before "= " is the pattern's own, so the box and the mode stay as they are."""
    seen = _live_switch_in_regex_mode(server, monkeypatch, pattern)
    assert (seen['box'], seen['mode']) == (pattern, 'Regex'), seen


@pytest.mark.usefixtures('server')
def test_a_typed_shortcut_still_switches_out_of_regex_mode(server, monkeypatch):  # noqa: F811
    seen = _live_switch_in_regex_mode(server, monkeypatch, '= שלום')
    assert (seen['box'], seen['mode']) == ('שלום', 'exact'), seen


# --- the Parallels Search link and the counts (PostHog search_suggestion) ------------------

def _capture_suggestions(monkeypatch):
    import web.analytics as analytics
    captured = []

    def _capture(event, properties=None, **kwargs):
        if event == 'search_suggestion':
            captured.append(dict(properties or {}))
    monkeypatch.setattr(analytics, 'posthog_capture', _capture)
    return captured


@pytest.mark.usefixtures('server')
def test_a_pasted_passage_links_to_parallels_search_and_every_offer_is_counted_once(server, monkeypatch):  # noqa: F811
    from urllib.parse import parse_qs, urlsplit

    from nicegui import ui

    import web.passage_assets as passage_assets
    _stub_engine(monkeypatch)
    _serve_editions_and_translations(monkeypatch)
    _fake_catalogue(monkeypatch, 5)
    monkeypatch.setattr(passage_assets, 'passage_available', lambda: True)
    captured = _capture_suggestions(monkeypatch)
    seen = {}

    async def driver(a):
        await a.open('/search')
        submit(a, EIGHT_WORDS)
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(0.5)
        seen['texts'], _html, buttons = _empty_state_parts(a)
        with a._client:
            links = [e for e in _empty_state(a).descendants() if isinstance(e, ui.link)]
            seen['links'] = [(e.text, e.props.get('href')) for e in links]
        seen['shown'] = list(captured)
        _fire(a, buttons['Variants'], 'click')
        await wait_for_payloads(server.queue, 2)
        seen['all'] = list(captured)

    run(driver, count=1)
    assert seen['links'] and seen['links'][0][0] == 'Search as a passage in Parallels Search', seen
    parts = urlsplit(seen['links'][0][1])
    assert parts.path == '/parallels' and parse_qs(parts.query) == {'text': [EIGHT_WORDS]}, seen
    assert seen['texts'][:3] == ['Search again in:', 'Fuzzy', 'Variants'], seen['texts']
    shown = {c['mode']: c for c in seen['shown']}
    assert len(seen['shown']) == len(shown) == 5, seen['shown']
    words = len(EIGHT_WORDS.split())
    assert shown['parallels'] == {'kind': 'parallels', 'mode': 'parallels', 'position': 1,
                                  'words': words, 'script': 'hebrew', 'taken': False}, shown
    assert shown['fuzzy']['position'] == 2 and shown['fuzzy']['kind'] == 'retry_mode', shown
    assert shown['variants']['position'] == 3, shown
    assert shown['responsa']['position'] == 4 and shown['responsa']['kind'] == 'retry_mode', shown
    assert shown['Catalog'] == {'kind': 'catalogue', 'mode': 'Catalog', 'position': 5,
                                'words': words, 'script': 'hebrew', 'taken': False}, shown
    taken = [c for c in seen['all'] if c['taken']]
    assert taken[0] == {'kind': 'retry_mode', 'mode': 'variants', 'position': 3,
                        'words': words, 'script': 'hebrew', 'taken': True}, seen['all']
    # Never the query, in any event.
    assert not any(EIGHT_WORDS in str(v) or 'ויאמר' in str(v) for c in seen['all'] for v in c.values())


@pytest.mark.usefixtures('server')
def test_no_parallels_link_where_letter_level_parallels_are_not_served(server, monkeypatch):  # noqa: F811
    import web.passage_assets as passage_assets
    import web.pages.search as search_page
    _stub_engine(monkeypatch)
    monkeypatch.setattr(search_page, 'catalog_available', lambda: False)
    monkeypatch.setattr(passage_assets, 'passage_available', lambda: False)
    seen = {}

    async def driver(a):
        await a.open('/search')
        submit(a, EIGHT_WORDS)
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(0.5)
        seen['texts'], _html, _buttons = _empty_state_parts(a)

    run(driver, count=1)
    assert seen['texts'] == ['Search again in:', 'Fuzzy', 'Variants', 'Advanced: \u200f#ויאמר …'], seen['texts']


def test_an_offer_is_counted_once_per_search_however_often_it_is_drawn(monkeypatch):
    """A redraw of the results area, and the catalogue offer on the notice as well as on the
    empty state's button, count it once for that search; the next search counts again."""
    from types import SimpleNamespace

    from web.pages.search_input_notice import InputNotice
    captured = _capture_suggestions(monkeypatch)
    notice = object.__new__(InputNotice)
    notice._client = None
    notice._search_state = SimpleNamespace(search_generation=7, last_run={'query': 'Saadia', 'page_mode': 'exact'})
    notice._shown_counted = (None, set())
    notice._offers = (7, 'Saadia', ('Catalog', 'fuzzy', 'variants'))
    for _redraw in range(3):
        notice._count_shown('Catalog', 'Saadia')
        notice._count_shown('fuzzy', 'Saadia')
    assert [(c['mode'], c['position'], c['script'], c['words']) for c in captured] == [
        ('Catalog', 1, 'other', 1), ('fuzzy', 2, 'other', 1)], captured
    notice._search_state.search_generation = 8
    notice._count_shown('Catalog', 'Saadia')
    assert len(captured) == 3 and captured[-1]['position'] == 1, captured


def _shown_after(server, monkeypatch, typed, catalogue_total):  # noqa: F811
    """The shown events (taken: false) after *typed* finds nothing, with the catalogue
    counting *catalogue_total*; and the empty state's visible texts."""
    import web.passage_assets as passage_assets
    _stub_engine(monkeypatch)
    _serve_editions_and_translations(monkeypatch)
    _fake_catalogue(monkeypatch, catalogue_total)
    monkeypatch.setattr(passage_assets, 'passage_available', lambda: False)
    captured = _capture_suggestions(monkeypatch)
    seen = {}

    async def driver(a):
        await a.open('/search')
        submit(a, typed)
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(0.5)
        seen['texts'], _html, _buttons = _empty_state_parts(a)
        seen['shown'] = [(c['mode'], c['position']) for c in captured if not c['taken']]

    run(driver, count=1)
    return seen


@pytest.mark.usefixtures('server')
def test_a_catalogue_button_hidden_at_0_is_not_counted_and_the_others_close_up(server, monkeypatch):  # noqa: F811
    seen = _shown_after(server, monkeypatch, '=Saadia', 0)
    assert seen['texts'] == ['Search again in:', 'Fuzzy', 'Variants'], seen
    assert seen['shown'] == [('fuzzy', 1), ('variants', 2)], seen


@pytest.mark.usefixtures('server')
def test_a_catalogue_button_with_a_count_is_counted_in_its_place(server, monkeypatch):  # noqa: F811
    seen = _shown_after(server, monkeypatch, '=Saadia', 5)
    assert seen['texts'][:2] == ['Search again in:', '5 shelfmarks whose catalogue records mention Saadia'], seen
    assert seen['shown'] == [('Catalog', 1), ('fuzzy', 2), ('variants', 3)], seen


# --- the Advanced offer: # before the first word ---------------------------------------------

def test_advanced_is_offered_for_hebrew_words_only():
    from shared.empty_search_offers import advanced_query, offers_advanced
    assert offers_advanced('שלום') and offers_advanced('רמב"ם עולם') and offers_advanced('שלום עולם')
    assert not offers_advanced('ש עולם'), 'a first word of one letter takes no prefix'
    for query in ('Saadia', 'שלו*', '%שלום', 'שלום 12', ''):
        assert not offers_advanced(query), query
    assert advanced_query(' שלום עולם ') == '#שלום עולם'
    assert offer_order('exact', 'Saadia', catalog_offered=True) == ('Catalog', 'fuzzy', 'variants')


@pytest.mark.usefixtures('server')
def test_the_advanced_offer_runs_the_query_with_a_prefix_sign_on_its_first_word(server, monkeypatch):  # noqa: F811
    import web.pages.search as search_page
    _stub_engine(monkeypatch)
    monkeypatch.setattr(search_page, 'catalog_available', lambda: False)
    captured = _capture_suggestions(monkeypatch)
    label = 'Advanced: ‏#שלום …'
    seen = {}

    async def driver(a):
        await a.open('/search')
        submit(a, 'שלום עולם')
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(0.5)
        seen['texts'], _html, buttons = _empty_state_parts(a)
        _fire(a, buttons[label], 'click')
        await wait_for_payloads(server.queue, 2)
        seen['second'] = server.queue.payloads[1]['arguments']

    run(driver, count=1)
    assert seen['texts'] == ['Search again in:', 'Fuzzy', 'Variants', label], seen['texts']
    assert (seen['second']['mode'], seen['second']['query_str']) == ('responsa', '#שלום עולם'), seen
    taken = [c for c in captured if c['taken']]
    assert taken == [{'kind': 'retry_mode', 'mode': 'responsa', 'position': 3,
                      'words': 2, 'script': 'hebrew', 'taken': True}], captured
