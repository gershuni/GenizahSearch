# -*- coding: utf-8 -*-
"""The translations (FGP and PGP) in the website's text search:
the Transcriptions selector's two extra choices, a translation member's label and the count
line, the notices, the English-query prompt's routing decision, a translation's version
selected by default, and ``info_version`` recognising one.

No index, no network, no browser: these call the pure web-side helpers directly (as
tests/test_editions_web.py does), or drive ``create_version_selector`` in a bare NiceGUI page
(as tests/test_version_selector_marks_legend.py does) for the one default-selection path that
needs real ``ui`` elements. The real engine's side (``SearchEngine.translations_ready``,
``results_summary``, the editions index) is covered in shared/web's own tests
(tests/test_editions_search.py, tests/test_editions_web.py); this file is the website's wiring
around it.
"""
from __future__ import annotations

import asyncio
import itertools
import os

import pytest

os.environ.setdefault('GENIZAH_STORAGE_SECRET', 'translations-web-page-test-secret-0123456789abcdef')

from web.pages.search_editions import (  # noqa: E402
    SOURCES_NOTICES,
    editions_count_suffix,
    english_query_route,
    matched_in,
    member_label,
    snippet_is_ltr,
    source_choices,
    sources_notice,
)
from web.translations import using_language  # noqa: E402


@pytest.fixture(autouse=True)
def _english_ui():
    """Every label and notice here is asserted in English: this machine's own desktop profile
    may default to Hebrew (as tests/test_editions_web.py notes), and ``tr()`` would otherwise
    answer in whatever language that is."""
    with using_language('en'):
        yield


# --- the selector's choices (decision 1) ----------------------------------------------------

def test_three_choices_without_translations():
    assert list(source_choices(False)) == ['all', 'editions', 'automatic']


def test_five_choices_in_the_owners_order_with_translations():
    assert list(source_choices(True)) == [
        'all', 'editions', 'editions_translations', 'translations', 'automatic',
    ]


def test_automatic_only_label_either_way():
    # The wording applies whether or not the translations are offered.
    assert source_choices(False)['automatic'] == 'Automatic only'
    assert source_choices(True)['automatic'] == 'Automatic only'


def test_a_translation_choice_is_not_among_the_three():
    """A saved or restored choice that reads translations, while they are not ready, is not a
    member of the offered set: a caller validating against it falls back, as an unknown choice
    does today (decision 1)."""
    assert 'editions_translations' not in source_choices(False)
    assert 'translations' not in source_choices(False)


# --- a translation member's label (decision 3) ----------------------------------------------

def _translation_member(language=None, credit=None):
    edition = {'relation': 'translation', 'language': language}
    if credit:
        edition['credit'] = credit
    return {'edition': edition}


def test_an_english_translation_is_named_english_translation():
    assert member_label(_translation_member('English')) == 'English Translation'


def test_a_hebrew_translation_is_named_hebrew_translation():
    assert member_label(_translation_member('Hebrew')) == 'Hebrew Translation'


def test_another_language_or_none_is_named_translation_plainly():
    assert member_label(_translation_member('French')) == 'Translation'
    assert member_label(_translation_member(None)) == 'Translation'


def test_a_translations_credit_is_parenthesised_as_an_editions_is():
    label = member_label(_translation_member('English', {'en': 'Cohen'}))
    assert label == 'English Translation (Cohen)'


def test_an_edition_member_is_unaffected():
    edition = {'relation': 'edition', 'kind': 'pgp', 'credit': {'en': 'Ben-Sasson'}}
    assert member_label({'edition': edition}) == 'PGP edition (Ben-Sasson)'


def test_matched_in_names_a_translation_member():
    result = {'members': [
        {'edition': {'relation': 'edition', 'kind': 'fgp'}},
        _translation_member('English', {'en': 'Cohen'}),
    ]}
    line = matched_in(result)
    assert line == 'Matched in: FGP edition, English Translation (Cohen)'


# --- the snippet's direction (decision 3) -----------------------------------------------------

def test_an_english_translation_result_reads_left_to_right():
    assert snippet_is_ltr({'edition': {'relation': 'translation', 'language': 'English'}}) is True


def test_a_hebrew_translation_result_stays_right_to_left():
    assert snippet_is_ltr({'edition': {'relation': 'translation', 'language': 'Hebrew'}}) is False


def test_an_unnamed_language_translation_reads_left_to_right():
    # None / another language: treated as not Hebrew, so it reads left to right (decision 3).
    assert snippet_is_ltr({'edition': {'relation': 'translation', 'language': None}}) is True


def test_an_edition_or_automatic_result_stays_right_to_left():
    assert snippet_is_ltr({'edition': {'relation': 'edition', 'language': None}}) is False
    assert snippet_is_ltr({'edition': None}) is False
    assert snippet_is_ltr({}) is False


# --- the count line (decision 4) --------------------------------------------------------------

class _FakeSearchState:
    def __init__(self, results, editions_skipped=False):
        self.results = results
        self.editions_skipped = editions_skipped


def test_the_count_line_adds_the_translation_count_after_the_scholarly_one():
    rows = [
        {'edition_match': True, 'members': [{'edition': None},
                                            {'edition': {'relation': 'edition'}}]},
        {'edition_match': True, 'members': [{'edition': {'relation': 'translation', 'language': 'English'}}]},
        {'edition_match': False, 'members': [{'edition': None}]},
    ]
    suffix = editions_count_suffix(_FakeSearchState(rows))
    assert suffix == ' · 1 in scholarly transcriptions · 1 in translations'


def test_no_translation_hit_adds_nothing():
    rows = [{'edition_match': True, 'members': [{'edition': {'relation': 'edition'}}]}]
    suffix = editions_count_suffix(_FakeSearchState(rows))
    assert suffix == ' · 1 in scholarly transcriptions'
    assert 'translations' not in suffix


def test_todays_rows_without_members_add_nothing():
    plain = [{'display': {'id': '1'}}]
    assert editions_count_suffix(_FakeSearchState(plain)) == ''


# --- the notices (decision 5) -------------------------------------------------------------

def test_the_two_new_notices_are_registered():
    assert SOURCES_NOTICES['editions_translations'] == (
        'Search restricted to the scholarly transcriptions and their translations')
    assert SOURCES_NOTICES['translations'] == 'Search restricted to the translations (FGP and PGP)'


def test_sources_notice_reads_the_run():
    assert sources_notice({'sources': 'editions_translations'}) == SOURCES_NOTICES['editions_translations']
    assert sources_notice({'sources': 'translations'}) == SOURCES_NOTICES['translations']
    assert sources_notice({'sources': 'all'}) is None
    assert sources_notice(None) is None


# --- the empty-search choices offer -------------------------------------

from web.pages.search_editions import NO_SOURCES_MODES, other_source_choices  # noqa: E402


def test_other_choices_lists_everything_but_the_one_run_all_first():
    assert other_source_choices('exact', 'editions', True) == [
        ('all', 'All'), ('editions_translations', 'Scholarly and translations'),
        ('translations', 'Translations only'), ('automatic', 'Automatic only'),
    ]


def test_other_choices_without_translations_served():
    assert other_source_choices('exact', 'editions', False) == [
        ('all', 'All'), ('automatic', 'Automatic only'),
    ]


def test_other_choices_none_when_the_run_already_read_all():
    assert other_source_choices('exact', 'all', True) == []


def test_other_choices_none_without_a_recorded_choice():
    assert other_source_choices('exact', None, True) == []


def test_other_choices_none_for_a_mode_that_reads_no_transcriptions():
    for mode in NO_SOURCES_MODES:
        assert other_source_choices(mode, 'editions', True) == []


def test_other_choices_none_for_a_choice_no_longer_served():
    """A run recorded while translations were offered; by the time it is shown empty they no
    longer are (restarted process, an editor's preview lapsed): a choice not among today's is
    not offered (as a restored choice elsewhere falls back, decision 1)."""
    assert other_source_choices('exact', 'translations', False) == []


# --- info_version recognises a PGP translation (decision 6) ---------------------------------

def test_info_version_for_a_pgp_translation():
    from web.pages.browse_editions import info_version
    info = {'source': 'translation', 'source_id': 7, 'is_translation': True, 'language': 'English'}
    assert info_version(info) == 'pgp:7'


def test_info_version_for_a_pgp_edition_is_unaffected():
    from web.pages.browse_editions import info_version
    assert info_version({'source': 'pgp', 'source_id': 5}) == 'pgp:5'


def test_info_version_for_an_fgp_source_is_unaffected():
    from web.pages.browse_editions import info_version
    assert info_version({'source': 'fgp', 'uid': 'fgp:3'}) == 'fgp:3'


def test_info_version_none_without_an_id():
    from web.pages.browse_editions import info_version
    assert info_version({'source': 'translation', 'source_id': None}) is None
    assert info_version(None) is None
    assert info_version({}) is None


# --- translations readiness on the web process (decision 1) ---------------------------------

def test_translations_ready_follows_the_engine(monkeypatch):
    import web.editions_assets as editions_assets
    import web.state as web_state

    class _Searcher:
        def __init__(self, ready):
            self._ready = ready

        def translations_ready(self):
            return self._ready

    monkeypatch.setattr(web_state.state, 'searcher', _Searcher(True))
    assert editions_assets.translations_ready() is True
    monkeypatch.setattr(web_state.state, 'searcher', _Searcher(False))
    assert editions_assets.translations_ready() is False


def test_translations_ready_false_without_the_method(monkeypatch):
    import web.editions_assets as editions_assets
    import web.state as web_state
    monkeypatch.setattr(web_state.state, 'searcher', object())
    assert editions_assets.translations_ready() is False


def test_translations_served_to_needs_both_served_and_ready(monkeypatch):
    import web.editions_assets as editions_assets

    for served, ready, expected in ((True, True, True), (True, False, False), (False, True, False)):
        monkeypatch.setattr(editions_assets, 'served_to', lambda editor, s=served: s)
        monkeypatch.setattr(editions_assets, 'translations_ready', lambda r=ready: r)
        assert editions_assets.translations_served_to(False) is expected


# --- the English-query prompt's routing decision (decision 2) -------------------------------

def test_not_a_latin_query_runs_as_typed():
    assert english_query_route('שלום', 'exact', as_text=False, catalog_served=True,
                               current_sources='all', translations_ready=True) == 'none'


def test_not_a_text_mode_runs_as_typed():
    assert english_query_route('hello', 'Regex', as_text=False, catalog_served=True,
                               current_sources='all', translations_ready=True) == 'none'


def test_as_text_bypasses_everything():
    """The notices' own "instead" links call execute_search(as_text=True): never routed, never
    asked again, whatever the choice or the translations' readiness."""
    assert english_query_route('hello', 'exact', as_text=True, catalog_served=True,
                               current_sources='all', translations_ready=True) == 'none'


def test_catalog_not_served_runs_as_typed():
    assert english_query_route('hello', 'exact', as_text=False, catalog_served=False,
                               current_sources='all', translations_ready=True) == 'none'


def test_translations_not_ready_routes_to_catalog_as_before():
    assert english_query_route('hello', 'exact', as_text=False, catalog_served=True,
                               current_sources='all', translations_ready=False) == 'catalog'


def test_translations_ready_and_catalogue_ready_prompts():
    assert english_query_route('hello', 'exact', as_text=False, catalog_served=True,
                               current_sources='all', translations_ready=True) == 'prompt'


@pytest.mark.parametrize('sources', ['editions_translations', 'translations'])
def test_a_choice_already_reading_translations_is_searched_as_typed_no_prompt(sources):
    assert english_query_route('hello', 'exact', as_text=False, catalog_served=True,
                               current_sources=sources, translations_ready=True) == 'none'


def test_a_choice_reading_no_translations_still_prompts(monkeypatch):
    for sources in ('all', 'editions', 'automatic', None):
        assert english_query_route('hello', 'exact', as_text=False, catalog_served=True,
                                   current_sources=sources, translations_ready=True) == 'prompt'


def test_the_prompts_catalog_answer_routes_there():
    assert english_query_route('hello', 'exact', as_text=False, catalog_served=True,
                               current_sources='all', translations_ready=True,
                               english_choice='catalog') == 'catalog'


def test_the_prompts_translations_answer_forces_translations():
    assert english_query_route('hello', 'exact', as_text=False, catalog_served=True,
                               current_sources='all', translations_ready=True,
                               english_choice='translations') == 'translations'


def test_the_translations_answer_wins_even_if_translations_look_unready():
    """english_choice is never re-derived from asks_where_to_search_english once the reader has
    answered -- it is taken as given (translations_ready is only consulted to decide whether to
    *ask*), so a second click never shows the prompt again."""
    assert english_query_route('hello', 'exact', as_text=False, catalog_served=True,
                               current_sources='all', translations_ready=False,
                               english_choice='translations') == 'translations'


# --- a translation selected by default (decision 6) -------------------------------------------

_paths = itertools.count()


def _pgp_translation(id_, language, scholar, content='Hello world', pgpid=777):
    return {'id': id_, 'content': content, 'doc_relation': 'Translation',
            'source_scholar': scholar, 'language': language, 'pgpid': pgpid}


def _fgp_translation(uid, language, content='Hello world'):
    return {'source': 'fgp', 'is_fgp': True, 'id': uid, 'uid': f'fgp:{uid}',
            'doc_relation': 'Translation', 'language': language, 'content': content,
            'attribution': 'FGP Team'}


def _apply_default(sources, prefer_version, original_text=''):
    """Build the selector in a bare page (as test_version_selector_marks_legend.py does) and
    return what it reported through on_version_change, plus the chooser button's text."""
    from nicegui import core, ui
    from nicegui.client import Client
    from nicegui.testing.general import prepare_simulation
    from web.components.version_selector import create_version_selector

    prepare_simulation()
    reported = {}
    label_text = {}

    async def _run():
        core.loop = asyncio.get_running_loop()
        with Client(ui.page(f'/_translations_default_probe_{next(_paths)}')) as client:
            create_version_selector(
                '990000000000017', 1, original_text,
                on_version_change=lambda text, info: reported.update(info=info, text=text),
                all_sources=sources,
                prefer_version=prefer_version,
            )
        await asyncio.sleep(0.4)
        chooser = next(e for e in client.elements.values()
                       if isinstance(e, ui.button) and e.props.get('data-testid') == 'version-chooser')
        label_text['value'] = chooser.text

    asyncio.run(_run())
    return reported.get('info'), label_text['value']


def test_a_pgp_translation_asked_for_by_version_is_selected_and_labeled():
    src = _pgp_translation(42, 'English', 'M. Gil')
    info, label = _apply_default([src], 'pgp:42')
    assert info['source'] == 'translation'
    assert info['is_translation'] is True
    assert info['language'] == 'English'
    assert info['source_id'] == 42
    assert label == 'English Translation'


def test_a_pgp_translation_is_never_shown_as_plain_pgp():
    src = _pgp_translation(43, 'Hebrew', 'M. Gil')
    info, label = _apply_default([src], 'pgp:43')
    assert info['source'] != 'pgp'
    assert label != 'PGP'


def test_an_fgp_translation_asked_for_by_version_is_selected_and_labeled():
    src = _fgp_translation(9, 'English')
    info, label = _apply_default([src], 'fgp:9')
    assert info['source'] == 'fgp'
    assert info['is_translation'] is True
    assert label == 'FGP English Translation'


def test_info_version_matches_what_the_selector_reports_for_a_pgp_translation():
    """browse_editions.info_version, fed the selector's own report, resolves to the same
    version the link asked for."""
    from web.pages.browse_editions import info_version
    src = _pgp_translation(42, 'English', 'M. Gil')
    info, _label = _apply_default([src], 'pgp:42')
    assert info_version(info) == 'pgp:42'


# --- the English-query prompt on the real /search page -------------------------------------
#
# The decision table above (english_query_route) is exercised here through the real page: the
# NiceGUI User simulation of tests/test_web_variant_settings_per_visitor.py (no browser, no
# index, the research queue replaced by a recorder -- as tests/test_editions_web_page.py drives
# the Transcriptions selector).

from tests.test_web_variant_settings_per_visitor import (  # noqa: E402,F401  (server is a fixture)
    _element, _fire, run, server, submit, wait_for_payloads,
)


def _stub_engine(monkeypatch, catalog_calls=None):
    """The worker-queue guard: a direct call for any mode but Catalog means the search ran in
    process, not through the recording queue (as test_editions_web_page.py's tests do). The
    catalogue TEXT search is never sent to a worker (web/research_jobs.py
    ``METADATA_SEARCH_MODES`` / ``_metadata_search``: "the catalogue text file is read in this
    thread") -- *catalog_calls*, when given, records its arguments instead."""
    from tests.test_web_variant_settings_per_visitor import FakeSearchEngine

    def execute_search(self, query_str, mode, gap, progress_callback=None, exclude_words=None,
                       responsa_options=None, restrict_sys_ids=None, text_position=None,
                       corpus_scope='all', phase_callback=None, preview_callback=None,
                       ids_only=False, sources=None, catalog_options=None, metadata_sys_ids=None):
        if mode == 'Catalog':
            if catalog_calls is not None:
                catalog_calls.append({'query_str': query_str, 'mode': mode, 'sources': sources,
                                      'catalog_options': catalog_options})
            return []
        raise AssertionError('must run through the worker queue, not in process')
    monkeypatch.setattr(FakeSearchEngine, 'execute_search', execute_search)


def _serve_editions_and_translations(monkeypatch, *, translations=True):
    import web.editions_assets as editions_assets
    import web.pages.search as search_page
    monkeypatch.setattr(editions_assets, 'served_to', lambda editor: True)
    monkeypatch.setattr(editions_assets, 'translations_ready', lambda: translations)
    monkeypatch.setattr(search_page, 'catalog_available', lambda: True)


def _label(user, text):
    from nicegui import ui
    return _element(user, ui.label, lambda e: e.text == text)


PROMPT_TEXT = 'This search is in English. Search the catalogue records or the translations?'


@pytest.mark.usefixtures('server')
def test_an_english_query_prompts_instead_of_searching(server, monkeypatch):  # noqa: F811
    """Both the catalogue and the translations could answer it: nothing runs until the reader
    picks (decision 2)."""
    _stub_engine(monkeypatch)
    _serve_editions_and_translations(monkeypatch)

    async def driver(a):
        await a.open('/search')
        submit(a, 'hello')
        await asyncio.sleep(0.3)
        assert _label(a, PROMPT_TEXT).visible
        assert _label(a, 'Search the catalogue records').visible
        assert _label(a, 'Search the translations').visible

    run(driver, count=1)
    assert server.queue.payloads == []


@pytest.mark.usefixtures('server')
def test_the_prompts_catalogue_button_runs_the_routed_catalogue_search(server, monkeypatch):  # noqa: F811
    catalog_calls = []
    _stub_engine(monkeypatch, catalog_calls)
    _serve_editions_and_translations(monkeypatch)

    async def driver(a):
        await a.open('/search')
        submit(a, 'hello')
        await asyncio.sleep(0.3)
        _fire(a, _label(a, 'Search the catalogue records'), 'click')
        await asyncio.sleep(0.3)

    run(driver, count=1)
    assert server.queue.payloads == []   # the catalogue search never reaches the worker queue
    assert len(catalog_calls) == 1, catalog_calls
    assert catalog_calls[0]['mode'] == 'Catalog'
    assert catalog_calls[0]['query_str'] == 'hello'


@pytest.mark.usefixtures('server')
def test_the_prompts_translations_button_forces_sources_translations_for_this_run(server, monkeypatch):  # noqa: F811
    _stub_engine(monkeypatch)
    _serve_editions_and_translations(monkeypatch)

    async def driver(a):
        await a.open('/search')
        submit(a, 'hello')
        await asyncio.sleep(0.3)
        _fire(a, _label(a, 'Search the translations'), 'click')
        await wait_for_payloads(server.queue, 1)
        from nicegui import ui
        seen['sources_after'] = _element(
            a, ui.select, lambda e: set(e.options) == set(source_choices(True))).value

    seen = {}
    run(driver, count=1)
    payload = server.queue.payloads[0]
    assert payload['arguments'].get('sources') == 'translations', payload['arguments']
    assert payload['arguments'].get('mode') != 'Catalog', payload['arguments']
    assert payload['arguments'].get('query_str') == 'hello', payload['arguments']
    # The selector itself is untouched: only this run's sources was forced (decision 2).
    assert seen['sources_after'] == 'all', seen


@pytest.mark.usefixtures('server')
def test_a_choice_already_on_translations_skips_the_prompt(server, monkeypatch):  # noqa: F811
    _stub_engine(monkeypatch)
    _serve_editions_and_translations(monkeypatch)
    from nicegui import ui

    async def driver(a):
        await a.open('/search')
        select = _element(a, ui.select, lambda e: set(e.options) == set(source_choices(True)))
        with a._client:
            select.value = 'translations'
        submit(a, 'hello')
        await wait_for_payloads(server.queue, 1)

    run(driver, count=1)
    payload = server.queue.payloads[0]
    assert payload['arguments'].get('sources') == 'translations', payload['arguments']
    assert payload['arguments'].get('mode') != 'Catalog', payload['arguments']


@pytest.mark.usefixtures('server')
def test_without_the_translations_an_english_query_routes_to_the_catalogue_as_before(server, monkeypatch):  # noqa: F811
    """translations_ready False: the website's behaviour is exactly what it was before the
    translations existed (decision 2's last rule)."""
    catalog_calls = []
    _stub_engine(monkeypatch, catalog_calls)
    _serve_editions_and_translations(monkeypatch, translations=False)

    async def driver(a):
        await a.open('/search')
        submit(a, 'hello')
        await asyncio.sleep(0.3)

    run(driver, count=1)
    assert server.queue.payloads == []
    assert len(catalog_calls) == 1, catalog_calls
    assert catalog_calls[0]['mode'] == 'Catalog'
    assert catalog_calls[0]['query_str'] == 'hello'


# --- the empty-search choices offer, on the real /search page --------------------------------

def _notice_row(user):
    """The strip under the search box carrying "did you mean", the choices offer, the
    catalogue offer (web/pages/search.py's input_notice_row -- no marker class of its own, so
    found by its distinctive class combination; 'px-6' alone also matches the page's header row)."""
    from nicegui import ui
    return _element(user, ui.row, lambda e: 'py-1' in e.classes and 'gap-2' in e.classes
                    and 'text-sm' in e.classes)


def _notice_labels(user):
    from nicegui import ui
    with user._client:
        return [e.text for e in _notice_row(user).descendants() if isinstance(e, ui.label)]


def _empty_state(user):
    """The results area's empty state after a search that found nothing
    (web/pages/search_empty_state.py)."""
    from nicegui import ui
    return _element(user, ui.column, lambda e: 'search-empty-state' in e.classes)


def _empty_state_labels(user, buttons=False):
    from nicegui import ui
    with user._client:
        return [e.text for e in _empty_state(user).descendants()
                if isinstance(e, ui.label) or (buttons and isinstance(e, ui.button) and e.visible)]


@pytest.mark.usefixtures('server')
def test_a_narrowed_empty_search_offers_the_other_choices(server, monkeypatch):  # noqa: F811
    """A text search run with a Transcriptions choice other than All that finds nothing:
    the empty state names it, then offers every other choice (All first), each a
    link that re-runs the same search with it -- as the sources notice's own "Search all
    transcriptions" button does. (GS-104: in the results area's one empty state,
    web/pages/search_empty_state.py; the notice under the count no longer repeats it.)"""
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
        seen['notice'] = _notice_labels(a)
        seen['texts'] = _empty_state_labels(a)
        with a._client:
            link = next(e for e in _empty_state(a).descendants()
                       if isinstance(e, ui.label) and e.text == 'Automatic only')
        _fire(a, link, 'click')
        await wait_for_payloads(server.queue, 2)
        seen['second_sources'] = server.queue.payloads[1]['arguments'].get('sources')
        seen['selector_after'] = select.value

    run(driver, count=1)
    assert seen['texts'] == [
        'No matches with this choice of transcriptions.', 'Try:',
        'All', 'Scholarly and translations', 'Translations only', 'Automatic only',
        'Search again in:',
    ], seen['texts']
    assert seen['notice'] == [], seen['notice']
    assert seen['second_sources'] == 'automatic', seen
    assert seen['selector_after'] == 'automatic', seen


@pytest.mark.usefixtures('server')
def test_the_choices_offer_and_the_catalogue_link_share_one_notice(server, monkeypatch):  # noqa: F811
    """The existing catalogue offer still runs too: the choices
    line, then the catalogue's count once it arrives, in the same empty state (on its
    catalogue button) -- no repeated "no matches" intro, nothing on the notice."""
    from nicegui import ui

    import shared.catalog_text_service as catalog_text_service
    import web.pages.search as search_page
    from shared.catalog_text_service import CatalogResult
    _stub_engine(monkeypatch)
    _serve_editions_and_translations(monkeypatch)
    monkeypatch.setattr(search_page, 'catalog_available', lambda: True)

    class _FakeCatalogService:
        def search(self, query, **opts):
            return CatalogResult(query=query, terms=(), hits=(), total=5, include_translations=True)
    monkeypatch.setattr(catalog_text_service, 'get_catalog_text_service', lambda: _FakeCatalogService())
    seen = {}

    async def driver(a):
        await a.open('/search')
        select = _element(a, ui.select, lambda e: set(e.options) == set(source_choices(True)))
        with a._client:
            select.value = 'editions'
        submit(a, 'שלום')
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(0.5)
        seen['notice'] = _notice_labels(a)
        seen['texts'] = _empty_state_labels(a, buttons=True)

    run(driver, count=1)
    assert seen['texts'] == [
        'No matches with this choice of transcriptions.', 'Try:',
        'All', 'Scholarly and translations', 'Translations only', 'Automatic only',
        'Search again in:', 'Variants', 'Fuzzy',
        '5 manuscripts whose catalogue records mention שלום',
    ], seen['texts']
    assert seen['notice'] == [], seen['notice']


@pytest.mark.usefixtures('server')
def test_with_the_choice_all_the_catalogue_offer_alone_is_unchanged(server, monkeypatch):  # noqa: F811
    """The selector left on All: no choices line; the catalogue's count, as before, now on
    the empty state's catalogue button (GS-104: one empty state)."""
    import shared.catalog_text_service as catalog_text_service
    import web.pages.search as search_page
    from shared.catalog_text_service import CatalogResult
    _stub_engine(monkeypatch)
    _serve_editions_and_translations(monkeypatch)
    monkeypatch.setattr(search_page, 'catalog_available', lambda: True)

    class _FakeCatalogService:
        def search(self, query, **opts):
            return CatalogResult(query=query, terms=(), hits=(), total=5, include_translations=True)
    monkeypatch.setattr(catalog_text_service, 'get_catalog_text_service', lambda: _FakeCatalogService())
    seen = {}

    async def driver(a):
        await a.open('/search')
        submit(a, 'שלום')
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(0.5)
        seen['notice'] = _notice_labels(a)
        seen['texts'] = _empty_state_labels(a, buttons=True)

    run(driver, count=1)
    assert seen['texts'] == ['Search again in:', 'Variants', 'Fuzzy',
                             '5 manuscripts whose catalogue records mention שלום'], seen['texts']
    assert seen['notice'] == [], seen['notice']


# --- Quick View: an English translation reads left to right (translations plan) -------------

def test_the_reading_text_can_be_laid_out_left_to_right():
    from web.components.typography import render_line_numbered_html
    for numbered in (True, False):
        default = render_line_numbered_html("a\nb", show_line_numbers=numbered)
        ltr = render_line_numbered_html("a\nb", show_line_numbers=numbered, rtl=False)
        assert "direction: rtl; text-align: right;" in default
        assert "direction: ltr; text-align: left;" in ltr
        assert "direction: rtl; text-align: right;" not in ltr


def test_quick_view_shows_an_english_translation_left_to_right():
    from web.pages.search_results import _quick_view_text_is_rtl
    assert _quick_view_text_is_rtl(None, "The Dowry of the widow")              # no choice: as always
    assert _quick_view_text_is_rtl({'source': 'pgp'}, "Some English note")      # an edition: as always
    assert not _quick_view_text_is_rtl({'source': 'translation', 'is_translation': True}, "The Dowry")
    assert _quick_view_text_is_rtl({'source': 'fgp', 'is_translation': True}, "תרגום עברי של הכתובה")
