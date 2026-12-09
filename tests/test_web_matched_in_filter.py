# -*- coding: utf-8 -*-
"""The "Matched in" result filter: a chip beside the other result
filters (Domains, Prints, PGP, Scholarly transcriptions, library) that keeps only the results
that matched in a given kind of text -- automatic, scholarly or translation
(shared.editions_search.matched_in / matched_kinds / offers_matched_in, already covered by
tests/test_editions_search.py).

This file covers the website's own wiring around it: the pure helpers in
web/pages/search_editions.py (the apply function, the chip's labels, the count-line note), the
filter's state (web/pages/search_state.py: persistence, "a filter is on" checks), and -- driven
through the real /search page (NiceGUI User simulation, as tests/test_scholarly_transcription_filter.py
does) -- the chip itself: shown only for grouped results, filters the rows, and is cleared by
Reset filters.
"""
from __future__ import annotations

import asyncio
import os
import re

os.environ.setdefault('GENIZAH_STORAGE_SECRET', 'matched-in-filter-test-secret-0123456789abcdef')


# --- the pure helpers (web/pages/search_editions.py) -----------------------------------------

def test_apply_matched_in_filter_passes_everything_for_all_or_unknown():
    from web.pages.search_editions import apply_matched_in_filter
    rows = [{'sources': ['automatic']}, {'sources': ['pgp_translation']}]
    assert apply_matched_in_filter(rows, 'all') == rows
    assert apply_matched_in_filter(rows, None) == rows
    assert apply_matched_in_filter(rows, 'bogus') == rows


def test_apply_matched_in_filter_keeps_only_the_chosen_kind():
    from web.pages.search_editions import apply_matched_in_filter
    # Grouped rows, as a search with editions returns them (members and sources).
    automatic_only = {'sources': ['automatic'], 'members': []}
    translation = {'sources': ['pgp_translation'], 'members': []}
    both = {'sources': ['automatic', 'fgp_edition'], 'members': []}
    rows = [automatic_only, translation, both]
    assert apply_matched_in_filter(rows, 'translation') == [translation]
    assert apply_matched_in_filter(rows, 'scholarly') == [both]
    assert apply_matched_in_filter(rows, 'automatic') == [automatic_only, both]


def test_matched_in_filter_options_lists_all_first_then_the_match_kinds():
    from web.translations import using_language
    from web.pages.search_editions import matched_in_filter_options
    with using_language('en'):
        assert matched_in_filter_options() == [
            ('all', 'All'),
            ('automatic', 'Automatic transcription'),
            ('scholarly', 'Scholarly transcription'),
            ('translation', 'Translation'),
        ]


def test_matched_in_filter_chip_text_off_and_active():
    from web.translations import using_language
    from web.pages.search_editions import matched_in_filter_chip_text
    with using_language('en'):
        assert matched_in_filter_chip_text('all') == 'Matched in'
        assert matched_in_filter_chip_text(None) == 'Matched in'
        assert matched_in_filter_chip_text('bogus') == 'Matched in'
        assert matched_in_filter_chip_text('automatic') == 'Matched in: Automatic transcription'
        assert matched_in_filter_chip_text('scholarly') == 'Matched in: Scholarly transcription'
        assert matched_in_filter_chip_text('translation') == 'Matched in: Translation'


def test_matched_in_filter_count_note_off_and_active():
    from web.translations import using_language
    from web.pages.search_editions import matched_in_filter_count_note
    with using_language('en'):
        assert matched_in_filter_count_note('all') == ''
        assert matched_in_filter_count_note(None) == ''
        assert matched_in_filter_count_note('automatic') == ' (Automatic transcription)'
        assert matched_in_filter_count_note('translation') == ' (Translation)'


# --- the filter's state (web/pages/search_state.py) ------------------------------------------

def test_matched_in_filter_defaults_to_all():
    from web.pages.search_state import SearchUIState
    assert SearchUIState().matched_in_filter == 'all'


def test_the_filter_state_travels_with_the_run_and_is_checked_on_restore():
    from web.pages.search_state import (
        MATCHED_IN_FILTER_STATES, SearchUIState, _post_filters, preview_shows_final_rows,
        restore_post_filters,
    )
    assert MATCHED_IN_FILTER_STATES == ('all', 'automatic', 'scholarly', 'translation')
    state = SearchUIState()
    assert preview_shows_final_rows(state)
    state.matched_in_filter = 'translation'
    assert _post_filters(state)['matched_in_filter'] == 'translation'
    assert not preview_shows_final_rows(state)
    fresh = SearchUIState()
    restore_post_filters(fresh, {'matched_in_filter': 'scholarly'})
    assert fresh.matched_in_filter == 'scholarly'
    # A value not among the choices is left alone, not applied (as scholarly_filter does).
    restore_post_filters(fresh, {'matched_in_filter': 'bogus'})
    assert fresh.matched_in_filter == 'scholarly'


def test_new_search_resets_the_stored_matched_in_filter():
    import inspect

    from web.pages import search_state
    assert "'search_matched_in_filter': 'all'" in inspect.getsource(search_state.clear_search_snapshot)


def test_result_filters_active_counts_a_non_all_matched_in_filter():
    """web/pages/search.py's own _result_filters_active (AST-checked here without a browser:
    the function's source names matched_in_filter, as it names scholarly_filter)."""
    import inspect

    import web.pages.search as search_page
    source = inspect.getsource(search_page)
    # The closure itself cannot be imported standalone (it is nested in build()), so this
    # checks the source names the field in the same places scholarly_filter is named.
    assert "s.matched_in_filter != 'all'" in source
    assert "search_state.matched_in_filter != 'all'" in source


# --- the chip, driven through the real /search page ------------------------------------------

from tests.test_web_variant_settings_per_visitor import (  # noqa: E402,F401  (server is a fixture)
    _element, _fire, run, server, store, stored, submit, wait_for_payloads,
)

WORD = 'שלום'


def _row(uid, sys_id, sources, snippet='*שלום*'):
    """A grouped result row (shared.editions_search.group_results' shape): 'members' present
    (so offers_matched_in sees a grouped search) and 'sources' naming what it matched in."""
    return {'uid': uid, 'raw_header': '', 'full_text': 'נוסח הדף', 'snippet': snippet,
            'members': [{'uid': uid + '-m'}], 'sources': list(sources),
            'display': {'id': sys_id, 'shelfmark': f'T-S {sys_id[-3:]}', 'title': '',
                        'img': '1', 'source': 'V0.8'}}


ROWS = [
    _row('r1', '990000000000000001', ['automatic']),
    _row('r2', '990000000000000002', ['pgp_translation']),
    _row('r3', '990000000000000003', ['automatic', 'pgp_edition']),
]


def _answer_with_grouped_rows(srv, monkeypatch, rows=None):
    """The search's rows come back exactly as given (already "grouped": members + sources), as
    the real editions search would group them -- the chooser's own scholarly-transcription
    check is stubbed out (never used by this filter; the same stub is reused
    here so no real sidecar is read)."""
    from concurrent.futures import Future

    import web.pages.search as search_page
    from shared.transcription_service import ScholarlyCheck
    rows = rows if rows is not None else ROWS
    monkeypatch.setattr(search_page, '_web_scholarly_page_uids',
                        lambda rows_: ScholarlyCheck(set(), True))
    answer = srv.queue.submit

    def submit_answering(payload):
        job = answer(payload)
        if srv.queue.query_of(payload) == WORD:
            job.future = Future()
            job.future.set_result({'value': [dict(r) for r in rows]})
        return job
    srv.queue.submit = submit_answering


def _filter_button(user):
    from nicegui import ui
    return _element(user, ui.button, lambda e: str(e.text) in (
        'Matched in', 'Matched in: Automatic transcription',
        'Matched in: Scholarly transcription', 'Matched in: Translation'))


def _shown(button):
    return 'tb-hidden' not in button.classes


_MODE_LABELS = {'all': 'All', 'automatic': 'Automatic transcription',
                'scholarly': 'Scholarly transcription', 'translation': 'Translation'}


def _label_matches(text, base):
    """*text* is *base* itself, or *base* with a count appended (e.g. "Automatic
    transcription (2)"): a menu item is found by its bare label either way."""
    text = str(text)
    return text == base or text.startswith(base + ' (')


def _choose(user, mode):
    from nicegui import ui
    btn = _filter_button(user)
    with user._client:
        item = next(e for e in btn.descendants() if isinstance(e, ui.menu_item) and any(
            _label_matches(getattr(c, 'text', None), _MODE_LABELS[mode]) for c in e.descendants()))
    _fire(user, item, 'click')


def _count_line(user):
    from nicegui import ui
    # "3 Results, in 2 shelfmarks", "1 of 3 Results, in 2 shelfmarks (Only PGP)"
    return _element(user, ui.label, lambda e: re.search(r' Results(, | \(|$)', str(e.text).rstrip())
                    is not None).text


def _count_line_now(user):
    try:
        return _count_line(user)
    except AssertionError:
        return None


async def _count_line_after(user, before, what):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 15
    while (line := _count_line_now(user)) in (before, None):
        assert loop.time() < deadline, f'{what}: the count line stayed {line!r}'
        await asyncio.sleep(0.05)
    return line


async def _until_button_shows(user):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + 15
    while not _shown(_filter_button(user)):
        assert loop.time() < deadline, 'the matched-in chip never showed'
        await asyncio.sleep(0.05)


def test_the_chip_is_hidden_for_a_search_without_grouped_rows(server, monkeypatch):  # noqa: F811
    """Today's search (no members on any row): the chip never shows, so it filters nothing."""
    plain_rows = [{'uid': 'p1', 'raw_header': '', 'full_text': 'x', 'snippet': 'x',
                  'display': {'id': '990000000000000009', 'img': '1', 'source': 'V0.8'}}]
    _answer_with_grouped_rows(server, monkeypatch, rows=plain_rows)
    seen = {}

    async def driver(a):
        await a.open('/search')
        submit(a, WORD)
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(0.5)
        seen['shown'] = _shown(_filter_button(a))

    run(driver, count=1)
    assert seen['shown'] is False


def test_the_chip_filters_by_kind_and_the_count_line_names_it(server, monkeypatch):  # noqa: F811
    """Grouped rows: the chip shows, each kind keeps only the rows that matched in it, the
    count line names the kind, and the choice is stored for the next visit."""
    _answer_with_grouped_rows(server, monkeypatch)
    seen = {}

    async def driver(a):
        await a.open('/search')
        submit(a, WORD)
        await wait_for_payloads(server.queue, 1)
        await _until_button_shows(a)
        for name in ('translation', 'scholarly', 'automatic', 'all'):
            before = _count_line_now(a)
            _choose(a, name)
            line = await _count_line_after(a, before, name)
            seen[name] = (line, _filter_button(a).text, stored(a, 'search_matched_in_filter'))

    run(driver, count=1)
    assert seen['translation'] == ('1 of 3 Results, in 3 shelfmarks (Translation)',
                                   'Matched in: Translation', 'translation'), seen
    assert seen['scholarly'] == ('1 of 3 Results, in 3 shelfmarks (Scholarly transcription)',
                                 'Matched in: Scholarly transcription', 'scholarly'), seen
    assert seen['automatic'] == ('2 of 3 Results, in 3 shelfmarks (Automatic transcription)',
                                 'Matched in: Automatic transcription', 'automatic'), seen
    assert seen['all'][1:] == ('Matched in', 'all'), seen
    assert seen['all'][0].startswith('3 Results'), seen


def test_reset_filters_clears_the_matched_in_chip(server, monkeypatch):  # noqa: F811
    """Reset filters clears the "Matched in" choice along with the others,
    stored key included, and shows every row again."""
    _answer_with_grouped_rows(server, monkeypatch)
    seen = {}

    async def driver(a):
        await a.open('/search')
        submit(a, WORD)
        await wait_for_payloads(server.queue, 1)
        await _until_button_shows(a)
        before = _count_line_now(a)
        _choose(a, 'translation')
        before = await _count_line_after(a, before, 'translation')
        seen['chosen'] = (before, _filter_button(a).text)
        from nicegui import ui
        reset_btn = _element(a, ui.button, lambda e: str(e.text) == 'Reset filters')
        _fire(a, reset_btn, 'click')
        await asyncio.sleep(0.3)
        seen['after'] = (_count_line(a), _filter_button(a).text, stored(a, 'search_matched_in_filter'))

    run(driver, count=1)
    assert seen['chosen'] == ('1 of 3 Results, in 3 shelfmarks (Translation)', 'Matched in: Translation'), seen
    assert seen['after'][0].startswith('3 Results'), seen
    assert seen['after'][1:] == ('Matched in', 'all'), seen


# --- the menu's own counts -------------------------------------------

def _menu_item_texts(user):
    """{bare_label: shown_text} for every item in the chip's menu: a count, when shown, is
    appended to the bare label read off _MODE_LABELS."""
    from nicegui import ui
    btn = _filter_button(user)
    texts = {}
    with user._client:
        for item in btn.descendants():
            if isinstance(item, ui.menu_item):
                for c in item.descendants():
                    text = getattr(c, 'text', None)
                    if text is not None:
                        texts[str(text).split(' (')[0]] = str(text)
    return texts


def test_the_menu_shows_each_kinds_count(server, monkeypatch):  # noqa: F811
    """Every option but All shows how many results it would leave: no
    enrichment needed for "Matched in" (unlike Prints/PGP/Scholarly), so the counts are there
    the moment the chip is -- r1+r3 matched automatically, r3 in a scholarly edition, r2 in a
    translation (ROWS)."""
    _answer_with_grouped_rows(server, monkeypatch)
    seen = {}

    async def driver(a):
        await a.open('/search')
        submit(a, WORD)
        await wait_for_payloads(server.queue, 1)
        await _until_button_shows(a)
        seen['items'] = _menu_item_texts(a)

    run(driver, count=1)
    assert seen['items'] == {
        'All': 'All',
        'Automatic transcription': 'Automatic transcription (2)',
        'Scholarly transcription': 'Scholarly transcription (1)',
        'Translation': 'Translation (1)',
    }, seen['items']


def test_a_kept_choice_never_hides_a_search_without_editions():
    """A choice saved from an earlier search with editions, then a search of the automatic
    transcriptions only (rows without members): the chip is hidden, and nothing is hidden."""
    from web.pages.search_editions import apply_matched_in_filter
    plain = [{'uid': 'p1', 'display': {'id': '1', 'source': 'V0.8'}},
             {'uid': 'p2', 'display': {'id': '2', 'source': 'V0.8'}}]
    for mode in ('automatic', 'scholarly', 'translation'):
        assert apply_matched_in_filter(plain, mode) == plain
