# -*- coding: utf-8 -*-
"""The page in the place of the Search tab's results while there are none (desktop/search_idle.py):
which of its four states shows, what each says and does, and the last searches, which the reader can
hide until the program is next opened or for good.

The tab is built for real (tests/test_exclusion_surfaces.py's search_tab fixture).
"""
import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

from types import SimpleNamespace  # noqa: E402

import pytest  # noqa: E402
from PyQt6.QtWidgets import QAbstractButton, QApplication, QLabel  # noqa: E402

from desktop import empty_search_offers as offers  # noqa: E402
from desktop import search_idle as idle, start_page  # noqa: E402
from desktop.catalog_search import MODE_INDEX_CATALOG, MODE_VALUES  # noqa: E402
from genizah_core import load_app_config, save_app_config, tr  # noqa: E402
from shared import session_persistence  # noqa: E402
from shared.search_mode_examples import mode_examples  # noqa: E402
from tests.test_exclusion_surfaces import (  # noqa: E402,F401  (fixtures)
    _personal_state_in_tmp, search_tab, slot_errors, window,
)

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])


@pytest.fixture
def tab(search_tab, monkeypatch):  # noqa: F811
    """The tab as after the components load, its searches recorded and not run."""
    w, _panel = search_tab
    w.searches, w.searcher = [], object()
    monkeypatch.setattr(w, 'toggle_search',
                        lambda: w.searches.append((w.mode_combo.currentIndex(), w.query_input.text())), raising=False)
    monkeypatch.setattr(offers, '_passage_offered', lambda: False)
    monkeypatch.setattr(offers, 'count_catalog', lambda *a: None)
    if w.mode_combo.count() == MODE_INDEX_CATALOG:           # its row is there only with the catalogue's file
        w.mode_combo.addItem(tr("Catalog"))
    w._catalog_offered = True
    idle.refresh(w)
    return w


def _buttons(w):
    """The page's own buttons that are shown, by their text."""
    return {b.text().replace('&&', '&'): b for b in w.search_empty.widget().findChildren(QAbstractButton)
            if not b.isHidden() and b.isEnabled() and not b.parentWidget().isHidden()}


def _said(w):
    return ' '.join(x.text() for x in w.search_empty.widget().findChildren(QLabel)
                    if not x.isHidden() and not x.parentWidget().isHidden())


def _remember(*queries, mode=0):
    for query in queries:
        session_persistence.add_history_entry('regular', {
            'query': query, 'search_params': {'mode_index': mode}, 'state': {'query': query}})


def test_before_a_search_the_page_says_what_to_type_and_how_to_start(tab):
    w = tab
    assert w.search_empty.state() == idle.IDLE and not w.search_empty.isHidden()
    assert w.results_table.horizontalHeader().isHidden()
    assert tr("Type words or a phrase to search the transcriptions") in _said(w)
    shown = _buttons(w)
    assert all(text in shown for text in mode_examples('exact', idle.EXAMPLES_SHOWN)), list(shown)
    assert tr("Tabular Search") in shown and tr("Search the catalogue") in shown


def test_nothing_before_the_components_are_loaded_nor_while_a_search_runs(tab):
    w = tab
    w.is_searching = True
    idle.refresh(w)
    assert w.search_empty.state() == '' and w.search_empty.isHidden()
    w.is_searching, w.searcher = False, None
    idle.refresh(w)
    assert w.search_empty.state() == ''


def test_the_page_follows_the_mode_and_where_to_search(tab):
    w = tab
    w.mode_combo.setCurrentIndex(w.MODE_PGP_TAGS)
    assert tr("Ready to search.") in _said(w)
    assert not set(mode_examples('exact', 4)) & set(_buttons(w))
    w.mode_combo.setCurrentIndex(MODE_INDEX_CATALOG)
    assert tr("Search the catalogue") not in _buttons(w)       # it is what is searched already
    w.mode_combo.setCurrentIndex(0)
    w.corpus_scope_combo.setCurrentIndex(w.corpus_scope_combo.findData('local'))
    assert tr("Type words or a phrase to search My Library") in _said(w)
    assert not set(mode_examples('exact', 4)) & set(_buttons(w)), "the examples are of the Genizah's texts"


def test_an_example_and_a_way_to_start_do_what_they_say(tab):
    w, example = tab, mode_examples('exact', 4)[1]
    _buttons(w)[example].click()
    assert w.searches == [(0, example)]
    w.searches.clear()
    _buttons(w)[tr("Search the catalogue")].click()
    assert w.mode_combo.currentIndex() == MODE_INDEX_CATALOG and not w.searches


def test_the_last_searches_newest_first_each_once(tab):
    w = tab
    _remember('one', 'two', 'one', 'three', 'four', 'five')
    assert [e['query'] for e in idle.recent_searches()] == ['five', 'four', 'three', 'one']
    idle.refresh(w, again=True)
    assert 'five' in _buttons(w) and 'two' not in _buttons(w)


def test_a_recent_search_runs_again_with_its_settings(tab, monkeypatch):
    w, ran = tab, []
    monkeypatch.setattr(w, '_restore_regular_search_from_state', lambda state, entry: ran.append((state, entry)),
                        raising=False)
    _remember('שמריה & בנו', mode=1)
    idle.refresh(w, again=True)
    button = _buttons(w)['שמריה & בנו']
    assert button.toolTip() == tr('Variants')
    button.click()
    assert ran[0][0] == {'query': 'שמריה & בנו'} and ran[0][1]['search_params'] == {'mode_index': 1}
    w.is_searching = True
    idle.run_again(w, ran[0][1])
    assert len(ran) == 1


def test_hidden_for_now_they_are_back_when_the_program_is_next_opened(tab):
    w = tab
    _remember('one')
    idle.refresh(w, again=True)
    now, _for_good = w.search_empty.hide_menu().actions()
    now.trigger()
    assert 'one' not in _buttons(w) and tr("Undo") not in _buttons(w)
    assert load_app_config().get(idle.SHOW_RECENT, True)
    assert not hasattr(type(w), '_recent_hidden_now')       # this window's alone, never saved


def test_dont_show_again_is_kept_and_can_be_undone(tab):
    w = tab
    _remember('one')
    idle.refresh(w, again=True)
    w.search_empty.hide_menu().actions()[1].trigger()
    assert load_app_config().get(idle.SHOW_RECENT) is False
    assert 'one' not in _buttons(w)
    assert tr("Recent searches and manuscripts will not be shown here. You can turn them back on in Settings.") in _said(w)
    assert [e['query'] for e in session_persistence.get_history('regular')] == ['one'], "the history is kept"
    _buttons(w)[tr("Undo")].click()
    assert load_app_config().get(idle.SHOW_RECENT) is True and 'one' in _buttons(w)


def test_the_undo_is_for_that_moment(tab):
    w = tab
    w.search_empty._hide_recent(True)
    assert tr("Undo") in _buttons(w)
    w.is_searching = True
    idle.refresh(w)
    w.is_searching = False
    idle.refresh(w)
    assert w.search_empty.state() == idle.IDLE and tr("Undo") not in _buttons(w)


def test_turned_off_in_the_settings_they_do_not_show(tab):
    save_app_config({idle.SHOW_RECENT: False})
    _remember('one')
    idle.refresh(tab, again=True)
    assert 'one' not in _buttons(tab) and tr("Undo") not in _buttons(tab)


def test_after_a_search_that_found_nothing_the_offers_are_buttons(tab):
    w = tab
    w._run_seq = 1
    idle.nothing_found(w, 'שלום <b>', 0)
    offers.begin(w, 1, 'שלום', 'exact')
    assert w.search_empty.state() == idle.NOTHING
    assert 'שלום &lt;b&gt;' in _said(w) and tr('Exact') in _said(w)
    assert tr("Search again in:") in _said(w)
    assert {tr('Fuzzy'), tr('Variants')} <= set(_buttons(w))
    w._on_catalog_counted(1, 'שלום', 1234)
    counted = offers.offer_text('Catalog', 'שלום', 1234)
    assert counted in _buttons(w)
    _buttons(w)[tr('Fuzzy')].click()
    assert w.searches == [(MODE_VALUES.index('fuzzy'), 'שלום')]
    assert w.search_empty.state() == idle.IDLE                # the page is cleared with its offers


def test_a_search_cut_short_says_so(tab):
    idle.nothing_found(tab, 'שלום', 0, partial=True)
    idle.refresh(tab)
    assert tr('Partial results') in _said(tab)


@pytest.mark.parametrize('excluded, state, press', [(0, idle.FILTERED, 'clear_result_filters'),
                                                     (3, idle.EXCLUDED, 'clear_exclusions')])
def test_results_all_hidden_offer_what_shows_them(tab, monkeypatch, excluded, state, press):
    w, pressed = tab, []
    monkeypatch.setattr(idle.result_filters, press, pressed.append)
    w.last_results = [{'display': {'id': '990000000000001'}}] * 3
    w._result_view = SimpleNamespace(results=w.last_results, count=0, pending=False, excluded=excluded)
    idle.refresh(w)
    assert w.search_empty.state() == state and not w.results_table.horizontalHeader().isHidden()
    (button,) = _buttons(w).values()
    button.click()
    assert pressed == [w]
    w._result_view.count = 1                                  # one shows: the table has its place
    idle.refresh(w)
    assert w.search_empty.state() == ''


def test_a_long_search_is_shortened_and_said_whole_by_its_tooltip():
    text = 'אבגד ' * 20
    button = idle.pill(text.strip(), "history", lambda: None)
    assert len(button.text()) <= start_page.LONGEST + 1 and button.text().endswith('…')
    assert text.strip() in button.toolTip()
