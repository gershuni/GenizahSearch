# -*- coding: utf-8 -*-
"""What the desktop's Search tab adds to a search by itself (desktop/search_hints.py): a shelfmark
typed as words runs in Shelfmark mode and can be searched as text instead, a system number opens
Browse, and under the results the catalogue's count or the near spellings that were searched too.

The tab is built for real (tests/test_exclusion_surfaces.py's search_tab fixture).
"""
import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtWidgets import QApplication  # noqa: E402

from desktop import empty_search_offers as offers  # noqa: E402
from desktop import search_hints as hints  # noqa: E402
from desktop.catalog_search import MODE_INDEX_CATALOG, MODE_VALUES  # noqa: E402
from genizah_core import tr  # noqa: E402
from tests.test_exclusion_surfaces import (  # noqa: E402,F401  (fixtures)
    _personal_state_in_tmp, search_tab, slot_errors, window,
)

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])

SHELFMARK, SYS_ID = 'T-S 12.227', '990051075160205171'


@pytest.fixture
def tab(search_tab, monkeypatch):  # noqa: F811
    """The tab, its searches and the catalogue's counts recorded and not run."""
    w, _panel = search_tab
    w.searches, w.counts, w.opened = [], [], []
    monkeypatch.setattr(w, 'toggle_search',
                        lambda: w.searches.append((w.mode_combo.currentIndex(), w.query_input.text())), raising=False)
    monkeypatch.setattr(w, '_browse_open_field', lambda *a: w.opened.append(a), raising=False)
    monkeypatch.setattr(offers, 'count_catalog', lambda _w, run, query: w.counts.append((run, query)))
    if w.mode_combo.count() == MODE_INDEX_CATALOG:           # its row is there only with the catalogue's file
        w.mode_combo.addItem(tr("Catalog"))
    return w


def _shown(w):
    return [name for name in ('_hint_typed', '_hint_also', '_hint_forms') if not getattr(w, name).isHidden()]


def test_a_typed_shelfmark_runs_as_one_and_the_mode_list_stays(tab):
    w = tab
    assert hints.mode_for(w, SHELFMARK, 0) == MODE_VALUES.index('Shelfmark')
    assert w.mode_combo.currentIndex() == 0 and w._typed_shelfmark == SHELFMARK
    hints.finished(w, [])
    assert _shown(w) == ['_hint_typed'] and not w.search_hint_line.isHidden()


@pytest.mark.parametrize('query, mode, plain_run', [
    ('שלום עולם', 'exact', True),
    (SHELFMARK, 'Title', True),              # said what it is
    (SHELFMARK, 'exact', False),             # My Library's files may hold it as text; Lab Mode its own search
])
def test_what_runs_in_the_mode_chosen(tab, query, mode, plain_run):
    index = MODE_VALUES.index(mode)
    assert hints.mode_for(tab, query, index, plain_run) == index


def test_a_system_number_opens_its_manuscript_in_browse(tab):
    assert hints.mode_for(tab, SYS_ID, 0) is None
    assert tab.opened == [('sys_id', SYS_ID)]


def test_search_as_text_instead_runs_the_words(tab):
    w = tab
    w._typed_shelfmark = SHELFMARK
    hints.finished(w, [])
    w._hint_as_text.click()
    assert w.searches == [(0, SHELFMARK)]
    assert hints.mode_for(w, SHELFMARK, 0) == 0                        # as text, and again as text
    assert hints.mode_for(w, 'T-S 12.228', 0) == MODE_VALUES.index('Shelfmark')   # another is one again
    assert hints.mode_for(w, SHELFMARK, 0) == MODE_VALUES.index('Shelfmark')


def _found(w, monkeypatch, n=3, **results):
    from types import SimpleNamespace
    w.last_results = [{'display': {'id': f'99000000000{i:04}'}, **results} for i in range(n)]
    w._catalog_offered, w._run_seq, w._layout_offer = True, 4, (4, 'שמריה בן אלחנן', 'exact')
    w._last_search_params, w.refinement_chain, w.pre_search_restrict_sys_ids = {}, [], None
    monkeypatch.setattr(w, '_shown_results_capped', lambda: False, raising=False)
    monkeypatch.setattr(w, '_history_mode_index', lambda: 0, raising=False)
    monkeypatch.setattr(w, '_current_result_view', lambda: SimpleNamespace(count=n), raising=False)
    return w.last_results


def test_the_catalogue_is_counted_and_offered_when_it_has_as_many(tab, monkeypatch):
    w = tab
    hints.finished(w, _found(w, monkeypatch))
    assert w.counts == [(4, 'שמריה בן אלחנן')] and _shown(w) == []
    offers.on_catalog_counted(w, 4, 'שמריה בן אלחנן', 2)              # fewer than the results' three
    assert _shown(w) == []
    offers.on_catalog_counted(w, 4, 'שמריה בן אלחנן', 1055)
    assert _shown(w) == ['_hint_also']
    assert w._hint_also.text() == tr("Also: {count} shelfmarks whose catalogue records mention {query}").format(
        count='1,055', query='שמריה בן אלחנן')
    w._hint_also.click()
    assert w.searches == [(MODE_INDEX_CATALOG, 'שמריה בן אלחנן')]


@pytest.mark.parametrize('change', [
    lambda w: setattr(w, '_catalog_offered', False),
    lambda w: setattr(w, '_layout_offer', None),                     # not a text search
    lambda w: setattr(w, '_layout_offer', (4, 'one two three four', 'exact')),
    lambda w: setattr(w, 'refinement_chain', ['a step']),
    lambda w: setattr(w, 'pre_search_restrict_sys_ids', {'990000000000001'}),
    lambda w: setattr(w, '_last_search_params', {'exclude_words': 'x'}),
    lambda w: setattr(w, '_shown_results_capped', lambda: True),
])
def test_no_count_for_a_search_it_could_not_be_compared_with(tab, monkeypatch, change):
    results = _found(tab, monkeypatch)
    change(tab)
    hints.finished(tab, results)
    assert tab.counts == []


def test_a_stopped_search_and_a_late_count_add_nothing(tab, monkeypatch):
    w = tab
    results = _found(w, monkeypatch)
    hints.finished(w, results, stopped=True)
    assert w.counts == []
    hints.finished(w, results)
    w._run_seq = 5                                                     # another search since
    offers.on_catalog_counted(w, 4, 'שמריה בן אלחנן', 1055)
    assert _shown(w) == []


def test_the_near_spellings_of_a_catalogue_search_are_named(tab, monkeypatch):
    w = tab
    forms = [f'צורה{i}' for i in range(hints.MOST_FORMS + 1)]
    results = _found(w, monkeypatch, catalogue_search={'near_forms': forms})
    monkeypatch.setattr(w, '_history_mode_index', lambda: MODE_INDEX_CATALOG, raising=False)
    hints.finished(w, results)
    assert _shown(w) == ['_hint_forms'] and w.counts == []
    said = w._hint_forms.full_text
    assert ', '.join(forms[:hints.MOST_FORMS]) in said and forms[-1] not in said and said.endswith('…')


def test_a_new_search_says_nothing_of_the_last(tab):
    w = tab
    w._typed_shelfmark = SHELFMARK
    hints.finished(w, [])
    hints.clear(w)
    assert _shown(w) == [] and w.search_hint_line.isHidden()
