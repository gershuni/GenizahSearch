# -*- coding: utf-8 -*-
"""The desktop Search tab's results line (desktop/search_results_line.py): one status text, the
filters of the results already found, and what is done with them, on a line of their own right above
the table; there after every search, not before the first. Messages that pass go to the window's
status bar and never take the count's place.

The tab is built for real (tests/test_exclusion_surfaces.py's search_tab fixture).
"""
import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtWidgets import QApplication  # noqa: E402

from desktop import search_results_line as srl  # noqa: E402
from desktop import theme  # noqa: E402
from desktop.widgets.tab_order import widgets_in_layout_order  # noqa: E402
from genizah_core import tr  # noqa: E402
from tests.test_exclusion_surfaces import (  # noqa: E402,F401  (fixtures)
    _personal_state_in_tmp, search_tab, slot_errors, window,
)

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])

_FILTERS = ('btn_domain_filter', 'btn_measurement_filter', 'local_filter_btn_search', 'search_within_btn',
            'lbl_matched_in', 'matched_in_combo')
_DONE_WITH = ('btn_add_to_list', 'btn_exp_xlsx', 'btn_exp_csv', 'btn_exp_txt', 'btn_exp_docx')


def _results(w, n):
    w.last_results = [{'display': {'id': '990000000000001'}}] * n
    w.status_label.setText(srl.count_text(n, n))


def test_everything_done_with_the_results_is_on_their_line(search_tab):  # noqa: F811
    w, panel = search_tab
    for name in (*_FILTERS, *_DONE_WITH, 'status_label', 'search_progress', '_zero_result_back_btn'):
        assert w.search_results_line.isAncestorOf(getattr(w, name)), name
        assert not w.search_card.isAncestorOf(getattr(w, name)), name
    for name in ('btn_query_builder', 'btn_pre_search_filters', 'btn_main_exclude', 'gap_input'):
        assert w.search_row2.isAncestorOf(getattr(w, name)), name
    rows = panel.layout()
    assert rows.itemAt(rows.count() - 1).widget().isAncestorOf(w.results_table), "nothing under the table"
    assert rows.itemAt(rows.count() - 2).widget() is w.search_results_box


def test_not_there_before_a_search_and_there_after_each(search_tab):  # noqa: F811
    w, _panel = search_tab
    assert w.status_label.text() == tr("Ready.") and w.search_results_box.isHidden()
    _results(w, 3)
    assert not w.search_results_box.isHidden() and not w.search_export_row.isHidden()
    w.last_results = []                                 # a search that found nothing
    w.status_label.setText(srl.count_text(0, 0))
    assert not w.search_results_box.isHidden() and w.search_export_row.isHidden()
    w._reset_search()
    assert w.search_results_box.isHidden()


def test_while_a_search_runs_only_the_status_shows(search_tab):  # noqa: F811
    w, _panel = search_tab
    _results(w, 3)
    w.is_searching = True
    srl.refresh(w)
    assert not w.search_results_box.isHidden()
    assert all(group.isHidden() for group in w._results_groups)
    w.is_searching = False
    srl.refresh(w)
    assert not w.search_export_row.isHidden()


def test_what_a_status_says_beside_the_count_is_on_a_line_of_its_own(search_tab):  # noqa: F811
    w, _panel = search_tab
    w.status_label.setText("3 results, in 2 shelfmarks \u00b7 One thing \u00b7 Another")
    assert w.status_label.text() == "3 results, in 2 shelfmarks \u00b7 One thing \u00b7 Another"
    assert w.search_note.text() == "One thing \u00b7 Another" and not w.search_note.isHidden()
    w.status_label.setText("4 results")
    assert w.search_note.isHidden()


def test_a_passing_message_leaves_the_count(search_tab):  # noqa: F811
    w, _panel = search_tab
    _results(w, 3)
    srl.tell(w, "Info copied to clipboard.")
    assert w.status_label.text() == srl.count_text(3, 3)
    assert w.statusBar().currentMessage() == "Info copied to clipboard."


def test_a_filter_in_use_is_marked(search_tab):  # noqa: F811
    w, _panel = search_tab
    _results(w, 3)
    assert w.btn_domain_filter.text() == tr("Domains")
    w._domain_exclusions = {'Piyyut'}
    srl.refresh(w)
    assert w.btn_domain_filter.text() == tr("Domains (1 hidden)")
    assert [bool(getattr(w, name).property(theme.MARKED_PROPERTY)) for name in _FILTERS[:3]] == [True, False, False]
    w._domain_exclusions = {'Piyyut', 'Letters'}
    w._post_criteria = {'height': (1, 2)}
    srl.refresh(w)
    assert w.btn_domain_filter.text() == tr("Domains ({} hidden)").format(2)
    assert [bool(getattr(w, name).property(theme.MARKED_PROPERTY)) for name in _FILTERS[:3]] == [True, True, False]


def test_export_says_what_it_writes(search_tab):  # noqa: F811
    assert srl.export_text(0) == tr("Export") + ":"
    assert srl.export_text(2) == tr("Export selected ({}):").format("2")


def test_rows_in_the_table_show_the_line(search_tab):  # noqa: F811
    w, _panel = search_tab
    w.last_results = []
    w.results_table.setRowCount(2)          # a preview's rows, while the search runs
    _APP.processEvents()                    # the line follows once the change is over
    assert not w.search_results_box.isHidden()
    w.results_table.setRowCount(0)
    _APP.processEvents()
    assert w.search_results_box.isHidden()


def test_rows_removed_after_the_line_is_gone_raise_nothing(search_tab, slot_errors):  # noqa: F811
    """A window torn down deletes the line (and its timer) before the table, whose model
    still says its rows are removed: nothing may reach the deleted timer."""
    from PyQt6 import sip
    w, _panel = search_tab
    w.results_table.setRowCount(3)
    _APP.processEvents()
    sip.delete(w.search_results_line)
    w.results_table.setRowCount(0)
    _APP.processEvents()
    assert not slot_errors


def test_tab_goes_from_the_card_into_the_results_line(search_tab):  # noqa: F811
    w, _panel = search_tab
    last = widgets_in_layout_order(w.search_card.layout())[-1]
    first_here = widgets_in_layout_order(w.search_results_line.flow)[0]
    assert last.nextInFocusChain() is first_here


@pytest.mark.parametrize("visible,total,capped,expected", [
    (52, 52, False, ("{} results", ("52",))),
    (0, 0, False, ("{} results", ("0",))),
    (1, 1, False, ("1 result", ())),
    (12, 52, False, ("Showing {} of {} results", ("12", "52"))),
    (1200, 1200, True, ("Showing {} of {} results", ("1,200", "1,200+"))),
    (0, 1, False, ("Showing {} of 1 result", (0,))),
])
def test_the_count_says_how_many_are_shown(visible, total, capped, expected):
    key, args = expected
    assert srl.count_text(visible, total, capped) == tr(key).format(*args)
