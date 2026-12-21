# -*- coding: utf-8 -*-
"""The desktop Search tab's results line (desktop/search_results_line.py).

Line 2 keeps what decides the search; the filters of the results already found (Domains,
Measurements, Search within the results, the My Library filter, "Matched in") sit on their own
line right above the table, after the count, as on the website. With them, line 2 wrapped its
last filter onto a line of its own in any window under about 1,700 px.

The tab is built for real (tests/test_exclusion_surfaces.py's search_tab fixture).
"""
import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtWidgets import QApplication  # noqa: E402

from desktop import search_results_line as srl  # noqa: E402
from desktop.widgets.tab_order import widgets_in_layout_order  # noqa: E402
from genizah_app import GenizahGUI  # noqa: E402
from genizah_core import tr  # noqa: E402
from tests.test_exclusion_surfaces import (  # noqa: E402,F401  (fixtures)
    _personal_state_in_tmp, search_tab, slot_errors, window,
)

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])

_ON_THE_LINE = (*srl.FILTERS, 'lbl_matched_in', 'matched_in_combo')


def test_the_result_filters_are_on_the_results_line_not_line_two(search_tab):  # noqa: F811
    w, _panel = search_tab
    for name in _ON_THE_LINE:
        widget = getattr(w, name)
        assert w.search_results_line.isAncestorOf(widget), name
        assert not w.search_row2.isAncestorOf(widget), name
    # What decides the search stays on line 2.
    for name in ('btn_query_builder', 'btn_pre_search_filters', 'btn_main_exclude', 'gap_input'):
        assert w.search_row2.isAncestorOf(getattr(w, name)), name


def test_the_line_is_the_first_thing_above_the_table(search_tab):  # noqa: F811
    w, _panel = search_tab
    box = w.results_table.parentWidget()
    assert w.search_results_line.parentWidget() is box
    assert box.layout().indexOf(w.search_results_line) == 0
    assert box.layout().indexOf(w.refinement_strip) == 1     # the Search within chips, under it


def test_hidden_without_results_and_shown_with_them(search_tab):  # noqa: F811
    w, _panel = search_tab
    assert w.search_results_line.isHidden()
    w.last_results = [{'display': {'id': '990000000000001'}}] * 3
    srl.show_count(w, 3, 3)
    assert not w.search_results_line.isHidden()
    assert w.results_line_count.text() == tr("{} results").format("3")
    # Every row filtered out: the line stays, so the filter can be undone.
    srl.show_count(w, 0, 3)
    assert not w.search_results_line.isHidden()
    assert w.results_line_count.text() == tr("Showing {} of {} results").format("0", "3")
    w.last_results = []
    w.results_table.setRowCount(0)
    srl.refresh(w)
    assert w.search_results_line.isHidden()
    assert w.results_line_count.text() == ''


def test_a_new_search_whose_every_result_is_filtered_out_still_gets_its_count(search_tab, monkeypatch):  # noqa: F811
    """A kept filter that hides every hit of the next search adds no row, and load_next_batch
    returns before any status line is composed: the count comes from the window's own view
    (``_update_search_within_btn``), not left blank or the previous search's."""
    from types import SimpleNamespace
    w, _panel = search_tab
    w.last_results = [{'display': {'id': '990000000000001'}}] * 52
    srl.show_count(w, 52, 52)
    assert w.results_line_count.text() == tr("{} results").format("52")
    w.last_results = [{'display': {'id': '990000000000002'}}] * 3      # the next search
    w.results_table.setRowCount(0)
    monkeypatch.setattr(w, '_current_result_view', lambda: SimpleNamespace(count=0))
    monkeypatch.setattr(w, '_shown_results_capped', lambda: False)
    GenizahGUI._update_search_within_btn(w)       # the fixture's window stubs it out
    assert not w.search_results_line.isHidden()
    assert w.results_line_count.text() == tr("Showing {} of {} results").format("0", "3")


def test_the_variant_settings_and_lab_mode_end_line_two_as_one_pair(search_tab):  # noqa: F811
    """Set once and left, they sit at the line's far end, apart from what is set for each
    search; Deep Scan, shown in Lab Mode, goes with them."""
    w, _panel = search_tab
    flow = w.search_row2.flow
    assert flow.itemAt(flow.count() - 1).widget() is w.search_row2_end
    for name in ('btn_search_settings', 'btn_lab_mode_toggle', 'chk_lab_deep'):
        widget = getattr(w, name)
        assert widget.parentWidget() is w.search_row2_end, name
        assert not w.search_params_container.isAncestorOf(widget), name


def test_the_pair_sits_at_the_far_end_of_a_wide_line(search_tab):  # noqa: F811
    from PyQt6.QtCore import QRect, Qt
    w, _panel = search_tab
    flow = w.search_row2.flow
    width = 4000                      # room for everything, whatever the fonts
    flow.setGeometry(QRect(0, 0, width, flow.heightForWidth(width)))
    end, first = w.search_row2_end.geometry(), w.sources_box.geometry()
    assert end.y() == first.y() or end.center().y() == first.center().y()
    if w.search_row2.layoutDirection() == Qt.LayoutDirection.RightToLeft:
        assert end.x() == 0 and first.right() == width - 1
    else:
        assert end.right() == width - 1 and first.x() == 0


def test_tab_goes_from_exclude_shelfmarks_to_the_pair(search_tab):  # noqa: F811
    w, _panel = search_tab
    order = widgets_in_layout_order(w.search_row2.flow)
    assert order[-4:] == [w.btn_main_exclude, w.btn_search_settings, w.btn_lab_mode_toggle,
                          w.chk_lab_deep]
    assert _next_tab_stop(w.btn_main_exclude) is w.btn_search_settings
    assert _next_tab_stop(w.btn_search_settings) is w.btn_lab_mode_toggle


def _next_tab_stop(widget):
    """The next widget in the focus chain that Tab can stop on (a label is in the chain too)."""
    from PyQt6.QtCore import Qt
    nxt = widget.nextInFocusChain()
    while nxt is not widget and not (nxt.focusPolicy() & Qt.FocusPolicy.TabFocus):
        nxt = nxt.nextInFocusChain()
    return nxt


def test_pgp_tags_hides_the_pair_as_it_hides_the_options(search_tab):  # noqa: F811
    w, _panel = search_tab
    w._on_search_mode_changed(w._MODE_INDEX_PGP_TAGS)
    assert w.search_row2_end.isHidden() and w.search_params_container.isHidden()
    w._on_search_mode_changed(0)
    assert not w.search_row2_end.isHidden() and not w.search_params_container.isHidden()


def test_rows_in_the_table_show_the_line(search_tab):  # noqa: F811
    w, _panel = search_tab
    w.last_results = []
    w.results_table.setRowCount(2)          # a preview's rows, while the search runs
    _APP.processEvents()                    # the line follows once the change is over
    assert not w.search_results_line.isHidden()
    w.results_table.setRowCount(0)
    _APP.processEvents()
    assert w.search_results_line.isHidden()


def _shown_with_old_results(w):
    w.last_results = [{'display': {'id': '990000000000001'}}] * 52
    w.results_table.setRowCount(3)
    srl.show_count(w, 52, 52)
    _APP.processEvents()
    assert not w.search_results_line.isHidden()


def test_rows_cleared_before_the_list_still_hide_the_line(search_tab):  # noqa: F811
    """A new search clears the table's rows, then the list: the line must not keep the
    previous search's count above the empty table."""
    w, _panel = search_tab
    _shown_with_old_results(w)
    w.results_table.setRowCount(0)          # start_search's order: the rows first ...
    w.last_results = []                     # ... then the list
    _APP.processEvents()
    assert w.search_results_line.isHidden()
    assert w.results_line_count.text() == ''


def test_rows_removed_after_the_line_is_gone_raise_nothing(search_tab, slot_errors):  # noqa: F811
    """A window torn down deletes the line (and its timer) before the table, whose model
    still says its rows are removed: nothing may reach the deleted timer."""
    from PyQt6 import sip
    w, _panel = search_tab
    _shown_with_old_results(w)
    sip.delete(w.search_results_line)
    w.results_table.setRowCount(0)
    _APP.processEvents()
    assert not slot_errors


def test_new_hides_the_line_and_its_count(search_tab):  # noqa: F811
    w, _panel = search_tab
    _shown_with_old_results(w)
    w._reset_search()
    _APP.processEvents()
    assert w.search_results_line.isHidden()
    assert w.results_line_count.text() == ''


def test_tab_goes_from_line_two_into_the_results_line(search_tab):  # noqa: F811
    w, _panel = search_tab
    last_of_two = widgets_in_layout_order(w.search_row2.flow)[-1]
    first_here = widgets_in_layout_order(w.search_results_line.flow)[0]
    assert last_of_two.nextInFocusChain() is first_here


@pytest.mark.parametrize("visible,total,capped,expected", [
    (52, 52, False, ("{} results", ("52",))),
    (1, 1, False, ("1 result", ())),
    (12, 52, False, ("Showing {} of {} results", ("12", "52"))),
    (1200, 1200, True, ("Showing {} of {} results", ("1,200", "1,200+"))),
    (0, 1, False, ("Showing {} of 1 result", (0,))),
])
def test_the_count_says_how_many_are_shown(visible, total, capped, expected):
    key, args = expected
    assert srl.count_text(visible, total, capped) == tr(key).format(*args)
