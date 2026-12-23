# -*- coding: utf-8 -*-
"""The desktop's mode list keeps its place and its width in every mode.

Line 1 holds the query box, the mode list, Search, where to search, New and the tab's "?"; the
Transcriptions, Gap, Tabular Search and Focus Search are on line 2, as on the website: on line 1
they left the query box a few letters in a window 1000 px wide. What still shows or hides on
line 1 (the refine badge and its Cancel) sits before the list, and the query box takes up the
difference; the list is as wide as its longest name, the hidden Fuzzy and Regex rows' too; PGP
Tags, which hides the row's other widgets, keeps the room of those after the list
(``desktop/search_row1.py``). The tab is built for real (tests/test_exclusion_surfaces.py's
search_tab fixture), in both directions.
"""
import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import QPoint, Qt  # noqa: E402
from PyQt6.QtWidgets import QApplication  # noqa: E402

from tests.test_exclusion_surfaces import (  # noqa: E402,F401  (fixtures)
    _personal_state_in_tmp, search_tab, slot_errors, window,
)

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])


def _settle():
    for _ in range(5):
        QApplication.processEvents()


@pytest.mark.parametrize('direction', [Qt.LayoutDirection.LeftToRight, Qt.LayoutDirection.RightToLeft])
def test_the_mode_list_and_search_keep_their_place_in_every_mode(search_tab, direction):  # noqa: F811
    w, panel = search_tab
    panel.setLayoutDirection(direction)          # the panel's alone: its widgets inherit it
    places = {}
    # 1000 px, or the widest mode's own least width where a row is wider: the Advanced row
    # needs about 750 px in the app, but some 1270 with the test platform's font, and a tab
    # wider than its window is laid out at its least width, not at the window's.
    widest = 0
    for index in range(w.mode_combo.count()):
        w.mode_combo.setCurrentIndex(index)
        _settle()
        widest = max(widest, panel.minimumSizeHint().width())
    for width in (1400, max(1000, widest)):
        panel.resize(width, 600)
        _settle()
        for index in range(w.mode_combo.count()):     # the hidden Fuzzy and Regex rows too
            w.mode_combo.setCurrentIndex(index)
            _settle()
            places[(width, index)] = (w.mode_combo.mapTo(panel, QPoint(0, 0)).x(), w.mode_combo.width(),
                                      w.search_btn_box.mapTo(panel, QPoint(0, 0)).x())
        assert len({p for (wd, _i), p in places.items() if wd == width}) == 1, places
    assert w.mode_combo.width() >= w.mode_combo.fontMetrics().horizontalAdvance(
        max((w.mode_combo.itemText(i) for i in range(w.mode_combo.count())),
            key=w.mode_combo.fontMetrics().horizontalAdvance)), places


def test_what_a_mode_hides_sits_before_the_list(search_tab):  # noqa: F811
    w, _panel = search_tab
    row = w.search_row1_container.layout()

    def at(widget):
        return next(i for i in range(row.count())
                    if row.itemAt(i).widget() is not None
                    and (row.itemAt(i).widget() is widget or row.itemAt(i).widget().isAncestorOf(widget)))

    the_list = at(w.mode_combo)
    for widget in (w.query_input, w.refine_badge, w.refine_cancel_btn):
        assert at(widget) < the_list, widget
    assert at(w.search_btn_box) > the_list


def test_line_one_holds_the_query_the_list_search_where_and_new(search_tab):  # noqa: F811
    """The rest is on line 2, first what the search reads (as on the website's two-line form)."""
    w, _panel = search_tab
    row = w.search_row1_container.layout()
    on_line_one = [row.itemAt(i).widget() for i in range(row.count()) if row.itemAt(i).widget() is not None]
    assert on_line_one == [w.query_label, w.query_input, w.refine_badge, w.refine_cancel_btn,
                           w.mode_combo.parentWidget(), w.search_btn_box, w.corpus_scope_combo,
                           w.btn_reset_search], on_line_one
    flow = w.search_row2.flow
    line_two = [flow.itemAt(i).widget() for i in range(flow.count())]
    assert line_two[:4] == [w.sources_box, w.gap_input, w.btn_query_builder, w.btn_pre_search_filters]
    assert w.sources_box.isAncestorOf(w.sources_label) and w.sources_box.isAncestorOf(w.sources_combo)


@pytest.mark.parametrize('direction', [Qt.LayoutDirection.LeftToRight, Qt.LayoutDirection.RightToLeft])
def test_line_one_leaves_the_query_box_room_in_a_narrow_window(search_tab, direction):  # noqa: F811
    """Line 1 is narrower than the controls it no longer holds: the query box keeps at least
    their width, which line 1 took from it."""
    w, panel = search_tab
    panel.setLayoutDirection(direction)
    moved = sum(x.sizeHint().width() for x in (w.sources_box, w.gap_input, w.btn_query_builder,
                                                 w.btn_pre_search_filters))
    # Row 1 wraps: its least width is its widest control, its hint the width of one line.
    panel.resize(w.search_row1_container.sizeHint().width() + moved + 40, 600)
    _settle()
    assert w.query_input.width() >= moved, (w.query_input.width(), moved)


@pytest.mark.parametrize('mode', ['PGP Tags', 'text'])
def test_focus_search_shows_where_row_one_used_to_show_it(search_tab, mode):  # noqa: F811
    """On line 1 it hid in PGP Tags with the row's other controls; on line 2 it hides itself."""
    w, _panel = search_tab
    w.mode_combo.setCurrentIndex(w.MODE_PGP_TAGS if mode == 'PGP Tags' else 0)
    _settle()
    assert w.btn_pre_search_filters.isVisible() == (mode == 'text')
    assert not (mode == 'PGP Tags' and (w.gap_input.isVisible() or w.btn_query_builder.isVisible()
                                        or w.sources_box.isVisible()))
