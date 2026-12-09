# -*- coding: utf-8 -*-
"""The desktop's mode list keeps its place and its width in every mode.

What a mode shows or hides in row 1 -- the Gap, Tabular Search, the Transcriptions, the refine
badge -- sits before the list, and the query box takes up the difference; the list is as wide as
its longest name, the hidden Fuzzy and Regex rows' too; PGP Tags, which hides the row's other
widgets, keeps the room of those after the list (``desktop/search_row1.py``). The tab is built for
real (tests/test_exclusion_surfaces.py's search_tab fixture), in both directions.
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
    for width in (1400, 1000):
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
    for widget in (w.query_input, w.refine_badge, w.gap_input, w.btn_query_builder, w.sources_combo):
        assert at(widget) < the_list, widget
    assert at(w.search_btn_box) > the_list
