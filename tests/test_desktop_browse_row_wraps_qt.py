# -*- coding: utf-8 -*-
"""Browse's first row wraps instead of squeezing its fields.

In a window 1000 px wide with the side menu, the System ID and Shelfmark fields were squeezed to a
few letters: the row was one QHBoxLayout and set the whole tab's least width. It is a FlowWidget
now (genizah_app.py::create_browse_tab): ◀, the two fields and ▶ wrap as one, and so do FL and
Go; the "?" stays in the corner. Built for real on a bare window, in both directions.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import QPoint, Qt  # noqa: E402
from PyQt6.QtWidgets import QApplication, QMainWindow  # noqa: E402

from desktop.widgets.flow_layout import FlowWidget  # noqa: E402
from genizah_app import GenizahGUI  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])


def _settle():
    for _ in range(5):
        QApplication.processEvents()


@pytest.fixture
def browse(monkeypatch):
    w = GenizahGUI.__new__(GenizahGUI)
    QMainWindow.__init__(w)
    w._local_filter_state_parallels = 'all'   # the one thing __init__ gives the tab first
    tab = w.create_browse_tab()
    w.setCentralWidget(tab)
    w.show()
    yield w, tab
    w.close()
    w.deleteLater()


def _at(w, width):
    w.resize(width, 700)
    _settle()


def _box(widget, panel):
    top_left = widget.mapTo(panel, QPoint(0, 0))
    return top_left.x(), top_left.y(), widget.width(), widget.height()


@pytest.mark.parametrize('direction', [Qt.LayoutDirection.LeftToRight, Qt.LayoutDirection.RightToLeft])
def test_a_narrow_window_wraps_the_row_and_keeps_the_fields_whole(browse, direction):
    w, tab = browse
    tab.setLayoutDirection(direction)
    assert isinstance(w.browse_row1, FlowWidget)
    _at(w, 800)
    # The row no longer sets the tab's least width (886 px when it was one QHBoxLayout).
    assert w.browse_row1.minimumSizeHint().width() < 700
    for field in (w.browse_sys_input, w.browse_shelf_input, w.browse_fl_input):
        whole = min(field.sizeHint().width(), field.maximumWidth())   # FL's is fixed
        assert field.width() >= whole, (field.placeholderText(), field.width(), whole)
    # 800 px is narrower than the row: it takes a second line.
    tops = {_box(x, tab)[1] for x in (w.btn_browse_by_list, w.btn_b_add_to_view)}
    assert len(tops) == 2, tops


@pytest.mark.parametrize('direction', [Qt.LayoutDirection.LeftToRight, Qt.LayoutDirection.RightToLeft])
def test_the_fields_and_their_arrows_and_go_wrap_together(browse, direction):
    w, tab = browse
    tab.setLayoutDirection(direction)
    for width in (1400, 900, 600, 420):
        _at(w, width)
        same_line = [(w.btn_prev_ms, w.browse_sys_input, w.browse_shelf_input, w.btn_next_ms),
                     (w.browse_fl_input, w.btn_browse_go)]
        for group in same_line:
            middles = [_box(x, tab)[1] + _box(x, tab)[3] / 2 for x in group]   # centred on the line
            assert max(middles) - min(middles) <= 2, (width, [_box(x, tab) for x in group])


@pytest.mark.parametrize('direction', [Qt.LayoutDirection.LeftToRight, Qt.LayoutDirection.RightToLeft])
def test_the_question_mark_stays_in_the_top_corner(browse, direction):
    w, tab = browse
    tab.setLayoutDirection(direction)
    for width in (1400, 600):
        _at(w, width)
        x, y, bw, _h = _box(w.browse_help_btn, tab)
        row_x, row_y, row_w, _rh = _box(w.browse_row1, tab)
        assert y <= row_y + 4, (width, y, row_y)
        if direction == Qt.LayoutDirection.RightToLeft:
            assert x + bw <= row_x, (width, x, row_x)
        else:
            assert x >= row_x + row_w, (width, x, row_x + row_w)


def test_tab_reads_the_row_in_order(browse):
    w, tab = browse
    _at(w, 1400)
    order = [w.btn_browse_by_list, w.btn_prev_ms, w.browse_sys_input, w.browse_shelf_input,
             w.btn_next_ms, w.browse_fl_input, w.btn_browse_go, w.btn_browse_shelf]
    for here, there in zip(order, order[1:]):
        if not (there.isEnabled() and here.isEnabled()):
            continue
        assert here.nextInFocusChain() is there or _next_focusable(here) is there, (
            type(here).__name__, type(there).__name__)


def _next_focusable(widget):
    nxt = widget.nextInFocusChain()
    while nxt is not widget and not (nxt.focusPolicy() & Qt.FocusPolicy.TabFocus and nxt.isEnabled()
                                      and nxt.isVisible()):
        nxt = nxt.nextInFocusChain()
    return nxt
