# -*- coding: utf-8 -*-
"""Tests for desktop/widgets/flow_layout.py.

FlowLayout is a dependency-free, RTL-aware wrapping layout for desktop toolbars
and filter rows that must not clip or push the window wider on low-resolution
or high-DPI screens. These tests pin: single-row placement, wrapping at narrow
widths, heightForWidth agreeing with the real setGeometry() pass, hidden
widgets taking no space, RTL row order and right-edge anchoring, minimumSize /
sizeHint formulas, and FlowWidget's height-for-width growth inside a
QVBoxLayout.
"""

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest
from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QApplication, QPushButton, QVBoxLayout, QWidget

from desktop.widgets.flow_layout import CappedScroll, FlowLayout, FlowWidget

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])


def _button(parent, width=60, height=24, text="x"):
    btn = QPushButton(text, parent)
    btn.setFixedSize(width, height)
    return btn


def _make_flow(parent, count=5, margin=0, h_spacing=5, v_spacing=5, width=60, height=24):
    flow = FlowLayout(parent, margin, h_spacing, v_spacing)
    buttons = []
    for i in range(count):
        btn = _button(parent, width, height, text=str(i))
        flow.addWidget(btn)
        buttons.append(btn)
    return flow, buttons


def test_wide_width_single_row_left_to_right():
    parent = QWidget()
    flow, buttons = _make_flow(parent, count=4, width=60, height=24, h_spacing=5, v_spacing=5)
    flow.setGeometry(flow.geometry().__class__(0, 0, 1000, 0))

    ys = [b.geometry().y() for b in buttons]
    xs = [b.geometry().x() for b in buttons]
    assert len(set(ys)) == 1  # all on the same row
    assert xs == sorted(xs)  # left-to-right in insertion order
    for i in range(1, len(buttons)):
        assert xs[i] == xs[i - 1] + 60 + 5


def test_narrow_width_wraps_and_height_for_width_matches_setgeometry():
    parent = QWidget()
    # Each button is 60 wide; a 140px row fits 2 buttons (60+5+60=125) but not 3.
    flow, buttons = _make_flow(parent, count=5, width=60, height=24, h_spacing=5, v_spacing=5)

    from PyQt6.QtCore import QRect

    width = 140
    computed_height = flow.heightForWidth(width)
    flow.setGeometry(QRect(0, 0, width, computed_height))

    rows_y = sorted(set(b.geometry().y() for b in buttons))
    assert len(rows_y) > 1  # wrapped onto multiple rows

    last_row_bottom = max(b.geometry().y() + b.geometry().height() for b in buttons)
    assert computed_height == last_row_bottom

    # Items within a row still go left-to-right in order.
    row0 = [b for b in buttons if b.geometry().y() == rows_y[0]]
    xs0 = [b.geometry().x() for b in row0]
    assert xs0 == sorted(xs0)


def test_hidden_widgets_take_no_space_and_unhiding_reflows():
    parent = QWidget()
    flow, buttons = _make_flow(parent, count=3, width=60, height=24, h_spacing=5, v_spacing=5)
    b0, b1, b2 = buttons

    from PyQt6.QtCore import QRect

    b1.hide()
    flow.setGeometry(QRect(0, 0, 1000, 0))
    # b2 should sit right after b0, as if b1 were never there.
    assert b2.geometry().x() == b0.geometry().x() + 60 + 5

    size_with_hidden = flow.sizeHint()

    b1.show()
    flow.setGeometry(QRect(0, 0, 1000, 0))
    size_with_shown = flow.sizeHint()
    assert size_with_shown.width() > size_with_hidden.width()
    # After showing, b1 takes its place between b0 and b2 again.
    assert b1.geometry().x() == b0.geometry().x() + 60 + 5
    assert b2.geometry().x() == b1.geometry().x() + 60 + 5


def test_hidden_widget_does_not_count_toward_height():
    parent = QWidget()
    flow = FlowLayout(parent, 0, 5, 5)
    tall = _button(parent, 60, 100, "tall")
    flow.addWidget(tall)
    tall.hide()

    from PyQt6.QtCore import QRect

    flow.setGeometry(QRect(0, 0, 1000, 0))
    assert flow.heightForWidth(1000) == 0


def test_rtl_single_row_right_to_left():
    parent = QWidget()
    parent.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    flow, buttons = _make_flow(parent, count=3, width=60, height=24, h_spacing=5, v_spacing=5)

    from PyQt6.QtCore import QRect

    total_width = 1000
    flow.setGeometry(QRect(0, 0, total_width, 0))

    # First item (insertion order) sits at the right edge.
    b0, b1, b2 = buttons
    assert b0.geometry().right() == total_width - 1
    # Logical order preserved: b1 is to the left of b0, b2 left of b1.
    assert b1.geometry().right() < b0.geometry().x()
    assert b2.geometry().right() < b1.geometry().x()


def test_rtl_wrapped_rows_start_from_the_right():
    parent = QWidget()
    parent.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    flow, buttons = _make_flow(parent, count=5, width=60, height=24, h_spacing=5, v_spacing=5)

    from PyQt6.QtCore import QRect

    width = 140
    computed_height = flow.heightForWidth(width)
    flow.setGeometry(QRect(0, 0, width, computed_height))

    rows_y = sorted(set(b.geometry().y() for b in buttons))
    assert len(rows_y) > 1

    for row_y in rows_y:
        row = [b for b in buttons if b.geometry().y() == row_y]
        rightmost = max(b.geometry().right() for b in row)
        assert rightmost == width - 1


def test_minimum_size_is_widest_single_item_plus_margins():
    parent = QWidget()
    flow = FlowLayout(parent, 4, 5, 5)
    _button(parent, 50, 20, "a")
    _button(parent, 90, 20, "b")
    _button(parent, 30, 20, "c")
    for w in parent.findChildren(QPushButton):
        flow.addWidget(w)

    min_size = flow.minimumSize()
    assert min_size.width() == 90 + 4 * 2
    assert min_size.height() == 20 + 4 * 2


def test_size_hint_is_one_row_size():
    parent = QWidget()
    flow, buttons = _make_flow(parent, count=3, width=60, height=24, margin=3, h_spacing=5, v_spacing=5)

    hint = flow.sizeHint()
    expected_width = 3 * 60 + 2 * 5 + 2 * 3
    expected_height = 24 + 2 * 3
    assert hint.width() == expected_width
    assert hint.height() == expected_height


def test_flow_widget_height_for_width_in_vbox_layout():
    host = QWidget()
    layout = QVBoxLayout(host)
    flow_widget = FlowWidget(margin=0, h_spacing=5, v_spacing=5)
    for i in range(6):
        flow_widget.add_widget(_button(None, 60, 24, str(i)))
    layout.addWidget(flow_widget)

    host.resize(1000, 200)
    host.show()
    QApplication.processEvents()
    wide_height = flow_widget.height()

    host.resize(140, 400)
    QApplication.processEvents()
    narrow_height = flow_widget.height()

    assert narrow_height > wide_height
    host.close()


def test_an_exactly_full_row_does_not_wrap_its_last_item():
    """QRect.right() is inclusive, so the old comparison wrapped the
    last item of a row that fit exactly, and heightForWidth(sizeHint().width())
    reported two rows for a one-row layout."""
    from desktop.widgets.flow_layout import FlowLayout
    host = QWidget()
    lay = FlowLayout(host, margin=0, h_spacing=6, v_spacing=6)
    for _ in range(3):
        b = QPushButton("x")
        b.setFixedSize(100, 30)
        lay.addWidget(b)
    one_row = lay.sizeHint().width()
    assert lay.heightForWidth(one_row) == 30
    assert lay.heightForWidth(one_row - 1) > 30


# -- add_at_end: what is set once and left, at the far end of its line ----------------------

def _end_flow(rtl=False, count=3, end_width=90):
    """*count* 60-px buttons, then one *end_width* end item; 5 px spacing, no margin."""
    from PyQt6.QtCore import QRect  # noqa: F401  (callers build rects)
    parent = QWidget()
    if rtl:
        parent.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    flow, buttons = _make_flow(parent, count=count, width=60, height=24, h_spacing=5, v_spacing=5)
    end = _button(parent, end_width, 24, text="end")
    flow.add_at_end(end)
    flow._test_parent = parent      # keeps the widgets alive with the layout
    return flow, buttons, end


def _lay(flow, width):
    from PyQt6.QtCore import QRect
    height = flow.heightForWidth(width)
    flow.setGeometry(QRect(0, 0, width, height))
    return height


@pytest.mark.parametrize("rtl", [False, True], ids=["ltr", "rtl"])
def test_the_end_item_sits_at_the_far_end_of_a_line_with_room(rtl):
    flow, buttons, end = _end_flow(rtl)
    height = _lay(flow, 600)               # 3 x 60 + 2 x 5 = 190 px, then 90: one line
    assert {b.geometry().y() for b in (*buttons, end)} == {0} and height == 24
    if rtl:     # the far end is the left edge; the others start at the right
        assert end.geometry().x() == 0
        assert buttons[0].geometry().right() == 599
    else:
        assert end.geometry().right() == 599
        assert buttons[0].geometry().x() == 0


@pytest.mark.parametrize("rtl", [False, True], ids=["ltr", "rtl"])
def test_without_room_it_wraps_to_the_start_of_the_next_line_not_its_far_end(rtl):
    flow, buttons, end = _end_flow(rtl)
    height = _lay(flow, 250)               # 190 + 5 + 90 = 285 > 250
    assert end.geometry().y() == 24 + 5 and height == 24 + 5 + 24
    if rtl:
        assert end.geometry().right() == 249
    else:
        assert end.geometry().x() == 0


def test_on_a_wrapped_list_it_goes_to_the_far_end_of_the_last_line():
    flow, buttons, end = _end_flow(count=5)
    height = _lay(flow, 300)    # 4 buttons fit (255); the 5th starts line 2, then the end item
    second = [b for b in buttons if b.geometry().y() > 0]
    assert len(second) == 1 and second[0].geometry().x() == 0
    assert end.geometry().y() == second[0].geometry().y() and end.geometry().right() == 299
    assert height == 24 + 5 + 24       # heightForWidth agrees with the placement


def test_an_exactly_full_line_keeps_the_end_item_on_it():
    flow, buttons, end = _end_flow()
    assert _lay(flow, 285) == 24           # 190 + 5 + 90: exactly full
    assert end.geometry().y() == 0 and end.geometry().x() == 195


def test_a_hidden_end_item_takes_no_space():
    flow, buttons, end = _end_flow()
    end.hide()
    assert _lay(flow, 250) == 24           # the three buttons alone fit


def test_a_capped_scroll_takes_its_flow_s_height_up_to_its_share_then_scrolls():
    """CappedScroll: a few items take their own height; many take at most its share of the
    window's height and scroll down to the last, never sideways; a taller window gives them more."""
    window = QWidget()
    column = QVBoxLayout(window)
    column.setContentsMargins(0, 0, 0, 0)
    flow = FlowWidget(margin=0, h_spacing=4, v_spacing=4)
    area = CappedScroll(flow, share=0.25)
    column.addWidget(area)
    column.addWidget(QWidget(), 1)
    for i in range(2):
        flow.flow.addWidget(_button(flow, text=str(i)))
    window.resize(300, 400)
    window.show()
    for _ in range(3):
        _APP.processEvents()
    assert area.height() == flow.heightForWidth(area.viewport().width()) == 24
    for i in range(2, 60):
        flow.flow.addWidget(_button(flow, text=str(i)))
    for _ in range(3):
        _APP.processEvents()
    assert area.height() == 100                       # a quarter of 400
    assert area.horizontalScrollBarPolicy() == Qt.ScrollBarPolicy.ScrollBarAlwaysOff
    bar = area.verticalScrollBar()
    assert bar.maximum() == flow.height() - area.viewport().height() > 0
    window.resize(300, 800)
    for _ in range(3):
        _APP.processEvents()
    assert area.height() == 200
    window.close()


# -- the box layout's ways, for a row that was one: stretches and room kept when hidden ---------

def _box_flow(rtl=False):
    """[a 60] [stretch] [b 60] [c 60], 5 px spacing, no margin."""
    parent = QWidget()
    if rtl:
        parent.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    flow = FlowLayout(parent, 0, 5, 5)
    a, b, c = (_button(parent, text=t) for t in "abc")
    flow.addWidget(a)
    flow.addStretch()
    flow.addWidget(b)
    flow.addWidget(c)
    flow._test_parent = parent
    return flow, a, b, c


@pytest.mark.parametrize("rtl", [False, True], ids=["ltr", "rtl"])
def test_a_stretch_pushes_what_follows_it_on_its_line_to_the_far_end(rtl):
    flow, a, b, c = _box_flow(rtl)
    assert _lay(flow, 400) == 24
    if rtl:
        assert a.geometry().right() == 399 and c.geometry().x() == 0 and b.geometry().x() == 65
    else:
        assert a.geometry().x() == 0 and c.geometry().right() == 399 and b.geometry().x() == 400 - 125


def test_a_stretch_has_no_room_and_no_spacing_of_its_own():
    flow, a, b, c = _box_flow()
    assert flow.sizeHint().width() == 3 * 60 + 2 * 5
    assert _lay(flow, 190) == 24                          # exactly full: one line
    assert [w.geometry().x() for w in (a, b, c)] == [0, 65, 130]


def test_an_item_with_a_stretch_takes_what_its_line_has_left_and_wraps_at_its_least_width():
    parent = QWidget()
    flow = FlowLayout(parent, 0, 5, 5)
    flow.insertStretch(0)                                   # takes nothing beside an item with a stretch
    query = QPushButton("q", parent)
    query.setMinimumWidth(80)
    query.setFixedHeight(24)
    flow.addWidget(query)
    flow.setStretchFactor(query, 1)
    b, c = _button(parent, text="b"), _button(parent, text="c")
    flow.addWidget(b)
    flow.addWidget(c)
    assert _lay(flow, 400) == 24
    assert query.geometry().x() == 0 and query.width() == 400 - 2 * 60 - 2 * 5
    assert _lay(flow, 150) == 24 + 5 + 24                   # 80 + 5 + 60 fit; c goes down
    assert query.width() == 150 - 60 - 5 and c.geometry().topLeft().y() == 29
    assert flow.minimumSize().width() == 80


def test_insert_widget_and_add_widget_with_a_stretch_as_a_box_layout():
    parent = QWidget()
    flow = FlowLayout(parent, 0, 5, 5)
    a, b = _button(parent, text="a"), _button(parent, text="b")
    flow.addWidget(a)
    wide = QPushButton("w", parent)
    flow.insertWidget(0, wide, 1)
    flow.addWidget(b)
    assert [flow.itemAt(i).widget() for i in range(flow.count())] == [wide, a, b]
    _lay(flow, 500)
    assert wide.geometry().x() == 0 and wide.width() == 500 - 120 - 10
    item = flow.takeAt(0)
    assert item.widget() is wide and not flow._stretch


@pytest.mark.parametrize("keep", [True, False], ids=["kept", "not kept"])
def test_a_hidden_widget_keeps_its_room_only_where_its_size_policy_says_so(keep):
    parent = QWidget()
    flow, buttons = _make_flow(parent, count=3)
    policy = buttons[1].sizePolicy()
    policy.setRetainSizeWhenHidden(keep)
    buttons[1].setSizePolicy(policy)
    buttons[1].hide()
    _lay(flow, 500)
    assert buttons[2].geometry().x() == (130 if keep else 65)
    assert flow.sizeHint().width() == (190 if keep else 125)


def test_a_scroll_pane_is_never_shorter_than_its_rows_and_scrolls_where_its_place_is():
    """ScrollPane: a splitter and a window take a widget's least height from its layout's least size,
    one line of each wrapping row: below the lines it needed, a FlowWidget's controls ran over what
    follows, and held at its lines a pane made the window taller. Its content is never shorter than
    its rows need at its width; where its place is shorter it scrolls (never sideways), down to its
    least height, a few lines of text; wider, the room goes back."""
    from PyQt6.QtWidgets import QSplitter
    from desktop.widgets.flow_layout import ScrollPane
    splitter = QSplitter(Qt.Orientation.Vertical)
    top = QWidget()
    column = QVBoxLayout(top)
    column.setContentsMargins(0, 0, 0, 0)
    row = FlowWidget(margin=0, h_spacing=5, v_spacing=5)
    buttons = [_button(row, text=str(i)) for i in range(8)]
    for btn in buttons:
        row.flow.addWidget(btn)
    column.addWidget(row)
    pane = ScrollPane(top, lines=2)
    splitter.addWidget(pane)
    splitter.addWidget(QWidget())
    splitter.resize(160, 400)
    splitter.setSizes([10, 390])                 # the pane asked to be shorter than its lines
    splitter.show()
    for _ in range(3):
        _APP.processEvents()
    lines = 2 * pane.fontMetrics().lineSpacing()
    need = row.heightForWidth(pane.viewport().width())
    assert need == 4 * 24 + 3 * 5 > lines        # two buttons a line, beside the scroll bar
    assert pane.height() == pane.minimumSizeHint().height() == lines
    assert top.height() == need and top.width() == pane.viewport().width()
    assert pane.verticalScrollBar().maximum() == need - pane.viewport().height()
    assert pane.horizontalScrollBarPolicy() == Qt.ScrollBarPolicy.ScrollBarAlwaysOff
    assert all(b.geometry().bottom() < row.height() for b in buttons)
    assert pane.minimumSizeHint().width() == top.minimumSizeHint().width() + pane.verticalScrollBar().sizeHint().width()
    splitter.resize(1000, 400)
    splitter.setSizes([200, 200])
    for _ in range(3):
        _APP.processEvents()
    assert pane.minimumSizeHint().height() == 24 == pane.sizeHint().height()   # one line: whole, no bar
    assert pane.verticalScrollBar().maximum() == 0 and top.height() == pane.viewport().height()
    splitter.close()
