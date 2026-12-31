# -*- coding: utf-8 -*-
"""The caret at the end of a Hebrew line, while a text is edited (desktop/widgets/line_ends.py).

A click past the end of a right-to-left line, and Up or Down onto a shorter one, put the caret at the
start of the next line. Each case below is measured on the pane as Browse and the Viewer draw it.

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import os
import sys

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import QEvent, QPoint, QPointF, Qt  # noqa: E402
from PyQt6.QtGui import QMouseEvent  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QTextBrowser  # noqa: E402

from desktop import edit_mode  # noqa: E402
from desktop.widgets import text_lines_to_html  # noqa: E402
from desktop.widgets.line_ends import LineEnds  # noqa: E402
from desktop.widgets.line_number_text_edit import apply_line_numbered_text  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
_WORD = "אבג"
_LEFT, _SHIFT = Qt.MouseButton.LeftButton, Qt.KeyboardModifier.ShiftModifier
#: Lines that end in a Hebrew word, a number, a Latin word, a mark, a space, and an empty one.
_LINES = [f"{_WORD} {_WORD} {_WORD}", f"{_WORD} 123", f"{_WORD} abc", f"abc {_WORD}", f"{_WORD} [x]",
          f"{_WORD} ", "", f"{_WORD} {_WORD}", _WORD]
_ENGLISH = ["one two three", "four", "", "five six"]


def _pane(lines, rtl=True, html=True, width=600, editing=True):
    pane, text = QTextBrowser(), "\n".join(lines)
    pane.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen)
    pane.setStyleSheet("font-size: 16pt")
    if rtl:
        pane.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    pane.resize(width, 700)
    pane.show()
    direction = "rtl" if rtl else "ltr"
    body = f"<div dir='{direction}'>{text_lines_to_html(text)}</div>" if html else text
    apply_line_numbered_text(pane, body, source_text=text, is_html=html)
    # In the page's HTML a line has no spaces at its end (text_lines_to_html).
    assert pane.toPlainText() == ("\n".join([*(line.rstrip() for line in lines[:-1]), lines[-1]]) if html else text)
    if editing:
        edit_mode.begin(pane, lambda: None)
        pane.setReadOnly(False)
    _APP.processEvents()
    return pane


def _drawn(pane):
    """The lines as drawn: (first position, the position its caret ends at, the middle of its height)."""
    out, block, layout = [], pane.document().begin(), pane.document().documentLayout()
    while block.isValid():
        top, lines = layout.blockBoundingRect(block).top(), block.layout()
        for i in range(lines.lineCount()):
            line = lines.lineAt(i)
            start = block.position() + line.textStart()
            wrapped_or_broken = i < lines.lineCount() - 1
            end = start + line.textLength() - wrapped_or_broken
            out.append((start, end, int(top + line.y() + line.height() / 2)))
        block = block.next()
    return out


def _past(pane, y, rtl=True):
    return QPoint(3 if rtl else pane.viewport().width() - 3, y)


def _at(pane):
    return pane.textCursor().position()


def _drag(pane, start, end):
    view, none = pane.viewport(), Qt.MouseButton.NoButton
    steps = [("MouseButtonPress", start, _LEFT, _LEFT), ("MouseMove", (start + end) / 2, none, _LEFT),
             ("MouseMove", end, none, _LEFT), ("MouseButtonRelease", end, _LEFT, none)]
    for kind, at, button, held in steps:
        QApplication.sendEvent(view, QMouseEvent(
            getattr(QEvent.Type, kind), QPointF(at), QPointF(view.mapToGlobal(at)), button, held,
            Qt.KeyboardModifier.NoModifier))


@pytest.mark.parametrize("html", [True, False])
@pytest.mark.parametrize("lines, rtl, width", [
    (_LINES, True, 600), ([(_WORD + " ") * 14, _WORD, (_WORD + " ") * 9 + "abc"], True, 260),
    (_ENGLISH, False, 600), (["one two three four " * 4, "five"], False, 260)])
def test_a_click_past_a_lines_end_stays_on_the_line(lines, rtl, width, html):
    if not html:                                                  # its own paragraph, left to right
        lines = [line for line in lines if not line.startswith("abc")]
    pane = _pane(lines, rtl, html, width)
    drawn = _drawn(pane)
    assert len(drawn) > len(lines) or width == 600                # the narrow ones wrap
    for start, end, y in drawn:
        QTest.mouseClick(pane.viewport(), _LEFT, pos=_past(pane, y, rtl))
        assert _at(pane) == end, (start, end)


def test_without_the_fix_the_caret_goes_to_the_next_line():
    """Qt's own answer, which the fix is for: when this fails, the fix can go."""
    pane = _pane(_LINES, editing=False)
    pane.setReadOnly(False)
    (_s, end, y), (following, _e, _y) = _drawn(pane)[:2]
    QTest.mouseClick(pane.viewport(), _LEFT, pos=_past(pane, y))
    assert _at(pane) == following == end + 1


def test_a_click_on_a_word_is_left_to_qt():
    lines = [f"{_WORD} {_WORD} {_WORD}", _WORD]
    mine, qts = _pane(lines), _pane(lines, editing=False)
    qts.setReadOnly(False)
    y = _drawn(mine)[0][2]
    for x in range(mine.viewport().width() - 4, mine.viewport().width() - 120, -7):
        for pane in (mine, qts):
            QTest.mouseClick(pane.viewport(), _LEFT, pos=QPoint(x, y))
        assert _at(mine) == _at(qts)
    assert _at(mine) > 3


@pytest.mark.parametrize("line", [0, 2])                          # a Hebrew end, a Latin one
def test_shift_and_a_drag_select_to_the_lines_end(line):
    pane = _pane(_LINES)
    start, end, y = _drawn(pane)[line]
    cursor = pane.textCursor()
    cursor.setPosition(start)
    pane.setTextCursor(cursor)
    QTest.mouseClick(pane.viewport(), _LEFT, _SHIFT, _past(pane, y))
    assert pane.textCursor().selectedText() == _LINES[line]
    first = QPoint(pane.viewport().width() - 5, y)
    for whole_line_selected in (False, True):                     # a drag from the line's start, and from its end
        for a, b in ((first, _past(pane, y)), (_past(pane, y), first)):
            pane = _pane(_LINES)
            if whole_line_selected:
                if a == first:
                    continue                                      # on selected text: Qt drags the text itself
                cursor = pane.textCursor()
                cursor.setPosition(start)
                cursor.setPosition(end, cursor.MoveMode.KeepAnchor)
                pane.setTextCursor(cursor)
            _drag(pane, a, b)
            assert pane.textCursor().selectedText() == _LINES[line], (whole_line_selected, a, b)
            assert _at(pane) == (end if a == first else start)


@pytest.mark.parametrize("line", [0, 2])
def test_a_drag_over_lines_ends_where_it_is_let_go(line):
    """From past a line's end down to a later line's end: from the first line's end to the last one's."""
    pane = _pane(_LINES)
    drawn = _drawn(pane)
    for one, other in ((line, 5), (5, line), (line, line + 1), (7, line)):
        pane = _pane(_LINES)
        _drag(pane, _past(pane, drawn[one][2]), _past(pane, drawn[other][2]))
        cursor = pane.textCursor()
        assert (cursor.anchor(), cursor.position()) == (drawn[one][1], drawn[other][1]), (one, other)


@pytest.mark.parametrize("line, last_word", [(0, _WORD), (2, "abc")])
def test_a_double_click_past_the_end_selects_the_last_word_and_a_third_the_paragraph(line, last_word):
    pane = _pane(_LINES)
    shown = pane.toPlainText().split("\n")
    at = _past(pane, _drawn(pane)[line][2])
    QTest.mouseClick(pane.viewport(), _LEFT, pos=at)
    QTest.mouseDClick(pane.viewport(), _LEFT, pos=at)
    assert pane.textCursor().selectedText() == last_word
    for button in (QTest.mousePress, QTest.mouseRelease):         # the page is one paragraph, its lines broken
        button(pane.viewport(), _LEFT, pos=at)
        assert pane.textCursor().selectedText().split("\u2028") == shown


def test_typing_after_the_click_adds_to_the_line_clicked():
    pane = _pane(_LINES)
    QTest.mouseClick(pane.viewport(), _LEFT, pos=_past(pane, _drawn(pane)[0][2]))
    QTest.keyClicks(pane, "7")
    assert pane.toPlainText().split("\n")[:2] == [_LINES[0] + "7", _LINES[1]]


@pytest.mark.parametrize("html", [True, False])
@pytest.mark.parametrize("word, rtl", [(_WORD, True), ("abc", False)])
def test_up_and_down_pass_over_a_shorter_line(word, rtl, html):
    """Down from the end of a long line skipped the short one; Up never got past it. The place in the
    line is kept over it."""
    lines = [word * 3, word, word * 3, "", word * 3]
    pane = _pane(lines, rtl, html)
    drawn = _drawn(pane)
    cursor = pane.textCursor()
    cursor.setPosition(drawn[0][1])
    pane.setTextCursor(cursor)
    places = []
    for key in [Qt.Key.Key_Down] * 4 + [Qt.Key.Key_Up] * 4:
        QTest.keyClick(pane, key)
        places.append(_at(pane))
    ends = [end for _start, end, _y in drawn]
    assert places == ends[1:] + ends[:4][::-1]
    QTest.keyClick(pane, Qt.Key.Key_Down, _SHIFT)
    assert pane.textCursor().selectedText().split("\u2028")[-1].split("\u2029")[-1] == lines[1]


def test_it_ends_with_the_edit():
    pane = _pane(_LINES)
    edit_mode.end(pane)
    pane.setReadOnly(False)
    _s, end, y = _drawn(pane)[0]
    QTest.mouseClick(pane.viewport(), _LEFT, pos=_past(pane, y))
    assert _at(pane) == end + 1                                   # Qt's own answer again
    edit_mode.end(pane)                                           # twice is no harm


def test_a_pane_that_is_let_go_while_edited_asks_nothing_of_the_filter(monkeypatch):
    """The collector empties the filter before the pane's last events reach it; an error there ends the program."""
    errors = []
    monkeypatch.setattr(sys, "excepthook", lambda *error: errors.append(error[1]))
    pane = _pane(_LINES)
    [ends] = pane.findChildren(LineEnds)
    vars(ends).clear()                                            # as the collector does
    pane.hide()
    _APP.processEvents()
    assert errors == []


def test_a_right_click_leaves_the_caret_where_it_was():
    pane = _pane(_LINES)
    for _start, _end, y in _drawn(pane)[:3]:
        QTest.mouseClick(pane.viewport(), Qt.MouseButton.RightButton, pos=_past(pane, y))
        assert _at(pane) == 0


def test_a_click_between_two_paragraphs_is_left_to_qt():
    panes = []
    for editing in (True, False):
        pane = _pane([_WORD], editing=False)
        pane.setHtml(f"<div dir='rtl'><p style='margin-bottom:40px'>{_WORD}</p><p>{_WORD} {_WORD}</p></div>")
        if editing:
            edit_mode.begin(pane, lambda: None)
        pane.setReadOnly(False)
        _APP.processEvents()
        panes.append(pane)
    (_s, _e, above), (_s2, _e2, below) = _drawn(panes[0])
    for y in range(above + 14, below - 14, 3):
        for x in (3, panes[0].viewport().width() - 8):
            for pane in panes:
                QTest.mouseClick(pane.viewport(), _LEFT, pos=QPoint(x, y))
            assert _at(panes[0]) == _at(panes[1]), (x, y)
