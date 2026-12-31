# -*- coding: utf-8 -*-
"""The caret at the end of a Hebrew line, while a text is edited.

In a right-to-left line Qt takes a point past the line's end for the start of the next line: a click
in the empty room after a line, and Up or Down onto a line shorter than the one left, put the caret
a line too low (Up never got past the shorter line). Left-to-right lines end where they should
(``QTextLine.xToCursor``; seen in the Qt this program ships, and measured in
``tests/test_line_ends_qt.py``).

``LineEnds(pane)`` keeps the caret on the line pointed at, until ``stop()``: a click there is moved to
the line's own end before the pane sees it, so a drag, a double click and Shift+click follow, and an
arrow key's step is taken back by the one place it went too far.
"""
from __future__ import annotations

from PyQt6.QtCore import QEvent, QObject, QPoint, QPointF, Qt
from PyQt6.QtGui import QMouseEvent, QTextCursor
from PyQt6.QtWidgets import QApplication

_MOUSE = (QEvent.Type.MouseButtonPress, QEvent.Type.MouseMove, QEvent.Type.MouseButtonRelease,
          QEvent.Type.MouseButtonDblClick)


def _line(cursor):
    """The number, from the top, of the line drawn that *cursor* stands on."""
    block = cursor.block()
    number = block.layout().lineForTextPosition(cursor.positionInBlock()).lineNumber()
    while block.previous().isValid():
        block = block.previous()
        number += block.layout().lineCount()
    return number


class LineEnds(QObject):
    # What a filter has left once Python's collector has emptied it: the pane's last events still come here.
    _pane, _sending = None, False

    def __init__(self, pane):
        super().__init__(pane)
        self._pane, self._sending = pane, False
        pane.installEventFilter(self)
        pane.viewport().installEventFilter(self)

    def stop(self):
        self._pane.removeEventFilter(self)
        self._pane.viewport().removeEventFilter(self)
        self.deleteLater()

    def eventFilter(self, watched, event):  # noqa: N802 - Qt API
        if self._sending or self._pane is None:
            return False
        if event.type() in _MOUSE and watched is self._pane.viewport():
            return self._point_at_the_end(event)
        if (event.type() == QEvent.Type.KeyPress and watched is self._pane
                and event.key() in (Qt.Key.Key_Up, Qt.Key.Key_Down)
                and not event.modifiers() & (Qt.KeyboardModifier.ControlModifier | Qt.KeyboardModifier.AltModifier)):
            return self._step(event)
        return False

    def _send(self, watched, event):
        self._sending = True
        try:
            QApplication.sendEvent(watched, event)
        finally:
            self._sending = False
        return True

    def _point_at_the_end(self, event):
        """Send *event* on from the end of the line it points past. False where Qt has the line right."""
        if Qt.MouseButton.LeftButton not in (event.button() | event.buttons()):
            return False
        point = event.position().toPoint()
        cursor = self._pane.cursorForPosition(point)
        if self._pane.cursorRect(cursor).top() <= point.y() or not cursor.position():
            return False
        cursor.setPosition(cursor.position() - 1)
        end = self._pane.cursorRect(cursor)
        # A line wrapped after a space: the space's own half, some pixels wide, is the next line's too.
        x = next((x for x in range(end.left() + 1, end.left() + 4 * self._pane.fontMetrics().averageCharWidth())
                  if self._pane.cursorForPosition(QPoint(x, end.center().y())).position() == cursor.position()), None)
        at = QPoint(end.left() + 1 if x is None else x, end.center().y())
        starts = (event.type() == QEvent.Type.MouseButtonPress
                  and not event.modifiers() & Qt.KeyboardModifier.ShiftModifier)
        if starts:                                    # or Qt would drag the selected text the point is moved onto
            caret = self._pane.textCursor()
            caret.clearSelection()
            self._pane.setTextCursor(caret)
        shift = QPointF(at.x() - event.position().x(), 0)
        self._send(self._pane.viewport(), QMouseEvent(
            event.type(), event.position() + shift, event.globalPosition() + shift, event.button(),
            event.buttons(), event.modifiers(), event.pointingDevice()))
        # The line ends in a Latin word: no x is its end. The caret Qt put in that word goes on to it; a
        # word or a line that a double or triple click selected stays as it is.
        caret = self._pane.textCursor()
        if x is None and caret.position() == self._pane.cursorForPosition(at).position():
            caret.setPosition(cursor.position(), QTextCursor.MoveMode.MoveAnchor if starts
                              else QTextCursor.MoveMode.KeepAnchor)
            self._pane.setTextCursor(caret)
        return True

    def _step(self, event):
        before = _line(self._pane.textCursor())
        self._send(self._pane, event)
        cursor = self._pane.textCursor()
        wanted = before + (1 if event.key() == Qt.Key.Key_Down else -1)
        if wanted >= 0 and _line(cursor) == wanted + 1 and cursor.position():
            column = cursor.verticalMovementX()                  # the next Up or Down keeps it
            cursor.setPosition(cursor.position() - 1, QTextCursor.MoveMode.KeepAnchor
                               if event.modifiers() & Qt.KeyboardModifier.ShiftModifier
                               else QTextCursor.MoveMode.MoveAnchor)
            cursor.setVerticalMovementX(column)
            self._pane.setTextCursor(cursor)
        return True
