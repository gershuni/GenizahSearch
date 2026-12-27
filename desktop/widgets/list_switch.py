# -*- coding: utf-8 -*-
"""A list of two or three choices drawn as buttons side by side, all in sight, one of them on.

The image pane's source (the library's own images or the National Library's) was a drop-down list
that had to be opened to see that there was another source at all. ``ListSwitch`` holds its rows as a
QComboBox does, by the same names (``addItem``, ``itemData``, ``findData``, ``setCurrentIndex``,
``currentIndexChanged``...), so the code that fills and reads it is the list's.

A row's button shows the row without the note in brackets at its end ("Cambridge (12 pages)" is
"Cambridge"); the whole row is its tooltip and its name for a screen reader.

One outline goes round the buttons of a choice, so that they read as one; ``Switch`` gives it to
buttons made elsewhere (Browse's Page, All pages and Reading Desk).
"""
from __future__ import annotations

import re

from PyQt6.QtCore import QRectF, pyqtSignal
from PyQt6.QtGui import QColor, QPainter, QPen
from PyQt6.QtWidgets import QHBoxLayout, QPushButton, QWidget

from desktop import theme
from desktop.widgets.flow_layout import FlowWidget

_NOTE = re.compile(r"\s*\([^()]*\)$")


def paint_outline(widget) -> None:
    """One outline around all of *widget*, whose buttons are the faces of one choice."""
    tones = theme.shades(theme.is_dark(widget.palette()))
    painter = QPainter(widget)
    painter.setRenderHint(QPainter.RenderHint.Antialiasing)
    painter.setPen(QPen(QColor(tones.quiet_border)))
    painter.drawRoundedRect(QRectF(widget.rect()).adjusted(0.5, 0.5, -0.5, -0.5), theme.RADIUS + 1, theme.RADIUS + 1)
    painter.end()


class Switch(FlowWidget):
    """Flat buttons made elsewhere, one of them on, in one outline."""

    def __init__(self, *buttons):
        super().__init__(margin=1, h_spacing=0, v_spacing=0)
        for button in buttons:
            self.add_widget(button)

    def paintEvent(self, _event):  # noqa: N802 - Qt API
        paint_outline(self)


class ListSwitch(QWidget):
    """The rows as flat buttons, the current one on. Pressing the one that is on changes nothing."""

    currentIndexChanged = pyqtSignal(int)

    def __init__(self, parent=None):
        super().__init__(parent)
        self._rows, self._current = [], -1          # (text, data, button)
        self._row = QHBoxLayout(self)
        self._row.setContentsMargins(1, 1, 1, 1)   # the outline's
        self._row.setSpacing(0)

    def paintEvent(self, _event):  # noqa: N802 - Qt API
        paint_outline(self)

    def addItem(self, text, data=None):  # noqa: N802 - QComboBox's name
        button = QPushButton(_NOTE.sub("", text))
        button.setCheckable(True)
        button.setToolTip(text)
        button.setAccessibleName(text)
        theme.set_role(button, theme.FLAT_ROLE)
        at = len(self._rows)
        button.clicked.connect(lambda _checked=False: self._pressed(at))
        self._rows.append((text, data, button))
        self._row.addWidget(button)
        if self._current < 0:
            self.setCurrentIndex(0)                 # as QComboBox: the first row is the current one

    def clear(self):
        for _text, _data, button in self._rows:
            self._row.removeWidget(button)
            button.hide()
            button.deleteLater()
        self._rows = []
        self.setCurrentIndex(-1)

    def count(self):
        return len(self._rows)

    def currentIndex(self):  # noqa: N802
        return self._current

    def setCurrentIndex(self, index):  # noqa: N802
        index = index if 0 <= index < len(self._rows) else -1
        changed, self._current = index != self._current, index
        for n, (_text, _data, button) in enumerate(self._rows):
            button.setChecked(n == index)
        if changed:
            self.currentIndexChanged.emit(index)

    def itemText(self, index):  # noqa: N802
        return self._rows[index][0] if 0 <= index < len(self._rows) else ""

    def itemData(self, index):  # noqa: N802
        return self._rows[index][1] if 0 <= index < len(self._rows) else None

    def currentText(self):  # noqa: N802
        return self.itemText(self._current)

    def currentData(self):  # noqa: N802
        return self.itemData(self._current)

    def findData(self, data):  # noqa: N802
        return next((n for n, row in enumerate(self._rows) if row[1] == data), -1)

    def _pressed(self, index):
        self.setCurrentIndex(index)                 # the one that is on: pressed off, on again
