# -*- coding: utf-8 -*-
"""The icons of a list's row, shown on the row under the pointer (the search results, My Lists).

They stayed on another row when the pointer moved fast: the table was told of a move over a plain cell only. Over
a cell that is a widget, the icons' own and the snippet, which is most of the row's width, the widget kept it. Now
those let the moves through (``ActionsHoverWidget``, ``result_table.ResultSnippet``), and the row whose icons are in
sight is held as the icons themselves and not as a number, which is another row's once the list is sorted.
"""
from __future__ import annotations

from PyQt6 import sip
from PyQt6.QtCore import QEvent, QObject
from PyQt6.QtGui import QCursor
from PyQt6.QtWidgets import QTableWidget

from desktop.widgets import ActionsHoverWidget


class RowIcons(QObject):
    """Shows the ``ActionsHoverWidget`` in *column* of the row of *table* that the pointer is on."""

    _table = _shown = None                   # so once Python's collector has emptied it, before the table goes

    def __init__(self, table: QTableWidget, column: int):
        super().__init__(table)
        self._table, self._column = table, column
        table.setMouseTracking(True)
        table.cellEntered.connect(lambda row, _column: self.show(row))
        table.model().layoutChanged.connect(lambda *_: self.follow())       # sorted: another row is under the pointer
        table.viewport().installEventFilter(self)

    def show(self, row: int) -> None:
        """The icons of *row*, and of no other; -1 is none."""
        icons = self._table.cellWidget(row, self._column) if row >= 0 else None
        icons = icons if isinstance(icons, ActionsHoverWidget) else None
        if icons is self._shown:
            return
        if self._shown is not None and not sip.isdeleted(self._shown):
            self._shown.set_buttons_visible(False)
        self._shown = icons
        if icons is not None:
            icons.set_buttons_visible(True)

    def follow(self) -> None:
        """The row the pointer is on now, though it did not move."""
        if self._shown is None:              # the pointer is not on the list
            return
        view = self._table.viewport()
        at = view.mapFromGlobal(QCursor.pos())
        self.show(self._table.rowAt(at.y()) if view.rect().contains(at) else -1)

    def eventFilter(self, _view, event) -> bool:  # noqa: N802 - Qt API
        if self._table is not None and event.type() == QEvent.Type.Leave:
            self.show(-1)
        return False
