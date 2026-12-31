# -*- coding: utf-8 -*-
"""A list's row icons are of the row under the pointer (``desktop/row_icons.py``).

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import QEvent, QPoint, Qt  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QPushButton, QTableWidget, QTableWidgetItem  # noqa: E402

from desktop import row_icons  # noqa: E402
from desktop.result_table import ResultSnippet  # noqa: E402
from desktop.widgets import ActionsHoverWidget  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
ICONS, SNIPPET, PLAIN = 0, 1, 2


@pytest.fixture
def table():
    made = QTableWidget(12, 3)
    for row in range(12):
        icons = ActionsHoverWidget()
        for always in (False, True):
            button = QPushButton()
            button.setFixedSize(20, 20)
            icons.add_btn(button, always_visible=always)
        made.setCellWidget(row, ICONS, icons)
        made.setCellWidget(row, SNIPPET, ResultSnippet("before *found* after"))
        made.setItem(row, PLAIN, QTableWidgetItem(f"{99 - row}"))
    made.setColumnWidth(SNIPPET, 300)
    made.icons = row_icons.RowIcons(made, ICONS)
    made.resize(700, 600)
    made.show()
    _APP.processEvents()
    yield made
    made.close()
    made.deleteLater()


def _shown(table):
    return [row for row in range(table.rowCount()) if not table.cellWidget(row, ICONS).buttons[0].isHidden()]


def _point(table, row, column):
    x = table.columnViewportPosition(column) + table.columnWidth(column) // 2
    return QPoint(x, table.rowViewportPosition(row) + table.rowHeight(row) // 2)


@pytest.mark.parametrize("column", [ICONS, SNIPPET, PLAIN], ids=["icons", "snippet", "plain"])
def test_the_icons_follow_a_pointer_that_jumps_from_row_to_row(table, column):
    """A fast pointer: each move is in the middle of a cell, and none on the edge between two."""
    for row in (1, 9, 4, 7):
        QTest.mouseMove(table.viewport(), _point(table, row, column))
        _APP.processEvents()
        assert _shown(table) == [row]


def test_a_button_of_the_row_is_on_the_row_too(table):
    QTest.mouseMove(table.viewport(), _point(table, 2, SNIPPET))
    button = table.cellWidget(6, ICONS).buttons[1]
    QTest.mouseMove(button, button.rect().center())
    _APP.processEvents()
    assert _shown(table) == [6]


def test_no_icons_once_the_pointer_left_the_rows(table):
    QTest.mouseMove(table.viewport(), _point(table, 3, SNIPPET))
    QApplication.sendEvent(table.viewport(), QEvent(QEvent.Type.Leave))
    assert _shown(table) == []


def test_after_a_sort_the_icons_are_of_the_row_now_under_the_pointer(table, monkeypatch):
    at = _point(table, 2, PLAIN)
    QTest.mouseMove(table.viewport(), at)
    monkeypatch.setattr(row_icons.QCursor, "pos", staticmethod(lambda: table.viewport().mapToGlobal(at)))
    table.sortItems(PLAIN, Qt.SortOrder.AscendingOrder)
    assert table.item(2, PLAIN).text() == "90" and _shown(table) == [2]


def test_rows_that_were_taken_away_do_no_harm(table):
    QTest.mouseMove(table.viewport(), _point(table, 3, SNIPPET))
    table.setRowCount(0)
    QApplication.sendPostedEvents(None, QEvent.Type.DeferredDelete)
    table.icons.show(-1)
    table.icons.follow()
