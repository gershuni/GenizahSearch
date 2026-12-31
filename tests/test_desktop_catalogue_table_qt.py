# -*- coding: utf-8 -*-
"""The size of the window that has a manuscript's catalogues side by side (desktop/dialogs_scholarly.py::
FjmsCatalogDialog): as large as its table, whose columns fill it."""
import os
import sys

os.environ.setdefault('QT_QPA_PLATFORM', 'offscreen')

import pytest
from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QApplication

from desktop import dialogs_scholarly
from desktop.dialogs_scholarly import FjmsCatalogDialog, shares

pytestmark = pytest.mark.gui
_APP = QApplication.instance() or QApplication(sys.argv)
LONG = 'A letter about the affairs of the community in Fustat, and the shipment of flax that was lost on the way. ' * 3


def record(source, **more):
    return {'source_name': source, 'team_code': source, 'signature_id': source, 'textual_frame_eng': 'Letters', **more}


@pytest.fixture(params=['en', 'he'])
def make(request, monkeypatch):
    monkeypatch.setattr(dialogs_scholarly, 'CURRENT_LANG', request.param)
    was = _APP.layoutDirection()
    _APP.setLayoutDirection(Qt.LayoutDirection.RightToLeft if request.param == 'he' else Qt.LayoutDirection.LeftToRight)
    made = []

    def build(*records, **detail):
        window = FjmsCatalogDialog({'records': list(records), **detail}, sys_id='990000412990205171', shelfmark='T-S 1.1')
        window.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen)
        window.show()
        _APP.processEvents()
        made.append(window)
        return window
    build.lang = request.param
    yield build
    for window in made:
        window.close()
        window.deleteLater()
    _APP.setLayoutDirection(was)
    _APP.processEvents()


def table_width(window):
    table = window._table()
    return window.text_browser.document().documentLayout().frameBoundingRect(table).width()


def columns(window):
    return [one.rawValue() for one in window._table().format().columnWidthConstraints()]


def test_the_room_is_shared_by_what_each_column_asks_for():
    assert shares([], 500, 100) == []
    assert shares([200, 300], 700, 100) == [300, 400], 'what is over goes to all alike'
    assert shares([150, 900, 900], 750, 100) == [150, 300, 300], 'the short one has all it asks for'
    assert shares([20, 900], 500, 100) == [100, 400]
    assert shares([900] * 5, 500, 170) == [170] * 5, 'too narrow to read; the table is scrolled instead'


def test_the_window_is_as_large_as_its_table(make, monkeypatch):
    monkeypatch.setattr(FjmsCatalogDialog, 'OF_SCREEN', (3, 3))         # the tests' own screen is 800 by 800
    sizes = [make(*[record(f'Catalogue {n}', textual_frame_eng=LONG) for n in range(count)]).size() for count in (1, 2, 3)]
    assert sizes[0].width() < sizes[1].width() < sizes[2].width()
    window = make(record('Catalogue 1'))
    area, document = window.text_browser, window.text_browser.document()
    assert not area.verticalScrollBar().isVisible() and not area.horizontalScrollBar().isVisible()
    assert area.viewport().height() - document.size().height() < 30, 'an empty part under the table'
    assert window.height() < 480


def test_the_window_is_never_larger_than_the_screen(make):
    window = make(*[record(f'Catalogue {n}', textual_frame_eng=LONG * 5) for n in range(12)])
    screen = window.screen().availableGeometry()
    assert window.width() <= screen.width() and window.height() <= screen.height()
    assert min(columns(window)) > 0


def test_the_table_fills_the_window_when_it_is_made_wider_or_narrower(make):
    window = make(record('Catalogue 1', textual_frame_eng=LONG), record('Catalogue 2', textual_frame_eng=LONG))
    for width in (window.width() + 250, window.width() - 120, 760):
        window.resize(width, window.height())
        _APP.processEvents()
        room = window.text_browser.viewport().width()
        assert room - 30 <= table_width(window) <= room, (width, room, table_width(window))
        assert not window.text_browser.horizontalScrollBar().isVisible()


def test_the_names_of_the_fields_are_in_one_line(make):
    window = make(record('Catalogue 1', textual_frame_eng=LONG), record('Catalogue 2', textual_frame_eng=LONG))
    table = window._table()
    names = table.columns() - 1 if make.lang == 'he' else 0
    lines = []
    for row in range(table.rows()):
        cell = table.cellAt(row, names)
        if cell.columnSpan() == 1 and cell.firstCursorPosition().block().text():
            window.text_browser.document().documentLayout().blockBoundingRect(cell.firstCursorPosition().block())
            lines.append(cell.firstCursorPosition().block().layout().lineCount())
    assert lines and set(lines) == {1}


def test_a_part_that_nobody_says_anything_in_has_no_heading(make):
    window = make(record('Catalogue 1'))
    table = window._table()
    headings = [row for row in range(table.rows()) if table.cellAt(row, 0).columnSpan() > 1]
    assert headings, 'the parts that have something keep theirs'
    assert all(row + 1 < table.rows() and row + 1 not in headings for row in headings)
