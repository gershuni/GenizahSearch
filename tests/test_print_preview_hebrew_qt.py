# -*- coding: utf-8 -*-
"""The print preview in the Hebrew window (desktop/print_page.py): Qt's own dialog, whose toolbar runs from the right."""
from __future__ import annotations

import os
import re
from types import SimpleNamespace

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest
from PyQt6.QtCore import Qt
from PyQt6.QtGui import QAction
from PyQt6.QtWidgets import QApplication, QToolButton, QWidget

from joins_lab_desktop import english

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
ARROWS = ("First page", "Previous page", "Next page", "Last page")
HEBREW = ("עמוד ראשון", "עמוד קודם", "עמוד הבא", "עמוד אחרון")


def _opened(monkeypatch, direction):
    """The dialog as ``_preview`` leaves it: each button's text, icon and place, and the title. Drawn, not run."""
    from PyQt6 import QtPrintSupport
    from desktop import print_page
    seen = SimpleNamespace()

    class Preview(QtPrintSupport.QPrintPreviewDialog):
        def exec(self):
            self.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen)
            self.show()
            _APP.processEvents()
            shown = [button for button in self.findChildren(QToolButton) if button.isVisible()]
            seen.at = {button.defaultAction().text(): button.mapTo(self, button.rect().center()).x() for button in shown if button.defaultAction()}
            seen.icons = {action.text(): action.icon().pixmap(32, 32).toImage() for action in self.findChildren(QAction)}
            seen.tips = [action.toolTip() for action in self.findChildren(QAction)]
            seen.title = self.windowTitle()
            self.hide()
    monkeypatch.setattr(QtPrintSupport, "QPrintPreviewDialog", Preview)
    win = QWidget()
    win.setLayoutDirection(direction)
    win.browse_name_lbl = SimpleNamespace(full_text="T-S NS 13.15")
    win.resize(1100, 900)
    print_page._preview(win, "<p>אבג</p>")
    return seen


@pytest.fixture
def in_hebrew(monkeypatch):
    from desktop.qt_translations import install_qt_translations
    plain = _opened(monkeypatch, Qt.LayoutDirection.LeftToRight)
    was = _APP.layoutDirection()
    english(monkeypatch, "he")
    translator = install_qt_translations(_APP, "he")
    _APP.setLayoutDirection(Qt.LayoutDirection.RightToLeft)              # as the program does
    yield plain, _opened(monkeypatch, Qt.LayoutDirection.RightToLeft)
    _APP.removeTranslator(translator)
    _APP.setLayoutDirection(was)


def test_the_arrows_point_the_way_the_pages_go(in_hebrew):
    plain, hebrew = in_hebrew
    first, back, on, last = (hebrew.at[name] for name in HEBREW)
    assert first > back > on > last                          # the next page is at the left
    # so it has the arrow that points to the left: in English, the one before's
    assert [hebrew.icons[name] == plain.icons[other] for name, other in zip(HEBREW, reversed(ARROWS))] == [True] * 4
    assert plain.icons[ARROWS[0]] != plain.icons[ARROWS[3]] and plain.icons[ARROWS[1]] != plain.icons[ARROWS[2]]


def test_in_english_nothing_is_changed(in_hebrew):
    plain, _hebrew = in_hebrew
    assert [plain.at[name] for name in ARROWS] == sorted(plain.at[name] for name in ARROWS)
    assert plain.title == "Print / Save as PDF" and "Show facing pages" in plain.tips


def test_no_text_of_it_is_half_in_english(in_hebrew):
    _plain, hebrew = in_hebrew
    assert "הצג שני עמודים זה לצד זה" in hebrew.tips and len(hebrew.tips) >= 14
    assert [tip for tip in hebrew.tips if re.search("[A-Za-z]", tip)] == []
    assert hebrew.title == "\u202bהדפסה / שמירה כ-PDF\u202c"
