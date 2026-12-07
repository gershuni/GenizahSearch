# -*- coding: utf-8 -*-
"""The Settings dialog fits the screen: its General tab scrolls instead of stretching it.

The dialog had a fixed 650 x 500 and a General tab with no scroll area. Its layout needed
about 740 px, so on Windows the dialog grew past its fixed size, and on a 1920x1080 screen at
150 % (a 1280x720 work area less the taskbar) OK and Cancel were under the taskbar. The image
cache row made it taller still.
"""
import sys

import pytest

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtCore import QRect  # noqa: E402
from PyQt6.QtWidgets import QApplication, QMainWindow, QPushButton, QScrollArea  # noqa: E402

APP = QApplication.instance() or QApplication(sys.argv)

from desktop import settings_dialogs  # noqa: E402


class Main(QMainWindow):
    """The main window's side of the dialog: what its buttons and combo boxes call."""

    def __getattr__(self, name):
        if name.startswith('__'):
            raise AttributeError(name)
        return lambda *a, **k: None


@pytest.fixture
def dialog(monkeypatch):
    import genizah_core
    from desktop import image_cache_settings
    for module in (genizah_core, settings_dialogs, image_cache_settings):   # a Hebrew profile's lang.pkl
        monkeypatch.setattr(module, 'CURRENT_LANG', 'en')
    monkeypatch.setattr(settings_dialogs, 'load_app_config', lambda: {})
    monkeypatch.setattr(settings_dialogs, 'save_app_config', lambda data: None)
    main = Main()
    dlg = settings_dialogs.SettingsDialog(main)
    yield dlg
    dlg.hide()
    dlg.deleteLater()
    main.deleteLater()


def general_page(dlg):
    area = dlg._tabs.widget(0)
    assert isinstance(area, QScrollArea) and area.widgetResizable()
    return area, area.widget()


def test_the_general_tab_scrolls_and_holds_every_row(dialog):
    area, page = general_page(dialog)
    names = {b.text() for b in page.findChildren(QPushButton)}
    assert {"Manage data...", "Clear image cache", "Build / Rebuild"} <= names
    assert "Download Transcriptions (Zenodo)" not in names          # the Data Manager downloads them
    # The tab no longer sets the dialog's least height: the old layout needed ~740 px.
    assert dialog.minimumSizeHint().height() <= 500
    assert dialog.layout().totalMinimumSize().height() <= 500


def test_on_a_short_screen_the_dialog_fits_and_the_tab_scrolls(dialog):
    dialog.show()
    APP.processEvents()
    short = QRect(0, 0, 1152, 682)                 # 1920x1080 at 150 %, less the taskbar
    dialog._fitted = False
    dialog._fit_to_screen(short)
    APP.processEvents()
    assert dialog.height() <= short.height() - dialog._TITLE_BAR_ALLOWANCE
    assert dialog.width() <= short.width()
    area, page = general_page(dialog)
    if page.sizeHint().height() > area.viewport().height():
        assert area.verticalScrollBar().maximum() > 0          # the rest is a scroll away


def test_on_a_tall_screen_the_whole_tab_shows_without_scrolling(dialog):
    dialog.show()
    APP.processEvents()
    tall = QRect(0, 0, 2880, 1800)
    dialog._fitted = False
    dialog._fit_to_screen(tall)
    APP.processEvents()
    area, page = general_page(dialog)
    assert area.viewport().height() >= page.sizeHint().height()
    assert area.verticalScrollBar().maximum() == 0
    assert area.horizontalScrollBar().maximum() == 0
    assert dialog.height() <= tall.height() and dialog.width() <= tall.width()


def test_a_size_the_user_chose_is_kept_on_the_next_opening(dialog):
    dialog.show()
    APP.processEvents()
    dialog._fit_to_screen(QRect(0, 0, 2880, 1800))
    dialog.resize(dialog.width() + 40, dialog.height() - 30)
    chosen = (dialog.width(), dialog.height())
    dialog.hide()
    dialog._fit_to_screen(QRect(0, 0, 2880, 1800))      # the next opening, on the same screen
    assert (dialog.width(), dialog.height()) == chosen
    dialog._fit_to_screen(QRect(0, 0, 1152, 682))       # a smaller screen: it shrinks to fit
    assert dialog.height() <= 682 - dialog._TITLE_BAR_ALLOWANCE


def test_the_research_data_box_is_read_again_when_settings_opens(dialog, monkeypatch):
    """The dialog is built once at startup, before the first run installs anything (Codex, PR 255):
    its summary is read again each time it opens and when the Data Manager closes."""
    from PyQt6.QtCore import QObject, pyqtSignal
    from PyQt6.QtWidgets import QLabel, QWidget

    from desktop import data_manager

    def texts():
        return [[lbl.text() for lbl in w.findChildren(QLabel)][1:]
                for w in dialog.findChildren(QWidget, "data_summary_line")]
    now = [[("Search index", "Not installed", False)]]
    monkeypatch.setattr(data_manager, 'settings_summary', lambda: now[0])
    dialog.refresh_data_summary()
    APP.processEvents()
    assert texts() == [["Search index", "Not installed"]]
    now[0] = [("Search index", "Installed · 2026.12.6", True)]
    dialog.show()
    APP.processEvents()
    assert texts() == [["Search index", "Installed · 2026.12.6"]]

    class Manager(QObject):
        finished = pyqtSignal(int)
    manager = Manager()
    monkeypatch.setattr(data_manager, 'open_data_manager', lambda *a, **k: manager)
    dialog._open_data_manager()
    now[0] = [("Search index", "Not installed", False)]
    manager.finished.emit(0)
    APP.processEvents()
    assert texts() == [["Search index", "Not installed"]]
