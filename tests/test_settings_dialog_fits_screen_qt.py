# -*- coding: utf-8 -*-
"""The Settings dialog fits the screen: its General and Data & Index tabs scroll instead of stretching it.

The dialog had a fixed 650 x 500 and a General tab with no scroll area. Its layout needed
about 740 px, so on Windows the dialog grew past its fixed size, and on a 1920x1080 screen at
150 % (a 1280x720 work area less the taskbar) OK and Cancel were under the taskbar. The image
cache row made it taller still.

Data & Index is its own tab since 2026-12-08 (the owner): General kept Preferences and Updates.
"""
import sys

import pytest

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtCore import QRect  # noqa: E402
from PyQt6.QtWidgets import QApplication, QLabel, QMainWindow, QPushButton, QScrollArea  # noqa: E402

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


def scrolling_page(dlg, index):
    area = dlg._tabs.widget(index)
    assert isinstance(area, QScrollArea) and area.widgetResizable()
    return area, area.widget()


def general_page(dlg):
    return scrolling_page(dlg, 0)


def data_page(dlg):
    return scrolling_page(dlg, 1)


def buttons(page):
    return {b.text() for b in page.findChildren(QPushButton)}


def test_the_tabs_are_general_data_and_index_and_about(dialog):
    assert [dialog._tabs.tabText(i) for i in range(dialog._tabs.count())] == [
        "General", "Data & Index", "About"]


def test_the_data_and_index_tab_scrolls_and_holds_every_data_row(dialog):
    area, page = data_page(dialog)
    names = buttons(page)
    assert {"Manage data...", "Clear image cache", "Build / Rebuild", "Download...",
            "Move to another drive..."} <= names
    assert "Download Transcriptions (Zenodo)" not in names          # the Data Manager downloads them
    labels = [lbl.text() for lbl in page.findChildren(QLabel)]
    assert labels.index("Where the data is kept") < labels.index("Research data") \
        < labels.index("Indexes built on this computer")
    assert "Data & Index" not in labels                             # the tab says it
    # The tabs do not set the dialog's least height: the old layout needed ~740 px.
    assert dialog.minimumSizeHint().height() <= 500
    assert dialog.layout().totalMinimumSize().height() <= 500


def test_the_general_tab_keeps_preferences_and_updates_and_no_data_row(dialog):
    _area, page = general_page(dialog)
    names = buttons(page)
    assert "Check for Updates" in names
    assert not names & {"Manage data...", "Clear image cache", "Build / Rebuild", "Download...",
                        "Move to another drive..."}
    labels = {lbl.text() for lbl in page.findChildren(QLabel)}
    assert {"Preferences", "Updates"} <= labels
    assert not labels & {"Data & Index", "Where the data is kept", "Research data"}


@pytest.mark.parametrize("short", [
    QRect(0, 0, 1152, 682),                        # 1920x1080 at 150 %, less the taskbar
    QRect(0, 0, 910, 472),                         # 1366x768 at 150 %, less the taskbar
])
def test_on_a_short_screen_the_dialog_fits_and_the_tab_scrolls(dialog, short):
    dialog.show()
    APP.processEvents()
    dialog._fitted = False
    dialog._fit_to_screen(short)
    APP.processEvents()
    assert dialog.height() <= short.height() - dialog._TITLE_BAR_ALLOWANCE
    assert dialog.width() <= short.width()
    for index in (0, 1):
        dialog._tabs.setCurrentIndex(index)
        APP.processEvents()
        area, page = scrolling_page(dialog, index)
        # A resizable scroll area squeezes its page down to the page's least height, then scrolls.
        if page.minimumSizeHint().height() > area.viewport().height():
            assert area.verticalScrollBar().maximum() > 0, index   # the rest is a scroll away
    if short.height() < 500:
        area, _page = data_page(dialog)
        assert area.verticalScrollBar().maximum() > 0


def test_on_a_tall_screen_each_whole_tab_shows_without_scrolling(dialog):
    dialog.show()
    APP.processEvents()
    tall = QRect(0, 0, 2880, 1800)
    dialog._fitted = False
    dialog._fit_to_screen(tall)
    APP.processEvents()
    for index in (0, 1):                       # each tab whole, whichever is in front
        dialog._tabs.setCurrentIndex(index)
        APP.processEvents()
        area, page = scrolling_page(dialog, index)
        assert area.viewport().height() >= page.sizeHint().height(), index
        assert area.verticalScrollBar().maximum() == 0, index
        assert area.horizontalScrollBar().maximum() == 0, index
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
