# -*- coding: utf-8 -*-
"""The Settings dialog fits the screen: its tabs scroll instead of stretching it.

The dialog had a fixed 650 x 500 and a General tab with no scroll area. Its layout needed
about 740 px, so on Windows the dialog grew past its fixed size, and on a 1920x1080 screen at
150 % (a 1280x720 work area less the taskbar) OK and Cancel were under the taskbar. The image
cache row made it taller still.

Data & Index was its own tab on 2026-12-08 (the owner), then the same day six tabs: General (set once),
Display, Search (the variant settings), Data, Indexes (Data & Index divided in two) and About.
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


SCROLLING = (0, 1, 2, 3, 4)          # every tab but About


def general_page(dlg):
    return scrolling_page(dlg, 0)


def display_page(dlg):
    return scrolling_page(dlg, 1)


def data_page(dlg):
    return scrolling_page(dlg, 3)


def indexes_page(dlg):
    return scrolling_page(dlg, 4)


def buttons(page):
    return {b.text() for b in page.findChildren(QPushButton)}


def test_the_tabs_are_general_display_search_data_indexes_and_about(dialog):
    assert [dialog._tabs.tabText(i) for i in range(dialog._tabs.count())] == [
        "General", "Display", "Search", "Data", "Indexes", "About"]
    dialog.show_tab('indexes')
    assert dialog._tabs.currentIndex() == 4
    dialog.show_tab('search')
    assert dialog._tabs.currentIndex() == 2


def test_the_data_tab_holds_the_data_and_the_indexes_tab_the_builds(dialog):
    _area, page = data_page(dialog)
    names = buttons(page)
    assert {"Manage data...", "Clear image cache", "Move to another drive..."} <= names
    assert not names & {"Build / Rebuild", "Download..."}
    assert "Download Transcriptions (Zenodo)" not in names          # the Data Manager downloads them
    from PyQt6.QtWidgets import QSpinBox
    assert page.findChild(QSpinBox, "image_cache_limit") is not None
    labels = [lbl.text() for lbl in page.findChildren(QLabel)]
    assert labels.index("Where the data is kept") < labels.index("Research data")
    assert "Indexes built on this computer" not in labels
    _area, page = indexes_page(dialog)
    assert {"Build / Rebuild", "Download..."} <= buttons(page)
    assert "Indexes built on this computer" in [lbl.text() for lbl in page.findChildren(QLabel)]
    # The tabs do not set the dialog's least height: the old layout needed ~740 px.
    assert dialog.minimumSizeHint().height() <= 500
    assert dialog.layout().totalMinimumSize().height() <= 500


def test_the_general_tab_holds_what_is_set_once(dialog):
    _area, page = general_page(dialog)
    names = buttons(page)
    assert {"Check for Updates", "Show all tips again", "Ask again"} <= names
    assert not names & {"Manage data...", "Clear image cache", "Build / Rebuild", "Download...",
                        "Move to another drive..."}
    labels = [lbl.text() for lbl in page.findChildren(QLabel)]
    assert labels.index("Language") < labels.index("When the program starts") \
        < labels.index("Updates") < labels.index("Telemetry")
    assert "Preferences" not in labels
    assert not set(labels) & {"Data & Index", "Where the data is kept", "Research data", "Menu:",
                              "Text size in result lists:"}
    assert dialog.chk_telemetry.parent() is not None and page.isAncestorOf(dialog.chk_telemetry)


def test_the_display_tab_holds_how_the_window_looks(dialog):
    _area, page = display_page(dialog)
    for widget in (dialog.combo_nav_layout, dialog.combo_results_text, dialog.chk_side_names,
                   dialog.chk_line_numbers, dialog.btn_reading_smaller, dialog.btn_reading_larger,
                   dialog.main_win.chk_show_translations):
        assert page.isAncestorOf(widget)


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
    for index in SCROLLING:
        dialog._tabs.setCurrentIndex(index)
        APP.processEvents()
        area, page = scrolling_page(dialog, index)
        # A resizable scroll area squeezes its page down to the page's least height, then scrolls.
        if page.minimumSizeHint().height() > area.viewport().height():
            assert area.verticalScrollBar().maximum() > 0, index   # the rest is a scroll away
    if short.height() < 500:                  # the tallest tab cannot fit: it scrolls
        tallest = max(SCROLLING, key=lambda i: scrolling_page(dialog, i)[1].minimumSizeHint().height())
        dialog._tabs.setCurrentIndex(tallest)
        APP.processEvents()
        area, _page = scrolling_page(dialog, tallest)
        assert area.verticalScrollBar().maximum() > 0


def test_on_a_tall_screen_each_whole_tab_shows_without_scrolling(dialog):
    dialog.show()
    APP.processEvents()
    tall = QRect(0, 0, 2880, 1800)
    dialog._fitted = False
    dialog._fit_to_screen(tall)
    APP.processEvents()
    for index in SCROLLING:                    # each tab whole, whichever is in front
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
