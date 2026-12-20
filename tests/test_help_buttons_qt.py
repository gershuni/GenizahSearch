# -*- coding: utf-8 -*-
"""The "?" on every tab, and F1 in the windows of their own (desktop/help_button.py).

Browse by Identification, Personal Lists, Community and My Library had F1 alone, which nothing on
screen showed: each now has the round "?" Search, Parallels Search and Browse have, opening Help
at the section F1 opens. In Settings, the Joins Lab, the Fragment Puzzle, Pick from the shelf and
Lab Mode's Advanced Scoring, F1 did nothing (the main window's key does not reach another
window): it now opens Help at the window's section, and so does a "?" there.

Each test builds the real tab or window, clicks its "?" and presses F1 in it, and checks the
section the main window's open_help_center was asked for.
"""
from __future__ import annotations

import os
import unittest.mock as mock

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtCore import Qt  # noqa: E402
from PyQt6.QtGui import QFont, QKeySequence, QShortcut  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QMainWindow, QPushButton, QWidget  # noqa: E402

APP = QApplication.instance() or QApplication([])

import genizah_core  # noqa: E402
from desktop import help_button as hb  # noqa: E402
from desktop import settings_dialogs  # noqa: E402

_KEEP: list = []   # windows live to the end of the process (gui files run one per process)


class Recorder:
    """The main window's open_help_center: the sections it was asked for."""

    def __init__(self):
        self.anchors = []

    def __call__(self, anchor=None):
        self.anchors.append(anchor)


def main_window():
    win = QMainWindow()
    win.open_help_center = Recorder()
    _KEEP.append(win)
    return win


def question_mark(widget):
    found = [b for b in widget.findChildren(QPushButton) if b.text() == "?"]
    assert len(found) == 1, f"{len(found)} '?' buttons"
    return found[0]


def f1_shortcuts(window):
    return [s for s in window.findChildren(QShortcut) if s.key() == QKeySequence("F1")]


def _wait(condition, seconds):
    """Process events until ``condition()`` holds; its last value."""
    import time
    end = time.monotonic() + seconds
    while not condition() and time.monotonic() < end:
        APP.processEvents()
        time.sleep(0.01)
    APP.processEvents()
    return condition()


def press_f1(window):
    """F1 as the reader presses it: the window active, the key sent to it."""
    window.show()
    window.activateWindow()
    if not QTest.qWaitForWindowActive(window):
        pytest.skip("the window cannot become active on this platform")
    QTest.keyClick(window, Qt.Key.Key_F1)


def assert_f1_and_button(window, owner, section):
    """F1 in ``window`` and its "?" both open Help at ``section`` from ``owner``."""
    assert len(f1_shortcuts(window)) == 1
    calls = owner.open_help_center.anchors
    question_mark(window).click()
    assert calls == [section]
    press_f1(window)
    assert calls == [section, section]


# -- the tabs ------------------------------------------------------------------------------------

@pytest.fixture
def english(monkeypatch):
    import genizah_app
    for module in (genizah_core, genizah_app, settings_dialogs):
        monkeypatch.setattr(module, "CURRENT_LANG", "en")


@pytest.mark.parametrize("builder, tab", [
    ("create_catalog_browse_tab", "catalog_browse_tab"),
    ("create_lists_tab", "lists_tab"),
    ("create_community_tab", "community_tab"),
])
def test_the_tab_has_a_question_mark_opening_the_section_f1_opens(english, builder, tab):
    from genizah_app import GenizahGUI
    w = GenizahGUI.__new__(GenizahGUI)
    QMainWindow.__init__(w)
    w.open_help_center = Recorder()
    _KEEP.append(w)
    panel = getattr(w, builder)()
    button = question_mark(panel)
    assert "F1" in button.toolTip()
    button.click()
    assert w.open_help_center.anchors == [dict(GenizahGUI._SECTION_HELP)[tab]]


def test_my_library_has_a_question_mark_opening_the_section_f1_opens(english):
    from genizah_app import GenizahGUI
    from desktop.my_library_tab import MyLibraryTab
    host = main_window()
    host.searcher = mock.MagicMock()
    indexer = mock.MagicMock()
    indexer.list_folders.return_value = []
    indexer.prescan_count.return_value = indexer.prescan_count_all.return_value = (0, 0)
    indexer.start_recovery_probe.return_value = []   # a truthy mock would open a modal box
    indexer.get_file_status_for_folder.return_value = {}
    with mock.patch("desktop.my_library_tab.LocalIndexer", return_value=indexer), \
            mock.patch("desktop.my_library_tab.os.makedirs"):
        tab = MyLibraryTab(host)
    question_mark(tab).click()
    assert host.open_help_center.anchors == [dict(GenizahGUI._SECTION_HELP)["my_library_tab"]]


# -- its look --------------------------------------------------------------------------------------

def test_the_question_mark_is_a_circle():
    """A square with a radius of half its side. Qt drops a radius larger than half the height:
    the five copies of the style (radius 15 on a button the style sheet left 30 x 16) drew a
    flat rectangle. The host's style sheet is Lab Mode's panel's, which reaches its children: its
    bottom margin would leave the "?" there 15 px high."""
    host = QWidget()
    _KEEP.append(host)
    host.setStyleSheet("border-radius: 5px; margin-bottom: 5px;")      # genizah_app.LabPanel's
    host.resize(80, 80)
    button = hb.help_button(host, "search")
    button.setParent(host)
    button.move(20, 20)
    host.show()
    APP.processEvents()
    assert button.width() == button.height() == hb.HELP_BUTTON_SIZE
    # Through the window it is in: the button's own grab fills its whole square.
    image = host.grab(button.geometry()).toImage()
    w, h = image.width(), image.height()
    ground = host.grab().toImage().pixelColor(2, 2).lightness()          # the window behind it

    def is_ring(x, y):
        return ground - image.pixelColor(x, y).lightness() > 30
    assert any(is_ring(w // 2, y) for y in range(3)) and any(is_ring(x, h // 2) for x in range(3))
    assert not any(is_ring(x, y) for x, y in ((1, 1), (w - 2, 1), (1, h - 2), (w - 2, h - 2)))   # corners are not


def test_the_question_mark_is_an_orange_ring():
    """An orange ring and a deeper orange "?", semibold, on the window's own colour: it was a
    filled orange circle with a bold white "?", which stood out more than the buttons beside it."""
    button = hb.help_button(QWidget(), "search")
    _KEEP.append(button)
    button.ensurePolished()
    assert hb.HELP_BUTTON_SIZE == 20
    assert "background-color: transparent" in hb.HELP_BUTTON_STYLE
    assert f"border: 1px solid {hb.HELP_RING}" in hb.HELP_BUTTON_STYLE
    assert "color: white" not in hb.HELP_BUTTON_STYLE
    assert button.font().weight() == QFont.Weight.DemiBold
    assert button.palette().buttonText().color().name() == hb.HELP_MARK


def test_every_orange_question_mark_takes_the_one_shape():
    """The tabs' and windows' "?" are made by desktop/help_button.py, not by a copy of its style
    (there were five, with two radii)."""
    from pathlib import Path
    root = Path(__file__).resolve().parent.parent
    copies = []
    for path in [root / "genizah_app.py", *sorted((root / "desktop").rglob("*.py"))]:
        if path.name == "help_button.py":
            continue
        text = path.read_text(encoding="utf-8")
        if "#f39c12; color: white; font-weight: bold; border-radius" in text:
            copies.append(path.name)
        if 'QPushButton("?")' in text.replace("shape_help_button(QPushButton(\"?\"))", ""):
            copies.append(path.name)
    assert copies == []


# -- the windows of their own ---------------------------------------------------------------------

class SettingsMain(QMainWindow):
    """What Settings calls on the main window: nothing, but open_help_center is recorded."""

    def __init__(self):
        super().__init__()
        self.open_help_center = Recorder()

    def __getattr__(self, name):
        if name.startswith('__'):
            raise AttributeError(name)
        return lambda *a, **k: None


class Config(dict):
    def load(self):
        return dict(self)

    def save(self, data):
        self.update(data)


@pytest.fixture
def settings(english, monkeypatch):
    from desktop import image_cache_settings, result_dialog
    from desktop.widgets import line_number_text_edit
    cfg = Config()
    monkeypatch.setattr(image_cache_settings, "CURRENT_LANG", "en")
    for module in (settings_dialogs, genizah_core, result_dialog, line_number_text_edit):
        monkeypatch.setattr(module, "load_app_config", cfg.load)
        monkeypatch.setattr(module, "save_app_config", cfg.save)
    main = SettingsMain()
    dlg = settings_dialogs.SettingsDialog(main)
    _KEEP.extend((main, dlg))
    yield main, dlg
    dlg.hide()


def test_settings_f1_and_question_mark_open_settings_or_the_search_tabs_section(settings):
    main, dlg = settings
    assert_f1_and_button(dlg, main, "settings")
    dlg.show_tab("search")
    question_mark(dlg).click()
    QTest.keyClick(dlg, Qt.Key.Key_F1)
    assert main.open_help_center.anchors[2:] == ["search-settings", "search-settings"]


def test_advanced_scoring_f1_and_question_mark_open_lab_mode(english):
    from types import SimpleNamespace
    from shared.lab_settings import LabSettings
    host = main_window()
    dlg = settings_dialogs.LabScoringDialog(host, SimpleNamespace(settings=LabSettings(load=False)))
    _KEEP.append(dlg)
    assert_f1_and_button(dlg, host, "lab")
    dlg.hide()


def test_joins_lab_f1_and_question_mark_open_its_section():
    from desktop.join_workbench import JoinWorkbenchWindow
    host = main_window()
    win = JoinWorkbenchWindow(parent=host, app=mock.MagicMock())
    _KEEP.append(win)
    assert_f1_and_button(win, host, "joins-lab")
    win.hide()


def test_the_puzzle_f1_and_question_mark_open_its_section(tmp_path, monkeypatch):
    import puzzle_window_harness as pwh
    env = pwh.PuzzleEnv.create(tmp_path, monkeypatch)
    try:
        env.host.open_help_center = Recorder()
        assert_f1_and_button(env.win, env.host, "puzzle")
    finally:
        env.close()


def test_pick_from_the_shelf_f1_and_question_mark_open_its_section(english, tmp_path):
    import desktop.widgets.shelfmark_tree_picker as picker
    from shared.shelfmark_tree_service import ShelfmarkTreeService
    from tests.shelfmark_tree_fixture import build_fixture
    db, _libraries, _meta = build_fixture(tmp_path)
    service = ShelfmarkTreeService(str(db), thread_safe=True)
    host = main_window()
    dialog = picker.ShelfPickerDialog(service, parent=host)
    try:
        dialog.show()
        # its first lists are read in the background: drawn before the test goes on
        assert _wait(lambda: dialog._view is not None and not dialog._loads.busy(), 8.0)
        assert_f1_and_button(dialog, host, "shelf")
    finally:
        # closed as the reader closes it: done() takes its key filter off the application and
        # stops its readers (a picker left open crashed the process at exit, on Linux)
        dialog.reject()
        dialog.deleteLater()
        APP.processEvents()
        service.close()


# -- the helper ------------------------------------------------------------------------------------

def test_a_window_opened_without_a_parent_finds_the_shown_main_window_among_the_top_level_ones(
        monkeypatch):
    from types import SimpleNamespace
    hidden, host, lone = main_window(), main_window(), QWidget()
    host.show()
    _KEEP.append(lone)
    # the hidden one listed first (Qt's own order is a set's)
    monkeypatch.setattr(hb, "QApplication", SimpleNamespace(topLevelWidgets=lambda: [hidden, lone, host]))
    hb.open_help(lone, lambda: "export")
    assert host.open_help_center.anchors == ["export"]
    assert hidden.open_help_center.anchors == []
    host.hide()
