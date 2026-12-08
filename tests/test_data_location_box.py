# -*- coding: utf-8 -*-
"""The "Where the data is kept" box, first in Settings, Data & Index (desktop/data_location_box.py).

The folder in a read-only left-to-right field with Open folder; what the data uses (counted on a
worker thread, each time Settings opens) and its drive's free space; when the index folder is not
in the data folder, where it is and why (GENIZAH_INDEX_DIR, a portable copy, the folder earlier
versions used); and "Move to another drive..." with what moves and what stays, only when a move
can be asked for (desktop/data_move_ask.py).
"""
from __future__ import annotations

import os
import sys
import threading
import time
from types import SimpleNamespace

import pytest

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtCore import Qt  # noqa: E402
from PyQt6.QtWidgets import QApplication, QLabel, QMainWindow, QVBoxLayout, QWidget  # noqa: E402

APP = QApplication.instance() or QApplication(sys.argv)

import genizah_core  # noqa: E402
from desktop import data_location_box as box  # noqa: E402
from desktop import data_move_ask  # noqa: E402
from desktop import settings_dialogs  # noqa: E402
from shared import data_location as dl  # noqa: E402

LRI, PDI = "⁦", "⁩"
GB = 1024 ** 3


@pytest.fixture(autouse=True)
def english(monkeypatch):
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", "en")


@pytest.fixture
def base(tmp_path, monkeypatch):
    """LOCALAPPDATA in the test's folder, no pointer enabled: the data folder is <base>."""
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path / "local"))
    dl.disable_pointer()
    folder = tmp_path / "local" / dl.APP_FOLDER
    folder.mkdir(parents=True)
    return folder


def wait_for(condition, seconds=5.0):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        APP.processEvents()
        if condition():
            return True
        time.sleep(0.01)
    return False


# ----------------------------------------------------------------------------- what is shown

def test_with_the_index_in_the_data_folder_there_is_no_note(base):
    place = box.where(SimpleNamespace(INDEX_DIR=str(base / "Index"), INDEX_DIR_SOURCE="default"))
    assert place == box.Where(str(base))
    assert box.note_text(place) == ""


def test_the_pointer_s_folder_is_shown(tmp_path, base):
    root = tmp_path / "D" / dl.APP_FOLDER
    pointer = dl.Pointer(root=str(root), dataset_id=dl.new_id(), copy_id=dl.new_id())
    dl.write_pointer(pointer)
    dl.enable_pointer()
    try:
        place = box.where(SimpleNamespace(INDEX_DIR=str(root / "Index"), INDEX_DIR_SOURCE="pointer"))
    finally:
        dl.disable_pointer()
    assert place == box.Where(str(root))


@pytest.mark.parametrize("source, reason", [
    ("GENIZAH_INDEX_DIR", "Set by GENIZAH_INDEX_DIR."),
    ("portable", "This copy keeps them beside the program."),
    ("legacy", "Earlier versions kept them there."),
    ("", ""),
])
def test_an_index_folder_elsewhere_is_named_with_its_reason(base, tmp_path, source, reason):
    elsewhere = str(tmp_path / "elsewhere" / "Genizah_Index")
    place = box.where(SimpleNamespace(INDEX_DIR=elsewhere, INDEX_DIR_SOURCE=source))
    assert place == box.Where(str(base), elsewhere, source)
    assert box.note_text(place) == " ".join(filter(None, [
        f"Indexes, settings and lists are kept in {elsewhere}.", reason]))


def test_in_hebrew_the_folder_and_the_variable_s_name_are_isolated(base, tmp_path, monkeypatch):
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", "he")
    elsewhere = str(tmp_path / "built")
    text = box.note_text(box.Where(str(base), elsewhere, "GENIZAH_INDEX_DIR"))
    assert f"{LRI}{elsewhere}{PDI}" in text and f"{LRI}GENIZAH_INDEX_DIR{PDI}" in text
    assert "האינדקסים" in text and "Indexes" not in text


def test_the_usage_line_says_what_is_known():
    assert box.usage_text(int(12.3 * GB), 80 * GB, "D:") == "Uses 12.3 GB. Drive D: has 80.0 GB free."
    assert box.usage_text(None, 80 * GB, "D:") == "Drive D: has 80.0 GB free."
    assert box.usage_text(5 * 1024 * 1024, None, "D:") == "Uses 5.0 MB."
    assert box.usage_text(0, 0, "D:") == "Uses 0.0 MB. Drive D: has 0.0 MB free."
    assert box.usage_text(None, None, "D:") == ""


def test_in_hebrew_the_usage_line_isolates_sizes_and_the_drive(monkeypatch):
    monkeypatch.setattr(genizah_core, "CURRENT_LANG", "he")
    text = box.usage_text(2 * GB, 9 * GB, "D:")
    assert text == f"תופסים {LRI}2.0 GB{PDI}. בכונן {LRI}D:{PDI} פנויים {LRI}9.0 GB{PDI}."


def test_the_drive_is_the_letter_on_windows_and_the_mount_point_elsewhere(tmp_path):
    drive = box.drive_of(str(tmp_path))
    if sys.platform == "win32":
        assert drive == os.path.splitdrive(str(tmp_path))[0] and drive.endswith(":")
    else:
        assert os.path.ismount(drive) and str(tmp_path).startswith(drive)


def test_what_the_data_uses_is_counted_over_the_folders_it_owns(base, monkeypatch):
    (base / "Index").mkdir()
    (base / "Index" / "config.pkl").write_bytes(b"x" * 10)
    (base / "data").mkdir()
    (base / "data" / "pgp.db").write_bytes(b"x" * 300)
    (base / "publish-work").mkdir()                       # not the program's
    (base / "publish-work" / "big.bin").write_bytes(b"x" * 5000)
    assert box.count_used(SimpleNamespace(INDEX_DIR=str(base / "Index"))) == 310


# ----------------------------------------------------------------------------- the widgets

class Holder:
    """A box in a widget of its own, with a count the test releases."""

    def __init__(self, folder, used=1 * GB, fail=False, move=None, can_move=lambda: False):
        self.widget = QWidget()
        layout = QVBoxLayout(self.widget)
        self.release = threading.Event()
        self.calls = 0
        self.opened = []

        def count():
            self.calls += 1
            assert self.release.wait(5)
            if fail:
                raise OSError("unreadable")
            return used

        self.box = box.DataLocationBox(layout, self.widget, place=box.Where(str(folder)),
                                       count=count, opener=lambda f: self.opened.append(f) or True,
                                       move=move, can_move=can_move)


def test_the_folder_is_read_only_left_to_right_and_opens(base):
    held = Holder(base)
    field = held.box.path
    assert field.text() == str(base) and field.isReadOnly()
    assert field.layoutDirection() == Qt.LayoutDirection.LeftToRight
    held.box.open_button.click()
    assert held.opened == [str(base)]
    assert held.box.open_button.text() == "Open folder"
    assert not held.box.note.isVisibleTo(held.widget)          # the index is in the data folder


def test_the_free_space_shows_at_once_and_the_size_when_counted(base, monkeypatch):
    monkeypatch.setattr(box, "free_bytes", lambda folder: 40 * GB)
    monkeypatch.setattr(box, "drive_of", lambda folder: "D:")
    held = Holder(base, used=3 * GB)
    held.box.refresh()
    assert held.box.usage.text() == "Drive D: has 40.0 GB free."
    held.box.refresh()                       # opened again while counting: no second count
    held.release.set()
    assert wait_for(lambda: held.box.usage.text().startswith("Uses"))
    assert held.box.usage.text() == "Uses 3.0 GB. Drive D: has 40.0 GB free."
    assert held.calls == 1
    held.box.refresh()                       # the next opening counts again
    assert wait_for(lambda: held.calls == 2 and not held.box._counting)


def test_a_count_that_fails_leaves_the_free_space(base, monkeypatch):
    monkeypatch.setattr(box, "free_bytes", lambda folder: 40 * GB)
    monkeypatch.setattr(box, "drive_of", lambda folder: "D:")
    held = Holder(base, fail=True)
    held.release.set()
    held.box.refresh()
    assert wait_for(lambda: not held.box._counting)
    assert held.box.usage.text() == "Drive D: has 40.0 GB free."


def test_a_note_shows_when_the_index_folder_is_elsewhere(base, tmp_path):
    widget = QWidget()
    place = box.Where(str(base), str(tmp_path / "Genizah_Index"), "portable")
    shown = box.DataLocationBox(QVBoxLayout(widget), widget, place=place, count=lambda: 0)
    assert shown.note.isVisibleTo(widget)
    assert shown.note.text() == box.note_text(place)


def _move_shown(held):
    return [w.isVisibleTo(held.widget) for w in (held.box.move_button, held.box.together, held.box.stays)]


def test_the_move_shows_only_when_a_move_can_be_asked_for(base):
    allowed = [False]
    held = Holder(base, move=lambda: None, can_move=lambda: allowed[0])
    assert _move_shown(held) == [False, False, False]
    allowed[0] = True
    held.release.set()
    held.box.refresh()                       # checked again each time Settings opens
    assert _move_shown(held) == [True, True, True]
    assert held.box.move_button.text() == "Move to another drive..."
    assert "My Library" in held.box.together.text() and "Login details" in held.box.stays.text()
    enabled = []
    held.box._move = lambda: enabled.append(held.box.move_button.isEnabled())
    held.box.move_button.click()
    assert enabled == [False], "a second click waits while the questions run"
    assert held.box.move_button.isEnabled()


def test_no_move_button_without_a_move_to_ask(base):
    held = Holder(base, move=None, can_move=lambda: True)
    assert _move_shown(held) == [False, False, False]


# ----------------------------------------------------------------------------- in Settings

class Main(QMainWindow):
    """The main window's side of the dialog: what its buttons and combo boxes call."""

    def __getattr__(self, name):
        if name.startswith('__'):
            raise AttributeError(name)
        return lambda *a, **k: None


def test_settings_shows_the_box_first_in_data_and_index_and_counts_on_opening(base, monkeypatch):
    from desktop import image_cache_settings
    for module in (settings_dialogs, image_cache_settings):
        monkeypatch.setattr(module, 'CURRENT_LANG', 'en')
    monkeypatch.setattr(settings_dialogs, 'load_app_config', lambda: {})
    monkeypatch.setattr(settings_dialogs, 'save_app_config', lambda data: None)
    counted = []
    monkeypatch.setattr(box, "count_used", lambda: counted.append(1) or 7 * GB)
    main = Main()
    dlg = settings_dialogs.SettingsDialog(main)
    try:
        assert dlg._tabs.tabText(1) == "Data & Index"
        page = dlg._tabs.widget(1).widget()
        titles = [lbl.text() for lbl in page.findChildren(QLabel)]
        assert titles.index("Where the data is kept") < titles.index("Research data")
        assert dlg._data_location.path.text() == dl.root()
        assert counted == []                               # nothing is counted at startup
        dlg.show()
        assert wait_for(lambda: dlg._data_location.usage.text().startswith("Uses 7.0 GB."))
        assert counted == [1]
    finally:
        dlg.hide()
        dlg.deleteLater()
        main.deleteLater()


def test_settings_asks_for_the_move_and_restarts_through_the_main_window(base, monkeypatch):
    from desktop import image_cache_settings
    for module in (settings_dialogs, image_cache_settings):
        monkeypatch.setattr(module, 'CURRENT_LANG', 'en')
    monkeypatch.setattr(settings_dialogs, 'load_app_config', lambda: {})
    monkeypatch.setattr(settings_dialogs, 'save_app_config', lambda data: None)
    monkeypatch.setattr(box, "count_used", lambda: 0)
    monkeypatch.setattr(data_move_ask, "can_ask", lambda: True)
    asked, restarted = [], []
    monkeypatch.setattr(data_move_ask, "ask", lambda parent, restart: asked.append(parent) or restart())
    monkeypatch.setattr(data_move_ask, "restart_program",
                        lambda dialog, window: restarted.append((dialog, window)) or True)
    main = Main()
    dlg = settings_dialogs.SettingsDialog(main)
    try:
        dlg._data_location.refresh()
        # On the Data & Index tab, which is not in front when the dialog opens.
        assert dlg._data_location.move_button.isVisibleTo(dlg._tabs.widget(1))
        dlg._data_location.move_button.click()
        assert asked == [dlg] and restarted == [(dlg, main)]
    finally:
        dlg.hide()
        dlg.deleteLater()
        main.deleteLater()
