# -*- coding: utf-8 -*-
"""Asking for a move in Settings (desktop/data_move_ask.py): the folder, its checks, what is
already there, the confirmation, and what is written when the program closes.

"Move to another drive..." picks a folder and runs the checks of desktop/data_location_pick.py.
A refusal says why and offers another folder; a warning can be accepted. An older copy of this
data set can be used, or deleted before the move; other data can only be used. Room and path
length are checked once that choice is made. The confirmation names the size, both folders and
the free space, with the box that deletes the old copy (ticked).

Nothing is written while the program runs: the journal (a move) or the pointer (a folder used
as it is) is written by ``write_asked`` at exit, after the session is saved, and only if the
restart still stands -- a close the user cancelled cancels both. A saved export folder inside the
data being moved is forgotten then. No move is asked for without the base lock, or with the
pointer off (GENIZAH_INDEX_DIR, a portable copy).

The dialogs are replaced by a script, except in the tests of the dialogs themselves.
"""
from __future__ import annotations

import os
import pickle
import sys

import pytest

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtWidgets import QApplication  # noqa: E402

APP = QApplication.instance() or QApplication(sys.argv)

from desktop import data_location_gate as gate  # noqa: E402
from desktop import data_location_pick as pick  # noqa: E402
from desktop import data_move as dm  # noqa: E402
from desktop import data_move_ask as ask  # noqa: E402
from desktop import single_instance as si  # noqa: E402
from shared import data_location as dl  # noqa: E402
from shared import data_state  # noqa: E402
from shared.config import Config  # noqa: E402

GB = 1024 ** 3
FILES = {"Index/meta.json": b'{"segments": []}', "data/lists/lists.db": b"lists" * 50,
         "joins_data/joins.db": b"joins" * 20}
LRI, PDI = "⁦", "⁩"


class Drives(pick.Other):
    """The folder checks' seam: plenty of room, writable, a fixed NTFS drive unless told."""

    def __init__(self, free=100 * GB, drive=pick.FIXED, fs=""):
        self.free, self.drive, self.fs = free, drive, fs

    def free_bytes(self, path):
        return self.free

    def drive_type(self, path):
        return self.drive

    def file_system(self, path):
        return self.fs


class Script(ask.Asking):
    """The questions, answered from lists; what each was shown is kept."""

    def __init__(self, picks=(), refused=(), warned=(), found=(), delete_found=(), confirm=()):
        self.picks, self.refused_answers = list(picks), list(refused)
        self.warned_answers, self.found_answers = list(warned), list(found)
        self.delete_found_answers, self.confirm_answers = list(delete_found), list(confirm)
        self.shown = []

    def pick(self, parent):
        self.shown.append(("pick",))
        return self.picks.pop(0)

    def run_check(self, parent, work):
        return work()

    def refused(self, parent, check):
        self.shown.append(("refused", [p.code for p in check.refused]))
        return self.refused_answers.pop(0)

    def warned(self, parent, check):
        self.shown.append(("warned", [p.code for p in check.warnings]))
        return self.warned_answers.pop(0)

    def found(self, parent, check, answers):
        self.shown.append(("found", check.found, tuple(answers)))
        return self.found_answers.pop(0)

    def confirm_delete_found(self, parent, check):
        self.shown.append(("delete_found", check.folder))
        return self.delete_found_answers.pop(0)

    def confirm(self, parent, summary):
        self.shown.append(("confirm", summary))
        return self.confirm_answers.pop(0)

    def tell(self, parent, title, text):
        self.shown.append(("tell", text))


@pytest.fixture
def home(tmp_path, monkeypatch):
    """The data in the default folder with its marker, the pointer on, the base lock held as the
    start gate holds it, and drives D and E."""
    # The test's own folder, private as a folder of the user's own is, whatever this computer's
    # temporary folder lets other accounts do (an extra write entry there made every folder unsafe).
    dl.make_private(str(tmp_path))
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path / "local"))
    monkeypatch.delenv("GENIZAH_INDEX_DIR", raising=False)
    base = dl.base_dir()
    for rel, data in FILES.items():
        path = os.path.join(base, *rel.split("/"))
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as f:
            f.write(data)
    marker = dl.new_marker()
    dl.write_marker(base, marker)
    dl.enable_pointer()
    monkeypatch.setattr(Config, "INDEX_DIR", os.path.join(base, "Index"))
    monkeypatch.setattr(Config, "CONFIG_FILE", os.path.join(base, "Index", "config.pkl"))
    lock, _ = si.acquire_lock(dl.base_lock_path(), wait_ms=0)
    assert lock is not None
    monkeypatch.setattr(gate, "_opened", gate.Gate(base_lock=lock, locks=[lock]))
    for drive in ("D", "E"):
        (tmp_path / drive).mkdir()
    ask.forget_asked()
    yield _Home(tmp_path, base, marker)
    ask.forget_asked()
    lock.unlock()
    dl.disable_pointer()


class _Home:
    def __init__(self, tmp, base, marker):
        self.tmp, self.base, self.marker = tmp, base, marker

    def at(self, drive):
        return str(self.tmp / drive)

    def target(self, drive):
        return os.path.join(self.at(drive), dl.APP_FOLDER)

    def copy_there(self, drive, same_data_set=True):
        """An older copy of this data set (or other data) at drive/GenizahSearchPro."""
        folder = self.target(drive)
        os.makedirs(os.path.join(folder, "Index"))
        with open(os.path.join(folder, "Index", "meta.json"), "wb") as f:
            f.write(b"older")
        marker = dl.new_marker(self.marker.dataset_id if same_data_set else None)
        dl.write_marker(folder, marker)
        return folder, marker


def _ask(ui, drives=None, stands=True, quiet=False):
    restarts = []
    result = ask.ask(ui=ui, system=drives or Drives(), relaunch_possible=lambda: True,
                     restart=lambda: restarts.append(1) or stands, quiet=quiet)
    return result, restarts


# --------------------------------------------------------------------------- a move asked for

def test_a_move_is_asked_for_and_written_only_when_the_program_exits(home):
    ui = Script(picks=[home.at("D")], confirm=[(ask.GO_ON, True)])
    result, restarts = _ask(ui)
    assert result == ask.MOVE_ASKED and restarts == [1]
    assert not os.path.exists(dl.journal_path()), "nothing is written while the program runs"
    assert ask.write_asked(gate._opened, restart_requested=True) is True
    journal = dm.read_journal()
    assert journal.to == home.target("D") and journal.delete_source is True
    assert journal.from_root == home.base and journal.from_copy_id == home.marker.copy_id
    assert sorted(e.name for e in journal.entries) == ["Index", "data", "joins_data"]
    assert journal.step == dm.ASKED and journal.found_copy_id is None and not journal.unprotected
    assert journal.quiet is False, "a move asked for from Settings says how it ended"
    assert dl.read_pointer() is None, "the pointer changes only at the move's switch"


def test_a_close_the_user_cancelled_writes_nothing(home):
    _ask(Script(picks=[home.at("D")], confirm=[(ask.GO_ON, True)]))
    assert ask.write_asked(gate._opened, restart_requested=False) is False
    assert not os.path.exists(dl.journal_path()) and ask.asked() is None


def test_a_close_cancelled_at_once_forgets_the_move_and_says_so(home):
    ui = Script(picks=[home.at("D")], confirm=[(ask.GO_ON, True)])
    result, restarts = _ask(ui, stands=False)
    assert result == ask.CANCELLED and restarts == [1] and ask.asked() is None
    assert ui.shown[-1][0] == "tell"


def test_a_close_cancelled_later_is_not_carried_by_another_restart(home):
    """The close waited (a search running), then the user kept the program open; later the
    language change restarts it: the move is not written."""
    def restart():
        si.request_restart()
        return si.restart_requested()

    ask.ask(ui=Script(picks=[home.at("D")], confirm=[(ask.GO_ON, True)]), system=Drives(),
            relaunch_possible=lambda: True, restart=restart)
    assert ask.asked() is not None
    si.cancel_restart()                     # the close was cancelled
    si.request_restart()                    # the language change
    try:
        assert ask.write_asked(gate._opened, restart_requested=si.restart_requested()) is False
        assert not os.path.exists(dl.journal_path())
    finally:
        si.cancel_restart()


def test_the_restart_requested_for_the_move_writes_it(home):
    def restart():
        si.request_restart()
        return si.restart_requested()

    ask.ask(ui=Script(picks=[home.at("D")], confirm=[(ask.GO_ON, True)]), system=Drives(),
            relaunch_possible=lambda: True, restart=restart)
    try:
        assert ask.write_asked(gate._opened, restart_requested=si.restart_requested()) is True
    finally:
        si.cancel_restart()
    assert dm.read_journal().to == home.target("D")


def test_no_move_when_the_program_cannot_restart_itself(home):
    ui = Script()
    result = ask.ask(ui=ui, system=Drives(), relaunch_possible=lambda: False, restart=lambda: True)
    assert result == ask.CANCELLED and [s[0] for s in ui.shown] == ["tell"]


def test_the_confirmation_names_the_size_both_folders_and_the_free_space(home):
    ui = Script(picks=[home.at("D")], confirm=[(ask.CANCEL, True)])
    result, restarts = _ask(ui, Drives(free=412 * GB))
    assert result == ask.CANCELLED and restarts == [] and ask.asked() is None
    summary = ui.shown[-1][1]
    assert summary.from_root == home.base and summary.to == home.target("D")
    assert summary.size == sum(len(v) for v in FILES.values())
    assert summary.free == 412 * GB


def test_keeping_the_old_copy_is_the_unticked_box(home):
    _ask(Script(picks=[home.at("D")], confirm=[(ask.GO_ON, False)]))
    ask.write_asked(gate._opened, restart_requested=True)
    assert dm.read_journal().delete_source is False


def test_change_in_the_confirmation_picks_again(home):
    ui = Script(picks=[home.at("D"), home.at("E")], confirm=[(ask.CHOOSE, True), (ask.GO_ON, True)])
    assert _ask(ui)[0] == ask.MOVE_ASKED
    ask.write_asked(gate._opened, restart_requested=True)
    assert dm.read_journal().to == home.target("E")


def test_no_folder_picked_is_a_cancel(home):
    assert _ask(Script(picks=[""]))[0] == ask.CANCELLED and ask.asked() is None


def test_quiet_only_chooses_the_folder(home):
    """The first-run window's Change... before anything is downloaded: no confirmation (the
    script has no answer for one), and a quiet move that deletes the old copy once checked."""
    ui = Script(picks=[home.at("D")])
    result, restarts = _ask(ui, quiet=True)
    assert result == ask.MOVE_ASKED and restarts == [1]
    assert [s[0] for s in ui.shown] == ["pick"]
    assert ask.write_asked(gate._opened, restart_requested=True) is True
    journal = dm.read_journal()
    assert journal.quiet is True and journal.delete_source is True and journal.to == home.target("D")


def test_quiet_still_says_why_a_folder_is_refused_and_asks_about_a_copy_found_there(home):
    ui = Script(picks=[home.at("D")], refused=[ask.CANCEL])
    assert _ask(ui, Drives(fs="FAT32"), quiet=True)[0] == ask.CANCELLED
    assert [s[0] for s in ui.shown] == ["pick", "refused"] and "fat" in ui.shown[1][1]
    home.copy_there("E")
    ui = Script(picks=[home.at("E")], found=[ask.CANCEL])
    assert _ask(ui, quiet=True)[0] == ask.CANCELLED
    assert [s[0] for s in ui.shown] == ["pick", "found"] and ask.asked() is None


# --------------------------------------------------------------------------- refusals and warnings

def test_a_refused_folder_says_why_and_another_can_be_chosen(home):
    inside = os.path.join(home.base, "data")
    ui = Script(picks=[inside, home.at("D")], refused=[ask.CHOOSE], confirm=[(ask.GO_ON, True)])
    assert _ask(ui)[0] == ask.MOVE_ASKED
    assert ui.shown[1] == ("refused", ["inside"])


def test_a_refusal_can_end_the_question(home):
    ui = Script(picks=[home.base], refused=[ask.CANCEL])
    assert _ask(ui)[0] == ask.CANCELLED and ui.shown[1] == ("refused", ["same"])


def test_no_room_is_refused_once_the_folder_is_chosen(home):
    ui = Script(picks=[home.at("D")], refused=[ask.CANCEL])
    assert _ask(ui, Drives(free=10))[0] == ask.CANCELLED
    assert ui.shown[1] == ("refused", ["room"])


@pytest.mark.parametrize("answer", [ask.GO_ON, ask.CHOOSE, ask.CANCEL])
def test_a_removable_drive_is_a_warning_that_can_be_accepted(home, answer):
    ui = Script(picks=[home.at("D"), home.at("E")], warned=[answer, ask.GO_ON], confirm=[(ask.GO_ON, True)])
    result, _ = _ask(ui, Drives(drive=pick.REMOVABLE))
    assert ui.shown[1] == ("warned", ["removable"])
    if answer == ask.CANCEL:
        assert result == ask.CANCELLED
    else:
        assert result == ask.MOVE_ASKED
        ask.write_asked(gate._opened, restart_requested=True)
        assert dm.read_journal().to == home.target("D" if answer == ask.GO_ON else "E")


def test_an_exfat_drive_accepted_is_recorded_as_unprotected(home):
    _ask(Script(picks=[home.at("D")], warned=[ask.GO_ON], confirm=[(ask.GO_ON, True)]), Drives(fs="exFAT"))
    ask.write_asked(gate._opened, restart_requested=True)
    assert dm.read_journal().unprotected is True


# --------------------------------------------------------------------------- what is already there

def test_an_older_copy_can_be_used_as_it_is(home):
    folder, older = home.copy_there("D")
    ui = Script(picks=[home.at("D")], found=[ask.USE_FOUND])
    result, restarts = _ask(ui)
    assert result == ask.SWITCH_ASKED and restarts == [1]
    assert ui.shown[1] == ("found", pick.OLDER_COPY, (ask.USE_FOUND, ask.DELETE_THEN_MOVE, ask.CHOOSE, ask.CANCEL))
    assert dl.read_pointer() is None, "nothing is written while the program runs"
    assert ask.write_asked(gate._opened, restart_requested=True) is True
    pointer = dl.read_pointer()
    assert (pointer.root, pointer.copy_id) == (folder, older.copy_id)
    assert not os.path.exists(dl.journal_path())


def test_using_another_copy_first_keeps_the_update_floor(home):
    """Section 3.11: the floor is raised to the outgoing data set's before the root changes."""
    state = data_state.state_path(dl.data_dir())
    data_state.write_state_durable(state, {**data_state.empty_state(), "max_sequence": 41})
    home.copy_there("D")
    _ask(Script(picks=[home.at("D")], found=[ask.USE_FOUND]))
    ask.write_asked(gate._opened, restart_requested=True)
    assert data_state.load_base_floor(dl.update_floor_path()) == 41


def test_an_older_copy_can_be_deleted_then_the_data_moved(home):
    _folder, older = home.copy_there("D")
    ui = Script(picks=[home.at("D")], found=[ask.DELETE_THEN_MOVE], delete_found=[True],
                confirm=[(ask.GO_ON, True)])
    assert _ask(ui)[0] == ask.MOVE_ASKED
    ask.write_asked(gate._opened, restart_requested=True)
    assert dm.read_journal().found_copy_id == older.copy_id


def test_not_confirming_the_deletion_asks_again(home):
    home.copy_there("D")
    ui = Script(picks=[home.at("D")], found=[ask.DELETE_THEN_MOVE, ask.CANCEL], delete_found=[False])
    assert _ask(ui)[0] == ask.CANCELLED
    assert [s[0] for s in ui.shown] == ["pick", "found", "delete_found", "found"]


def test_other_data_can_be_used_but_is_never_offered_for_deletion(home):
    folder, other = home.copy_there("D", same_data_set=False)
    ui = Script(picks=[home.at("D")], found=[ask.USE_FOUND])
    assert _ask(ui)[0] == ask.SWITCH_ASKED
    assert ui.shown[1] == ("found", pick.OTHER_DATA, (ask.USE_FOUND, ask.CHOOSE, ask.CANCEL))
    ask.write_asked(gate._opened, restart_requested=True)
    assert dl.read_pointer().dataset_id == other.dataset_id


def test_a_used_folder_that_changed_before_exit_is_not_used(home):
    folder, older = home.copy_there("D")
    _ask(Script(picks=[home.at("D")], found=[ask.USE_FOUND]))
    dl.write_marker(folder, dl.new_marker(older.dataset_id))          # replaced meanwhile
    told = []
    assert ask.write_asked(gate._opened, restart_requested=True, tell=told.append) is False
    assert dl.read_pointer() is None and told


# --------------------------------------------------------------------------- what may not be asked

def test_no_move_without_the_base_lock(home, monkeypatch):
    monkeypatch.setattr(gate, "_opened", gate.Gate(base_lock=None))
    ui = Script()
    assert _ask(ui)[0] == ask.CANCELLED
    assert [s[0] for s in ui.shown] == ["tell"]
    assert ask.can_ask() is False


def test_no_move_with_the_pointer_off(home):
    dl.disable_pointer()
    ui = Script()
    assert _ask(ui)[0] == ask.CANCELLED and [s[0] for s in ui.shown] == ["tell"]
    assert ask.can_ask() is False


def test_a_move_can_be_asked_for_with_the_pointer_on_and_the_base_lock_held(home):
    assert ask.can_ask() is True


# --------------------------------------------------------------------------- the saved export folder

def _save_folder(folder):
    with open(Config.CONFIG_FILE, "wb") as f:
        pickle.dump({"last_save_folder": folder, "other": 1}, f)


def _saved():
    with open(Config.CONFIG_FILE, "rb") as f:
        return pickle.load(f)


def test_a_saved_export_folder_inside_the_data_is_forgotten_when_the_move_is_written(home):
    _save_folder(os.path.join(home.base, "Index", "Reports"))
    _ask(Script(picks=[home.at("D")], confirm=[(ask.GO_ON, False)]))
    ask.write_asked(gate._opened, restart_requested=True)
    assert _saved() == {"last_save_folder": None, "other": 1}


def test_a_saved_export_folder_elsewhere_is_kept(home):
    elsewhere = str(home.tmp / "Documents")
    _save_folder(elsewhere)
    _ask(Script(picks=[home.at("D")], confirm=[(ask.GO_ON, True)]))
    ask.write_asked(gate._opened, restart_requested=True)
    assert _saved()["last_save_folder"] == elsewhere


def test_restart_program_asks_for_the_restart_and_closes_settings_and_the_window(home):
    closed = []

    class Window:
        def __init__(self, name):
            self.name = name

        def accept(self):
            closed.append(self.name)

        def close(self):
            closed.append(self.name)

    try:
        assert ask.restart_program(Window("settings"), Window("main")) is True
        assert closed == ["settings", "main"] and si.restart_requested()
    finally:
        si.cancel_restart()


def test_restart_program_closes_an_open_settings_window_first(home):
    """A move asked for from a question Settings opened (Build / Rebuild there, a download from the
    Data Manager it opened): Settings is modal, and the main window's close waits for every modal
    window, so the restart waited until Settings was closed by hand (Codex, PR 288)."""
    closed = []

    class Settings:
        def __init__(self, shown):
            self.shown = shown

        def isVisible(self):
            return self.shown

        def accept(self):
            closed.append("settings")

    class Window:
        def __init__(self, settings):
            self.settings_dialog = settings

        def close(self):
            closed.append("main")

    class Manager:
        def accept(self):
            closed.append("manager")

    try:
        assert ask.restart_program(None, Window(Settings(True))) is True
        assert closed == ["settings", "main"]
        closed.clear()
        assert ask.restart_program(Manager(), Window(Settings(True))) is True
        assert closed == ["manager", "settings", "main"]
        closed.clear()
        assert ask.restart_program(None, Window(Settings(False))) is True
        assert closed == ["main"], "a hidden Settings is left alone"
        closed.clear()
        settings = Settings(True)
        assert ask.restart_program(settings, Window(settings)) is True
        assert closed == ["settings", "main"], "Settings asked for it: closed once"
    finally:
        si.cancel_restart()


def test_restart_program_closes_the_windows_the_asking_one_was_opened_from(home):
    """The pack window opened from the Data Manager, which Settings opened: the Data Manager is
    window-modal over Settings, and the main window's close waits while any modal window is open,
    so the restart waited until the Data Manager was closed by hand (Codex, PR 291). Each window
    the asking one was opened from is closed as the user would close it (the Data Manager stops
    its threads in its closeEvent); Settings is accepted; a window that is not on the way is left."""
    from PyQt6.QtCore import Qt
    from PyQt6.QtWidgets import QDialog, QWidget

    closed = []

    class Main(QWidget):
        def close(self):
            closed.append("main")
            return True

    class Manager(QDialog):
        def closeEvent(self, event):
            closed.append("manager closeEvent")
            super().closeEvent(event)

    main = Main()
    settings = QDialog(main)
    settings.setModal(True)
    main.settings_dialog = settings
    manager = Manager(settings)
    manager.setWindowModality(Qt.WindowModality.WindowModal)
    pack = QDialog(manager)
    other = QDialog(main)            # a window that is not on the way: left as it is
    try:
        for w in (settings, manager, pack, other):
            w.show()
        assert QApplication.activeModalWidget() is not None
        assert ask.restart_program(pack, main) is True
        assert not pack.isVisible() and not manager.isVisible() and not settings.isVisible()
        assert pack.result() == QDialog.DialogCode.Accepted
        assert settings.result() == QDialog.DialogCode.Accepted
        assert closed == ["manager closeEvent", "main"]
        assert QApplication.activeModalWidget() is None, "nothing modal is left to hold the close"
        assert other.isVisible()
        # The manager opened straight from the main window: its parent is the window, not a dialog.
        closed.clear()
        for w in (manager, pack):
            w.setParent(main if w is manager else manager, w.windowFlags())
            w.show()
        assert ask.restart_program(pack, main) is True
        assert not manager.isVisible() and closed == ["manager closeEvent", "main"]
    finally:
        si.cancel_restart()
        for w in (pack, manager, other, settings, main):
            w.hide()
            w.deleteLater()


# --------------------------------------------------------------------------- the dialogs themselves

def test_the_check_runs_off_the_ui_thread_and_its_error_reaches_the_caller(home):
    import threading
    threads = []

    def work():
        threads.append(threading.current_thread())
        return "checked"

    assert ask.Asking().run_check(None, work) == "checked"
    assert threads and threads[0] is not threading.main_thread()

    def broken():
        raise OSError("no drive")

    with pytest.raises(OSError, match="no drive"):
        ask.Asking().run_check(None, broken)


def test_the_check_s_window_shows_only_when_the_check_takes_a_while(home, monkeypatch):
    import time
    monkeypatch.setattr(ask, "CHECK_WINDOW_AFTER_MS", 50)
    asking = ask.Asking()
    asking.run_check(None, lambda: "quick")
    assert asking.check_window_shown is False
    asking.run_check(None, lambda: time.sleep(0.4) or "slow")
    assert asking.check_window_shown is True


def test_no_click_or_key_is_handled_while_the_check_runs(home, monkeypatch):
    """Settings stays open behind the check: a second Move... must not start meanwhile."""
    flags = []

    class Loop(ask.QEventLoop):
        def exec(self, *args):
            flags.extend(args)
            return super().exec(*args)

    monkeypatch.setattr(ask, "QEventLoop", Loop)
    ask.Asking().run_check(None, lambda: "checked")
    assert flags == [ask.QEventLoop.ProcessEventsFlag.ExcludeUserInputEvents]


def _summary(home):
    return ask.Summary(from_root=home.base, to=home.target("D"), size=int(9.6 * GB), free=412 * GB)


def test_the_confirmation_window_says_what_happens(home, monkeypatch):
    monkeypatch.setattr(ask.genizah_core, "CURRENT_LANG", "en")
    window = ask.ConfirmWindow(_summary(home))
    text = window.texts()
    assert "Move 9.6 GB to" in text and home.target("D") in text and home.base in text
    assert "412.0 GB free" in text
    assert "closes, moves the data when it starts again" in text
    assert window.delete_box.isChecked() and "frees 9.6 GB" in window.delete_box.text()


def test_the_confirmation_window_in_hebrew_isolates_paths_and_sizes(home, monkeypatch):
    monkeypatch.setattr(ask.genizah_core, "CURRENT_LANG", "he")
    window = ask.ConfirmWindow(_summary(home))
    assert window.layoutDirection().name == "RightToLeft"
    text = window.texts()
    assert LRI + home.target("D") + PDI in text and LRI + "9.6 GB" + PDI in text
    assert "Move" not in text


def test_the_box_lines_name_what_moves_and_what_stays(home, monkeypatch):
    monkeypatch.setattr(ask.genizah_core, "CURRENT_LANG", "en")
    assert "My Library" in ask.together_text()
    stays = ask.stays_text(home_folder=os.path.join("C:", "Users", "u"), temp_folder=os.path.join("C:", "Temp"))
    assert "Login details" in stays and "C:" in stays
    both = ask.stays_text(home_folder=os.path.join("C:", "Users", "u"), temp_folder=os.path.join("T:", "Temp"))
    assert "C:" in both and "T:" in both


# --------------------------------------------------------------------------- not enough disk space (board 9)
#
# A "Not enough disk space" warning about a folder that moves with the data gains "Or move the
# research data to a drive with more room." (with the fixed drive that has the most room, when one
# has more than the data's drive) and the button "Move the data to another drive...", which asks
# for the move as Settings does. Where no move can be asked for (no base lock, the pointer off) or
# the folder does not move with the data, the warning is as it was: OK alone.

WARNED = ("Building the letter-level index needs about 7 GB free on this drive, and there is about "
          "4.0 GB. Free some space and try again.")
OFFER = "Or move the research data to a drive with more room."


class SpaceScript(Script):
    def __init__(self, space=(), **kw):
        super().__init__(**kw)
        self.space_answers = list(space)

    def warn_space(self, parent, title, text, offer):
        self.shown.append(("space", title, text, offer))
        return self.space_answers.pop(0)


class Roomy(Drives):
    """Fixed drives by their root, each with its free space; the data's drive has ``here``."""

    def __init__(self, by_drive, here):
        super().__init__()
        self.by_drive, self.here = dict(by_drive), here

    def fixed_drives(self):
        return list(self.by_drive)

    def free_bytes(self, path):
        return self.by_drive.get(path, self.here)


def _space(ui, home, folder=None, drives=None, stands=True):
    restarts = []
    result = ask.space_warning(None, "Not enough disk space", WARNED,
                               folder=folder or os.path.join(home.base, "Index", "passage_index"),
                               ui=ui, system=drives or Drives(), relaunch_possible=lambda: True,
                               restart=lambda: restarts.append(1) or stands)
    return result, restarts


@pytest.fixture
def english(monkeypatch):
    monkeypatch.setattr(ask.genizah_core, "CURRENT_LANG", "en")


def test_not_enough_space_offers_the_move_and_asks_for_it(home, english):
    ui = SpaceScript(space=[ask.MOVE_DATA], picks=[home.at("D")], confirm=[(ask.GO_ON, True)])
    result, restarts = _space(ui, home)
    assert result == ask.MOVE_ASKED and restarts == [1]
    kind, title, text, offer = ui.shown[0]
    assert (kind, title, offer) == ("space", "Not enough disk space", True)
    assert text.startswith(WARNED + "\n\n" + OFFER)
    assert ui.shown[1] == ("pick",), "the move's own questions follow, as from Settings"


def test_ok_leaves_it_at_the_warning(home, english):
    ui = SpaceScript(space=[ask.CANCEL])
    result, restarts = _space(ui, home)
    assert result == ask.CANCELLED and restarts == [] and ask.asked() is None
    assert [s[0] for s in ui.shown] == ["space"]


@pytest.mark.parametrize("why", ["no base lock", "pointer off"])
def test_without_a_move_to_ask_for_the_warning_is_as_it_was(home, english, monkeypatch, why):
    if why == "no base lock":
        monkeypatch.setattr(gate, "_opened", None)
    else:
        dl.disable_pointer()
    ui = SpaceScript(space=[ask.CANCEL])
    assert _space(ui, home)[0] == ask.CANCELLED
    assert ui.shown == [("space", "Not enough disk space", WARNED, False)]


def test_a_folder_that_does_not_move_with_the_data_is_not_offered_a_move(home, english):
    ui = SpaceScript(space=[ask.CANCEL])
    _space(ui, home, folder=home.at("E"))
    assert ui.shown == [("space", "Not enough disk space", WARNED, False)]


@pytest.mark.parametrize("rel", [("Index",), ("Index", "passage_index_local"), ("data", "lists")])
def test_each_folder_inside_the_data_is_offered_a_move(home, english, rel):
    ui = SpaceScript(space=[ask.CANCEL])
    _space(ui, home, folder=os.path.join(home.base, *rel))
    assert ui.shown[0][3] is True


def test_the_folder_is_compared_without_case_where_the_system_ignores_it(home, english):
    drives = Drives()
    drives.case_insensitive = True
    ui = SpaceScript(space=[ask.CANCEL])
    _space(ui, home, folder=os.path.join(home.base, "Index").upper(), drives=drives)
    assert ui.shown[0][3] is True


def test_the_fixed_drive_with_the_most_room_is_named(home, english):
    drives = Roomy({"C:\\": 4 * GB, "D:\\": 412 * GB, "E:\\": 50 * GB}, here=4 * GB)
    ui = SpaceScript(space=[ask.CANCEL])
    _space(ui, home, drives=drives)
    assert ui.shown[0][2] == WARNED + "\n\n" + OFFER + " Drive D: has 412.0 GB free."


@pytest.mark.parametrize("by_drive", [{}, {"C:\\": 4 * GB, "D:\\": 3 * GB}])
def test_no_drive_with_more_room_leaves_the_figure_out(home, english, by_drive):
    ui = SpaceScript(space=[ask.CANCEL])
    _space(ui, home, drives=Roomy(by_drive, here=4 * GB))
    assert ui.shown[0][2] == WARNED + "\n\n" + OFFER


def test_the_offer_in_hebrew_isolates_the_drive_and_the_size(home, monkeypatch):
    monkeypatch.setattr(ask.genizah_core, "CURRENT_LANG", "he")
    text = ask.offer_text(os.path.join(home.base, "Index"),
                          Roomy({"C:\\": 4 * GB, "D:\\": 412 * GB}, here=4 * GB))
    assert LRI + "D:" + PDI in text and LRI + "412.0 GB" + PDI in text
    assert "move" not in text.casefold()


def _space_box(monkeypatch, click):
    """Asking.warn_space on screen, with ``click`` (a button's label) pressed; the box and the answer."""
    seen = {}
    monkeypatch.setattr(ask.QMessageBox, "exec", lambda box: seen.setdefault("box", box))
    monkeypatch.setattr(ask.QMessageBox, "clickedButton",
                        lambda box: next((b for b in box.buttons() if b.text() == click), None))
    answer = ask.Asking().warn_space(None, "Not enough disk space", WARNED, True)
    return seen["box"], answer


def test_the_warning_has_ok_and_the_move_and_ok_is_the_default(home, english, monkeypatch):
    box, answer = _space_box(monkeypatch, "Move the data to another drive...")
    assert answer == ask.MOVE_DATA
    assert sorted(b.text() for b in box.buttons()) == ["Move the data to another drive...", "OK"]
    assert box.defaultButton().text() == "OK" and box.escapeButton().text() == "OK"
    assert box.windowTitle() == "Not enough disk space" and box.text() == WARNED
    assert box.icon() == ask.QMessageBox.Icon.Warning


@pytest.mark.parametrize("click", ["OK", None])
def test_ok_or_closing_the_warning_is_no_move(home, english, monkeypatch, click):
    assert _space_box(monkeypatch, click)[1] == ask.CANCEL


def test_without_the_offer_the_warning_is_the_plain_one(home, english, monkeypatch):
    warned = []
    monkeypatch.setattr(ask.QMessageBox, "warning", lambda *a: warned.append(a))
    assert ask.Asking().warn_space(None, "Not enough disk space", WARNED, False) == ask.CANCEL
    assert warned == [(None, "Not enough disk space", WARNED)]
