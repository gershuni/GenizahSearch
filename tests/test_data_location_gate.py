# -*- coding: utf-8 -*-
"""The start gate (desktop/data_location_gate.py): its three locks, and its answer to each state.

With no pointer the gate takes the base, data and compatibility locks and marks the default
folder once. With the pointer off (GENIZAH_INDEX_DIR, a portable folder) it takes only the
compatibility lock, as before. A pointer or journal that changed since import restarts the
program. A folder that is not ready gets a dialog, and every answer that uses a folder writes
the pointer under the base lock and that folder's data lock, after the adoption check, and
restarts. A broken pointer never falls back to the default folder; a copy being deleted is
never offered.

The dialogs are replaced by a script, except in the tests of the dialogs themselves.
"""
from __future__ import annotations

import os
import sys

import pytest

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtCore import QTimer  # noqa: E402
from PyQt6.QtWidgets import QApplication, QDialog, QMessageBox  # noqa: E402

APP = QApplication.instance() or QApplication(sys.argv)

from desktop import data_location_gate as gate  # noqa: E402
from desktop import single_instance as si  # noqa: E402
from shared import data_location as dl  # noqa: E402
from shared.config import Config  # noqa: E402

LRI, PDI = "⁦", "⁩"
# tests/conftest.py answers every QMessageBox.exec with Cancel, so no box can hang a headless run;
# the dialog tests below run the real one (QDialog's), with a click already scheduled.


class Script(gate.Dialogs):
    """The dialogs, answered from lists. An answer may be a function, run when it is given."""

    def __init__(self, answers=(), picks=(), confirms=()):
        self.answers, self.picks, self.confirms = list(answers), list(picks), list(confirms)
        self.asked, self.told, self.confirmed = [], [], []

    def ask(self, prompt):
        self.asked.append(prompt)
        answer = self.answers.pop(0)
        return answer() if callable(answer) else answer

    def pick(self):
        return self.picks.pop(0)

    def confirm(self, text, yes):
        self.confirmed.append(text)
        return self.confirms.pop(0)

    def tell(self, title, text, warning=True):
        self.told.append(text)


@pytest.fixture
def place(tmp_path, monkeypatch):
    """A base folder of its own, an index folder for the compatibility lock, English, no waits."""
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path / "local"))
    index = tmp_path / "index"
    index.mkdir()
    monkeypatch.setattr(Config, "INDEX_DIR", str(index))
    monkeypatch.setattr(Config, "DATA_LOCATION_STATE", dl.OK)
    monkeypatch.setattr(gate.genizah_core, "CURRENT_LANG", "en")
    for name, value in (("_pointer_on", False), ("_pointer_read", None), ("_journal_seen", False)):
        monkeypatch.setattr(dl, name, value)
    monkeypatch.setattr(gate, "acquire_lock",
                        lambda path, wait_ms=0, parent_pid=None: si.acquire_lock(path, wait_ms=0))
    monkeypatch.setattr(gate, "acquire_instance_lock",
                        lambda index_dir, parent_pid=None: si.acquire_instance_lock(index_dir, wait_ms=0))
    held = []
    yield _Place(tmp_path, index, held)
    for lock in held:
        lock.unlock()


class _Place:
    def __init__(self, tmp_path, index, held):
        self.tmp, self.index, self.held = tmp_path, index, held

    @property
    def base(self):
        return dl.base_dir()

    def data_set(self, name, dataset_id=None, copy_id=None, state=dl.ACTIVE):
        """A folder ``name``/GenizahSearchPro holding a marker; its path and marker."""
        folder = self.tmp / name / dl.APP_FOLDER
        folder.mkdir(parents=True)
        marker = dl.Marker(dataset_id=dataset_id or dl.new_id(), copy_id=copy_id or dl.new_id(),
                           created="2026-11-30T10:00:00+00:00", state=state)
        dl.write_marker(str(folder), marker)
        return str(folder), marker

    def point(self, root, dataset_id=None, copy_id=None):
        """Write a pointer to ``root``, then start as the program does: enable it, and let
        Config record the state."""
        os.makedirs(self.base, exist_ok=True)
        pointer = dl.Pointer(root=str(root), dataset_id=dataset_id or dl.new_id(), copy_id=copy_id or dl.new_id())
        dl.write_pointer(pointer)
        return self.start(), pointer

    def start(self):
        dl.enable_pointer()
        Config.DATA_LOCATION_STATE = dl.state()
        return Config.DATA_LOCATION_STATE

    def open(self, ui=None):
        result = gate.open_data(ui=ui or Script())
        self.held.extend(result.locks)
        return result

    def hold(self, path):
        lock, _ = si.acquire_lock(str(path), wait_ms=0)
        assert lock is not None
        self.held.append(lock)


# ---------------------------------------------------------------------------
# The locks
# ---------------------------------------------------------------------------

def test_with_no_pointer_the_three_locks_are_taken_and_the_default_folder_is_marked_once(place):
    place.start()
    first = place.open()
    assert (first.outcome, first.state, len(first.locks)) == (gate.GO, dl.OK, 3)
    assert {lock.fileName() for lock in first.locks} == {
        dl.base_lock_path(), dl.data_lock_path(), os.path.join(Config.INDEX_DIR, si.LOCK_FILE_NAME)}
    assert dl.data_lock_path() == os.path.join(place.base, dl.DATA_LOCK_FILENAME)
    marker = dl.read_marker(place.base)
    assert isinstance(marker, dl.Marker) and marker.state == dl.ACTIVE
    first.release()

    again = place.open()
    assert again.outcome == gate.GO
    assert dl.read_marker(place.base) == marker, "the data set's ids are made once"


def test_with_the_pointer_off_only_the_compatibility_lock_is_taken(place):
    """GENIZAH_INDEX_DIR or a portable folder: the pointer is off, as before this change."""
    result = place.open()
    assert (result.outcome, [lock.fileName() for lock in result.locks]) == (
        gate.GO, [os.path.join(Config.INDEX_DIR, si.LOCK_FILE_NAME)])
    assert not os.path.exists(place.base)


def test_a_copy_holding_the_base_lock_is_already_running(place):
    place.start()
    os.makedirs(place.base, exist_ok=True)
    place.hold(dl.base_lock_path())
    ui = Script()
    result = place.open(ui)
    assert (result.outcome, result.locks) == (gate.QUIT, [])
    assert len(ui.told) == 1 and "already open" in ui.told[0]
    assert not os.path.exists(dl.data_lock_path())
    assert not os.path.exists(os.path.join(Config.INDEX_DIR, si.LOCK_FILE_NAME))


def test_data_in_use_by_another_account_is_refused(place):
    root, marker = place.data_set("D")
    place.point(root, marker.dataset_id, marker.copy_id)
    place.hold(dl.data_lock_path())
    ui = Script()
    result = place.open(ui)
    assert result.outcome == gate.QUIT
    assert len(ui.told) == 1 and "in use by another copy" in ui.told[0] and root in ui.told[0]
    assert not os.path.exists(os.path.join(Config.INDEX_DIR, si.LOCK_FILE_NAME))


def test_with_a_pointer_the_data_lock_is_the_data_folder_s_and_no_marker_is_written(place):
    root, marker = place.data_set("D")
    assert place.point(root, marker.dataset_id, marker.copy_id)[0] == dl.OK
    result = place.open()
    assert result.outcome == gate.GO
    assert dl.data_lock_path() in {lock.fileName() for lock in result.locks}
    assert dl.data_lock_path() == os.path.join(root, dl.DATA_LOCK_FILENAME)
    assert dl.read_marker(root) == marker
    assert not os.path.exists(dl.marker_path(place.base))


def test_a_pointer_another_copy_changed_since_import_restarts(place):
    root, marker = place.data_set("D")
    place.point(root, marker.dataset_id, marker.copy_id)
    other, other_marker = place.data_set("E")
    dl.write_pointer(dl.Pointer(root=other, dataset_id=other_marker.dataset_id, copy_id=other_marker.copy_id))
    ui = Script()
    assert place.open(ui).outcome == gate.RESTART
    assert ui.asked == [] and not os.path.exists(dl.data_lock_path(root))


def test_a_move_journal_that_appeared_since_import_restarts(place):
    place.start()
    os.makedirs(place.base, exist_ok=True)
    with open(dl.journal_path(), "w", encoding="utf-8") as f:
        f.write("{}")
    assert place.open().outcome == gate.RESTART


# ---------------------------------------------------------------------------
# The states
# ---------------------------------------------------------------------------

def test_missing_asks_and_quit_creates_nothing_in_the_folder(place):
    root = place.tmp / "D" / dl.APP_FOLDER
    state, _ = place.point(root)
    assert state == dl.MISSING
    ui = Script([gate.QUIT])
    result = place.open(ui)
    assert (result.outcome, result.state) == (gate.QUIT, dl.MISSING)
    assert [p.state for p in ui.asked] == [dl.MISSING]
    assert ui.asked[0].answers == (gate.TRY_AGAIN, gate.CHOOSE, gate.QUIT)
    assert str(root) in ui.asked[0].text and "If the drive now has another letter" in ui.asked[0].text
    assert not (place.tmp / "D").exists()
    assert sorted(os.listdir(place.base)) == sorted([dl.POINTER_FILENAME, dl.BASE_LOCK_FILENAME])


def test_try_again_when_the_folder_is_back_restarts(place):
    root = place.tmp / "D" / dl.APP_FOLDER
    _, pointer = place.point(root)

    def connect():
        root.mkdir(parents=True)
        dl.write_marker(str(root), dl.Marker(pointer.dataset_id, pointer.copy_id, "2026-11-30T10:00:00+00:00"))
        return gate.TRY_AGAIN

    ui = Script([connect])
    assert place.open(ui).outcome == gate.RESTART
    assert len(ui.asked) == 1


def test_try_again_while_still_missing_asks_again(place):
    place.point(place.tmp / "D" / dl.APP_FOLDER)
    ui = Script([gate.TRY_AGAIN, gate.QUIT])
    assert place.open(ui).outcome == gate.QUIT
    assert [p.state for p in ui.asked] == [dl.MISSING, dl.MISSING]


def test_choosing_the_same_copy_under_another_letter_writes_the_pointer_and_restarts(place):
    elsewhere, marker = place.data_set("E")
    _, pointer = place.point(place.tmp / "D" / dl.APP_FOLDER, marker.dataset_id, marker.copy_id)
    ui = Script([gate.CHOOSE], picks=[os.path.dirname(elsewhere)])
    assert place.open(ui).outcome == gate.RESTART
    assert dl.read_pointer() == dl.Pointer(root=elsewhere, dataset_id=pointer.dataset_id, copy_id=pointer.copy_id)
    assert ui.confirmed == [] and ui.told == []
    assert not os.path.exists(dl.data_lock_path(elsewhere)), "the folder's data lock is released for the new copy"


def test_choosing_an_older_copy_asks_first(place):
    older, marker = place.data_set("E")
    _, pointer = place.point(place.tmp / "D" / dl.APP_FOLDER, marker.dataset_id)

    ui = Script([gate.CHOOSE, gate.QUIT], picks=[older], confirms=[False])
    assert place.open(ui).outcome == gate.QUIT
    assert len(ui.confirmed) == 1 and "older copy" in ui.confirmed[0] and "2026-11-30" in ui.confirmed[0]
    assert dl.read_pointer() == pointer
    for lock in place.held:
        lock.unlock()
    place.held.clear()

    ui = Script([gate.CHOOSE], picks=[older], confirms=[True])
    assert place.open(ui).outcome == gate.RESTART
    assert dl.read_pointer() == dl.Pointer(root=older, dataset_id=pointer.dataset_id, copy_id=marker.copy_id)


@pytest.mark.parametrize("case", ["another data set", "no data", "being deleted", "unreadable", "cancelled"])
def test_a_chosen_folder_that_is_not_this_data_is_refused(place, case):
    _, pointer = place.point(place.tmp / "D" / dl.APP_FOLDER)
    if case == "another data set":
        picked, _ = place.data_set("E")
    elif case == "being deleted":
        picked, _ = place.data_set("E", dataset_id=pointer.dataset_id, state=dl.RETIRING)
    elif case == "unreadable":
        picked, _ = place.data_set("E", dataset_id=pointer.dataset_id)
        with open(dl.marker_path(picked), "w", encoding="utf-8") as f:
            f.write("not a marker")
    elif case == "no data":
        picked = str(place.tmp / "E")
        os.makedirs(picked)
    else:
        picked = ""
    ui = Script([gate.CHOOSE, gate.QUIT], picks=[picked])
    assert place.open(ui).outcome == gate.QUIT
    assert dl.read_pointer() == pointer
    assert len(ui.told) == (0 if case == "cancelled" else 1)
    assert len(ui.asked) == 2, "the dialog comes back"


def test_a_chosen_folder_other_accounts_can_change_is_refused(place):
    elsewhere, marker = place.data_set("E")
    _, pointer = place.point(place.tmp / "D" / dl.APP_FOLDER, marker.dataset_id, marker.copy_id)
    os.makedirs(os.path.join(elsewhere, "Index"))
    os.chmod(os.path.join(elsewhere, "Index"), 0o777)
    ui = Script([gate.CHOOSE, gate.QUIT], picks=[elsewhere])
    assert place.open(ui).outcome == gate.QUIT
    assert dl.read_pointer() == pointer
    assert len(ui.told) == 1 and "Other accounts" in ui.told[0]
    assert not os.path.exists(dl.data_lock_path(elsewhere))


def test_a_chosen_folder_in_use_is_refused(place):
    elsewhere, marker = place.data_set("E")
    _, pointer = place.point(place.tmp / "D" / dl.APP_FOLDER, marker.dataset_id, marker.copy_id)
    place.hold(dl.data_lock_path(elsewhere))
    ui = Script([gate.CHOOSE, gate.QUIT], picks=[elsewhere])
    assert place.open(ui).outcome == gate.QUIT
    assert dl.read_pointer() == pointer
    assert len(ui.told) == 1 and "in use by another copy" in ui.told[0]


def test_no_folder_is_used_without_the_base_lock(place, monkeypatch):
    """A base lock file that cannot be created: the start runs unguarded, as before, but the
    pointer is not written."""
    elsewhere, marker = place.data_set("E")
    _, pointer = place.point(place.tmp / "D" / dl.APP_FOLDER, marker.dataset_id, marker.copy_id)
    real = gate.acquire_lock
    monkeypatch.setattr(gate, "acquire_lock", lambda path, wait_ms=0, parent_pid=None: (
        (None, False) if path == dl.base_lock_path() else real(path)))
    ui = Script([gate.CHOOSE, gate.QUIT], picks=[elsewhere])
    assert place.open(ui).outcome == gate.QUIT
    assert dl.read_pointer() == pointer
    assert len(ui.told) == 1 and "cannot change where its research data is kept" in ui.told[0]


def test_stale_offers_the_older_copy_and_uses_it(place):
    root, marker = place.data_set("D")
    state, pointer = place.point(root, marker.dataset_id)
    assert state == dl.STALE
    ui = Script([gate.USE_OLDER])
    assert place.open(ui).outcome == gate.RESTART
    prompt = ui.asked[0]
    assert prompt.answers == (gate.TRY_AGAIN, gate.CHOOSE, gate.USE_OLDER, gate.QUIT)
    assert "older copy" in prompt.text and "2026-11-30" in prompt.text
    assert dl.read_pointer() == dl.Pointer(root=root, dataset_id=pointer.dataset_id, copy_id=marker.copy_id)


def test_other_data_in_the_folder_is_offered_and_used(place):
    root, marker = place.data_set("D")
    assert place.point(root)[0] == dl.OTHER
    ui = Script([gate.USE_OTHER])
    assert place.open(ui).outcome == gate.RESTART
    assert ui.asked[0].answers == (gate.TRY_AGAIN, gate.CHOOSE, gate.USE_OTHER, gate.QUIT)
    assert dl.read_pointer() == dl.Pointer(root=root, dataset_id=marker.dataset_id, copy_id=marker.copy_id)


def test_a_copy_being_deleted_is_never_offered(place):
    root, marker = place.data_set("D", state=dl.RETIRING)
    assert place.point(root, marker.dataset_id, marker.copy_id)[0] == dl.OTHER
    ui = Script([gate.QUIT])
    assert place.open(ui).outcome == gate.QUIT
    assert gate.USE_OTHER not in ui.asked[0].answers and "being deleted" in ui.asked[0].text


def test_a_folder_other_accounts_can_change_offers_only_the_missing_answers(place):
    root, marker = place.data_set("D")
    os.chmod(root, 0o777)
    assert place.point(root, marker.dataset_id, marker.copy_id)[0] == dl.UNSAFE
    ui = Script([gate.QUIT])
    assert place.open(ui).outcome == gate.QUIT
    assert ui.asked[0].answers == (gate.TRY_AGAIN, gate.CHOOSE, gate.QUIT)
    assert "Other accounts" in ui.asked[0].text


def test_a_broken_pointer_never_falls_back_to_the_default_folder(place):
    os.makedirs(place.base)
    with open(dl.pointer_path(), "w", encoding="utf-8") as f:
        f.write("garbage")
    assert place.start() == dl.BROKEN
    ui = Script([gate.QUIT])
    assert place.open(ui).outcome == gate.QUIT
    assert "cannot be read" in ui.asked[0].text
    assert sorted(os.listdir(place.base)) == sorted([dl.POINTER_FILENAME, dl.BASE_LOCK_FILENAME])


def test_a_broken_pointer_accepts_any_data_set_chosen(place):
    os.makedirs(place.base)
    with open(dl.pointer_path(), "w", encoding="utf-8") as f:
        f.write("garbage")
    place.start()
    chosen, marker = place.data_set("E")
    ui = Script([gate.CHOOSE], picks=[chosen])
    assert place.open(ui).outcome == gate.RESTART
    assert dl.read_pointer() == dl.Pointer(root=chosen, dataset_id=marker.dataset_id, copy_id=marker.copy_id)


def test_a_pending_move_only_quits(place):
    root, marker = place.data_set("D")
    os.makedirs(place.base)
    with open(dl.journal_path(), "w", encoding="utf-8") as f:
        f.write("{}")
    assert place.point(root, marker.dataset_id, marker.copy_id)[0] == dl.PENDING_MOVE
    ui = Script([gate.QUIT])
    assert place.open(ui).outcome == gate.QUIT
    assert ui.asked[0].answers == (gate.QUIT,)
    assert not os.path.exists(dl.data_lock_path(root))


def test_not_ready_at_import_but_ready_now_restarts_without_asking(place, monkeypatch):
    """The import skipped the folder (language, settings, log), so this process cannot use it."""
    root, marker = place.data_set("D")
    place.point(root, marker.dataset_id, marker.copy_id)
    monkeypatch.setattr(Config, "DATA_LOCATION_STATE", dl.MISSING)
    ui = Script()
    assert place.open(ui).outcome == gate.RESTART
    assert ui.asked == []


def test_ready_at_import_but_gone_now_asks(place):
    root, marker = place.data_set("D")
    assert place.point(root, marker.dataset_id, marker.copy_id)[0] == dl.OK
    os.remove(dl.marker_path(root))
    ui = Script([gate.QUIT])
    assert place.open(ui).outcome == gate.QUIT
    assert [p.state for p in ui.asked] == [dl.MISSING]


def test_leave_restarts_only_when_the_gate_asked_to(monkeypatch):
    calls = []
    monkeypatch.setattr(gate, "request_restart", lambda: calls.append("request"))
    monkeypatch.setattr(gate, "relaunch_if_requested", lambda on_failure=None: calls.append("relaunch"))
    gate.leave(gate.Gate(outcome=gate.QUIT), Script())
    assert calls == []
    gate.leave(gate.Gate(outcome=gate.RESTART), Script())
    assert calls == ["request", "relaunch"]


def test_a_restart_that_cannot_start_tells_the_user_to_start_the_program_again(monkeypatch):
    monkeypatch.setattr(gate, "request_restart", lambda: None)
    monkeypatch.setattr(gate, "relaunch_if_requested", lambda on_failure=None: on_failure(OSError("gone")))
    ui = Script()
    gate.leave(gate.Gate(outcome=gate.RESTART), ui)
    assert ui.told == ["The program could not restart itself. Start it again."]


# ---------------------------------------------------------------------------
# What the dialogs say
# ---------------------------------------------------------------------------

def _status(state, root="Q:\\GenizahSearchPro", marker=None):
    pointer = dl.Pointer(root=root, dataset_id=dl.new_id(), copy_id=dl.new_id())
    return dl.Status(state, pointer=pointer, marker=marker)


def test_a_drive_that_is_not_connected_is_named(place):
    text = gate.prompt_for(_status(dl.MISSING)).text
    assert "drive Q: is not connected. Connect the drive and try again." in text
    assert "Q:\\GenizahSearchPro" in text


def test_in_hebrew_the_dialog_is_hebrew_first_and_paths_dates_and_drives_are_isolated(place, monkeypatch):
    monkeypatch.setattr(gate.genizah_core, "CURRENT_LANG", "he")
    missing = gate.prompt_for(_status(dl.MISSING)).text
    assert missing.startswith("לא ניתן למצוא את נתוני המחקר")
    assert f"{LRI}Q:\\GenizahSearchPro{PDI}" in missing and f"{LRI}Q:{PDI}" in missing
    marker = dl.Marker(dl.new_id(), dl.new_id(), "2026-11-30T10:00:00+00:00")
    stale = gate.prompt_for(_status(dl.STALE, marker=marker)).text
    assert stale.startswith("התיקייה ") and f"{LRI}2026-11-30{PDI}" in stale
    assert [gate.label(a) for a in (gate.TRY_AGAIN, gate.CHOOSE, gate.USE_OLDER, gate.QUIT)] == [
        "נסה שוב", "בחירת התיקייה...", "שימוש בעותק הישן יותר", "יציאה"]


@pytest.mark.parametrize("button,expected", [("Choose the folder...", gate.CHOOSE), ("Retry", gate.TRY_AGAIN),
                                             ("Quit", gate.QUIT), (None, gate.QUIT)])
def test_the_dialog_returns_the_answer_clicked(place, monkeypatch, button, expected):
    """Every button closes the box (Retry and Choose are action buttons); Escape is Quit."""
    monkeypatch.setattr(QMessageBox, "exec", lambda box: QDialog.exec(box))

    def click():
        box = QApplication.activeModalWidget()
        assert isinstance(box, QMessageBox)
        if button is None:
            box.reject()
            return
        next(b for b in box.buttons() if b.text() == button).click()

    QTimer.singleShot(0, click)
    assert gate.Dialogs().ask(gate.prompt_for(_status(dl.MISSING))) == expected


# ---------------------------------------------------------------------------
# --self-test-data-location
# ---------------------------------------------------------------------------

def test_the_self_test_reports_the_dialog_and_answers_quit(place, capsys):
    place.point(place.tmp / "D" / dl.APP_FOLDER)
    assert gate.self_test() == 0
    assert capsys.readouterr().out.strip() == "DATA_LOCATION_OK outcome=quit state=missing shown=missing"
    assert not os.path.exists(dl.base_lock_path()), "the self-test releases its locks"


def test_the_self_test_passes_a_ready_folder(place, capsys):
    place.start()
    assert gate.self_test() == 0
    assert capsys.readouterr().out.strip() == "DATA_LOCATION_OK outcome=go state=ok shown=-"
    assert not os.path.exists(dl.data_lock_path())
