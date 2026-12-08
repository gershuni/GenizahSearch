# -*- coding: utf-8 -*-
"""The start gate (desktop/data_location_gate.py): its three locks, and its answer to each state.

With no pointer the gate takes the base, data and compatibility locks and marks the default
folder once. With the pointer off (GENIZAH_INDEX_DIR, a portable folder) it takes only the
compatibility lock, as before. A pointer or journal that changed since import restarts the
program. A folder that is not ready gets a dialog, and every answer that uses a folder writes
the pointer under the base lock and that folder's data lock, after the adoption check, and
restarts. A broken pointer never falls back to the default folder; a copy being deleted is
never offered.

A move asked for runs at the next start without asking (desktop/data_move.py, the real engine on
temporary folders); one that did not finish asks to continue, cancel or quit; one the gate cannot
read or attribute can be forgotten, which deletes nothing. After the switch the new copy opens,
and the gate first deletes what is left of the old one.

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
from desktop import data_move as dm  # noqa: E402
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
        self.asked, self.told, self.confirmed, self.moved = [], [], [], []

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

    def move(self, mover, cancel=False):
        """The move's window: here the move runs at once, with no window."""
        self.moved.append("cancel" if cancel else "run")
        return mover.cancel() if cancel else mover.run()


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


def test_the_gate_that_opened_the_data_is_kept_with_its_base_lock(place, monkeypatch):
    """A move asked for in Settings is written at exit under it (desktop/data_move_ask.py)."""
    monkeypatch.setattr(gate, "_opened", None)
    place.start()
    result = place.open()
    assert gate.opened() is result
    assert result.base_lock is not None and result.base_lock.fileName() == dl.base_lock_path()
    assert result.base_lock in result.locks


def test_with_the_pointer_off_the_gate_holds_no_base_lock(place, monkeypatch):
    monkeypatch.setattr(gate, "_opened", None)
    result = place.open()
    assert gate.opened() is result and result.base_lock is None


def test_a_gate_that_did_not_open_the_data_is_not_kept(place, monkeypatch):
    monkeypatch.setattr(gate, "_opened", None)
    place.point(place.tmp / "D" / dl.APP_FOLDER)
    assert place.open(Script([gate.QUIT])).outcome == gate.QUIT
    assert gate.opened() is None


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


# ---------------------------------------------------------------------------
# A move: asked for, unfinished, unreadable, after the switch
# ---------------------------------------------------------------------------

HOME_FILES = {"Index/meta.json": b'{"segments": []}', "data/lists/lists.db": b"lists" * 50,
              "joins_data/joins.db": b"joins" * 20}


class Killed(BaseException):
    """The process dies here."""


def _files(root):
    found = {}
    for top in dl.ENTRY_NAMES:
        for folder, _dirs, names in os.walk(os.path.join(root, top)):
            for name in names:
                path = os.path.join(folder, name)
                rel = os.path.relpath(path, root).replace(os.sep, "/")
                if name not in ("app.lock", dl.DATA_LOCK_FILENAME):
                    with open(path, "rb") as f:
                        found[rel] = f.read()
    return found


def _home_data(place):
    """The data in the default folder (no pointer), marked as the gate marks it."""
    for rel, data in HOME_FILES.items():
        path = os.path.join(place.base, *rel.split("/"))
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as f:
            f.write(data)
    marker = dl.new_marker()
    dl.write_marker(place.base, marker)
    return marker


def _ask_move(place, marker, delete_source=True):
    """Move and restart, as Settings asks for it: the journal of a move to D."""
    to = str(place.tmp / "D" / dl.APP_FOLDER)
    os.makedirs(os.path.dirname(to), exist_ok=True)
    entries = [dl.Entry(name, os.path.join(place.base, name)) for name in dl.ENTRY_NAMES
               if os.path.isdir(os.path.join(place.base, name))]
    journal = dm.new_journal(entries=entries, from_root=place.base, current=marker, to=to,
                             delete_source=delete_source)
    dm.write_journal(journal)
    return journal


def _interrupted(place, step):
    """A move that was under way when the program stopped: killed at the first file flushed
    (``copying``), or right after the switch (``checked`` with the new pointer)."""
    marker = _home_data(place)
    journal = _ask_move(place, marker)

    class Crash(dm.Disk):
        switched = False

        def fsync(self, handle):
            if step == dm.COPYING:
                raise Killed()
            super().fsync(handle)

        def write_pointer(self, pointer):
            super().write_pointer(pointer)
            self.switched = True

        def remove(self, path):
            if self.switched:
                raise Killed()
            super().remove(path)

    with pytest.raises(Killed):
        dm.Mover(dm.read_journal(), disk=Crash()).run()
    return journal


def test_a_move_asked_for_runs_at_the_next_start_without_asking(place):
    journal = _ask_move(place, _home_data(place))
    assert place.start() == dl.PENDING_MOVE
    ui = Script()
    result = place.open(ui)
    assert result.outcome == gate.RESTART
    assert ui.asked == [] and ui.moved == ["run"]
    assert dl.read_pointer().root == journal.to
    assert _files(journal.to) == HOME_FILES and _files(place.base) == {}
    assert not os.path.exists(dl.journal_path())
    assert len(ui.told) == 1 and journal.to in ui.told[0]


def test_a_move_runs_under_the_gate_s_base_lock(place):
    """The gate holds the base lock; the move does not take it a second time (which fails in
    one process) and does not release it."""
    _ask_move(place, _home_data(place))
    place.start()
    result = place.open(Script())
    assert result.outcome == gate.RESTART
    assert [lock.isLocked() for lock in result.locks] == [True]
    assert si.acquire_lock(dl.base_lock_path(), wait_ms=0)[1] is True


@pytest.mark.parametrize("answer", [gate.CONTINUE, gate.CANCEL_MOVE, gate.QUIT])
def test_a_move_that_did_not_finish_asks_to_continue_cancel_or_quit(place, answer):
    journal = _interrupted(place, dm.COPYING)
    assert place.start() == dl.PENDING_MOVE
    ui = Script([answer])
    result = place.open(ui)
    assert ui.asked[0].answers == (gate.CONTINUE, gate.CANCEL_MOVE, gate.QUIT)
    assert journal.to in ui.asked[0].text
    if answer == gate.QUIT:
        assert result.outcome == gate.QUIT and ui.moved == []
        assert dm.read_journal().step == dm.COPYING and _files(place.base) == HOME_FILES
    elif answer == gate.CANCEL_MOVE:
        assert result.outcome == gate.RESTART and ui.moved == ["cancel"]
        assert dl.read_pointer() is None and _files(place.base) == HOME_FILES
        assert not os.path.exists(journal.to) and not os.path.exists(dl.journal_path())
        assert place.base in ui.told[0]
    else:
        assert result.outcome == gate.RESTART and ui.moved == ["run"]
        assert dl.read_pointer().root == journal.to and _files(journal.to) == HOME_FILES


def test_a_move_that_stops_asks_rather_than_trying_again(place):
    """Another account holds the data: the move changes nothing, says why, and asks."""
    _ask_move(place, _home_data(place))
    place.start()
    place.hold(dl.data_lock_path(place.base))
    ui = Script([gate.QUIT])
    assert place.open(ui).outcome == gate.QUIT
    assert ui.moved == ["run"] and len(ui.told) == 1
    assert ui.asked[0].answers == (gate.CONTINUE, gate.CANCEL_MOVE, gate.QUIT)
    assert _files(place.base) == HOME_FILES and dm.read_journal().step == dm.ASKED


@pytest.mark.parametrize("answer", [gate.FORGET, gate.QUIT])
def test_a_journal_that_cannot_be_read_can_be_forgotten(place, answer):
    _home_data(place)
    os.makedirs(str(place.tmp / "D" / dl.APP_FOLDER / "Index.moving-x"))
    with open(dl.journal_path(), "w", encoding="utf-8") as f:
        f.write('{"step": ')
    assert place.start() == dl.PENDING_MOVE
    ui = Script([answer])
    result = place.open(ui)
    assert ui.asked[0].answers == (gate.FORGET, gate.QUIT) and ui.moved == []
    assert os.path.exists(dl.journal_path()) == (answer == gate.QUIT)
    assert result.outcome == (gate.RESTART if answer == gate.FORGET else gate.QUIT)
    assert _files(place.base) == HOME_FILES
    assert os.path.isdir(str(place.tmp / "D" / dl.APP_FOLDER / "Index.moving-x")), "forgetting deletes nothing"


def test_a_move_the_pointer_does_not_match_can_only_be_forgotten(place):
    """The pointer names neither the copy the move started from nor the one it made."""
    journal = _interrupted(place, dm.COPYING)
    other, other_marker = place.data_set("E")
    dl.write_pointer(dl.Pointer(root=other, dataset_id=other_marker.dataset_id, copy_id=other_marker.copy_id))
    assert place.start() == dl.PENDING_MOVE
    ui = Script([gate.FORGET])
    assert place.open(ui).outcome == gate.RESTART
    assert ui.asked[0].answers == (gate.FORGET, gate.QUIT) and ui.moved == []
    assert not os.path.exists(dl.journal_path()) and not os.path.exists(dm.manifest_path(journal.move_id))
    assert os.path.isdir(dm.staging_path(journal.to, "Index", journal.move_id)), "nothing is deleted"
    assert _files(place.base) == HOME_FILES


def test_after_the_switch_the_old_copy_is_deleted_then_the_new_one_opens(place):
    journal = _interrupted(place, dm.CHECKED)
    assert dl.read_pointer().root == journal.to
    assert place.start() == dl.OK, "the new copy is the data: the import opened it"
    ui = Script()
    result = place.open(ui)
    assert result.outcome == gate.GO and ui.asked == [] and ui.moved == ["run"]
    assert ui.told == [], "the first session already said the data moved"
    assert _files(place.base) == {} and _files(journal.to) == HOME_FILES
    assert not os.path.exists(dl.journal_path())
    assert os.path.exists(dl.data_lock_path(journal.to)), "then the data lock, as on any start"


def test_after_the_switch_a_file_that_cannot_be_deleted_waits_for_the_next_start(place, monkeypatch):
    journal = _interrupted(place, dm.CHECKED)
    place.start()
    held = os.path.join(place.base, "data", "lists", "lists.db")
    real_remove = dm.Disk.remove

    def remove(disk, path):
        if path == held:
            raise PermissionError(13, "held by another program", path)
        real_remove(disk, path)

    monkeypatch.setattr(dm.Disk, "remove", remove)
    ui = Script()
    assert place.open(ui).outcome == gate.GO
    assert ui.asked == [] and ui.told == []
    assert dm.read_journal().step == dm.DELETING and os.path.exists(held)
    for lock in place.held:
        lock.unlock()
    place.held.clear()
    monkeypatch.setattr(dm.Disk, "remove", real_remove)
    assert place.start() == dl.OK
    assert place.open(Script()).outcome == gate.GO
    assert not os.path.exists(held) and not os.path.exists(dl.journal_path())
    assert _files(journal.to) == HOME_FILES


def test_after_the_switch_an_old_file_the_new_copy_does_not_hold_is_kept_and_said(place):
    """Saved to the new copy since the switch: the old file differs, so it is kept (rule 4), and
    the user is told once."""
    journal = _interrupted(place, dm.CHECKED)
    with open(os.path.join(journal.to, "data", "lists", "lists.db"), "wb") as f:
        f.write(b"saved after the move")
    place.start()
    ui = Script()
    assert place.open(ui).outcome == gate.GO
    assert len(ui.told) == 1 and "lists.db" in ui.told[0]
    assert _files(place.base) == {"data/lists/lists.db": HOME_FILES["data/lists/lists.db"]}


def test_the_self_test_never_runs_a_move(place, capsys):
    _ask_move(place, _home_data(place))
    place.start()
    assert gate.self_test() == 0
    out = capsys.readouterr().out.strip()
    assert out.startswith("DATA_LOCATION_OK outcome=quit state=pending_move")
    assert _files(place.base) == HOME_FILES and dm.read_journal().step == dm.ASKED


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
