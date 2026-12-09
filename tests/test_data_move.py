# -*- coding: utf-8 -*-
"""Moving the research data to another folder (desktop/data_move.py; plan section 3.8), written
before the code it tests.

A move always copies, then deletes. Five rules govern every step and every recovery row:
1. the copy never changes the source;
2. nobody else writes while the move runs (it holds the base lock, the source's data and
   compatibility locks, and the destination's data lock);
3. the switch is one atomic write of the pointer;
4. only redundant bytes are deleted (a SQLite database and its -wal, -shm and -journal files are
   one unit);
5. recovery acts only on what it can attribute to this move, on the disks this move used.

Every file-system call the move makes goes through one seam, ``Disk``. The ``Disk`` here records
each call that changes something, and can kill the process (``Killed``) or fail (``OSError``)
before or after any one of them: that is how every recovery row is reached. A ``Killed`` run
then releases its locks, as a dead process would, and a fresh ``Mover`` reads the journal, as the
next start does.

The groups: the journal; a whole move; rule 1 and the check; rule 2 (locks); rule 4 (deletion in
a later session); rule 5 (identification); every crash and failure point, with Continue and with
Cancel; Continue at ``checked``; a legacy install; two moves; the older copy deleted first; the
base folder and links.
"""
from __future__ import annotations

import json
import os
import shutil
import sqlite3
import sys
import uuid

import pytest

pytest.importorskip("PyQt6.QtCore")    # the locks are Qt's lock files

from desktop import data_location_pick as pick  # noqa: E402
from desktop import data_move as dm  # noqa: E402
from desktop.single_instance import acquire_lock  # noqa: E402
from shared import data_location as dl  # noqa: E402

GB = 1024 ** 3

#: The data set: path (with "/") inside its entries -> bytes.
FILES = {
    "Index/meta.json": b'{"segments": []}',
    "Index/config.pkl": b"\x80\x04pickle",
    "Index/seg/postings.bin": bytes(range(256)) * 400,
    "data/pgp_data/pgp.db": b"pgp" * 1000,
    "data/lists/lists.db": b"lists" * 200,
    "data/lists/lists.db-wal": b"wal" * 50,
    "cache/puzzle/puzzles.db": b"puzzles" * 100,
    "cache/puzzle/puzzles.db-wal": b"pwal" * 40,
    "joins_data/joins.db": b"joins" * 30,
}
EMPTY_FOLDER = "data/empty"


class Killed(BaseException):
    """The process dies here: nothing after it runs."""


class Disk(dm.Disk):
    """The real calls. Each one that changes something is recorded in ``events``, and can be
    made to fail:
    - ``at``: the n-th recorded call raises ``error`` (``Killed`` or ``OSError``) instead of running;
    - ``when(op, path, arg)``: ``"before"`` or ``"after"`` kills the process around that call;
    - ``fail(op, path)``: that call raises ``OSError``, every time;
    - ``serials``: a path prefix -> the volume serial number reported for paths under it;
    - ``probe(op, path)``: called before each recorded call.
    """

    def __init__(self, at=None, error=Killed, when=None, fail=None, serials=None, probe=None):
        self.events, self.steps = [], []
        self.at, self.error, self.when, self.fail = at, error, when, fail
        self.serials, self.probe = serials or {}, probe

    def _call(self, op, path, arg, run):
        path = str(path)
        self.events.append((op, path))
        if self.probe:
            self.probe(op, path)
        if self.at is not None and len(self.events) - 1 == self.at:
            raise self.error(f"{op}: {path}")
        if self.fail and self.fail(op, path):
            raise OSError(f"{op} refused: {path}")
        moment = self.when(op, path, arg) if self.when else None
        if moment == "before":
            raise Killed(f"before {op}: {path}")
        result = run()
        if moment == "after":
            raise Killed(f"after {op}: {path}")
        return result

    def makedirs(self, path):
        return self._call("makedirs", path, None, lambda: super(Disk, self).makedirs(path))

    def mkdir(self, path):
        return self._call("mkdir", path, None, lambda: super(Disk, self).mkdir(path))

    def create(self, path):
        return self._call("create", path, None, lambda: super(Disk, self).create(path))

    def fsync(self, handle):
        return self._call("fsync", handle.name, None, lambda: super(Disk, self).fsync(handle))

    def copystat(self, src, dst):
        return self._call("copystat", dst, src, lambda: super(Disk, self).copystat(src, dst))

    def rename(self, src, dst):
        return self._call("rename", src, dst, lambda: super(Disk, self).rename(src, dst))

    def remove(self, path):
        return self._call("remove", path, None, lambda: super(Disk, self).remove(path))

    def rmdir(self, path):
        return self._call("rmdir", path, None, lambda: super(Disk, self).rmdir(path))

    def write_file(self, path, data):
        if str(path) == dl.journal_path():
            self.steps.append((len(self.events), json.loads(data)["step"]))
        return self._call("write_file", path, data, lambda: super(Disk, self).write_file(path, data))

    def write_marker(self, folder, marker):
        return self._call("write_marker", folder, marker,
                          lambda: super(Disk, self).write_marker(folder, marker))

    def write_pointer(self, pointer):
        return self._call("write_pointer", pointer.root, pointer,
                          lambda: super(Disk, self).write_pointer(pointer))

    def make_private(self, folder):
        return self._call("make_private", folder, None, lambda: super(Disk, self).make_private(folder))

    def volume_serial(self, path):
        for prefix, serial in self.serials.items():
            if str(path).startswith(str(prefix)):
                return serial
        return super().volume_serial(path)


def before_step(step):
    """Kill the process just before the journal records ``step``."""
    return lambda op, path, arg: ("before" if op == "write_file" and path == dl.journal_path()
                                  and json.loads(arg)["step"] == step else None)


class Stub(pick.Other):
    """The folder checks' seam: plenty of room, writable."""

    def __init__(self, free=100 * GB, writable=True):
        self.free, self.writable = free, writable

    def free_bytes(self, path):
        return self.free

    def can_write(self, folder):
        return self.writable


def write(path, data):
    os.makedirs(os.path.dirname(str(path)), exist_ok=True)
    with open(str(path), "wb") as handle:
        handle.write(data)


def read(path):
    with open(str(path), "rb") as handle:
        return handle.read()


def link_folder(target, path):
    """A symbolic link at ``path`` to the folder ``target``; on Windows, where an account
    without the right to make one gets WinError 1314, a junction (the mover refuses both)."""
    try:
        os.symlink(str(target), str(path), target_is_directory=True)
    except OSError:
        if sys.platform != "win32":
            raise
        import _winapi
        _winapi.CreateJunction(str(target), str(path))


def tree(folder):
    """Every path under ``folder`` and the bytes of each file: for "nothing was changed"."""
    found = {}
    for top, dirs, files in os.walk(str(folder)):
        for name in dirs:
            found[os.path.relpath(os.path.join(top, name), str(folder))] = None
        # Listed, never entered: os.walk enters a junction on Windows (Python 3.11).
        dirs[:] = [name for name in dirs if not dl.is_link(os.path.join(top, name))]
        for name in files:
            path = os.path.join(top, name)
            found[os.path.relpath(path, str(folder))] = None if os.path.islink(path) else read(path)
    return found


class World:
    """A data set and a second drive, D, under ``top``; ``LOCALAPPDATA`` points into it.

    By default the data is at the default root (the base folder). ``legacy``: its index is the
    old ``~\\Genizah_Tantivy_Index``."""

    def __init__(self, top, monkeypatch, legacy=False, files=FILES):
        top = str(top)
        # The access list a profile folder has by default (the user, SYSTEM, Administrators), not
        # the temp folder's: a tool may open the machine's temp folder to other accounts (a
        # sandbox's), and then every folder here would fail the access rule before a move began.
        os.makedirs(top, exist_ok=True)
        dl.make_private(top)
        monkeypatch.setenv("LOCALAPPDATA", os.path.join(top, "local"))
        monkeypatch.delenv("GENIZAH_INDEX_DIR", raising=False)
        dl.disable_pointer()
        self.top = top
        self.base = os.path.join(top, "local", dl.APP_FOLDER)
        assert dl.base_dir() == self.base
        self.d = os.path.join(top, "D")
        os.makedirs(self.d)
        self.to = os.path.join(self.d, dl.APP_FOLDER)
        self.root = self.base
        self.index = (os.path.join(top, "home", "Genizah_Tantivy_Index") if legacy
                      else os.path.join(self.base, "Index"))
        self.marker = dl.new_marker()
        lay_out(self.root, self.index, files)
        os.makedirs(os.path.join(self.root, *EMPTY_FOLDER.split("/")))
        dl.write_marker(self.root, self.marker)
        # The base folder's own files.
        write(os.path.join(self.base, dl.UPDATE_FLOOR_FILENAME), b'{"sequence": 20}')
        write(os.path.join(self.base, dl.STARTUP_LOG_FILENAME), b"started")
        write(os.path.join(self.base, "logs", "unrelated.txt"), b"not the data")
        self.journal = None

    def entries(self):
        found = []
        for name in dl.ENTRY_NAMES:
            source = self.index if name == "Index" else os.path.join(self.root, name)
            if os.path.isdir(source):
                found.append(dl.Entry(name, source))
        return found

    def ask(self, to=None, delete_source=True, **kw):
        self.journal = dm.new_journal(entries=self.entries(), from_root=self.root, current=self.marker,
                                      to=to or self.to, delete_source=delete_source, **kw)
        dm.write_journal(self.journal)
        return self.journal

    def mover(self, disk=None, system=None, **kw):
        return dm.Mover(dm.read_journal(), disk=disk or Disk(), system=system or Stub(), **kw)

    def crash(self, **kw):
        """Run until ``Disk(**kw)`` kills the process; its locks go with it."""
        mover = self.mover(disk=Disk(**kw))
        with pytest.raises(Killed):
            mover.run()
        mover.locks.release_all()

    def adopt(self, journal):
        """After a move to ``journal.to``: the data is kept there now."""
        self.root, self.index = journal.to, os.path.join(journal.to, "Index")
        self.marker = dl.read_marker(journal.to)

    def source(self):
        return data_at(self.root, self.index)


def where(key, root, index=None):
    """The path of ``key`` ("data/lists/lists.db") in the data folder ``root``."""
    for name in dl.ENTRY_NAMES:
        prefix = name.replace(os.sep, "/") + "/"
        if key.startswith(prefix):
            folder = (index or os.path.join(root, "Index")) if name == "Index" else os.path.join(root, name)
            return os.path.join(folder, *key[len(prefix):].split("/"))
    raise KeyError(key)


def lay_out(root, index, files):
    for key, data in files.items():
        write(where(key, root, index), data)


def data_at(root, index=None):
    """The data set's files in ``root``: key -> bytes. No link is followed; ``Index\\app.lock``
    (the compatibility lock) is not data."""
    found = {}
    for name in dl.ENTRY_NAMES:
        folder = (index or os.path.join(root, "Index")) if name == "Index" else os.path.join(root, name)
        if not os.path.isdir(folder) or dl.is_link(folder):
            continue
        for top, dirs, files in os.walk(folder):
            # dl.is_link, not os.path.islink: a junction too (os.walk enters one on Python 3.11).
            dirs[:] = [d for d in dirs if not dl.is_link(os.path.join(top, d))]
            for item in files:
                path = os.path.join(top, item)
                rel = os.path.relpath(path, folder).replace(os.sep, "/")
                if dl.is_link(path) or (name == "Index" and rel == "app.lock"):
                    continue
                found[name.replace(os.sep, "/") + "/" + rel] = read(path)
    return found


def leftovers(journal):
    """This move's own files left behind: staging, the note, the manifest."""
    found = [p for p in tree(journal.to) if journal.move_id in p] if os.path.isdir(journal.to) else []
    if os.path.lexists(dm.manifest_path(journal.move_id)):
        found.append(dm.manifest_path(journal.move_id))
    return found


def assert_moved(w, journal, deleted=True, strict=True, files=FILES):
    """The data is at ``journal.to``, the pointer says so, and the move is finished."""
    assert dl.read_pointer() == dl.Pointer(journal.to, journal.dataset_id, journal.new_copy_id,
                                           unprotected=journal.unprotected)
    marker = dl.read_marker(journal.to)
    assert isinstance(marker, dl.Marker) and marker.state == dl.ACTIVE
    assert (marker.dataset_id, marker.copy_id) == (journal.dataset_id, journal.new_copy_id)
    assert data_at(journal.to) == files
    assert not os.path.lexists(dl.journal_path())
    if deleted:
        assert data_at(journal.from_root, w.index) == {}
        assert dl.read_marker(journal.from_root) is None
    else:
        assert data_at(journal.from_root, w.index) == files
        assert dl.read_marker(journal.from_root) == w.marker
    if strict:
        assert leftovers(journal) == []
    assert_base_kept(w)


def assert_as_before(w, journal, files=FILES):
    """Cancelled: the data is where it was, whole, and nothing of this move is left."""
    assert dl.read_pointer() is None
    assert w.source() == files
    assert dl.read_marker(w.root) == w.marker
    assert not os.path.lexists(dl.journal_path())
    assert not os.path.lexists(journal.to), tree(journal.to)
    assert not os.path.lexists(dm.manifest_path(journal.move_id))
    assert_base_kept(w)


def assert_base_kept(w):
    assert read(os.path.join(w.base, dl.UPDATE_FLOOR_FILENAME)) == b'{"sequence": 20}'
    assert read(os.path.join(w.base, dl.STARTUP_LOG_FILENAME)) == b"started"
    assert read(os.path.join(w.base, "logs", "unrelated.txt")) == b"not the data"


def assert_whole(w, journal, files=FILES):
    """At any moment: the copy the pointer names holds every file."""
    pointer = dl.read_pointer()
    if pointer is None or pointer.copy_id == journal.from_copy_id:
        assert w.source() == files
    else:
        assert pointer.copy_id == journal.new_copy_id and pointer.root == journal.to
        assert data_at(journal.to) == files


@pytest.fixture
def world(tmp_path, monkeypatch):
    return World(tmp_path, monkeypatch)


# --------------------------------------------------------------------------- the journal

def test_asking_writes_the_journal_and_nothing_else(world):
    journal = world.ask()
    assert journal.step == dm.ASKED
    assert str(uuid.UUID(journal.move_id)) == journal.move_id
    assert journal.dataset_id == world.marker.dataset_id
    assert journal.from_copy_id == world.marker.copy_id
    assert journal.new_copy_id not in (world.marker.copy_id, journal.move_id)
    assert journal.from_root == world.base and journal.to == world.to and journal.delete_source
    assert [(e.name, e.source, e.target) for e in journal.entries] == [
        (e.name, e.source, os.path.join(world.to, e.name)) for e in world.entries()]
    assert all(isinstance(e.serial, int) for e in journal.entries)
    assert isinstance(journal.to_serial, int)
    assert dl.read_pointer() is None
    assert not os.path.lexists(world.to)
    assert world.source() == FILES


def test_the_journal_reads_back_and_a_damaged_one_is_not_taken_for_none(world):
    assert dm.read_journal() is None
    journal = world.ask()
    assert dm.read_journal() == journal
    write(dl.journal_path(), b"{not json")
    with pytest.raises(dm.JournalBroken):
        dm.read_journal()


# --------------------------------------------------------------------------- a whole move

def test_a_move_copies_checks_switches_and_deletes(world):
    journal = world.ask()
    disk = Disk()
    outcome = world.mover(disk=disk).run()
    assert outcome.result == dm.MOVED and outcome.problem is None
    assert_moved(world, journal)
    assert not os.path.exists(os.path.join(world.to, "Index", "app.lock"))
    assert os.path.isdir(os.path.join(world.to, *EMPTY_FOLDER.split("/")))
    assert not os.path.lexists(os.path.join(world.to, "logs"))        # not part of the data
    assert [step for _i, step in disk.steps] == [dm.COPYING, dm.CHECKED, dm.DELETING, dm.FINISHING]
    assert [path for op, path in disk.events if op == "make_private"] == [world.to]
    locks = [p for p in tree(world.top) if p.endswith(".lock")]
    assert locks == [], "every lock file is gone once the move is done"


def test_a_move_without_deleting_leaves_an_older_copy(world):
    journal = world.ask(delete_source=False)
    assert world.mover().run().result == dm.MOVED
    assert_moved(world, journal, deleted=False)
    status = dl.check_root(dl.Pointer(world.base, world.marker.dataset_id, journal.new_copy_id))
    assert status.state == dl.STALE


def test_a_move_keeps_modification_times(world):
    times = {key: os.stat(where(key, world.root)).st_mtime_ns for key in FILES}
    journal = world.ask()
    assert world.mover().run().result == dm.MOVED
    assert {key: os.stat(where(key, journal.to)).st_mtime_ns for key in FILES} == times


def test_a_drive_without_permissions_is_used_as_the_user_chose(world):
    journal = world.ask(unprotected=True)
    disk = Disk()
    assert world.mover(disk=disk).run().result == dm.MOVED
    assert dl.read_pointer().unprotected
    assert "make_private" not in [op for op, _p in disk.events]
    assert_moved(world, journal)


def test_progress_is_reported_for_each_phase(world):
    world.ask()
    seen = []
    world.mover(progress=lambda phase, done, total: seen.append((phase, done, total))).run()
    size = sum(len(v) for v in FILES.values())
    phases = [p for p, _d, _t in seen]
    assert phases.index(dm.COPYING) < phases.index(dm.CHECKING) < phases.index(dm.DELETING)
    assert (dm.COPYING, size, size) in seen and (dm.CHECKING, size, size) in seen
    assert (dm.DELETING, size, size) in seen


def test_the_window_sets_progress_and_cancel_on_a_mover_already_made(world):
    """desktop/data_move_window.py hooks a mover the start gate made."""
    journal = world.ask()
    mover = world.mover()
    seen = []
    mover.progress = lambda phase, done, total: seen.append(phase)
    mover.cancelled = lambda: dm.COPYING in seen
    outcome = mover.run()
    assert outcome.result == dm.CANCELLED and seen[0] == dm.COPYING
    assert_as_before(world, journal)


def test_forget_removes_the_journal_and_its_manifest_and_nothing_else(world):
    journal = world.ask()
    staging = dm.staging_path(world.to, "Index", journal.move_id)
    os.makedirs(staging)
    write(dm.manifest_path(journal.move_id), b"{}")
    dm.forget(journal)
    assert not os.path.lexists(dl.journal_path()) and not os.path.lexists(dm.manifest_path(journal.move_id))
    assert os.path.isdir(staging) and world.source() == FILES


def test_forget_with_no_journal_read_removes_the_journal_file(world):
    write(dl.journal_path(), b'{"step": ')
    dm.forget(None)
    assert not os.path.lexists(dl.journal_path()) and world.source() == FILES


# --------------------------------------------------------------------------- rule 1, and the check

def test_every_file_is_flushed_before_the_step_checked(world):
    world.ask()
    disk = Disk()
    world.mover(disk=disk).run()
    checked = [i for i, step in disk.steps if step == dm.CHECKED][0]
    flushed = [i for i, (op, path) in enumerate(disk.events) if op == "fsync" and dl.STAGING_SUFFIX in path]
    assert len(flushed) == len(FILES)
    assert max(flushed) < checked


class Wrong:
    """A file being written that loses a byte, or changes one."""

    def __init__(self, handle, how):
        self.handle, self.how = handle, how

    def write(self, data):
        data = bytes(data)
        if self.how == "short":
            data = data[:-1]
        else:
            data = bytes([data[0] ^ 1]) + data[1:]
        return self.handle.write(data)

    def __getattr__(self, name):
        return getattr(self.handle, name)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.handle.close()


@pytest.mark.parametrize("how", ["short", "one byte"])
def test_the_check_catches_a_wrong_copy_and_nothing_moves(world, how):
    class Writing(Disk):
        def create(self, path):
            handle = super().create(path)
            return Wrong(handle, how) if path.endswith("pgp.db") else handle

    journal = world.ask()
    outcome = world.mover(disk=Writing()).run()
    assert outcome.result == dm.CANCELLED
    assert outcome.problem.code == "check" and "pgp.db" in outcome.problem.text
    assert_as_before(world, journal)


def test_cancel_stops_between_chunks_of_a_large_file(world, monkeypatch):
    monkeypatch.setattr(dm, "CHUNK", 1024)
    big = where("data/big.bin", world.root)
    write(big, os.urandom(10 * 1024))
    files = dict(FILES, **{"data/big.bin": read(big)})
    reads = {}

    class Counted:
        def __init__(self, handle, path):
            self.handle, self.path = handle, path

        def read(self, *a):
            reads[self.path] = reads.get(self.path, 0) + 1
            return self.handle.read(*a)

        def __getattr__(self, name):
            return getattr(self.handle, name)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            self.handle.close()

    class Reading(Disk):
        def open_read(self, path):
            return Counted(super().open_read(path), path)

    journal = world.ask()
    outcome = world.mover(disk=Reading(), cancelled=lambda: reads.get(big, 0) >= 2).run()
    assert outcome.result == dm.CANCELLED and outcome.problem is None
    assert reads[big] == 2
    assert_as_before(world, journal, files=files)


def test_a_link_in_the_source_is_refused_before_anything_is_copied(world, tmp_path):
    outside = tmp_path / "outside"
    write(outside / "keep.txt", b"mine")
    link = os.path.join(world.root, "data", "link")
    link_folder(outside, link)
    journal = world.ask()
    disk = Disk()
    outcome = world.mover(disk=disk).run()
    assert outcome.result == dm.CANCELLED
    assert outcome.problem.code == "links" and link in outcome.problem.text
    assert "create" not in [op for op, _p in disk.events]
    assert read(outside / "keep.txt") == b"mine"
    assert_as_before(world, journal)


def test_a_folder_that_cannot_be_read_fails_the_move(world):
    unreadable = os.path.join(world.root, "data", "pgp_data")

    class Listing(Disk):
        def scandir(self, path):
            if str(path) == unreadable:
                raise PermissionError(13, "Access is denied", str(path))
            return super().scandir(path)

    journal = world.ask()
    outcome = world.mover(disk=Listing()).run()
    assert outcome.result == dm.CANCELLED and outcome.problem.code == "failed"
    assert_as_before(world, journal)


@pytest.mark.parametrize("trouble, code", [("room", "room"), ("unwritable", "unwritable"),
                                            ("entries", "unmarked")])
def test_the_target_is_checked_again_before_the_copy(world, trouble, code):
    system = Stub(free=10 if trouble == "room" else 100 * GB, writable=trouble != "unwritable")
    if trouble == "entries":
        write(os.path.join(world.to, "data", "x"), b"someone's")
    journal = world.ask()
    outcome = world.mover(system=system).run()
    assert outcome.result == dm.CANCELLED and outcome.problem.code == code
    assert not os.path.lexists(dl.journal_path())
    assert dl.read_pointer() is None and world.source() == FILES
    if trouble == "entries":
        assert read(os.path.join(world.to, "data", "x")) == b"someone's"
    else:
        assert not os.path.lexists(journal.to)


@pytest.mark.parametrize("emoji", [0, 1])
def test_the_length_is_checked_again_in_windows_units(world, emoji):
    """A staged path of exactly MAX_FILE_PATH characters moves; one emoji in it is a unit more."""
    staged = len(world.to) + 1 + len("Index") + len(dl.STAGING_SUFFIX) + dl.MOVE_ID_LENGTH + 1
    name_length = pick.MAX_FILE_PATH - staged
    assert name_length > 10
    name = "\U0001F600" * emoji + "n" * (name_length - emoji)
    write(os.path.join(world.index, name), b"long")
    world.ask()
    outcome = world.mover().run()
    if emoji:
        assert outcome.result == dm.CANCELLED and outcome.problem.code == "length"
        assert world.source()["Index/" + name] == b"long"
    else:
        assert outcome.result == dm.MOVED


# --------------------------------------------------------------------------- rule 2: the locks

@pytest.mark.parametrize("which", ["base", "source data", "compatibility", "target data"])
def test_a_lock_held_elsewhere_stops_the_move_and_changes_nothing(world, which):
    journal = world.ask()
    if which == "target data":
        os.makedirs(world.to)
    path = {"base": dl.base_lock_path(), "source data": dl.data_lock_path(world.root),
            "compatibility": os.path.join(world.index, "app.lock"),
            "target data": dl.data_lock_path(world.to)}[which]
    held, busy = acquire_lock(path, wait_ms=0)
    assert held is not None
    try:
        before = tree(world.top)
        outcome = world.mover().run()
        assert outcome.result == dm.STOPPED and outcome.problem.code == "busy"
        assert tree(world.top) == before
        assert dm.read_journal() == journal
    finally:
        held.unlock()


def test_a_lock_that_cannot_be_made_refuses_the_move(world):
    journal = world.ask()
    before = tree(world.top)
    outcome = world.mover(locks=dm.Locks(acquire=lambda path: (None, False))).run()
    assert outcome.result == dm.STOPPED and outcome.problem.code == "lock"
    assert tree(world.top) == before
    assert dm.read_journal() == journal


def test_locks_the_caller_holds_are_used_not_taken_again(world):
    journal = world.ask()
    base_lock, _ = acquire_lock(dl.base_lock_path(), wait_ms=0)
    data_lock, _ = acquire_lock(dl.data_lock_path(world.root), wait_ms=0)
    try:
        locks = dm.Locks(held={dl.base_lock_path(): base_lock, dl.data_lock_path(world.root): data_lock})
        assert world.mover(locks=locks).run().result == dm.MOVED
        assert_moved(world, journal)
    finally:
        base_lock.unlock()
        data_lock.unlock()


def test_the_move_holds_every_lock_from_its_first_step_to_its_last(world):
    """As another process would see it, at every step: the source's compatibility lock (an
    11.6.x copy) and data lock until its last data file is deleted; the target's data lock from
    the moment its folder exists."""
    journal = world.ask()
    paths = {"compatibility": os.path.join(world.index, "app.lock"),
             "source data": dl.data_lock_path(world.root), "target data": dl.data_lock_path(world.to)}
    seen = []

    def probe(op, path):
        for name, lock_path in paths.items():
            lock, busy = acquire_lock(lock_path, wait_ms=0)
            if lock is not None:
                lock.unlock()
            seen.append((len(disk.events) - 1, name, busy))

    disk = Disk(probe=probe)
    assert world.mover(disk=disk).run().result == dm.MOVED
    data_files = {where(key, world.root) for key in FILES}
    last_delete = max(i for i, (op, path) in enumerate(disk.events) if op == "remove" and path in data_files)
    first_inside = min(i for i, (op, path) in enumerate(disk.events) if path.startswith(world.to + os.sep))
    for i, name, busy in seen:
        if name in ("compatibility", "source data") and i <= last_delete:
            assert busy, (i, name, disk.events[i])
        if name == "target data" and i >= first_inside:
            assert busy, (i, name, disk.events[i])


# --------------------------------------------------------------------------- rule 4: what is deleted

def crash_after_the_switch(w):
    """A move whose process died just after the pointer was written: the deletion is left to
    a later session."""
    journal = w.ask()
    w.crash(when=before_step(dm.DELETING))
    assert dl.read_pointer().copy_id == journal.new_copy_id
    assert dm.read_journal().step == dm.CHECKED
    return journal


def test_a_later_session_keeps_a_file_with_other_bytes_of_the_same_size_and_time(world):
    journal = crash_after_the_switch(world)
    path = where("Index/config.pkl", world.root)
    st = os.stat(path)
    write(path, bytes([read(path)[0] ^ 1]) + read(path)[1:])
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns))
    outcome = world.mover().run()
    assert outcome.result == dm.MOVED
    assert outcome.kept == [path]
    assert world.source() == {"Index/config.pkl": read(path)}
    assert data_at(journal.to) == FILES


def test_a_later_session_keeps_a_database_with_its_changed_wal_as_one(world):
    crash_after_the_switch(world)
    wal = where("cache/puzzle/puzzles.db-wal", world.root)
    write(wal, b"a puzzle saved by another version")
    outcome = world.mover().run()
    assert outcome.result == dm.MOVED
    db = where("cache/puzzle/puzzles.db", world.root)
    assert sorted(outcome.kept) == sorted([db, wal])
    assert world.source() == {"cache/puzzle/puzzles.db": FILES["cache/puzzle/puzzles.db"],
                              "cache/puzzle/puzzles.db-wal": b"a puzzle saved by another version"}


@pytest.mark.parametrize("damage", ["missing", "shorter", "damaged"])
def test_a_later_session_keeps_a_file_whose_copy_is_not_whole(world, damage):
    journal = crash_after_the_switch(world)
    copy = where("joins_data/joins.db", journal.to)
    if damage == "missing":
        os.remove(copy)
    elif damage == "shorter":
        write(copy, read(copy)[:-1])
    else:
        write(copy, b"x" + read(copy)[1:])
    outcome = world.mover().run()
    assert outcome.result == dm.MOVED
    assert outcome.kept == [where("joins_data/joins.db", world.root)]
    assert world.source() == {"joins_data/joins.db": FILES["joins_data/joins.db"]}


def test_a_deletion_that_cannot_finish_is_retried_and_reports_a_kept_file_once(world):
    crash_after_the_switch(world)
    changed = where("data/pgp_data/pgp.db", world.root)
    write(changed, b"PGP" * 1000)
    held = where("joins_data/joins.db", world.root)
    outcome = world.mover(disk=Disk(fail=lambda op, path: op == "remove" and path == held)).run()
    assert outcome.result == dm.UNFINISHED
    assert outcome.left == [held] and outcome.kept == [changed]
    assert dm.read_journal().step == dm.DELETING
    assert os.path.exists(held)
    again = world.mover().run()
    assert again.result == dm.MOVED
    assert again.kept == [] and again.left == []
    assert not os.path.exists(held)
    assert world.source() == {"data/pgp_data/pgp.db": b"PGP" * 1000}


@pytest.mark.parametrize("call", ["scandir", "lstat"])
def test_a_later_session_that_cannot_read_a_folder_leaves_the_deletion_open(world, call):
    """A folder that cannot be listed (or looked at) is reported as left, and the journal kept:
    the next start deletes what is in it."""
    journal = crash_after_the_switch(world)
    folder = os.path.join(world.root, "data", "pgp_data")

    class Reading(Disk):
        def scandir(self, path):
            if call == "scandir" and str(path) == folder:
                raise PermissionError(13, "Access is denied", str(path))
            return super().scandir(path)

        def lstat(self, path):
            if call == "lstat" and str(path) == folder:
                raise PermissionError(13, "Access is denied", str(path))
            return super().lstat(path)

    outcome = world.mover(disk=Reading()).run()
    assert outcome.result == dm.UNFINISHED
    assert outcome.left == [folder] and outcome.kept == []
    assert dm.read_journal().step == dm.DELETING
    assert world.source() == {"data/pgp_data/pgp.db": FILES["data/pgp_data/pgp.db"]}
    again = world.mover().run()
    assert again.result == dm.MOVED and again.left == []
    assert_moved(world, journal)


def test_in_the_same_session_the_source_is_not_read_again_to_delete_it(world):
    """The check just made, under locks held since, is rule 4's proof: deleting 10 GB does not
    read them a second time."""
    opened = []

    class Reading(Disk):
        def open_read(self, path):
            opened.append((len(self.events), path))
            return super().open_read(path)

    world.ask()
    disk = Reading()
    assert world.mover(disk=disk).run().result == dm.MOVED
    switch = switch_index(disk.events)
    sources = {where(key, world.root) for key in FILES}
    assert [path for i, path in opened if i > switch and path in sources] == []


def test_in_the_same_session_a_file_the_manifest_does_not_list_is_kept(world):
    stray = where("data/stray.txt", world.root)

    def appear(op, path):
        if op == "write_pointer" and not os.path.exists(stray):
            write(stray, b"written while the move ran")

    journal = world.ask()
    assert world.mover(disk=Disk(probe=appear)).run().result == dm.MOVED
    assert world.source() == {"data/stray.txt": b"written while the move ran"}
    assert data_at(journal.to) == FILES


# --------------------------------------------------------------------------- rule 5: identification

def reach(w, step):
    """A move stopped at ``step``, the process dead."""
    journal = w.ask()
    if step == dm.COPYING:
        w.crash(when=lambda op, path, arg: "after" if op == "copystat" else None)
    elif step == dm.DELETING:
        data = {where(key, w.root) for key in FILES}
        w.crash(when=lambda op, path, arg: "after" if op == "remove" and path in data else None)
    assert dm.read_journal().step == step
    return journal


@pytest.mark.parametrize("step", [dm.ASKED, dm.COPYING, dm.DELETING])
@pytest.mark.parametrize("side", ["source", "target"])
def test_another_disk_under_the_same_letter_stops_the_move(world, step, side):
    """R3-02: the letter was given to another disk (with a copy of the same data set, or
    nothing). Continue changes nothing on either, and the message names the folder."""
    reach(world, step)
    folder = world.root if side == "source" else world.to
    journal = dm.read_journal()
    before = tree(world.top)
    outcome = world.mover(disk=Disk(serials={folder: 987654321})).run()
    assert outcome.result == dm.STOPPED and outcome.problem.code == side
    assert folder in outcome.problem.text
    assert tree(world.top) == before
    assert dm.read_journal() == journal


def test_cancel_with_the_target_drive_gone_drops_the_move_and_touches_neither_disk(world):
    """Before the switch the source is the data, so Cancel needs only the journal gone. What
    this move left on a drive it cannot identify stays, and the message names the folder."""
    reach(world, dm.COPYING)
    before = {k: v for k, v in tree(world.top).items() if not k.startswith("local")}
    outcome = world.mover(disk=Disk(serials={world.to: None})).cancel()
    assert outcome.result == dm.CANCELLED and outcome.problem.code == "target"
    assert world.to in outcome.problem.text
    assert not os.path.lexists(dl.journal_path())
    assert {k: v for k, v in tree(world.top).items() if not k.startswith("local")} == before
    assert dl.read_pointer() is None and world.source() == FILES


def test_cancel_cleans_the_target_whatever_disk_holds_the_source(world):
    journal = reach(world, dm.COPYING)
    outcome = world.mover(disk=Disk(serials={world.root: 987654321})).cancel()
    assert outcome.result == dm.CANCELLED and outcome.problem is None
    assert_as_before(world, journal)


def test_another_copy_of_the_data_set_at_the_source_stops_the_move(world):
    reach(world, dm.COPYING)
    other = dl.Marker(world.marker.dataset_id, dl.new_id(), world.marker.created)
    dl.write_marker(world.root, other)
    before = tree(world.top)
    outcome = world.mover().run()
    assert outcome.result == dm.STOPPED and outcome.problem.code == "source"
    assert tree(world.top) == before


def test_a_pointer_that_names_neither_copy_stops_the_move(world):
    reach(world, dm.COPYING)
    dl.write_pointer(dl.Pointer(world.d, world.marker.dataset_id, dl.new_id()))
    before = tree(world.top)
    outcome = world.mover().run()
    assert outcome.result == dm.STOPPED and outcome.problem.code == "pointer"
    assert tree(world.top) == before


# --------------------------------------------------------------------------- every crash and failure

def clean_events(top, monkeypatch, **ask):
    w = World(top, monkeypatch)
    w.ask(**ask)
    disk = Disk()
    assert w.mover(disk=disk).run().result == dm.MOVED
    return disk.events


def switch_index(events):
    return [op for op, _p in events].index("write_pointer")


@pytest.mark.parametrize("delete_source", [True, False])
def test_a_crash_at_any_point_then_continue_ends_with_the_data_moved(tmp_path, monkeypatch, delete_source):
    events = clean_events(tmp_path / "clean", monkeypatch, delete_source=delete_source)
    for i in range(len(events)):
        w = World(tmp_path / f"run{i}", monkeypatch)
        journal = w.ask(delete_source=delete_source)
        w.crash(at=i)
        assert_whole(w, journal)
        if os.path.lexists(dl.journal_path()):
            outcome = w.mover().run()
            assert outcome.result == dm.MOVED, (i, events[i], outcome)
        assert_moved(w, journal, deleted=delete_source)


def test_a_crash_before_the_switch_then_cancel_leaves_everything_as_it_was(tmp_path, monkeypatch):
    events = clean_events(tmp_path / "clean", monkeypatch)
    switch = switch_index(events)
    for i in range(switch + 1):
        w = World(tmp_path / f"run{i}", monkeypatch)
        journal = w.ask()
        w.crash(at=i)
        mover = w.mover()
        assert mover.can_cancel(), (i, events[i])
        outcome = mover.cancel()
        assert outcome.result == dm.CANCELLED, (i, events[i], outcome)
        assert_as_before(w, journal)


def test_after_the_switch_there_is_no_cancel(tmp_path, monkeypatch):
    events = clean_events(tmp_path / "clean", monkeypatch)
    switch = switch_index(events)
    for i in range(switch + 1, len(events) - 1):
        w = World(tmp_path / f"run{i}", monkeypatch)
        journal = w.ask()
        w.crash(at=i)
        if not os.path.lexists(dl.journal_path()):
            continue
        mover = w.mover()
        assert not mover.can_cancel(), (i, events[i])
        before = tree(w.top)
        outcome = mover.cancel()
        assert outcome.result == dm.STOPPED and outcome.problem.code == "moved"
        assert tree(w.top) == before
        assert_whole(w, journal)


def test_a_failure_at_any_point_is_undone_before_the_switch_and_finished_after(tmp_path, monkeypatch):
    events = clean_events(tmp_path / "clean", monkeypatch)
    switch = switch_index(events)
    for i in range(len(events)):
        w = World(tmp_path / f"run{i}", monkeypatch)
        journal = w.ask()
        disk = Disk(at=i, error=OSError)
        outcome = w.mover(disk=disk).run()
        if i <= switch:
            assert outcome.result == dm.CANCELLED, (i, events[i], outcome)
            assert outcome.problem.code == "failed" and disk.events[i][1] in outcome.problem.text
            assert_as_before(w, journal)
            continue
        assert outcome.result in (dm.MOVED, dm.UNFINISHED), (i, events[i], outcome)
        assert_whole(w, journal)
        if os.path.lexists(dl.journal_path()):
            assert w.mover().run().result == dm.MOVED, (i, events[i])
        assert_moved(w, journal, strict=False)


def test_an_undo_that_fails_leaves_the_journal_for_the_next_start(world):
    journal = world.ask()
    staging = dm.staging_path(world.to, "data", journal.move_id)

    def fail(op, path):
        return (op == "copystat" and path.endswith("pgp.db")) or (op == "rmdir" and path == staging)

    outcome = world.mover(disk=Disk(fail=fail)).run()
    assert outcome.result == dm.FAILED
    assert dm.read_journal().step == dm.COPYING and dl.read_pointer() is None
    assert world.source() == FILES
    outcome = world.mover().cancel()
    assert outcome.result == dm.CANCELLED
    assert_as_before(world, journal)


def test_cancel_at_asked_from_a_legacy_install_leaves_the_legacy_index_in_use(tmp_path, monkeypatch):
    w = World(tmp_path, monkeypatch, legacy=True)
    journal = w.ask()
    outcome = w.mover().cancel()
    assert outcome.result == dm.CANCELLED
    assert_as_before(w, journal)
    assert os.path.isdir(w.index) and w.index.endswith("Genizah_Tantivy_Index")


# --------------------------------------------------------------------------- Continue at "checked"

def crash_before_renaming(w):
    journal = w.ask()
    w.crash(when=lambda op, path, arg: "before" if op == "rename" else None)
    assert dm.read_journal().step == dm.CHECKED and dl.read_pointer() is None
    return journal


def test_continue_at_checked_copies_again_a_staged_file_changed_on_disk(world):
    journal = crash_before_renaming(world)
    staged = os.path.join(dm.staging_path(world.to, "data", journal.move_id), "pgp_data", "pgp.db")
    write(staged, b"lost a write")
    assert world.mover().run().result == dm.MOVED
    assert_moved(world, journal)


def test_continue_at_checked_copies_again_after_the_source_changed(world):
    """Between sessions an 11.6.x copy, which knows no locks of this version, saved a list."""
    journal = crash_before_renaming(world)
    path = where("data/lists/lists.db", world.root)
    write(path, b"a list saved meanwhile")
    files = dict(FILES, **{"data/lists/lists.db": b"a list saved meanwhile"})
    assert world.mover().run().result == dm.MOVED
    assert_moved(world, journal, files=files)


def crash_after_renaming(w, count):
    journal = w.ask()
    renamed = []

    def when(op, path, arg):
        if op == "rename":
            renamed.append(path)
            if len(renamed) == count:
                return "after"
        return None

    w.crash(when=when)
    return journal


def test_continue_at_checked_stops_on_a_final_named_folder_that_changed(world):
    journal = crash_after_renaming(world, 1)
    write(os.path.join(world.to, "Index", "config.pkl"), b"changed")
    before = tree(world.top)
    outcome = world.mover().run()
    assert outcome.result == dm.STOPPED and outcome.problem.code == "changed"
    assert os.path.join(world.to, "Index") in outcome.problem.text
    assert tree(world.top) == before
    outcome = world.mover().cancel()
    assert outcome.result == dm.CANCELLED
    assert outcome.kept_folders == [os.path.join(world.to, "Index")]
    assert world.source() == FILES and dl.read_pointer() is None
    assert leftovers(journal) == []


def test_cancel_keeps_final_named_folders_it_cannot_attribute_or_that_changed(world):
    """R3-03: an Index made by another launch (another file id) and a data folder whose files
    changed are kept and reported; this move's own unchanged folders are removed."""
    journal = crash_after_renaming(world, 2)
    index = os.path.join(world.to, "Index")
    shutil.copytree(index, index + ".other")
    os.rename(index, os.path.join(world.top, "kept-aside"))
    os.rename(index + ".other", index)
    write(os.path.join(world.to, "data", "pgp_data", "pgp.db"), b"saved after the move stopped")
    outcome = world.mover().cancel()
    assert outcome.result == dm.CANCELLED
    assert sorted(outcome.kept_folders) == sorted([index, os.path.join(world.to, "data")])
    assert leftovers(journal) == []
    assert sorted(os.listdir(world.to)) == ["Index", "data"]
    assert world.source() == FILES and dl.read_pointer() is None
    assert not os.path.lexists(dl.journal_path())


def test_cancel_removes_this_moves_own_unchanged_final_named_folders(world):
    journal = crash_after_renaming(world, 4)
    outcome = world.mover().cancel()
    assert outcome.result == dm.CANCELLED and outcome.kept_folders == []
    assert_as_before(world, journal)


def test_another_moves_staging_is_never_removed(world):
    other = os.path.join(world.to, "Index" + dl.STAGING_SUFFIX + dl.new_id())
    write(os.path.join(other, "x.bin"), b"another move's")
    journal = world.ask()
    world.crash(when=lambda op, path, arg: "after" if op == "copystat" else None)
    assert world.mover().cancel().result == dm.CANCELLED
    assert read(os.path.join(other, "x.bin")) == b"another move's"
    journal = world.ask()
    assert world.mover().run().result == dm.MOVED
    assert read(os.path.join(other, "x.bin")) == b"another move's"
    assert data_at(journal.to) == FILES


# --------------------------------------------------------------------------- a legacy install

def test_a_legacy_install_moves_whole(tmp_path, monkeypatch):
    w = World(tmp_path, monkeypatch, legacy=True)
    for key in ("data/lists/real.db", "cache/puzzle/real.db"):
        db = sqlite3.connect(where(key, w.root))
        db.execute("create table t (v text)")
        db.execute("insert into t values ('saved')")
        db.commit()
        db.close()
    files = w.source()
    journal = w.ask()
    assert w.mover().run().result == dm.MOVED
    assert_moved(w, journal, files=files)
    assert os.path.isfile(os.path.join(w.to, "Index", "meta.json"))
    assert not os.path.lexists(os.path.join(w.to, "Genizah_Tantivy_Index"))
    assert not os.path.lexists(w.index)
    for key in ("data/lists/real.db", "cache/puzzle/real.db"):
        db = sqlite3.connect(where(key, w.to))
        assert db.execute("select v from t").fetchall() == [("saved",)]
        db.close()
    assert not os.path.lexists(os.path.join(w.to, "logs"))


# --------------------------------------------------------------------------- two moves

def test_two_moves_with_a_puzzle_saved_between_them(tmp_path, monkeypatch):
    w = World(tmp_path, monkeypatch)
    first = w.ask(delete_source=False)
    assert w.mover().run().result == dm.MOVED
    w.adopt(first)
    write(where("cache/puzzle/puzzles.db", w.root), b"a puzzle saved on D")
    e = os.path.join(str(tmp_path), "E", dl.APP_FOLDER)
    second = w.ask(to=e)
    assert w.mover().run().result == dm.MOVED
    files = dict(FILES, **{"cache/puzzle/puzzles.db": b"a puzzle saved on D"})
    assert data_at(e) == files
    pointer = dl.read_pointer()
    assert pointer.root == e and pointer.copy_id == second.new_copy_id
    assert not os.path.lexists(first.to), "the copy on D was deleted, its folder too"
    assert data_at(w.base) == FILES, "the copy kept on C: after the first move is untouched"
    assert dl.check_root(dl.Pointer(w.base, pointer.dataset_id, pointer.copy_id)).state == dl.STALE


def test_moving_back_to_the_base_folder(tmp_path, monkeypatch):
    w = World(tmp_path, monkeypatch)
    first = w.ask()
    assert w.mover().run().result == dm.MOVED
    w.adopt(first)
    second = w.ask(to=w.base)
    assert w.mover().run().result == dm.MOVED
    assert data_at(w.base) == FILES
    assert dl.read_pointer().root == w.base
    assert not os.path.lexists(first.to)
    assert_base_kept(w)
    assert leftovers(second) == []


def test_a_lock_file_that_cannot_be_deleted_does_not_hold_the_move_open(tmp_path, monkeypatch):
    """R3-07: a move from a custom root ends with its data gone and its root removed if empty;
    a lock file that stays (as when an antivirus holds it) is left and logged, not retried."""
    w = World(tmp_path, monkeypatch)
    first = w.ask()
    assert w.mover().run().result == dm.MOVED
    w.adopt(first)

    class Stuck:
        """A lock whose file stays when it is released."""

        def __init__(self, path):
            self.path = path
            open(path, "a").close()

        def unlock(self):
            pass

    e = os.path.join(str(tmp_path), "E", dl.APP_FOLDER)
    second = w.ask(to=e)
    disk = Disk(fail=lambda op, path: op == "remove" and path.endswith(".lock"))
    outcome = w.mover(disk=disk, locks=dm.Locks(acquire=lambda path: (Stuck(path), False))).run()
    assert outcome.result == dm.MOVED
    assert not os.path.lexists(dl.journal_path())
    assert data_at(first.to) == {} and dl.read_marker(first.to) is None
    assert sorted(os.listdir(first.to)) == [dl.DATA_LOCK_FILENAME, "Index"]
    assert os.listdir(os.path.join(first.to, "Index")) == ["app.lock"]
    assert data_at(second.to) == FILES


# --------------------------------------------------------------------------- the older copy deleted first

OLD = {"Index/old.bin": b"an older index", "data/x.db": b"an older list"}


def with_an_older_copy(w):
    older = dl.Marker(w.marker.dataset_id, dl.new_id(), "2026-01-01T00:00:00+00:00")
    lay_out(w.to, os.path.join(w.to, "Index"), OLD)
    dl.write_marker(w.to, older)
    write(os.path.join(w.to, "notes.txt"), b"the user's own")
    return older


def test_delete_the_older_copy_then_move(world):
    older = with_an_older_copy(world)
    journal = world.ask(found=older)
    assert journal.found_copy_id == older.copy_id
    outcome = world.mover().run()
    assert outcome.result == dm.MOVED
    assert_moved(world, journal)
    assert read(os.path.join(world.to, "notes.txt")) == b"the user's own"


def retiring(w, older):
    journal = w.ask(found=older)
    w.crash(when=lambda op, path, arg: "after" if op == "write_marker" and arg.state == dl.RETIRING else None)
    assert dl.read_marker(w.to).state == dl.RETIRING
    return journal


def test_an_older_copy_being_deleted_is_never_offered_and_the_deletion_resumes(world):
    """R3-08."""
    older = with_an_older_copy(world)
    journal = retiring(world, older)
    assert dl.check_root(dl.Pointer(world.to, older.dataset_id, older.copy_id)).state == dl.OTHER
    check = pick.check(world.to, entries=world.entries(), root=world.root, current=world.marker,
                       system=Stub())
    assert "retiring" in [p.code for p in check.refused]
    assert dm.read_journal().step == dm.RETIRING
    assert world.mover().run().result == dm.MOVED
    assert_moved(world, journal)


def test_cancel_while_the_older_copy_is_deleted_finishes_the_deletion_and_moves_nothing(world):
    older = with_an_older_copy(world)
    journal = retiring(world, older)
    assert world.mover().can_cancel()
    outcome = world.mover().cancel()
    assert outcome.result == dm.CANCELLED
    assert data_at(world.to) == {} and dl.read_marker(world.to) is None
    assert read(os.path.join(world.to, "notes.txt")) == b"the user's own"
    assert dl.read_pointer() is None and world.source() == FILES
    assert not os.path.lexists(dl.journal_path())
    assert leftovers(journal) == []


def test_an_older_copy_with_a_folder_that_cannot_be_read_is_not_half_forgotten(world):
    """Nothing of it is deleted, its marker stays, and the next start deletes it."""
    older = with_an_older_copy(world)
    journal = world.ask(found=older)
    folder = os.path.join(world.to, "data")

    class Listing(Disk):
        def scandir(self, path):
            if str(path) == folder:
                raise PermissionError(13, "Access is denied", str(path))
            return super().scandir(path)

    outcome = world.mover(disk=Listing()).run()
    assert outcome.result == dm.FAILED and outcome.problem.code == "failed"
    assert dm.read_journal().step == dm.RETIRING
    assert dl.read_marker(world.to).state == dl.RETIRING
    assert data_at(world.to) == OLD
    assert dl.read_pointer() is None and world.source() == FILES
    assert world.mover().run().result == dm.MOVED
    assert_moved(world, journal)


def test_the_older_copy_is_deleted_only_under_its_own_locks(world):
    older = with_an_older_copy(world)
    journal = world.ask(found=older)
    held, _ = acquire_lock(os.path.join(world.to, "Index", "app.lock"), wait_ms=0)
    try:
        before = tree(world.top)
        outcome = world.mover().run()
        assert outcome.result == dm.STOPPED and outcome.problem.code == "busy"
        assert tree(world.top) == before
        assert dm.read_journal() == journal
    finally:
        held.unlock()


def test_an_older_copy_replaced_by_another_stops_the_deletion(world):
    older = with_an_older_copy(world)
    world.ask(found=older)
    dl.write_marker(world.to, dl.new_marker(world.marker.dataset_id))
    before = tree(world.top)
    outcome = world.mover().run()
    assert outcome.result == dm.STOPPED and outcome.problem.code == "target"
    assert tree(world.top) == before


# --------------------------------------------------------------------------- the base folder and links

def test_the_deletion_never_goes_through_a_link(world, tmp_path):
    """Even where rule 4 would allow it: the active copy holds the same bytes at the same place."""
    journal = crash_after_the_switch(world)
    outside = tmp_path / "outside"
    write(outside / "keep.txt", b"mine")
    link_folder(outside, os.path.join(world.root, "data", "link"))
    write(os.path.join(journal.to, "data", "link", "keep.txt"), b"mine")
    assert world.mover().run().result == dm.MOVED
    assert read(outside / "keep.txt") == b"mine"
    assert_base_kept(world)


def test_no_lock_file_is_ever_inside_a_copied_entry(world):
    journal = world.ask()
    seen = []

    def look(op, path):
        if op in ("create", "mkdir") and path.endswith(".lock"):
            seen.append(path)

    assert world.mover(disk=Disk(probe=look)).run().result == dm.MOVED
    assert seen == []
    assert dl.data_lock_path(journal.to) == os.path.join(journal.to, dl.DATA_LOCK_FILENAME)
