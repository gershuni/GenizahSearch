# -*- coding: utf-8 -*-
"""Moving the research data to another folder: the engine, with no window (plan section 3.8).

A move always copies, then deletes. Five rules govern every step and every recovery:

1. **The copy never changes the source.** It only reads it.
2. **Nobody else writes while the move runs.** From its first step to its last the move holds the
   base lock, the source's data and compatibility locks and the destination's data lock
   (:class:`Locks`).
3. **The switch is one atomic write of the pointer.** Before it the old copy is the data; after
   it, the new one.
4. **Only redundant bytes are deleted.** A source file is deleted only when the active copy holds
   the same bytes at the same place. A SQLite database and its ``-wal``, ``-shm`` and
   ``-journal`` files are one unit: deleted together, or all kept.
5. **Recovery acts only on what it can attribute to this move, on the disks this move used.** The
   source is known by its marker's ``copy_id`` and its volumes' serial numbers, the target by its
   volume's serial number and this move's staging note. If either does not match, the move stops
   and changes nothing.

The journal (``<base>\\move.json``) is written when the move is asked for; the move itself runs at
the next start, in the start gate, before anything opens the data. Its steps:

- ``asked``: (with an older copy to delete first: ``retiring`` while it is deleted) then the target
  is created and locked and checked again;
- ``copying``: the staging note ``<to>\\.moving-<move_id>.txt``, then each entry copied into
  ``<to>\\<entry>.moving-<move_id>`` (8 MiB chunks, a sha256 of each, flushed to the disk, mtimes
  kept), then every copy read back and compared, and the manifest written
  (``<base>\\moves\\<move_id>.manifest``);
- ``checked``: each staging folder renamed to its final name, the marker written, then the
  switch: the pointer names the new copy;
- ``deleting``: the old copy deleted (only with ``delete_source``);
- ``finishing``: the old marker and lock file, the note, the manifest and the journal removed.

Before the switch, Cancel or a failure undoes the move (:meth:`Mover.cancel`); after it there is
no Cancel. A crash at any point is resumed from the journal by :meth:`Mover.run` (Continue).

Every file-system call goes through one seam, :class:`Disk`, so tests can fail any one of them.
This module has no window: the start gate (desktop/data_location_gate.py) runs a move in
desktop/data_move_window.py, which sets ``Mover.progress`` and ``Mover.cancelled``. :func:`forget`
drops a journal the gate cannot read or attribute, and deletes nothing else.
"""
from __future__ import annotations

import errno
import hashlib
import json
import logging
import os
import shutil
import stat
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional, Sequence, Tuple

from desktop import data_location_pick as pick
from desktop.data_wording import ltr
from desktop.single_instance import acquire_lock
from genizah_core import tr
from shared import data_location as dl

logger = logging.getLogger("genizah." + __name__)

FORMAT = 1
#: The copy reads and writes this much at a time, and checks for Cancel in between.
CHUNK = 8 * 1024 * 1024

# The journal's steps.
ASKED = "asked"
RETIRING = "retiring"
COPYING = "copying"
CHECKED = "checked"
DELETING = "deleting"
FINISHING = "finishing"
STEPS = (ASKED, RETIRING, COPYING, CHECKED, DELETING, FINISHING)

# What progress reports, besides COPYING, DELETING and RETIRING.
CHECKING = "checking"

# How a run ends.
MOVED = "moved"            # the data is in the new folder; the move is finished
UNFINISHED = "unfinished"  # the data is in the new folder; deleting the old copy is not finished
CANCELLED = "cancelled"    # the data is where it was; nothing of this move is left
FAILED = "failed"          # the data is where it was; undoing the move did not finish
STOPPED = "stopped"        # nothing was changed (another disk, a lock, a changed folder)

#: The compatibility lock, ``Index\\app.lock`` (desktop/single_instance.py): never copied.
COMPAT_LOCK = "app.lock"
#: The files that belong to a SQLite database ``x``: ``x-wal``, ``x-shm``, ``x-journal``.
SQLITE_SIDES = ("-wal", "-shm", "-journal")
_REPARSE = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)


# --------------------------------------------------------------------------- where things are

def staging_path(to: str, name: str, move_id: str) -> str:
    """Where entry ``name`` is copied before it gets its final name."""
    return os.path.join(to, name + dl.STAGING_SUFFIX + move_id)


def note_path(to: str, move_id: str) -> str:
    """The staging note: which move made the staging folders in ``to``, and their file ids."""
    return os.path.join(to, dl.STAGING_SUFFIX + move_id + ".txt")


def manifest_path(move_id: str) -> str:
    """Each copied file's path, size, mtime and sha256, kept at the base until the move ends."""
    return os.path.join(dl.base_dir(), "moves", move_id + ".manifest")


def _is_link(st: os.stat_result) -> bool:
    return stat.S_ISLNK(st.st_mode) or bool(getattr(st, "st_file_attributes", 0) & _REPARSE)


def _skip(entry) -> Tuple[str, ...]:
    """What is not data in an entry: the compatibility lock at the top of ``Index``."""
    return (COMPAT_LOCK,) if entry.name == "Index" else ()


def _posix(rel: str) -> str:
    return rel.replace(os.sep, "/")


def _native(rel: str) -> str:
    return os.path.join(*rel.split("/"))


# --------------------------------------------------------------------------- the seam

class Disk:
    """Every call the move makes on the disks. Tests replace it, to fail any one of them."""

    # Reading.
    def scandir(self, path: str) -> List[os.DirEntry]:
        with os.scandir(path) as items:
            return sorted(items, key=lambda item: item.name)

    def lstat(self, path: str) -> os.stat_result:
        return os.lstat(path)

    def open_read(self, path: str):
        return open(path, "rb")

    def volume_serial(self, path: str) -> Optional[int]:
        """The serial number of the volume ``path`` is on (``path`` or the nearest folder above it
        that exists); ``None`` when there is none (a drive not connected). On Windows,
        ``st_dev`` is the volume's serial number."""
        try:
            return os.stat(pick._existing(path)).st_dev
        except OSError:
            return None

    def file_id(self, path: str) -> Optional[int]:
        """The file id of a folder (``st_ino``; on Windows the file index), which a rename on its
        volume keeps: how a final-named folder is known as this move's. ``None`` for a link."""
        try:
            st = os.lstat(path)
        except OSError:
            return None
        return None if _is_link(st) else (st.st_ino or None)

    # Changing.
    def makedirs(self, path: str) -> None:
        os.makedirs(path, exist_ok=True)

    def mkdir(self, path: str) -> None:
        os.mkdir(path)

    def create(self, path: str):
        """A new file; never one that is there already."""
        return open(path, "xb")

    def fsync(self, handle) -> None:
        handle.flush()
        os.fsync(handle.fileno())

    def copystat(self, src: str, dst: str) -> None:
        shutil.copystat(src, dst, follow_symlinks=False)

    def rename(self, src: str, dst: str) -> None:
        """Rename, never over something (on Linux a folder could replace an empty one)."""
        if os.path.lexists(dst):
            raise FileExistsError(errno.EEXIST, "already there", dst)
        os.rename(src, dst)

    def remove(self, path: str) -> None:
        try:
            os.remove(path)
        except PermissionError:
            if os.name != "nt":
                raise
            os.chmod(path, stat.S_IWRITE)        # a read-only file, as the copy kept it
            os.remove(path)

    def rmdir(self, path: str) -> None:
        os.rmdir(path)

    def write_file(self, path: str, data: bytes) -> None:
        """Atomic, and flushed to the disk: the journal, the note, the manifest."""
        dl.write_atomic(path, data)

    def write_marker(self, folder: str, marker: dl.Marker) -> None:
        dl.write_marker(folder, marker)

    def write_pointer(self, pointer: dl.Pointer) -> None:
        dl.write_pointer(pointer)

    def make_private(self, folder: str) -> None:
        dl.make_private(folder)


# --------------------------------------------------------------------------- refusals

class Refused(Exception):
    """A reason the move cannot go on, with a code and the sentence that says why."""

    def __init__(self, code: str, text: str):
        super().__init__(text)
        self.code, self.text = code, text

    @property
    def problem(self) -> pick.Problem:
        return pick.Problem(self.code, self.text)


class Busy(Refused):
    """A lock is held elsewhere, or cannot be made: nothing was changed."""


class Stop(Refused):
    """Something this move cannot attribute to itself: nothing was changed."""


class Cancelled(Exception):
    """The user cancelled."""


class JournalBroken(Exception):
    """``move.json`` is there but cannot be read. Never taken for "no move"."""


def _folder_text(code: str, folder: str) -> str:
    shown = ltr(folder)
    if code == "source":
        return tr("{folder} is not the folder the data was being moved from, or it cannot be reached. "
                  "Nothing was changed.").format(folder=shown)
    if code == "target":
        return tr("{folder} is not the folder the data was being moved to, or it cannot be reached. "
                  "Nothing was changed.").format(folder=shown)
    if code == "changed":
        return tr("{folder} has changed since the data was copied there. Nothing was changed.").format(
            folder=shown)
    raise ValueError(code)


def _links_text(links: Sequence[str]) -> str:
    return tr("The data's folders hold junctions or links, which cannot be moved: {paths}").format(
        paths=", ".join(ltr(p) for p in links[:10]))


def _failed(error: BaseException) -> pick.Problem:
    if isinstance(error, OSError) and error.strerror:
        why = f"{error.strerror}: {error.filename}" if error.filename else error.strerror
    else:
        why = str(error)
    return pick.Problem("failed", tr("The move stopped: {error}").format(error=ltr(why)))


# --------------------------------------------------------------------------- the locks

def _key(path: str) -> str:
    return os.path.normcase(os.path.abspath(path))


class Locks:
    """The locks of rule 2. ``held``: path -> lock, those the caller (the start gate) holds
    already; ``acquire(path)`` -> ``(lock, held_elsewhere)``, as ``acquire_lock`` without
    waiting."""

    def __init__(self, held: Optional[Dict[str, object]] = None,
                 acquire: Optional[Callable[[str], Tuple[object, bool]]] = None):
        self._held = {_key(p): lock for p, lock in (held or {}).items()}
        self._taken: Dict[str, object] = {}
        self._acquire = acquire or (lambda path: acquire_lock(path, wait_ms=0))

    def holds(self, path: str) -> bool:
        return _key(path) in self._held or _key(path) in self._taken

    def take(self, path: str) -> None:
        if self.holds(path):
            return
        lock, busy = self._acquire(path)
        if lock is None:
            folder = ltr(os.path.dirname(path))
            if busy:
                raise Busy("busy", tr("Another copy of the program is using {folder}. Close it, then try "
                                      "again.").format(folder=folder))
            raise Busy("lock", tr("The program cannot make its lock file in {folder}.").format(folder=folder))
        self._taken[_key(path)] = lock

    def release(self, path: str) -> None:
        key = _key(path)
        lock = self._taken.pop(key, None) or self._held.pop(key, None)
        if lock is not None:
            lock.unlock()

    def release_all(self) -> None:
        """The locks this move took. Those its caller held stay with the caller."""
        for key in reversed(list(self._taken)):
            self._taken.pop(key).unlock()


# --------------------------------------------------------------------------- the journal

@dataclass(frozen=True)
class JournalEntry:
    """One entry of the inventory: its name, where it is, where it goes, and the serial number
    of the volume it is on."""

    name: str
    source: str
    target: str
    serial: Optional[int]


@dataclass
class Journal:
    move_id: str
    dataset_id: str
    from_root: str
    from_copy_id: str
    new_copy_id: str
    to: str
    to_serial: Optional[int]
    entries: List[JournalEntry]
    delete_source: bool
    unprotected: bool = False
    #: An older copy of this data set at ``to``, deleted before the move (section 3.7).
    found_copy_id: Optional[str] = None
    step: str = ASKED
    #: Source files kept because they differ (rule 4), already reported: each is reported once.
    reported: List[str] = field(default_factory=list)
    #: Asked for from the first-run window before anything was downloaded: its window shows only
    #: if it takes a while, and a move that ends well is not told (``data_move_ask.ask``).
    quiet: bool = False

    def to_bytes(self) -> bytes:
        return json.dumps({"format": FORMAT, **asdict(self)}, ensure_ascii=False, indent=1).encode("utf-8")

    @classmethod
    def from_bytes(cls, raw: bytes) -> "Journal":
        try:
            fields = json.loads(raw.decode("utf-8"))
            if not isinstance(fields, dict) or fields.pop("format", None) != FORMAT:
                raise ValueError("not a journal of this format")
            fields["entries"] = [JournalEntry(**e) for e in fields["entries"]]
            journal = cls(**fields)
        except (ValueError, TypeError, KeyError, UnicodeDecodeError) as e:
            raise JournalBroken(str(e)) from None
        ids = (journal.move_id, journal.dataset_id, journal.from_copy_id, journal.new_copy_id)
        if journal.step not in STEPS or not all(dl._valid_id(i) for i in ids) or not journal.entries:
            raise JournalBroken("its fields are not those of a move")
        return journal


def new_journal(*, entries: Sequence[dl.Entry], from_root: str, current: dl.Marker, to: str,
                delete_source: bool, unprotected: bool = False, found: Optional[dl.Marker] = None,
                quiet: bool = False, disk: Optional[Disk] = None) -> Journal:
    """The journal of a move asked for now: ``entries`` (``owned_entries``) from ``from_root``,
    whose marker is ``current``, to the folder ``to`` (checked by ``data_location_pick``).
    ``found``: an older copy of this data set at ``to``, to delete first. ``quiet``: see
    :attr:`Journal.quiet`."""
    disk = disk or Disk()
    if found is not None and found.dataset_id != current.dataset_id:
        raise ValueError("only an older copy of this data set is deleted before a move")
    to = os.path.abspath(to)
    return Journal(
        move_id=dl.new_id(), dataset_id=current.dataset_id, from_root=os.path.abspath(from_root),
        from_copy_id=current.copy_id, new_copy_id=dl.new_id(), to=to, to_serial=disk.volume_serial(to),
        entries=[JournalEntry(e.name, os.path.abspath(e.source), os.path.join(to, e.name),
                              disk.volume_serial(e.source)) for e in entries],
        delete_source=delete_source, unprotected=unprotected,
        found_copy_id=found.copy_id if found is not None else None, quiet=quiet)


def write_journal(journal: Journal, disk: Optional[Disk] = None) -> None:
    """Ask for the move: the caller holds the base lock, and restarts the program."""
    (disk or Disk()).write_file(dl.journal_path(), journal.to_bytes())


def read_journal() -> Optional[Journal]:
    """The move asked for, under way or finishing; ``None`` when there is none."""
    try:
        with open(dl.journal_path(), "rb") as handle:
            raw = handle.read()
    except FileNotFoundError:
        return None
    except OSError as e:
        raise JournalBroken(f"cannot be read: {e}") from None
    return Journal.from_bytes(raw)


def forget(journal: Optional[Journal], disk: Optional[Disk] = None) -> None:
    """Forget a move: remove its journal and its manifest, and nothing else. For a journal that
    cannot be read (``journal`` is ``None``) or one the pointer does not match: what the move
    may have copied stays where it is, and the pointer decides where the data is. The caller
    holds the base lock."""
    disk = disk or Disk()
    if journal is not None:
        manifest = manifest_path(journal.move_id)
        if os.path.lexists(manifest):
            disk.remove(manifest)
    if os.path.lexists(dl.journal_path()):
        disk.remove(dl.journal_path())
    logger.info("Forgot the move %s", journal.move_id if journal is not None else "(unreadable)")


# --------------------------------------------------------------------------- what a run ends with

@dataclass
class Outcome:
    result: str
    problem: Optional[pick.Problem] = None
    #: Source files kept because the active copy does not hold the same bytes (rule 4), reported
    #: for the first time.
    kept: List[str] = field(default_factory=list)
    #: Source files that could not be deleted (an antivirus holding one), and folders that
    #: could not be read to delete what is in them: retried at each start.
    left: List[str] = field(default_factory=list)
    #: Folders at the target that Cancel kept: they may hold work saved after the move stopped.
    kept_folders: List[str] = field(default_factory=list)


# The files of one entry: relative path (with "/") -> (size, mtime_ns, sha256).
Files = Dict[str, Tuple[int, int, str]]


# --------------------------------------------------------------------------- the move

class Mover:
    """Runs (Continue) or cancels the move ``journal`` describes. The caller is the start gate,
    in a process that has not opened the data; it restarts the program afterwards."""

    def __init__(self, journal: Journal, *, disk: Optional[Disk] = None,
                 system: Optional[pick.System] = None, locks: Optional[Locks] = None,
                 progress: Optional[Callable[[str, int, int], None]] = None,
                 cancelled: Optional[Callable[[], bool]] = None):
        self.journal = journal
        self.disk = disk or Disk()
        self.system = system or pick.system()
        self.locks = locks or Locks()
        #: ``(phase, done, total)``, called from the thread that runs the move. The window
        #: (desktop/data_move_window.py) sets this and ``cancelled`` on a mover already made.
        self.progress = progress or (lambda phase, done, total: None)
        #: Asked between chunks of the copy and the check: ``True`` stops the move (Cancel).
        self.cancelled = cancelled or (lambda: False)
        self._sums: Dict[str, Files] = {}
        self._checked_here = False        # the check ran in this session, under its locks
        self._kept: List[str] = []
        self._left: List[str] = []
        self._kept_folders: List[str] = []

    # ------------------------------------------------------------------ the public answers

    def side(self) -> Optional[str]:
        """``"old"`` before the switch, ``"new"`` after it, ``None`` when the pointer names
        neither copy (or cannot be read)."""
        j = self.journal
        pointer = dl.read_pointer()
        if isinstance(pointer, dl.PointerBroken):
            return None
        ci = self.system.case_insensitive
        if pointer is None:
            return "old" if pick.same_path(j.from_root, dl.base_dir(), ci) else None
        if pointer.dataset_id != j.dataset_id:
            return None
        if pointer.copy_id == j.new_copy_id and pick.same_path(pointer.root, j.to, ci):
            return "new"
        if pointer.copy_id == j.from_copy_id and pick.same_path(pointer.root, j.from_root, ci):
            return "old"
        return None

    def can_cancel(self) -> bool:
        """Whether there is still something to cancel: the switch has not happened."""
        return self.side() == "old" and self.journal.step not in (DELETING, FINISHING)

    def run(self) -> Outcome:
        """Continue: start the move, or go on from the step the journal records."""
        try:
            side, step = self.side(), self.journal.step
            if side == "old" and step in (ASKED, RETIRING, COPYING, CHECKED):
                return self._before_switch()
            if side == "new" and step in (CHECKED, DELETING, FINISHING):
                return self._resume_after_switch()
            return Outcome(STOPPED, self._pointer_problem())
        finally:
            self.locks.release_all()

    def cancel(self) -> Outcome:
        """Cancel, before the switch: the data stays where it was, and what this move made at
        the target is removed. After the switch there is nothing to cancel."""
        try:
            side = self.side()
            if side == "new":
                return Outcome(STOPPED, pick.Problem("moved", tr(
                    "The data has already been moved to {folder}; there is nothing to cancel.").format(
                        folder=ltr(self.journal.to))))
            if side is None or self.journal.step in (DELETING, FINISHING):
                return Outcome(STOPPED, self._pointer_problem())
            try:
                self.locks.take(dl.base_lock_path())
            except Busy as e:
                return Outcome(STOPPED, e.problem)
            return self._undo(None)
        finally:
            self.locks.release_all()

    # ------------------------------------------------------------------ before the switch

    def _before_switch(self) -> Outcome:
        j = self.journal
        try:
            self._identify_source()
            self._identify_target(after_switch=False)
            self._take_source_locks()
            if os.path.lexists(j.to):
                self.locks.take(dl.data_lock_path(j.to))
        except Refused as e:
            return Outcome(STOPPED, e.problem)
        try:
            self._prepare_target()
            if j.found_copy_id is not None or j.step == RETIRING:
                self._retire_found()
            if j.step == CHECKED:
                self._continue_checked()
            else:
                self._remove_staging()
                self._copy_all()
            self._switch()
        except Stop as e:
            return Outcome(STOPPED, e.problem)
        except Busy as e:
            return self._undo_or_stop(e.problem, busy=True)
        except Cancelled:
            return self._undo_or_stop(None)
        except Refused as e:
            return self._undo_or_stop(e.problem)
        except OSError as e:
            logger.warning("The move failed", exc_info=True)
            return self._undo_or_stop(_failed(e))
        return self._after_switch()

    def _undo_or_stop(self, problem: Optional[pick.Problem], busy: bool = False) -> Outcome:
        if self.side() == "new":                     # the pointer was written after all
            return self._after_switch()
        if self.journal.step == RETIRING or busy:
            # The older copy is half deleted, or a lock is held elsewhere: the next start goes on.
            return Outcome(FAILED if not busy else STOPPED, problem)
        return self._undo(problem)

    def _prepare_target(self) -> None:
        """Step 2: the target folder exists, is private (or the user chose an unprotected drive)
        and is locked before anything else is written there."""
        j = self.journal
        link = dl.link_on_path(j.to)
        if link:
            raise Refused("link", tr(
                "{link} is a junction or a link. Choose a folder that is not reached through one.").format(
                    link=ltr(link)))
        if not os.path.lexists(j.to):
            self.disk.makedirs(j.to)
            if not j.unprotected:
                self.disk.make_private(j.to)
            self.locks.take(dl.data_lock_path(j.to))
            return
        if not os.path.isdir(j.to):
            raise Refused("unwritable", tr("The program cannot write to {folder}, so it cannot use it.").format(
                folder=ltr(j.to)))
        self.locks.take(dl.data_lock_path(j.to))
        if j.unprotected or j.found_copy_id is not None or os.path.lexists(note_path(j.to, j.move_id)):
            return              # the older copy has its own check (_retire_found); the note: ours
        if set(os.listdir(j.to)) <= {dl.DATA_LOCK_FILENAME}:
            self.disk.make_private(j.to)
            return
        why = dl.access_problem(j.to)
        if why:
            logger.warning("Not private: %s: %s", j.to, why)
            raise Refused("unsafe", tr("Other accounts can change {folder}. Choose an empty folder or a new "
                                       "one.").format(folder=ltr(j.to)))

    def _recheck(self, total: int, longest_file: int, longest_folder: int) -> None:
        """Step 3: the checks of section 3.7 again, on the target as it is now."""
        j = self.journal
        if not self.system.can_write(j.to):
            raise Refused("unwritable", tr("The program cannot write to {folder}, so it cannot use it.").format(
                folder=ltr(j.to)))
        if os.path.lexists(dl.marker_path(j.to)) or any(
                os.path.lexists(os.path.join(j.to, name)) for name in dl.ENTRY_NAMES):
            raise Refused("unmarked", tr(
                "{folder} already holds folders of the program's data, without the record that says which "
                "data they are. Choose another folder.").format(folder=ltr(j.to)))
        check = pick.Check(j.to, measured=pick.Measure(total, longest_file, longest_folder),
                           need=total + pick.MOVE_MARGIN, free=self.system.free_bytes(j.to))
        problems = check.move_problems()
        if problems:
            raise Refused(problems[0].code, problems[0].text)

    # The older copy, deleted first (section 3.7, step 4).

    def _retire_found(self) -> None:
        j = self.journal
        index = os.path.join(j.to, "Index")
        if os.path.isdir(index):
            self.locks.take(os.path.join(index, COMPAT_LOCK))
        if j.step != RETIRING:
            problems = dl.adoption_problems(j.to, check=(lambda path: None) if j.unprotected else None)
            if problems:
                raise Refused("unsafe", tr("The older copy in {folder} cannot be deleted safely: {why}").format(
                    folder=ltr(j.to), why=ltr(problems[0])))
            self._set_step(RETIRING)
        marker = dl.read_marker(j.to)
        if isinstance(marker, dl.Marker) and marker.state != dl.RETIRING:
            self.disk.write_marker(j.to, replace(marker, state=dl.RETIRING))
        tops = [os.path.join(j.to, name) for name in dl.ENTRY_NAMES]
        unread: List[str] = []
        walked = {top: self._walk(top, files_only=True, unread=unread) for top in tops}
        if unread:
            # Deleting around it would end with the marker gone and the rest still there: the
            # deletion stays recorded instead, and the next start tries again.
            raise OSError(errno.EACCES, "Cannot be read", unread[0])
        total = sum(st.st_size for found in walked.values() for _rel, st in found)
        done = 0
        for top in tops:
            skip = {COMPAT_LOCK} if top == index else set()
            for rel, st in sorted(walked[top], reverse=True):
                if rel in skip:
                    continue
                self.disk.remove(os.path.join(top, rel))
                done += st.st_size
                self.progress(RETIRING, done, total)
            self._remove_empty(top, keep_top=top == index)
        self._release_compat(index)
        self._remove_empty_parents(j.to)
        if os.path.lexists(dl.marker_path(j.to)):
            self.disk.remove(dl.marker_path(j.to))
        j.found_copy_id = None
        self._set_step(ASKED)

    # Steps 5 to 7: copy, check, manifest.

    def _scan(self, top: str, skip: Sequence[str] = ()) -> Tuple[List[str], Dict[str, Tuple[int, int]], List[str]]:
        """``top``'s folders and files (relative paths), and the links in it, which are not
        followed. A folder that cannot be read raises: a copy never skips data."""
        folders: List[str] = []
        files: Dict[str, Tuple[int, int]] = {}
        links: List[str] = []
        stack = [""]
        while stack:
            rel = stack.pop()
            for item in self.disk.scandir(os.path.join(top, rel) if rel else top):
                path_rel = os.path.join(rel, item.name) if rel else item.name
                if path_rel in skip:
                    continue
                st = self.disk.lstat(item.path)
                if _is_link(st):
                    links.append(item.path)
                elif stat.S_ISDIR(st.st_mode):
                    folders.append(path_rel)
                    stack.append(path_rel)
                elif stat.S_ISREG(st.st_mode):
                    files[path_rel] = (st.st_size, st.st_mtime_ns)
                else:
                    links.append(item.path)
        return sorted(folders), files, links

    def _walk(self, top: str, files_only: bool = False, unread: Optional[List[str]] = None):
        """(relative path, lstat) for everything under ``top`` that is not a link; nothing when
        ``top`` is not there or is a link. For deleting: what cannot be read is skipped, and
        named in ``unread`` when it is given, so that a deletion never ends as if whole."""
        if not os.path.isdir(top) or dl.is_link(top):
            return []
        found = []
        stack = [""]
        while stack:
            rel = stack.pop()
            folder = os.path.join(top, rel) if rel else top
            try:
                items = self.disk.scandir(folder)
            except OSError:
                logger.warning("Cannot list %s", folder, exc_info=True)
                if unread is not None:
                    unread.append(folder)
                continue
            for item in items:
                path_rel = os.path.join(rel, item.name) if rel else item.name
                try:
                    st = self.disk.lstat(item.path)
                except OSError:
                    logger.warning("Cannot read %s", item.path, exc_info=True)
                    if unread is not None:
                        unread.append(item.path)
                    continue
                if _is_link(st):
                    continue
                if stat.S_ISDIR(st.st_mode):
                    stack.append(path_rel)
                    if not files_only:
                        found.append((path_rel, st))
                elif stat.S_ISREG(st.st_mode):
                    found.append((path_rel, st))
        return found

    def _scan_sources(self) -> Dict[str, Tuple[List[str], Dict[str, Tuple[int, int]]]]:
        scans, links = {}, []
        for e in self.journal.entries:
            if dl.is_link(e.source):
                links.append(e.source)
                continue
            folders, files, found = self._scan(e.source, skip=_skip(e))
            scans[e.name] = (folders, files)
            links += found
        if links:
            raise Refused("links", _links_text(links))
        return scans

    def _copy_all(self) -> None:
        j = self.journal
        scans = self._scan_sources()
        total = sum(size for _f, files in scans.values() for size, _m in files.values())
        units = pick.path_units
        lengths = [units(e.name) + 1 + units(rel) for e in j.entries for rel in scans[e.name][1]]
        folder_lengths = [units(e.name) for e in j.entries] + [
            units(e.name) + 1 + units(rel) for e in j.entries for rel in scans[e.name][0]]
        self._recheck(total, max(lengths, default=0), max(folder_lengths, default=0))
        note = {"format": FORMAT, "move_id": j.move_id, "entries": [e.name for e in j.entries],
                "staging_ids": {}}
        self._write_note(note)
        self._set_step(COPYING)
        done = 0
        self._sums = {}
        for e in j.entries:
            staging = self._make_staging(e, note)
            done = self._copy_entry(e, staging, scans[e.name], done, total)
        self._check_all(total)
        self._write_manifest()
        self._set_step(CHECKED)
        self._checked_here = True

    def _make_staging(self, e: JournalEntry, note: dict) -> str:
        """``<to>\\<entry>.moving-<move_id>``, its file id recorded in the note as it is made."""
        staging = staging_path(self.journal.to, e.name, self.journal.move_id)
        parent = os.path.dirname(staging)
        if not os.path.isdir(parent):
            self.disk.makedirs(parent)
        self.disk.mkdir(staging)
        note.setdefault("staging_ids", {})[e.name] = self.disk.file_id(staging)
        note["move_id"] = self.journal.move_id
        self._write_note(note)
        return staging

    def _remove_staging(self) -> None:
        """This move's staging folders, as a crash left them: the copy starts again."""
        for e in self.journal.entries:
            staging = staging_path(self.journal.to, e.name, self.journal.move_id)
            if os.path.lexists(staging):
                self._remove_tree(staging)

    def _copy_entry(self, e: JournalEntry, dest: str, scan, done: int, total: int) -> int:
        folders, files = scan
        for rel in folders:
            self.disk.mkdir(os.path.join(dest, rel))
        sums: Files = {}
        for rel in sorted(files):
            _size, mtime = files[rel]
            size, sha, done = self._copy_file(os.path.join(e.source, rel), os.path.join(dest, rel), done, total)
            sums[_posix(rel)] = (size, mtime, sha)
        self._sums[e.name] = sums
        return done

    def _copy_file(self, src: str, dst: str, done: int, total: int) -> Tuple[int, str, int]:
        """Copy one file: (the bytes read, their sha256, the running total)."""
        digest, size = hashlib.sha256(), 0
        with self.disk.open_read(src) as fin, self.disk.create(dst) as fout:
            while True:
                if self.cancelled():
                    raise Cancelled()
                chunk = fin.read(CHUNK)
                if not chunk:
                    break
                fout.write(chunk)
                digest.update(chunk)
                size += len(chunk)
                done += len(chunk)
                self.progress(COPYING, done, total)
            self.disk.fsync(fout)
        self.disk.copystat(src, dst)
        return size, digest.hexdigest(), done

    def _hash(self, path: str, phase: Optional[str] = None, done: int = 0, total: int = 0) -> Tuple[int, str, int]:
        """(size, sha256, done) of ``path``, read now."""
        digest, size = hashlib.sha256(), 0
        with self.disk.open_read(path) as handle:
            while True:
                if phase and self.cancelled():
                    raise Cancelled()
                chunk = handle.read(CHUNK)
                if not chunk:
                    break
                digest.update(chunk)
                size += len(chunk)
                if phase:
                    done += len(chunk)
                    self.progress(phase, done, total)
        return size, digest.hexdigest(), done

    def _matches(self, folder: str, expected: Files, phase: Optional[str] = None, done: int = 0,
                 total: int = 0, skip: Sequence[str] = ()) -> Tuple[Optional[str], int]:
        """The first path in ``folder`` that differs from ``expected`` (``None`` when all match),
        and the bytes read."""
        try:
            _folders, files, links = self._scan(folder, skip=skip)
        except OSError:
            return folder, done
        if links:
            return links[0], done
        if {_posix(r) for r in files} != set(expected):
            return folder, done
        for rel in sorted(expected):
            path = os.path.join(folder, _native(rel))
            size, sha, done = self._hash(path, phase, done, total)
            if (size, sha) != (expected[rel][0], expected[rel][2]):
                return path, done
        return None, done

    def _check_all(self, total: int) -> None:
        """Step 6: every copy read back and compared with what was read from the source."""
        j = self.journal
        done = 0
        for e in j.entries:
            staging = staging_path(j.to, e.name, j.move_id)
            wrong, done = self._matches(staging, self._sums[e.name], CHECKING, done, total)
            if wrong is not None:
                rel = os.path.relpath(wrong, staging)
                original = e.source if rel == "." else os.path.join(e.source, rel)
                raise Refused("check", tr("The copy of {file} does not match the original.").format(
                    file=ltr(original)))

    # Steps 8 and 9.

    def _switch(self) -> None:
        j = self.journal
        for e in j.entries:
            staging = staging_path(j.to, e.name, j.move_id)
            if os.path.lexists(staging):
                self.disk.rename(staging, e.target)
        created = datetime.now(timezone.utc).isoformat(timespec="seconds")
        self.disk.write_marker(j.to, dl.Marker(j.dataset_id, j.new_copy_id, created))
        self.disk.write_pointer(dl.Pointer(j.to, j.dataset_id, j.new_copy_id, unprotected=j.unprotected))

    # Continue at "checked", the pointer still the old one.

    def _continue_checked(self) -> None:
        """Read the source and every staged or final-named folder back against the manifest. A
        source changed since the check (by 11.6.x, between sessions) is copied again; so is a
        staged entry that lost a write. A final-named folder that differs is not this move's to
        change: the move stops."""
        j = self.journal
        manifest = self._read_manifest()
        if manifest is None or set(manifest) != {e.name for e in j.entries}:
            return self._copy_again(None)
        for e in j.entries:
            wrong, _ = self._matches(e.source, manifest[e.name], skip=_skip(e))
            if wrong is not None:
                logger.info("The source changed since the check (%s): copying again", wrong)
                return self._copy_again(manifest)
        note = self._read_note() or {}
        again = []
        for e in j.entries:                  # look first; change nothing until all is known
            staging = staging_path(j.to, e.name, j.move_id)
            if os.path.lexists(e.target):
                if os.path.lexists(staging) or not self._ours(e, note, manifest):
                    raise Stop("changed", _folder_text("changed", e.target))
            elif not os.path.lexists(staging) or self._matches(staging, manifest[e.name])[0] is not None:
                again.append(e)
        for e in again:
            staging = staging_path(j.to, e.name, j.move_id)
            if os.path.lexists(staging):
                self._remove_tree(staging)
            self._copy_one_again(e, note, manifest[e.name])
        self._sums = manifest
        self._checked_here = True

    def _ours(self, e: JournalEntry, note: dict, manifest: Optional[Dict[str, Files]]) -> bool:
        """Whether the final-named ``e.target`` is this move's staging folder, renamed, and
        unchanged: the file id the note recorded, and the files the manifest lists."""
        recorded = (note.get("staging_ids") or {}).get(e.name)
        if recorded is None or self.disk.file_id(e.target) != recorded or manifest is None:
            return False
        return self._matches(e.target, manifest.get(e.name, {}))[0] is None

    def _copy_one_again(self, e: JournalEntry, note: dict, expected: Files) -> None:
        """One entry copied again into its staging folder (the source matched the manifest)."""
        j = self.journal
        staging = self._make_staging(e, note)
        folders, files, links = self._scan(e.source, skip=_skip(e))
        if links:
            raise Refused("links", _links_text(links))
        self._copy_entry(e, staging, (folders, files), 0, 0)
        wrong, _ = self._matches(staging, expected)
        if wrong is not None:
            raise Refused("check", tr("The copy of {file} does not match the original.").format(
                file=ltr(os.path.join(e.source, os.path.relpath(wrong, staging)))))
        logger.info("Copied %s again into %s", e.source, j.to)

    def _copy_again(self, manifest: Optional[Dict[str, Files]] = None) -> None:
        """Back to "copying": this move's staging, and its own unchanged final-named folders,
        removed; then the whole copy again."""
        j = self.journal
        note = self._read_note() or {}
        for e in j.entries:
            if os.path.lexists(e.target) and not self._ours(e, note, manifest):
                raise Stop("changed", _folder_text("changed", e.target))
        for e in j.entries:
            if os.path.lexists(e.target):
                self._remove_tree(e.target)
            staging = staging_path(j.to, e.name, j.move_id)
            if os.path.lexists(staging):
                self._remove_tree(staging)
        if os.path.lexists(dl.marker_path(j.to)):
            self.disk.remove(dl.marker_path(j.to))
        self._copy_all()

    # ------------------------------------------------------------------ after the switch

    def _resume_after_switch(self) -> Outcome:
        try:
            self._identify_source()
            self._identify_target(after_switch=True)
            self._take_source_locks()
            self.locks.take(dl.data_lock_path(self.journal.to))
        except Refused as e:
            return Outcome(STOPPED, e.problem)
        return self._after_switch()

    def _after_switch(self) -> Outcome:
        j = self.journal
        try:
            if j.step == CHECKED:
                self._set_step(DELETING if j.delete_source else FINISHING)
            if j.step == DELETING:
                self._delete_source()
                if self._left:
                    self._save_reported()
                    return Outcome(UNFINISHED, None, kept=self._kept, left=self._left)
                self._tidy_source()
                self._set_step(FINISHING)
            return self._finish()
        except OSError as e:
            logger.warning("Finishing the move failed", exc_info=True)
            return Outcome(UNFINISHED, _failed(e), kept=self._kept, left=self._left)

    def _delete_source(self) -> None:
        """Step 10: the old copy's files. In the session that checked the copy, every file the
        manifest lists (nothing could write since). In any later one, rule 4 file by file, each
        SQLite database with its side files."""
        j = self.journal
        if self._checked_here:
            todo = [(e, _native(rel), size) for e in j.entries for rel, (size, _m, _s) in self._sums[e.name].items()]
            total, done = sum(size for _e, _r, size in todo), 0
            for e, rel, size in todo:
                path = os.path.join(e.source, rel)
                if self._safe(e.source, path):
                    self._delete(path)
                done += size
                self.progress(DELETING, done, total)
            return
        units = []
        for e in j.entries:
            skip = set(_skip(e))
            groups: Dict[Tuple[str, str], List[Tuple[str, int]]] = {}
            for rel, st in self._walk(e.source, files_only=True, unread=self._left):
                if rel in skip:
                    continue
                folder, name = os.path.split(rel)
                stem = next((name[:-len(s)] for s in SQLITE_SIDES if name.endswith(s)), name)
                groups.setdefault((folder, stem), []).append((rel, st.st_size))
            units += [(e, sorted(members)) for _k, members in sorted(groups.items())]
        total = sum(size for _e, members in units for _r, size in members)
        done = 0
        for e, members in units:
            if all(self._same_in_active(e, rel) for rel, _size in members):
                for rel, _size in members:
                    self._delete(os.path.join(e.source, rel))
            else:
                for rel, _size in members:
                    path = os.path.join(e.source, rel)
                    if path not in j.reported:
                        self._kept.append(path)
                        logger.warning("Kept %s: the active copy does not hold the same bytes", path)
            done += sum(size for _r, size in members)
            self.progress(DELETING, done, total)

    def _same_in_active(self, e: JournalEntry, rel: str) -> bool:
        try:
            mine = self._hash(os.path.join(e.source, rel))
            theirs = self._hash(os.path.join(e.target, rel))
        except OSError:
            return False
        return mine[:2] == theirs[:2]

    def _safe(self, top: str, path: str) -> bool:
        """Whether ``path`` is reached from ``top`` through no link (rule: nothing is deleted
        through a reparse point)."""
        current = os.path.dirname(path)
        while len(current) > len(top):
            if dl.is_link(current):
                logger.warning("Not deleting %s: %s is a link", path, current)
                return False
            current = os.path.dirname(current)
        return not dl.is_link(top) and not dl.is_link(path)

    def _delete(self, path: str) -> None:
        try:
            self.disk.remove(path)
        except FileNotFoundError:
            pass
        except OSError:
            logger.warning("Could not delete %s", path, exc_info=True)
            self._left.append(path)

    def _tidy_source(self) -> None:
        """Step 10, then: the emptied folders; the compatibility lock released, ``Index\\app.lock``
        deleted and ``Index`` removed if empty."""
        j = self.journal
        index = None
        for e in j.entries:
            self._remove_empty(e.source, keep_top=e.name == "Index")
            if e.name == "Index":
                index = e.source
        for e in j.entries:
            self._remove_empty_parents_of(j.from_root, e)
        if index:
            self._release_compat(index)

    def _finish(self) -> Outcome:
        """``finishing``: the old copy's marker and lock file, then this move's own files."""
        j = self.journal
        if j.delete_source:
            marker = dl.read_marker(j.from_root)
            if isinstance(marker, dl.Marker) and marker.copy_id == j.from_copy_id:
                self.disk.remove(dl.marker_path(j.from_root))      # a failure: retried next start
            lock = dl.data_lock_path(j.from_root)
            self.locks.release(lock)
            self._try(self.disk.remove, lock, only_if_there=True)
            if not pick.same_path(j.from_root, dl.base_dir(), self.system.case_insensitive):
                self._try_rmdir(j.from_root)
        self._try(self.disk.remove, note_path(j.to, j.move_id), only_if_there=True)
        self._try(self.disk.remove, manifest_path(j.move_id), only_if_there=True)
        self._try_rmdir(os.path.dirname(manifest_path(j.move_id)))
        self._try(self.disk.remove, dl.journal_path(), only_if_there=True)
        return Outcome(MOVED, None, kept=self._kept, left=self._left)

    # ------------------------------------------------------------------ undo (Cancel)

    def _undo(self, problem: Optional[pick.Problem]) -> Outcome:
        """Before the switch: remove this move's staging, its own unchanged final-named folders
        and its marker at the target, then the journal. The pointer was never touched."""
        j = self.journal
        serial = self.disk.volume_serial(j.to)
        if serial is None or serial != j.to_serial:
            # Not the target drive, or not connected: leave it alone. The data is still where it was.
            self._try(self.disk.remove, manifest_path(j.move_id), only_if_there=True)
            self._try(self.disk.remove, dl.journal_path(), only_if_there=True)
            return Outcome(CANCELLED, pick.Problem("target", tr(
                "What the move left in {folder} was not removed: that folder is not on the drive the data was "
                "being moved to, or the drive is not connected.").format(folder=ltr(j.to))))
        try:
            if j.step == RETIRING:
                self._identify_target(after_switch=False)
            if os.path.lexists(j.to):
                self.locks.take(dl.data_lock_path(j.to))
        except Refused as e:
            return Outcome(STOPPED, e.problem)
        try:
            if j.step == RETIRING:
                self._retire_found()
            note = self._read_note() or {}
            manifest = self._read_manifest() if j.step == CHECKED else None
            for e in j.entries:
                staging = staging_path(j.to, e.name, j.move_id)
                if os.path.lexists(staging):
                    self._remove_tree(staging)
                if j.step == CHECKED and os.path.lexists(e.target):
                    if self._ours(e, note, manifest):
                        self._remove_tree(e.target)
                    else:
                        self._kept_folders.append(e.target)
            marker = dl.read_marker(j.to)
            if isinstance(marker, dl.Marker) and marker.copy_id == j.new_copy_id:
                self.disk.remove(dl.marker_path(j.to))
            if os.path.lexists(note_path(j.to, j.move_id)):
                self.disk.remove(note_path(j.to, j.move_id))
            lock = dl.data_lock_path(j.to)
            self.locks.release(lock)
            self._try(self.disk.remove, lock, only_if_there=True)
            self._remove_empty_parents(j.to)
            if not pick.same_path(j.to, dl.base_dir(), self.system.case_insensitive):
                self._try_rmdir(j.to)
            self._try(self.disk.remove, manifest_path(j.move_id), only_if_there=True)
            self._try_rmdir(os.path.dirname(manifest_path(j.move_id)))
            self.disk.remove(dl.journal_path())
        except (OSError, Refused) as e:
            logger.warning("Undoing the move failed", exc_info=True)
            return Outcome(FAILED, problem or (e.problem if isinstance(e, Refused) else _failed(e)),
                           kept_folders=self._kept_folders)
        return Outcome(CANCELLED, problem, kept_folders=self._kept_folders)

    # ------------------------------------------------------------------ rule 5, rule 2

    def _identify_source(self) -> None:
        j = self.journal
        marker = dl.read_marker(j.from_root)
        ours = (isinstance(marker, dl.Marker) and marker.state == dl.ACTIVE
                and (marker.dataset_id, marker.copy_id) == (j.dataset_id, j.from_copy_id))
        if not ours and not (j.step == FINISHING and marker is None):
            raise Stop("source", _folder_text("source", j.from_root))
        for e in j.entries:
            if self.disk.volume_serial(e.source) != e.serial or e.serial is None:
                raise Stop("source", _folder_text("source", e.source))

    def _identify_target(self, after_switch: bool) -> None:
        j = self.journal
        serial = self.disk.volume_serial(j.to)
        if serial is None or serial != j.to_serial:
            raise Stop("target", _folder_text("target", j.to))
        note = self._read_note()
        if note is not None and note.get("move_id") != j.move_id:
            raise Stop("target", _folder_text("target", j.to))
        if j.step in (COPYING, CHECKED, DELETING) and note is None:
            raise Stop("target", _folder_text("target", j.to))
        marker = dl.read_marker(j.to)
        if after_switch:
            ok = (isinstance(marker, dl.Marker) and marker.state == dl.ACTIVE
                  and (marker.dataset_id, marker.copy_id) == (j.dataset_id, j.new_copy_id))
        elif j.found_copy_id is not None or j.step == RETIRING:
            if isinstance(marker, dl.Marker):
                ok = (marker.dataset_id, marker.copy_id) == (j.dataset_id, j.found_copy_id)
            else:
                ok = marker is None and not any(
                    os.path.lexists(os.path.join(j.to, name)) for name in dl.ENTRY_NAMES)
        elif j.step == CHECKED:
            ok = marker is None or (isinstance(marker, dl.Marker) and marker.copy_id == j.new_copy_id)
        else:
            ok = True                   # step 3 refuses a target that holds data
        if not ok:
            raise Stop("target", _folder_text("target", j.to))

    def _take_source_locks(self) -> None:
        j = self.journal
        self.locks.take(dl.base_lock_path())
        if os.path.isdir(j.from_root):
            self.locks.take(dl.data_lock_path(j.from_root))
        for e in j.entries:
            if e.name == "Index" and os.path.isdir(e.source):
                self.locks.take(os.path.join(e.source, COMPAT_LOCK))

    def _release_compat(self, index: str) -> None:
        lock = os.path.join(index, COMPAT_LOCK)
        self.locks.release(lock)
        self._try(self.disk.remove, lock, only_if_there=True)
        self._try_rmdir(index)

    # ------------------------------------------------------------------ small things

    def _pointer_problem(self) -> pick.Problem:
        return pick.Problem("pointer", tr(
            "Where the data is kept has changed since the move began. Nothing was changed."))

    def _set_step(self, step: str) -> None:
        self.journal.step = step
        self.disk.write_file(dl.journal_path(), self.journal.to_bytes())

    def _save_reported(self) -> None:
        self.journal.reported = sorted(set(self.journal.reported) | set(self._kept))
        try:
            self.disk.write_file(dl.journal_path(), self.journal.to_bytes())
        except OSError:
            logger.warning("Could not record the kept files", exc_info=True)

    def _write_note(self, note: dict) -> None:
        self.disk.write_file(note_path(self.journal.to, self.journal.move_id),
                             json.dumps(note, ensure_ascii=False).encode("utf-8"))

    def _read_note(self) -> Optional[dict]:
        try:
            with open(note_path(self.journal.to, self.journal.move_id), "rb") as handle:
                note = json.loads(handle.read().decode("utf-8"))
        except (OSError, ValueError):
            return None
        return note if isinstance(note, dict) else None

    def _write_manifest(self) -> None:
        data = {"format": FORMAT, "move_id": self.journal.move_id,
                "files": {name: {rel: list(v) for rel, v in files.items()} for name, files in self._sums.items()}}
        self.disk.write_file(manifest_path(self.journal.move_id), json.dumps(data).encode("utf-8"))

    def _read_manifest(self) -> Optional[Dict[str, Files]]:
        try:
            with open(manifest_path(self.journal.move_id), "rb") as handle:
                data = json.loads(handle.read().decode("utf-8"))
            if data.get("move_id") != self.journal.move_id:
                return None
            return {name: {rel: tuple(v) for rel, v in files.items()} for name, files in data["files"].items()}
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            return None

    def _remove_tree(self, top: str) -> None:
        """Remove a folder this move made, bottom-up. It never goes through a link: one inside
        raises, naming it."""
        if dl.is_link(top):
            raise OSError(errno.EPERM, "a junction or link", top)
        for rel, st in sorted(self._walk(top), key=lambda item: item[0].count(os.sep), reverse=True):
            path = os.path.join(top, rel)
            if stat.S_ISDIR(st.st_mode):
                self.disk.rmdir(path)
            else:
                self.disk.remove(path)
        self.disk.rmdir(top)

    def _remove_empty(self, top: str, keep_top: bool = False) -> None:
        """The empty folders under ``top`` (and ``top``), deepest first; links are left."""
        folders = [rel for rel, st in self._walk(top) if stat.S_ISDIR(st.st_mode)]
        for rel in sorted(folders, key=lambda r: r.count(os.sep), reverse=True):
            self._try_rmdir(os.path.join(top, rel))
        if not keep_top:
            self._try_rmdir(top)

    def _remove_empty_parents_of(self, root: str, e: JournalEntry) -> None:
        """``<root>\\cache`` once ``cache\\puzzle`` has gone, if nothing else is in it."""
        parts = e.name.split(os.sep)[:-1]
        for depth in range(len(parts), 0, -1):
            self._try_rmdir(os.path.join(root, *parts[:depth]))

    def _remove_empty_parents(self, root: str) -> None:
        for name in dl.ENTRY_NAMES:
            self._remove_empty_parents_of(root, JournalEntry(name, "", "", None))

    def _try_rmdir(self, path: str) -> None:
        """An empty folder that cannot be removed is left and logged, never a reason to retry."""
        try:
            if os.path.isdir(path) and not dl.is_link(path) and not os.listdir(path):
                self.disk.rmdir(path)
        except OSError:
            logger.warning("Could not remove the folder %s", path, exc_info=True)

    def _try(self, remove: Callable[[str], None], path: str, only_if_there: bool = False) -> None:
        """A lock file or this move's own file that cannot be removed is left and logged."""
        if only_if_there and not os.path.lexists(path):
            return
        try:
            remove(path)
        except OSError:
            logger.warning("Could not remove %s", path, exc_info=True)
