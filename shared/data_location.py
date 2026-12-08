# -*- coding: utf-8 -*-
"""Where the desktop keeps the data it downloads and saves: every path under the program's
per-user folder, ``%LOCALAPPDATA%\\GenizahSearchPro``, comes from here.

Until this module, about twenty places wrote that folder out by hand, each reading
``LOCALAPPDATA`` itself. They all agree when ``LOCALAPPDATA`` is set, which it always is on
Windows. They disagree when it is not (a Linux developer machine, the web server), and each
keeps its own behaviour there, named by ``without_localappdata``:

* ``HOME``: ``~/GenizahSearchPro/data``. The Data Manager (``shared/data_catalog.py``),
  ``Config.DOWNLOADED_CORPUS`` and the visual-similarity cache.
* ``RELATIVE``: ``GenizahSearchPro/data``, relative to the working folder. The PGP, FJMS,
  NLI cross-reference, FGP, visual-similarity and translation services.
* ``NONE``: no downloaded copy is looked for; the service reads the copy beside the code.
  The Blau, Lane, Friedman, catalogue-text and shelf-tree services.

A later change may unify them; this module only gives them one home, so that the folder the
data is kept in can be chosen by the user (``root()``) in one place.

**The pointer.** ``<base>\\location.txt`` names a data folder the user chose (the root) when it
is not the base folder. It is read only by a process that calls ``enable_pointer()`` -- the
desktop program, as it starts -- and read once, then: ``root()`` and everything under it stay
the same for the life of the process. The web app, ``build_index.py``, scripts and tests never
enable it, so they get the base folder whatever pointer is on the machine.

**The marker.** ``<root>\\GenizahSearchPro-data.txt`` names the data set a folder holds
(``dataset_id``) and which copy of it (``copy_id``). The pointer records both, so a folder is
used only when it is the very copy the pointer names (``inspect``). Both files are ``key=value``
text, so that reading them opens no pickle, and so that the uninstaller can read them too.

**Who can change the data.** The program reads pickles from the data folder, and a pickle can
run code when it is loaded, so a chosen folder must be one that no other account on the computer
can change: ``access_problem`` (the rule), ``adoption_problems`` (a folder the program did not
make), ``make_private`` (a folder it makes).

Pure Python: no Qt, and no import of ``shared.config``, which imports this module. The
environment is read when a function is called, never at import, because tests change
``LOCALAPPDATA``. The Windows calls sit behind ``_win32``-prefixed functions, which tests
replace.

The program owns exactly the folders ``owned_entries`` lists. Nothing else under the base folder
is the program's to read, copy or delete: a developer's machine may keep unrelated work there.
"""
from __future__ import annotations

import json
import os
import stat
import sys
import tempfile
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Dict, Iterator, List, Optional, Sequence, Tuple, Union

#: The program's folder, under ``LOCALAPPDATA`` and inside a folder the user chooses.
APP_FOLDER = "GenizahSearchPro"

#: What a caller has always done when ``LOCALAPPDATA`` is not set (see the module docstring).
HOME = "home"
RELATIVE = "relative"
NONE = "none"
_MODES = (HOME, RELATIVE, NONE)

#: The update list's floor kept beside the data, whatever folder holds the data
#: (``shared/data_state.py``).
UPDATE_FLOOR_FILENAME = "update-floor.json"

# At the base folder, whatever folder holds the data.
#: The pointer: where the data is, when the user chose a folder.
POINTER_FILENAME = "location.txt"
#: The move journal: present only while a move is asked for, under way or finishing.
JOURNAL_FILENAME = "move.json"
#: The base lock: one copy of the program per user changes the pointer or the journal.
BASE_LOCK_FILENAME = "location.lock"
#: The start log, written only when the data cannot be opened.
STARTUP_LOG_FILENAME = "startup.log"

# At the root of a data folder, beside the entries.
#: The marker: which data set, and which copy of it, the folder holds.
MARKER_FILENAME = "GenizahSearchPro-data.txt"
#: The data lock: two accounts pointed at one folder exclude each other.
DATA_LOCK_FILENAME = "GenizahSearchPro.lock"

#: The pointer's and the marker's format. A file of another format is not read.
FORMAT = 1

#: A move copies each entry into ``<to>\\<entry>.moving-<move_id>`` first, with a ``move_id``
#: of ``MOVE_ID_LENGTH`` characters (``new_id``). The folder checks count paths with it.
STAGING_SUFFIX = ".moving-"
MOVE_ID_LENGTH = 36

#: A marker's ``state``: a copy in use, or one being deleted (never offered for use).
ACTIVE = "active"
RETIRING = "retiring"

# What ``inspect`` finds (``state()``). Only ``OK`` lets the program open the data.
OK = "ok"
MISSING = "missing"            # the root is not there, or it has no (readable) marker
STALE = "stale"                # the right data set, another copy: an older copy
OTHER = "other"                # another data set, or a copy being deleted
UNSAFE = "unsafe"              # other accounts can change the root
BROKEN = "broken"              # the pointer cannot be read
PENDING_MOVE = "pending_move"  # a move journal whose switch has not happened (journal_switched)
STATES = (OK, MISSING, STALE, OTHER, UNSAFE, BROKEN, PENDING_MOVE)


def _local_appdata() -> str:
    """``LOCALAPPDATA``, or ``''`` when it is not set or empty."""
    return os.environ.get("LOCALAPPDATA", "")


def base_dir() -> str:
    """``%LOCALAPPDATA%\\GenizahSearchPro``: the program's per-user folder.

    With ``LOCALAPPDATA`` not set, ``~/GenizahSearchPro``, the fallback the Data Manager has
    always used. (Set but empty, the folder name alone, relative, as before.)
    """
    return os.path.join(os.environ.get("LOCALAPPDATA", os.path.expanduser("~")), APP_FOLDER)


def root() -> str:
    """The folder that holds the data: the pointer's root, when the pointer is enabled and
    names one (``enable_pointer``); otherwise ``base_dir()``."""
    pointer = active_pointer()
    return pointer.root if pointer is not None else base_dir()


def index_dir() -> str:
    """``<root>\\Index``: the installed copy's index folder (``Config.INDEX_DIR`` when neither
    ``GENIZAH_INDEX_DIR``, the portable folder nor the legacy folder decides it)."""
    return os.path.join(root(), "Index")


def data_dir(*, without_localappdata: str = HOME) -> Optional[str]:
    """``<root>\\data``: where downloaded databases and the corpus go.

    ``without_localappdata`` names what the caller does when ``LOCALAPPDATA`` is not set: see
    the module docstring. Only ``NONE`` can return ``None``.
    """
    if without_localappdata not in _MODES:
        raise ValueError(f"without_localappdata must be one of {_MODES}, not {without_localappdata!r}")
    if _local_appdata() or active_pointer() is not None:
        return os.path.join(root(), "data")
    if without_localappdata == HOME:
        return os.path.join(base_dir(), "data")
    if without_localappdata == RELATIVE:
        return os.path.join(APP_FOLDER, "data")
    return None


def data_path(*parts: str, without_localappdata: str = HOME) -> Optional[str]:
    """A path under ``data_dir()``, for example ``data_path('pgp_data', 'pgp.db')``; ``None``
    when ``data_dir`` is."""
    folder = data_dir(without_localappdata=without_localappdata)
    return None if folder is None else os.path.join(folder, *parts)


def cache_dir(name: str) -> Optional[str]:
    """``<root>\\cache\\<name>``, or ``None`` when ``LOCALAPPDATA`` is not set and no pointer is
    in use (the caller then uses a cache beside the code, as the puzzle image cache does)."""
    if not _local_appdata() and active_pointer() is None:
        return None
    return os.path.join(root(), "cache", name)


def joins_dir() -> str:
    """The per-user ``joins_data`` folder, which holds the saved puzzles when the folder beside
    the code cannot be written (an installed copy; ``shared/puzzle_service.py``).

    With ``LOCALAPPDATA`` not set (and no pointer in use):
    ``%APPDATA%\\GenizahSearchPro\\joins_data``, else ``~/.genizahsearch/joins_data``, as the
    puzzle service has always done.
    """
    if _local_appdata() or active_pointer() is not None:
        return os.path.join(root(), "joins_data")
    appdata = os.environ.get("APPDATA", "")
    if appdata:
        return os.path.join(appdata, APP_FOLDER, "joins_data")
    return os.path.join(os.path.expanduser("~"), ".genizahsearch", "joins_data")


def update_floor_path() -> str:
    """``<base>\\update-floor.json``: the highest update-list sequence accepted on this computer.
    It stays at the base folder whatever folder holds the data (``shared/data_state.py``)."""
    return os.path.join(base_dir(), UPDATE_FLOOR_FILENAME)


@dataclass(frozen=True)
class Entry:
    """One folder the program owns: its name inside a data folder, and where it is now."""

    name: str
    source: str


def owned_entries(index_folder: str) -> List[Entry]:
    """The folders that make up the data set, each with where it is now; one that does not exist
    is left out.

    ``index_folder`` is ``Config.INDEX_DIR`` (this module cannot import ``Config``). For an
    install that has kept its index in the legacy ``~\\Genizah_Tantivy_Index``, that is its
    ``Index`` entry.
    """
    candidates = [
        Entry("Index", index_folder),
        Entry("data", data_dir()),
        Entry(os.path.join("cache", "puzzle"), cache_dir("puzzle") or ""),
        Entry("joins_data", os.path.join(root(), "joins_data")
              if _local_appdata() or active_pointer() is not None else ""),
    ]
    return [e for e in candidates if e.source and os.path.isdir(e.source)]


def walk_entries(entries: Sequence[Entry]) -> Iterator[Tuple[Entry, str, os.stat_result]]:
    """Every file and folder inside ``entries``: the entry, the path relative to its source and
    the ``lstat``. A junction or link inside an entry is neither followed nor listed; a folder
    that cannot be read is skipped. Slow on a large folder: call it off the UI thread."""
    reparse = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
    for entry in entries:
        folders = [""]
        while folders:
            rel = folders.pop()
            try:
                with os.scandir(os.path.join(entry.source, rel) if rel else entry.source) as items:
                    for item in items:
                        try:
                            st = item.stat(follow_symlinks=False)
                        except OSError:
                            continue
                        if stat.S_ISLNK(st.st_mode) or getattr(st, "st_file_attributes", 0) & reparse:
                            continue
                        path = os.path.join(rel, item.name) if rel else item.name
                        yield entry, path, st
                        if stat.S_ISDIR(st.st_mode):
                            folders.append(path)
            except OSError:
                continue


def entries_size(entries: Sequence[Entry]) -> int:
    """The bytes in the files of ``entries`` (``owned_entries``): what Settings says the data
    uses (``walk_entries``: no link followed or counted)."""
    return sum(st.st_size for _e, _p, st in walk_entries(entries) if stat.S_ISREG(st.st_mode))


#: The entry names a data folder holds (``owned_entries``), for a folder the program did not
#: make itself and has not opened yet (``adoption_problems``).
ENTRY_NAMES = ("Index", "data", os.path.join("cache", "puzzle"), "joins_data")


# ------------------------------------------------------------------------------------------
#  key=value files: the pointer and the marker
# ------------------------------------------------------------------------------------------

def new_id() -> str:
    """A fresh ``dataset_id`` or ``copy_id``."""
    return str(uuid.uuid4())


def _valid_id(value: str) -> bool:
    try:
        return str(uuid.UUID(value)) == value
    except (ValueError, TypeError, AttributeError):
        return False


class _Unreadable(ValueError):
    """A key=value file that cannot be used; the message says why."""


def _parse_fields(raw: bytes, required: Sequence[str]) -> Dict[str, str]:
    """The fields of a ``key=value`` file. Raises ``_Unreadable`` on anything doubtful: bytes
    that are not UTF-8, a line without ``=``, a key given twice, a missing key, or a format
    this version does not know. Unknown keys are allowed, for a later version's additions."""
    try:
        text = raw.decode("utf-8-sig")
    except UnicodeDecodeError:
        raise _Unreadable("not UTF-8 text") from None
    fields: Dict[str, str] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        key, sep, value = line.partition("=")
        key = key.strip()
        if not sep or not key:
            raise _Unreadable(f"a line is not key=value: {line[:40]!r}")
        if key in fields:
            raise _Unreadable(f"{key} is given twice")
        fields[key] = value.strip()
    for key in ("format",) + tuple(required):
        if key not in fields:
            raise _Unreadable(f"{key} is missing")
    if fields["format"] != str(FORMAT):
        raise _Unreadable(f"format {fields['format']!r} is not one this version reads")
    for key in ("dataset_id", "copy_id"):
        if key in required and not _valid_id(fields[key]):
            raise _Unreadable(f"{key} is not an id")
    return fields


def _render_fields(fields: Sequence[tuple]) -> bytes:
    """``key=value`` lines, UTF-8 with a byte-order mark (the uninstaller reads it so)."""
    return ("\r\n".join(f"{k}={v}" for k, v in (("format", FORMAT),) + tuple(fields))
            + "\r\n").encode("utf-8-sig")


def _write_atomic(path: str, data: bytes) -> None:
    """Write ``data`` to ``path`` through a temporary file in the same folder, flushed to the
    disk, then renamed over it: an interrupted write leaves the old file whole."""
    folder = os.path.dirname(path) or "."
    os.makedirs(folder, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=folder, prefix=os.path.basename(path) + ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise


#: For the move's journal, staging note and manifest (desktop/data_move.py).
write_atomic = _write_atomic


_MAX_FIELDS_BYTES = 64 * 1024


def _read_bytes(path: str) -> Optional[bytes]:
    """The file's bytes, or ``None`` when it is not there. Any other error is raised, and so is
    a file too long to be one of ours (rather than reading part of it)."""
    try:
        with open(path, "rb") as handle:
            raw = handle.read(_MAX_FIELDS_BYTES + 1)
    except FileNotFoundError:
        return None
    if len(raw) > _MAX_FIELDS_BYTES:
        raise OSError(f"longer than {_MAX_FIELDS_BYTES} bytes")
    return raw


# ------------------------------------------------------------------------------------------
#  The pointer
# ------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Pointer:
    """``<base>\\location.txt``: the chosen data folder and the copy of the data set in it."""

    root: str
    dataset_id: str
    copy_id: str
    #: The user chose a drive whose permissions cannot be checked (exFAT): "Use it anyway".
    unprotected: bool = False


@dataclass(frozen=True)
class PointerBroken:
    """A pointer file that is there but cannot be read. Never taken as "no pointer": the
    program would then open the base folder, and offer to download everything again."""

    reason: str


def pointer_path() -> str:
    return os.path.join(base_dir(), POINTER_FILENAME)


def journal_path() -> str:
    return os.path.join(base_dir(), JOURNAL_FILENAME)


def base_lock_path() -> str:
    return os.path.join(base_dir(), BASE_LOCK_FILENAME)


def startup_log_path() -> str:
    return os.path.join(base_dir(), STARTUP_LOG_FILENAME)


def read_pointer() -> Union[Pointer, PointerBroken, None]:
    """The pointer on disk now: a ``Pointer``, ``None`` when there is no pointer file, or a
    ``PointerBroken`` when there is one that cannot be read."""
    try:
        raw = _read_bytes(pointer_path())
    except OSError as e:
        return PointerBroken(f"cannot be read: {e.strerror or e}")
    if raw is None:
        return None
    try:
        fields = _parse_fields(raw, ("root", "dataset_id", "copy_id"))
        if not fields["root"] or not os.path.isabs(fields["root"]):
            raise _Unreadable("root is not a full path")
        if fields.get("unprotected", "0") not in ("0", "1"):
            raise _Unreadable("unprotected is neither 0 nor 1")
    except _Unreadable as e:
        return PointerBroken(str(e))
    return Pointer(root=fields["root"], dataset_id=fields["dataset_id"],
                   copy_id=fields["copy_id"], unprotected=fields.get("unprotected") == "1")


def write_pointer(pointer: Pointer) -> None:
    """Write the pointer. The caller holds the base lock (``BASE_LOCK_FILENAME``)."""
    if not os.path.isabs(pointer.root):
        raise ValueError(f"the pointer's root must be a full path: {pointer.root!r}")
    if not (_valid_id(pointer.dataset_id) and _valid_id(pointer.copy_id)):
        raise ValueError("the pointer's ids must be ids made by new_id()")
    _write_atomic(pointer_path(), _render_fields((
        ("root", pointer.root),
        ("dataset_id", pointer.dataset_id),
        ("copy_id", pointer.copy_id),
        ("unprotected", "1" if pointer.unprotected else "0"),
    )))


def journal_present() -> bool:
    """Whether a move is asked for, under way or finishing (``move.json`` at the base)."""
    return os.path.lexists(journal_path())


def journal_switched(pointer: Union["Pointer", "PointerBroken", None]) -> bool:
    """Whether the move journal records a move whose switch has happened: ``pointer`` names the
    journal's new copy (its data set, its ``new_copy_id``, its target folder). Only the old copy
    is then left to delete, which the program never opens, so the new copy may be opened; the
    start gate deletes the old one first. ``False`` for a journal that cannot be read: that one
    is a pending move. The journal's format is desktop/data_move.py's."""
    if not isinstance(pointer, Pointer):
        return False
    try:
        with open(journal_path(), "rb") as handle:
            fields = json.loads(handle.read().decode("utf-8"))
        same = (isinstance(fields, dict) and fields.get("dataset_id") == pointer.dataset_id
                and fields.get("new_copy_id") == pointer.copy_id and isinstance(fields.get("to"), str))
        return same and (os.path.normcase(os.path.abspath(fields["to"]))
                         == os.path.normcase(os.path.abspath(pointer.root)))
    except (OSError, ValueError):
        return False


# The pointer as this process read it when it was enabled. ``root()`` and everything under it
# come from this one reading, so a pointer another copy rewrites later changes nothing here:
# the start gate compares it with the file (``location_changed``) and restarts.
_pointer_on = False
_pointer_read: Union[Pointer, PointerBroken, None] = None
# Whether the move journal was there when the pointer was read.
_journal_seen = False


def enable_pointer() -> None:
    """Read the pointer, once, and let it decide ``root()`` for the rest of this process.

    Only the desktop program calls this, as it starts. ``Config`` turns it off again
    (``disable_pointer``) when ``GENIZAH_INDEX_DIR`` or the portable folder decides the index
    folder: a portable copy never reads data from another drive."""
    global _pointer_on, _pointer_read, _journal_seen
    _pointer_read = read_pointer()
    _journal_seen = journal_present()
    _pointer_on = True


def disable_pointer() -> None:
    """Back to the base folder, whatever pointer is on disk."""
    global _pointer_on, _pointer_read, _journal_seen
    _pointer_on = False
    _pointer_read = None
    _journal_seen = False


def pointer_enabled() -> bool:
    return _pointer_on


def pointer_as_read() -> Union[Pointer, PointerBroken, None]:
    """What ``enable_pointer`` read (``None`` too when the pointer is not enabled)."""
    return _pointer_read if _pointer_on else None


def active_pointer() -> Optional[Pointer]:
    """The pointer ``root()`` follows: enabled, present and readable; otherwise ``None``."""
    return _pointer_read if _pointer_on and isinstance(_pointer_read, Pointer) else None


def pointer_changed() -> bool:
    """Whether the pointer on disk differs from what this process read (another copy of the
    program changed it). Always ``False`` when the pointer is not enabled."""
    return _pointer_on and read_pointer() != _pointer_read


def location_changed() -> bool:
    """Whether the pointer on disk, or the move journal's presence, differs from what this
    process read when the pointer was enabled: another copy of the program changed where the
    data is kept. Always ``False`` when the pointer is not enabled."""
    return _pointer_on and (pointer_changed() or journal_present() != _journal_seen)


def data_lock_path(folder: Optional[str] = None) -> str:
    """The data lock of ``folder`` (of ``root()`` by default): ``GenizahSearchPro.lock`` beside
    the entries, outside them, so a copy of the entries never carries it."""
    return os.path.join(root() if folder is None else folder, DATA_LOCK_FILENAME)


# ------------------------------------------------------------------------------------------
#  The marker
# ------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Marker:
    """``<root>\\GenizahSearchPro-data.txt``: which data set, which copy, and its state."""

    dataset_id: str
    copy_id: str
    created: str
    state: str = ACTIVE


@dataclass(frozen=True)
class MarkerBroken:
    reason: str


def marker_path(folder: str) -> str:
    return os.path.join(folder, MARKER_FILENAME)


def new_marker(dataset_id: Optional[str] = None) -> Marker:
    """The marker of a new copy: of a new data set, or of ``dataset_id``."""
    return Marker(dataset_id=dataset_id or new_id(), copy_id=new_id(),
                  created=datetime.now(timezone.utc).isoformat(timespec="seconds"))


def read_marker(folder: str) -> Union[Marker, MarkerBroken, None]:
    """The folder's marker, ``None`` when it has none, or ``MarkerBroken``."""
    try:
        raw = _read_bytes(marker_path(folder))
    except OSError as e:
        return MarkerBroken(f"cannot be read: {e.strerror or e}")
    if raw is None:
        return None
    try:
        fields = _parse_fields(raw, ("dataset_id", "copy_id", "created", "state"))
        if fields["state"] not in (ACTIVE, RETIRING):
            raise _Unreadable(f"state {fields['state']!r} is unknown")
    except _Unreadable as e:
        return MarkerBroken(str(e))
    return Marker(dataset_id=fields["dataset_id"], copy_id=fields["copy_id"],
                  created=fields["created"], state=fields["state"])


def write_marker(folder: str, marker: Marker) -> None:
    """Write the folder's marker. The caller holds the folder's data lock."""
    if not (_valid_id(marker.dataset_id) and _valid_id(marker.copy_id)):
        raise ValueError("the marker's ids must be ids made by new_id()")
    if marker.state not in (ACTIVE, RETIRING):
        raise ValueError(f"unknown marker state {marker.state!r}")
    _write_atomic(marker_path(folder), _render_fields((
        ("dataset_id", marker.dataset_id),
        ("copy_id", marker.copy_id),
        ("created", marker.created),
        ("state", marker.state),
    )))


# ------------------------------------------------------------------------------------------
#  The state
# ------------------------------------------------------------------------------------------

@dataclass(frozen=True)
class Status:
    """What ``inspect`` found: the state, what it read, and why (for the log, not the user)."""

    state: str
    pointer: Optional[Pointer] = None
    marker: Optional[Marker] = None
    reason: str = ""


def inspect() -> Status:
    """Whether the program may open the data, and if not, why.

    With the pointer not enabled, or no pointer (the base folder, as always), the state is
    ``OK`` without further checks. Otherwise it reads the pointer as this process read it, the
    journal (whether its switch has happened: ``journal_switched``), the root's marker (text)
    and the root's access list -- and opens nothing else. No pickle is read to decide it."""
    if not _pointer_on:
        return Status(OK, reason="the pointer is not enabled in this process")
    read = _pointer_read
    if isinstance(read, PointerBroken):
        return Status(BROKEN, reason=f"{POINTER_FILENAME}: {read.reason}")
    if journal_present() and not journal_switched(read):
        return Status(PENDING_MOVE, pointer=read, reason=f"{JOURNAL_FILENAME} is present")
    if read is None:
        return Status(OK, reason="no pointer: the base folder")
    return check_root(read)


def state() -> str:
    """``inspect().state``: one of ``STATES``."""
    return inspect().state


def check_root(pointer: Pointer) -> Status:
    """Whether ``pointer.root`` holds the copy the pointer names, and is safe to open."""
    folder = pointer.root
    if not os.path.isdir(folder):
        return Status(MISSING, pointer=pointer, reason="the folder is not there")
    marker = read_marker(folder)
    if marker is None:
        return Status(MISSING, pointer=pointer, reason="the folder has no marker")
    if isinstance(marker, MarkerBroken):
        return Status(MISSING, pointer=pointer, reason=f"the marker: {marker.reason}")
    if marker.state != ACTIVE:
        return Status(OTHER, pointer=pointer, marker=marker, reason="a copy being deleted")
    if marker.dataset_id != pointer.dataset_id:
        return Status(OTHER, pointer=pointer, marker=marker, reason="another data set")
    if marker.copy_id != pointer.copy_id:
        return Status(STALE, pointer=pointer, marker=marker, reason="an older copy")
    if not pointer.unprotected:
        problem = access_problem(folder)
        if problem:
            return Status(UNSAFE, pointer=pointer, marker=marker, reason=problem)
    return Status(OK, pointer=pointer, marker=marker)


def marker_holds(pointer: Optional[Pointer]) -> bool:
    """Whether ``pointer.root`` still carries an active marker with the pointer's ids, read
    again now; ``True`` with no pointer (the base folder carries none). For a read just before a
    pickle there is opened, after ``state()`` said ``OK``: the disk behind a drive letter may
    have changed in between."""
    if pointer is None:
        return True
    marker = read_marker(pointer.root)
    return (isinstance(marker, Marker) and marker.state == ACTIVE
            and marker.dataset_id == pointer.dataset_id and marker.copy_id == pointer.copy_id)


# ------------------------------------------------------------------------------------------
#  Who can change a folder
# ------------------------------------------------------------------------------------------

# Well-known accounts, as string SIDs.
SYSTEM_SID = "S-1-5-18"
ADMINISTRATORS_SID = "S-1-5-32-544"

# Access-entry kinds and flags (winnt.h).
_ALLOWED_TYPES = (0x0, 0x9)    # ACCESS_ALLOWED_ACE_TYPE, ACCESS_ALLOWED_CALLBACK_ACE_TYPE
_DENIED_TYPES = (0x1, 0x6, 0xA, 0xC)  # ACCESS_DENIED (plain, object, callback, callback object)
INHERIT_ONLY_ACE = 0x08
INHERITED_ACE = 0x10

#: Access that lets an account change a file or folder: write or append data (add a file or a
#: subfolder), write its attributes or extended attributes, delete it or a child, change its
#: permissions or owner, and the generic rights that include these.
WRITE_MASK = (0x0002 | 0x0004 | 0x0010 | 0x0040 | 0x0100   # data, append, EA, delete child, attrs
              | 0x00010000 | 0x00040000 | 0x00080000         # DELETE, WRITE_DAC, WRITE_OWNER
              | 0x10000000 | 0x40000000)                     # GENERIC_ALL, GENERIC_WRITE


@dataclass(frozen=True)
class Ace:
    """One entry of an access list: its type (``ACE_HEADER.AceType``), flags, access mask and
    account. ``sid`` is empty for an entry whose account was not read (a deny entry)."""

    ace_type: int
    flags: int
    mask: int
    sid: str = ""


@dataclass(frozen=True)
class Security:
    """A file's owner and access list; ``dacl`` is ``None`` for a null list (full access for
    everyone)."""

    owner: str
    dacl: Optional[List[Ace]]


def rule_problem(security: Security, trusted: Sequence[str]) -> Optional[str]:
    """Why ``security`` lets an account outside ``trusted`` change the file, or ``None``.

    The rule (the protection ``%LOCALAPPDATA%\\GenizahSearchPro`` has today): the folder's
    owner is trusted; there is an access list; and every entry that allows changing the file names a
    trusted account, whether it is inherited or explicit. Deny entries only take access away,
    and inherit-only entries apply to children only, so both are passed over. An allowing entry
    of a kind this check does not read fails: it cannot be shown to be harmless."""
    if security.owner not in trusted:
        return f"owned by {security.owner}"
    if security.dacl is None:
        return "no access list: everyone has full access"
    for ace in security.dacl:
        if ace.flags & INHERIT_ONLY_ACE or ace.ace_type in _DENIED_TYPES:
            continue
        if ace.ace_type not in _ALLOWED_TYPES:
            return f"an access entry of a kind that cannot be checked ({ace.ace_type})"
        if ace.mask & WRITE_MASK and ace.sid not in trusted:
            how = "an inherited" if ace.flags & INHERITED_ACE else "an"
            return f"{how} access entry lets {ace.sid} change it"
    return None


def trusted_sids() -> List[str]:
    """The accounts that may change the data: the user, SYSTEM and Administrators."""
    user = _win32_user_sid()
    return ([user] if user else []) + [SYSTEM_SID, ADMINISTRATORS_SID]


def access_problem(path: str) -> Optional[str]:
    """Why other accounts on this computer can change ``path``, or ``None``.

    On Windows, ``rule_problem`` over the path's owner and access list. Elsewhere (a developer
    machine), the nearest equivalent: owned by this user or root, and not writable by group or
    others. A path that cannot be checked is a problem, never a pass."""
    try:
        if sys.platform == "win32":
            return rule_problem(_win32_security(path), trusted_sids())
        st = os.lstat(path)
    except OSError as e:
        return f"cannot be checked: {e.strerror or e}"
    if st.st_uid not in (os.getuid(), 0):
        return f"owned by user {st.st_uid}"
    if st.st_mode & 0o022:
        return "other accounts can write to it"
    return None


def is_link(path: str) -> bool:
    """Whether ``path`` is a junction, a symbolic link or any other reparse point. A recursive
    delete walks a junction as a folder (on 2026-11-04 that emptied a checkout's data)."""
    try:
        st = os.lstat(path)
    except OSError:
        return False
    if stat.S_ISLNK(st.st_mode):
        return True
    return bool(getattr(st, "st_file_attributes", 0) & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))


def link_on_path(path: str) -> Optional[str]:
    """The first junction or link on ``path`` or above it, or ``None``."""
    current = os.path.abspath(path)
    while True:
        if is_link(current):
            return current
        parent = os.path.dirname(current)
        if parent == current:
            return None
        current = parent


class _Enough(Exception):
    """The adoption walk has found as many problems as it reports."""


def adoption_problems(folder: str, limit: int = 20,
                      check: Optional[Callable[[str], Optional[str]]] = None) -> List[str]:
    """What stops the program from opening ``folder``, a data folder it did not make or has not
    used before: up to ``limit`` lines, empty when it may.

    The folder, every folder between it and an entry (``cache`` for ``cache\\puzzle``) and
    every file and folder in its entries (``ENTRY_NAMES``) must pass the rule
    (``access_problem``), and none of them, nor anything above the folder, may be a junction or
    a link. Nothing is opened: the walk only reads names, attributes and access lists, and it
    never goes through a link."""
    check = check or access_problem
    problems: List[str] = []

    def note(path: str, why: str) -> None:
        problems.append(f"{path}: {why}")
        if len(problems) >= limit:
            raise _Enough

    def passable(path: str) -> bool:
        """Check ``path``; whether the walk may go on below it."""
        if is_link(path):
            note(path, "a junction or link")
            return False
        why = check(path)
        if why:
            note(path, why)
        return os.path.isdir(path)

    try:
        link = link_on_path(folder)
        if link:
            note(link, "a junction or link")
            return problems
        if not passable(folder):
            return problems
        between: Dict[str, bool] = {}              # a folder above an entry -> walk below it
        for name in ENTRY_NAMES:
            parent, through = folder, True
            for part in name.split(os.sep)[:-1]:
                parent = os.path.join(parent, part)
                if parent not in between:
                    between[parent] = os.path.lexists(parent) and passable(parent)
                if not between[parent]:
                    through = False
                    break
            top = os.path.join(folder, name)
            if not through or not os.path.lexists(top):
                continue
            stack = [top]
            while stack:
                path = stack.pop()
                if passable(path):
                    try:
                        stack.extend(entry.path for entry in os.scandir(path))
                    except OSError as e:
                        note(path, f"cannot be listed: {e.strerror or e}")
    except _Enough:
        pass
    return problems


def make_private(folder: str) -> None:
    """Give ``folder``, which the program has just made, an access list of its own: full control
    for the user, SYSTEM and Administrators, and nothing inherited from the drive. Everything
    later made or copied inside it inherits that list. (Elsewhere than Windows: mode 0700.)"""
    if sys.platform == "win32":
        _win32_make_private(folder, _win32_user_sid())
    else:
        os.chmod(folder, 0o700)


# ------------------------------------------------------------------------------------------
#  Windows calls (ctypes). Tests replace these functions.
# ------------------------------------------------------------------------------------------

def _win32_api():
    import ctypes
    from ctypes import wintypes

    advapi32 = ctypes.WinDLL("advapi32", use_last_error=True)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    advapi32.GetNamedSecurityInfoW.restype = wintypes.DWORD
    advapi32.GetNamedSecurityInfoW.argtypes = [
        wintypes.LPCWSTR, ctypes.c_int, wintypes.DWORD,
        ctypes.POINTER(ctypes.c_void_p), ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(ctypes.c_void_p), ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(ctypes.c_void_p)]
    advapi32.SetNamedSecurityInfoW.restype = wintypes.DWORD
    advapi32.SetNamedSecurityInfoW.argtypes = [
        wintypes.LPWSTR, ctypes.c_int, wintypes.DWORD, ctypes.c_void_p, ctypes.c_void_p,
        ctypes.c_void_p, ctypes.c_void_p]
    advapi32.GetAce.restype = wintypes.BOOL
    advapi32.GetAce.argtypes = [ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(ctypes.c_void_p)]
    advapi32.ConvertSidToStringSidW.restype = wintypes.BOOL
    advapi32.ConvertSidToStringSidW.argtypes = [ctypes.c_void_p, ctypes.POINTER(wintypes.LPWSTR)]
    advapi32.ConvertStringSecurityDescriptorToSecurityDescriptorW.restype = wintypes.BOOL
    advapi32.ConvertStringSecurityDescriptorToSecurityDescriptorW.argtypes = [
        wintypes.LPCWSTR, wintypes.DWORD, ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(wintypes.ULONG)]
    advapi32.GetSecurityDescriptorDacl.restype = wintypes.BOOL
    advapi32.GetSecurityDescriptorDacl.argtypes = [
        ctypes.c_void_p, ctypes.POINTER(wintypes.BOOL), ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(wintypes.BOOL)]
    advapi32.OpenProcessToken.restype = wintypes.BOOL
    advapi32.OpenProcessToken.argtypes = [wintypes.HANDLE, wintypes.DWORD,
                                          ctypes.POINTER(wintypes.HANDLE)]
    advapi32.GetTokenInformation.restype = wintypes.BOOL
    advapi32.GetTokenInformation.argtypes = [wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p,
                                             wintypes.DWORD, ctypes.POINTER(wintypes.DWORD)]
    kernel32.GetCurrentProcess.restype = wintypes.HANDLE
    kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel32.LocalFree.restype = ctypes.c_void_p
    kernel32.LocalFree.argtypes = [ctypes.c_void_p]
    return ctypes, wintypes, advapi32, kernel32


def _win32_sid_string(sid_pointer) -> str:
    ctypes, wintypes, advapi32, kernel32 = _win32_api()
    text = wintypes.LPWSTR()
    if not advapi32.ConvertSidToStringSidW(sid_pointer, ctypes.byref(text)):
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        return text.value
    finally:
        kernel32.LocalFree(ctypes.cast(text, ctypes.c_void_p))


_user_sid_cache: Optional[str] = None


def _win32_user_sid() -> str:
    """The signed-in user's SID, from this process's token."""
    global _user_sid_cache
    if _user_sid_cache is not None:
        return _user_sid_cache
    if sys.platform != "win32":
        return ""
    ctypes, wintypes, advapi32, kernel32 = _win32_api()
    token = wintypes.HANDLE()
    if not advapi32.OpenProcessToken(kernel32.GetCurrentProcess(), 0x0008,  # TOKEN_QUERY
                                     ctypes.byref(token)):
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        size = wintypes.DWORD()
        advapi32.GetTokenInformation(token, 1, None, 0, ctypes.byref(size))  # TokenUser
        buffer = ctypes.create_string_buffer(size.value)
        if not advapi32.GetTokenInformation(token, 1, buffer, size, ctypes.byref(size)):
            raise ctypes.WinError(ctypes.get_last_error())
        # TOKEN_USER is SID_AND_ATTRIBUTES, whose first field is the PSID.
        sid_pointer = ctypes.c_void_p.from_buffer(buffer).value
        _user_sid_cache = _win32_sid_string(ctypes.c_void_p(sid_pointer))
        return _user_sid_cache
    finally:
        kernel32.CloseHandle(token)


def _win32_security(path: str) -> Security:
    """``path``'s owner and access list, through ``GetNamedSecurityInfoW``."""
    ctypes, wintypes, advapi32, kernel32 = _win32_api()
    owner = ctypes.c_void_p()
    dacl = ctypes.c_void_p()
    descriptor = ctypes.c_void_p()
    error = advapi32.GetNamedSecurityInfoW(
        path, 1, 0x1 | 0x4,  # SE_FILE_OBJECT; OWNER_ and DACL_SECURITY_INFORMATION
        ctypes.byref(owner), None, ctypes.byref(dacl), None, ctypes.byref(descriptor))
    if error:
        raise ctypes.WinError(error)
    try:
        owner_sid = _win32_sid_string(owner)
        if not dacl.value:
            return Security(owner=owner_sid, dacl=None)
        ace_count = ctypes.c_uint16.from_address(dacl.value + 4).value  # ACL.AceCount
        aces: List[Ace] = []
        for index in range(ace_count):
            entry = ctypes.c_void_p()
            if not advapi32.GetAce(dacl, index, ctypes.byref(entry)):
                raise ctypes.WinError(ctypes.get_last_error())
            ace_type = ctypes.c_uint8.from_address(entry.value).value
            flags = ctypes.c_uint8.from_address(entry.value + 1).value
            if ace_type in _ALLOWED_TYPES or ace_type in (0x1, 0xA):
                # ACE_HEADER (4 bytes), ACCESS_MASK (4 bytes), then the SID.
                mask = ctypes.c_uint32.from_address(entry.value + 4).value
                sid = _win32_sid_string(ctypes.c_void_p(entry.value + 8))
                aces.append(Ace(ace_type, flags, mask, sid))
            else:
                aces.append(Ace(ace_type, flags, 0))
        return Security(owner=owner_sid, dacl=aces)
    finally:
        kernel32.LocalFree(descriptor)


def _win32_make_private(folder: str, user_sid: str) -> None:
    """A protected access list: full control, inherited by files and folders, for the user,
    SYSTEM and Administrators, and nothing from the drive."""
    ctypes, wintypes, advapi32, kernel32 = _win32_api()
    sddl = f"D:P(A;OICI;FA;;;{user_sid})(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)"
    descriptor = ctypes.c_void_p()
    if not advapi32.ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl, 1, ctypes.byref(descriptor), None):  # SDDL_REVISION_1
        raise ctypes.WinError(ctypes.get_last_error())
    try:
        present = wintypes.BOOL()
        defaulted = wintypes.BOOL()
        dacl = ctypes.c_void_p()
        if not advapi32.GetSecurityDescriptorDacl(descriptor, ctypes.byref(present),
                                                  ctypes.byref(dacl), ctypes.byref(defaulted)):
            raise ctypes.WinError(ctypes.get_last_error())
        error = advapi32.SetNamedSecurityInfoW(
            folder, 1, 0x4 | 0x80000000,  # DACL_ and PROTECTED_DACL_SECURITY_INFORMATION
            None, None, dacl, None)
        if error:
            raise ctypes.WinError(error)
    finally:
        kernel32.LocalFree(descriptor)
