# -*- coding: utf-8 -*-
"""Choosing a folder for the research data: what a pick means, and its checks (plan section 3.7).

:func:`check` takes the folder the user picked and says what stands in the way, in the order the
plan gives:

1. **What the pick means** (:func:`target_folder`): ``<picked>\\GenizahSearchPro``, unless the
   picked folder holds a marker or is itself named GenizahSearchPro.
2. **Refused** (``Check.refused``; any one, and the folder cannot hold the data):
   - a network drive: a UNC path, a drive of that type, or a letter mapped to a share;
   - a letter that stands for another folder (``subst``), or a folder whose final path cannot
     be read;
   - a FAT or FAT32 drive (one index file passes 4 GB);
   - a folder the program cannot write to;
   - the folder the data is in now, a folder inside it or around it, or inside or around any
     folder of the data (a legacy index included), or the program's own base folder's inside;
   - a junction or link on the path.
3. **Warned** (``Check.warnings``): a removable drive; exFAT, which has no permissions, so using
   it needs an explicit choice (``Check.unprotected``).
4. **What is already there** (``Check.found``): nothing (``EMPTY``), an older copy of this data
   set (``OLDER_COPY``), or another data set (``OTHER_DATA``), with its marker and size. Refused: a
   copy being deleted, an unreadable record, and the program's folders with no record.
5. **A move's own needs** (``Check.move_problems``): room for the data and a margin, on the same
   drive too (a move always copies); paths Windows can hold, counted with the staging names a
   move copies into first.

Nothing is created or changed by a check. The Windows calls sit behind one seam, :class:`System`
(:class:`Windows` there, :class:`Other` elsewhere), so the checks are tested on Linux with a stub.
A check walks the data to measure it: call it off the UI thread.
"""
from __future__ import annotations

import logging
import os
import shutil
import stat
import uuid
from dataclasses import dataclass, field
from typing import List, Optional, Sequence

from desktop.data_wording import ltr, size_text
from genizah_core import tr
from shared import data_location as dl

logger = logging.getLogger("genizah." + __name__)

# Drive types (GetDriveTypeW).
UNKNOWN, REMOVABLE, FIXED, REMOTE, CDROM, RAMDISK = "unknown", "removable", "fixed", "remote", "cdrom", "ramdisk"
_DRIVE_TYPES = {2: REMOVABLE, 3: FIXED, 4: REMOTE, 5: CDROM, 6: RAMDISK}

# What a folder already holds.
EMPTY, OLDER_COPY, OTHER_DATA = "empty", "older_copy", "other_data"

#: Room a move needs beyond the data itself: the index's margin and a database's, as for a
#: download (``desktop/index_download.py::DISK_MARGIN``, ``desktop/data_update.py::DISK_MARGIN_BYTES``).
MOVE_MARGIN = 512 * 1024 * 1024 + 50 * 1024 * 1024

#: The longest file path and folder path Windows takes where long paths are off (MAX_PATH less its
#: terminating null; a folder also leaves room for an 8.3 file name). Long paths are not assumed.
MAX_FILE_PATH = 259
MAX_FOLDER_PATH = 247

#: A staged entry is ``<entry>.moving-<move_id>``: the characters a staged path has beyond the final.
STAGING_EXTRA = len(dl.STAGING_SUFFIX) + dl.MOVE_ID_LENGTH


def path_units(text: str) -> int:
    """A path's length as Windows counts it: UTF-16 units, so a character beyond the BMP (an
    emoji) is two. ``surrogatepass``: a name Python decoded with ``surrogateescape`` still counts."""
    return len(text.encode("utf-16-le", "surrogatepass")) // 2


# --------------------------------------------------------------------------- the Windows seam

class System:
    """What the checks ask the operating system. Tests replace it."""

    case_insensitive = False

    def drive_type(self, path: str) -> str:
        return FIXED

    def file_system(self, path: str) -> str:
        """The file system's name (``NTFS``, ``exFAT``, ``FAT32``...), or ``""`` when unknown."""
        return ""

    def final_path(self, path: str) -> Optional[str]:
        """The path the system resolves ``path`` (an existing folder) to; ``None`` when it cannot."""
        return os.path.realpath(path)

    def free_bytes(self, path: str) -> Optional[int]:
        try:
            return shutil.disk_usage(path).free
        except OSError:
            return None

    def fixed_drives(self) -> List[str]:
        """The roots of the fixed drives (``C:\\``, ``D:\\``): where a move could go. None but on Windows."""
        return []

    def can_write(self, folder: str) -> bool:
        """Whether a file can be made, and removed, in ``folder`` (which exists). One try under a
        new name. Not ``tempfile.mkstemp``: on Windows it tries again after "access denied" in a
        folder that is not read-only, up to ``os.TMP_MAX`` (2**31) times, so on ``C:\\``, which
        refuses files to a user who is not running as administrator, the check never ended."""
        name = os.path.join(folder, ".genizah-write-test-" + uuid.uuid4().hex)
        try:
            handle = os.open(name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0), 0o600)
        except OSError:
            return False
        try:
            os.close(handle)
            os.remove(name)
        except OSError:
            logger.warning("Could not remove the write test %s", name)
        return True


class Other(System):
    """Not Windows (a developer's machine): no drive types or file system names."""


class Windows(System):
    """The Win32 calls (ctypes)."""

    case_insensitive = True

    @staticmethod
    def _api():
        import ctypes
        from ctypes import wintypes
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.GetVolumePathNameW.argtypes = [wintypes.LPCWSTR, wintypes.LPWSTR, wintypes.DWORD]
        kernel32.GetDriveTypeW.argtypes = [wintypes.LPCWSTR]
        kernel32.GetDriveTypeW.restype = wintypes.UINT
        kernel32.GetVolumeInformationW.argtypes = [
            wintypes.LPCWSTR, wintypes.LPWSTR, wintypes.DWORD, ctypes.POINTER(wintypes.DWORD),
            ctypes.POINTER(wintypes.DWORD), ctypes.POINTER(wintypes.DWORD), wintypes.LPWSTR, wintypes.DWORD]
        kernel32.CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, ctypes.c_void_p,
                                         wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
        kernel32.CreateFileW.restype = wintypes.HANDLE
        kernel32.GetFinalPathNameByHandleW.argtypes = [wintypes.HANDLE, wintypes.LPWSTR, wintypes.DWORD,
                                                       wintypes.DWORD]
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        kernel32.GetLogicalDrives.argtypes = []
        kernel32.GetLogicalDrives.restype = wintypes.DWORD
        return ctypes, wintypes, kernel32

    def _volume_root(self, path: str) -> str:
        ctypes, wintypes, kernel32 = self._api()
        buffer = ctypes.create_unicode_buffer(1024)
        if not kernel32.GetVolumePathNameW(path, buffer, len(buffer)):
            raise ctypes.WinError(ctypes.get_last_error())
        return buffer.value

    def drive_type(self, path: str) -> str:
        ctypes, wintypes, kernel32 = self._api()
        try:
            return _DRIVE_TYPES.get(kernel32.GetDriveTypeW(self._volume_root(path)), UNKNOWN)
        except OSError:
            logger.warning("No drive type for %s", path, exc_info=True)
            return UNKNOWN

    def file_system(self, path: str) -> str:
        ctypes, wintypes, kernel32 = self._api()
        name = ctypes.create_unicode_buffer(261)
        try:
            ok = kernel32.GetVolumeInformationW(self._volume_root(path), None, 0, None, None, None, name,
                                                len(name))
        except OSError:
            ok = False
        if not ok:
            logger.warning("No file system name for %s", path)
            return ""
        return name.value

    def fixed_drives(self) -> List[str]:
        ctypes, wintypes, kernel32 = self._api()
        mask = kernel32.GetLogicalDrives()
        roots = [chr(ord("A") + i) + ":\\" for i in range(26) if mask & (1 << i)]
        return [root for root in roots if _DRIVE_TYPES.get(kernel32.GetDriveTypeW(root)) == FIXED]

    def final_path(self, path: str) -> Optional[str]:
        ctypes, wintypes, kernel32 = self._api()
        share = 0x1 | 0x2 | 0x4                    # FILE_SHARE_READ | WRITE | DELETE
        handle = kernel32.CreateFileW(path, 0, share, None, 3, 0x02000000, None)  # OPEN_EXISTING, BACKUP_SEMANTICS
        if handle in (None, wintypes.HANDLE(-1).value):
            logger.warning("Could not open %s: %s", path, ctypes.WinError(ctypes.get_last_error()))
            return None
        try:
            buffer = ctypes.create_unicode_buffer(32768)
            length = kernel32.GetFinalPathNameByHandleW(handle, buffer, len(buffer), 0)
            return buffer.value if 0 < length < len(buffer) else None
        finally:
            kernel32.CloseHandle(handle)


def system() -> System:
    """The seam for this computer."""
    return Windows() if os.name == "nt" else Other()


# --------------------------------------------------------------------------- paths

def _plain(path: str) -> str:
    """``path`` without the long-path prefix: ``\\\\?\\UNC\\srv`` is ``\\\\srv``, ``\\\\?\\C:`` is ``C:``."""
    if path.startswith("\\\\?\\UNC\\"):
        return "\\\\" + path[len("\\\\?\\UNC\\"):]
    if path.startswith("\\\\?\\"):
        return path[len("\\\\?\\"):]
    return path


def _key(path: str, case_insensitive: bool) -> str:
    key = os.path.normcase(os.path.normpath(_plain(path)))
    if len(key) > 1:
        key = key.rstrip("\\/") or key
    return key.casefold() if case_insensitive else key


def same_path(a: str, b: str, case_insensitive: bool) -> bool:
    """Whether two paths name the same place, the long-path prefix and (on Windows) case aside."""
    return _key(a, case_insensitive) == _key(b, case_insensitive)


def within(path: str, folder: str, case_insensitive: bool) -> bool:
    """Whether ``path`` is ``folder`` or inside it."""
    p, f = _key(path, case_insensitive), _key(folder, case_insensitive)
    return p == f or p.startswith(f.rstrip("\\/") + os.sep)


def _is_unc(path: str) -> bool:
    return path.startswith("\\\\") or (os.name == "nt" and path.startswith("//"))


def _existing(folder: str) -> str:
    """``folder``, or the nearest folder above it that exists."""
    while not os.path.exists(folder):
        parent = os.path.dirname(folder)
        if parent == folder:
            break
        folder = parent
    return folder


def target_folder(picked: str) -> str:
    """The data folder a pick means: the picked folder when it holds a marker or is named
    GenizahSearchPro; otherwise the GenizahSearchPro folder inside it."""
    picked = os.path.abspath(picked)
    if (os.path.basename(picked).casefold() == dl.APP_FOLDER.casefold()
            or os.path.lexists(dl.marker_path(picked))):
        return picked
    return os.path.join(picked, dl.APP_FOLDER)


# --------------------------------------------------------------------------- the measure

@dataclass(frozen=True)
class Measure:
    """The data's size, and its longest file and folder paths relative to the data folder
    (each begins with the entry's name)."""

    bytes: int
    longest_file: int
    longest_folder: int


def measure(entries: Sequence[dl.Entry]) -> Measure:
    """Walk the data once (``data_location.walk_entries``: no link followed)."""
    total, longest_file = 0, 0
    longest_folder = max((path_units(e.name) for e in entries), default=0)
    for entry, rel, st in dl.walk_entries(entries):
        length = path_units(entry.name) + 1 + path_units(rel)
        if stat.S_ISDIR(st.st_mode):
            longest_folder = max(longest_folder, length)
        elif stat.S_ISREG(st.st_mode):
            total += st.st_size
            longest_file = max(longest_file, length)
    return Measure(total, longest_file, longest_folder)


def too_long(folder: str, m: Measure) -> bool:
    """Whether a staged path under ``folder`` would pass what Windows takes."""
    extra = path_units(folder) + 1 + STAGING_EXTRA
    return extra + m.longest_file > MAX_FILE_PATH or extra + m.longest_folder > MAX_FOLDER_PATH


# --------------------------------------------------------------------------- the check

@dataclass(frozen=True)
class Problem:
    """One reason, with a code tests and callers can tell apart, and its sentence."""

    code: str
    text: str


@dataclass
class Check:
    """What stands in the way of using ``folder`` for the research data."""

    folder: str
    refused: List[Problem] = field(default_factory=list)
    warnings: List[Problem] = field(default_factory=list)
    found: str = EMPTY
    marker: Optional[dl.Marker] = None
    found_size: int = 0
    unprotected: bool = False
    measured: Measure = Measure(0, 0, 0)
    need: int = 0
    free: Optional[int] = None

    def move_problems(self, delete_found: bool = False) -> List[Problem]:
        """What stands in the way of moving the data here: path length and room. With
        ``delete_found``, the older copy found here is deleted first, and its room counts."""
        problems = []
        if too_long(self.folder, self.measured):
            problems.append(Problem("length", tr(
                "Some of the data's files would have paths longer than Windows allows in {folder}. "
                "Choose a folder with a shorter path.").format(folder=ltr(self.folder))))
        if self.free is not None:
            room = self.free + (self.found_size if delete_found else 0)
            if self.need > room:
                problems.append(Problem("room", tr(
                    "There is not enough room for the data in {folder}: the move needs {need}, and the "
                    "drive has {free} free.").format(folder=ltr(self.folder), need=size_text(self.need),
                                                      free=size_text(room) or ltr("0.0 MB"))))
        return problems


def _found(folder: str, current: Optional[dl.Marker], shown: str, result: Check) -> None:
    """Step 4: what ``folder`` holds already."""
    marker = dl.read_marker(folder)
    if isinstance(marker, dl.MarkerBroken):
        result.refused.append(Problem("unreadable", tr(
            "The record of the research data in this folder cannot be read.")))
    elif isinstance(marker, dl.Marker):
        if marker.state != dl.ACTIVE:
            result.refused.append(Problem("retiring", tr(
                "This folder holds a copy of the research data that was being deleted.")))
        elif current is not None and marker.dataset_id == current.dataset_id:
            if marker.copy_id == current.copy_id:
                result.refused.append(Problem("same", tr(
                    "The research data is already kept in {folder}.").format(folder=shown)))
            else:
                result.found, result.marker = OLDER_COPY, marker
        else:
            result.found, result.marker = OTHER_DATA, marker
        if result.marker is not None:
            result.found_size = dl.entries_size(
                [dl.Entry(name, os.path.join(folder, name)) for name in dl.ENTRY_NAMES
                 if os.path.isdir(os.path.join(folder, name))])
    elif any(os.path.lexists(os.path.join(folder, name)) for name in dl.ENTRY_NAMES):
        result.refused.append(Problem("unmarked", tr(
            "{folder} already holds folders of the program's data, without the record that says which "
            "data they are. Choose another folder.").format(folder=shown)))


def check(picked: str, *, entries: Sequence[dl.Entry], root: Optional[str], current: Optional[dl.Marker],
          system: Optional[System] = None, base: Optional[str] = None) -> Check:
    """The checks of the folder ``picked`` for the data set whose folders are ``entries``, kept
    in ``root`` and marked ``current`` (``None``: any marker found is another data set). With no
    ``root`` and no ``entries`` (the start gate setting the data up again), nothing is kept
    anywhere yet."""
    if _is_unc(picked):
        return Check(picked, refused=[Problem("network", tr(
            "{folder} is on a network drive. The indexes and databases need a drive in this computer."
        ).format(folder=ltr(picked)))])
    system = system or globals()["system"]()
    ci = system.case_insensitive
    base = base or dl.base_dir()
    folder = target_folder(picked)
    shown = ltr(folder)
    result = Check(folder)

    # The data's own folders, and the program's base folder.
    sources = ([root] if root else []) + [e.source for e in entries]
    if root and same_path(folder, root, ci):
        result.refused.append(Problem("same", tr("The research data is already kept in {folder}.").format(
            folder=shown)))
    elif any(within(folder, s, ci) for s in sources):
        result.refused.append(Problem("inside", tr(
            "{folder} is inside a folder that holds the research data now.").format(folder=shown)))
    elif any(within(s, folder, ci) for s in sources):
        result.refused.append(Problem("contains", tr(
            "{folder} holds a folder of the research data now.").format(folder=shown)))
    elif not same_path(folder, base, ci) and (within(folder, base, ci) or within(base, folder, ci)):
        result.refused.append(Problem("base", tr(
            "The program keeps its own records in {base}. Choose a folder that is neither inside it nor "
            "around it.").format(base=ltr(base))))
    if result.refused:
        return result
    link = dl.link_on_path(folder)
    if link:
        result.refused.append(Problem("link", tr(
            "{link} is a junction or a link. Choose a folder that is not reached through one.").format(
                link=ltr(link))))
        return result

    # The drive.
    anchor = _existing(folder)
    final = system.final_path(anchor)
    if system.drive_type(anchor) == REMOTE or (final is not None and _is_unc(_plain(final))):
        result.refused.append(Problem("network", tr(
            "{folder} is on a network drive. The indexes and databases need a drive in this computer."
        ).format(folder=shown)))
    elif final is None:
        result.refused.append(Problem("unchecked", tr(
            "The program cannot check {folder}. Choose another folder.").format(folder=shown)))
    elif not same_path(final, anchor, ci):
        result.refused.append(Problem("redirected", tr(
            "{folder} is reached through a drive letter that stands for another folder. Choose that folder "
            "itself.").format(folder=shown)))
    file_system = system.file_system(anchor)
    if file_system.casefold() in ("fat", "fat32"):
        result.refused.append(Problem("fat", tr(
            "{folder} is on a {fs} drive, which cannot hold a file larger than 4 GB. Choose a drive formatted "
            "as NTFS.").format(folder=shown, fs=ltr(file_system))))
    if (os.path.lexists(folder) and not os.path.isdir(folder)) or not system.can_write(anchor):
        result.refused.append(Problem("unwritable", tr(
            "The program cannot write to {folder}, so it cannot use it.").format(folder=shown)))

    if system.drive_type(anchor) == REMOVABLE:
        result.warnings.append(Problem("removable", tr(
            "{folder} is on a removable drive. Keep it connected whenever you use the program.").format(
                folder=shown)))
    if file_system.casefold() == "exfat":
        result.unprotected = True
        result.warnings.append(Problem("exfat", tr(
            "{folder} is on a drive without permissions (exFAT): anyone who has the drive can change what "
            "the program reads from it.").format(folder=shown)))

    if os.path.isdir(folder):
        _found(folder, current, shown, result)

    result.measured = measure(entries)
    result.need = result.measured.bytes + MOVE_MARGIN
    result.free = system.free_bytes(anchor)
    return result
