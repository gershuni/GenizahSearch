# -*- coding: utf-8 -*-
"""An offline data pack: the signed update list and its parts in zip files, for a computer that
cannot reach GitHub (decision 0013).

**The format** (built by ``scripts/build_offline_pack.py``). A pack is one or more store-only zip
files of at most :data:`PACK_LIMIT` each. At its root a file holds only:

* ``data-manifest-<seq>.signed.json``: the published envelope, byte for byte;
* whole parts, each under its release asset name (the basename of the part's link in the signed
  list);
* ``README.txt``, English and Hebrew: how to install, the set's file names with the parts each
  holds, and the attribution the list carries for the index, the corpus and the databases that have one.

Four sets, each in its own files, ``GenizahSearch-data-<seq>-<set>[-<k>of<n>].zip``: ``index``,
``databases`` (the recommended ones), ``visual`` (the optional ones) and ``corpus``. Members are
sorted and carry one fixed timestamp, so two builds of one list are byte-identical.

**The import** trusts nothing in the files beside the signed list:

1. :func:`open_pack`: each source -- a zip, or a folder holding an envelope and the release's
   assets (an IT department's copy of the release) -- carries one envelope at its root, and all
   are byte-identical. A file with none is not a data pack.
2. :meth:`Pack.verify`: ``shared/data_manifest.py::accept_envelope``, the network path's own
   function (pinned keys, revocations, the name's sequence, this computer's floor). The floor is
   only checked here; :meth:`Pack.accept` writes it when the user installs, so a look at a newer
   pack that is then cancelled does not lock out the online list.
3. :func:`rows`: every artifact the verified list names, with what these files hold of it and
   what this computer has: complete (install, update or repair), incomplete (a part is in another
   file of the pack), not for this version of the app, the installed version is newer, or not in
   these files.
4. :meth:`Pack.get` stands in for the network ``get`` of the download code
   (``desktop/data_update.py``, ``desktop/index_download.py``): a part's link maps to the member
   of its basename, so every size, SHA-256, decompression, database and index check is the
   download's own. Members are opened only by names taken from the verified list; nothing is
   extracted by its own name, so a ``../`` or absolute member is never touched. A read error (a
   CRC mismatch, a drive taken out) raises :class:`PackReadError`, which the download code
   reports as "The file could not be read", not as a network failure.

At the first start of an installation with no data, packs that Setup copied beside the program
(:func:`beside_dir`) are installed the same way without a click (``desktop/offline_pack.py``).

No Qt here; the windows are ``desktop/offline_pack.py``.
"""
from __future__ import annotations

import io
import logging
import os
import posixpath
import re
import shutil
import zipfile
from dataclasses import dataclass, field
from typing import Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Tuple, Union
from urllib.parse import urlparse

from shared import data_catalog as dc
from shared import data_manifest as dm
from shared import data_state
from shared.data_signing import ENVELOPE_RE, envelope_sequence

LOGGER = logging.getLogger("genizah." + __name__)

#: One pack file at most: under GitHub's 2 GiB per release asset. A part is at most
#: ``data_manifest.PART_LIMIT`` (1,900 MiB), so any part fits with room for the envelope.
PACK_LIMIT = 2000 * 1024 * 1024
SETS = ('index', 'letter-level', 'databases', 'visual', 'corpus')
PACK_RE = re.compile(r'^GenizahSearch-data-(?P<seq>\d+)-(?P<set>index|letter-level|databases|visual|corpus)'
                     r'(?:-(?P<k>\d+)of(?P<n>\d+))?\.zip$')
README_NAME = 'README.txt'
#: Where the packs are published (the ``offline-<seq>`` prereleases).
PACKS_URL = 'https://github.com/gershuni/GenizahSearch/releases'
OFFLINE_TAG_PREFIX = 'offline-'
#: The folder beside the program Setup copies pack files into (``CompileScriptGenizah.iss``).
BESIDE_DIRNAME = 'data-packs'
ZIP_DATE = (1980, 1, 1, 0, 0, 0)
CHUNK = 1024 * 1024
_MAX_SMALL_MEMBER = 16 * 1024 * 1024      # an envelope or a README larger than this is not read
_SAFE_NAME = re.compile(r'^[A-Za-z0-9][A-Za-z0-9._+-]*$')
_README_LINE = re.compile(r'^\s+(GenizahSearch-data-\S+?\.zip):\s+(\S.*)$')

# Row.status
COMPLETE = 'complete'
INCOMPLETE = 'incomplete'
NOT_FOR_APP = 'not for this version'
NEWER_INSTALLED = 'newer installed'
NOT_IN_FILES = 'not in these files'

# PackError keys (English; ``desktop/offline_pack.py`` translates them before filling)
NOT_A_PACK = "{name} is not a GenizahSearch data pack."
UNREADABLE = "{name} could not be read: {detail}"
DIFFERENT_LISTS = "These files hold different update lists ({a} and {b})."
NOTHING_CHOSEN = "No file was chosen."
NO_PACK_FILES = "{name} holds no GenizahSearch data pack files."
UNPACK_SPACE = "Not enough disk space to unpack {name}: {need} needed, {free} free."
MESSAGES = (NOT_A_PACK, UNREADABLE, DIFFERENT_LISTS, NOTHING_CHOSEN, NO_PACK_FILES, UNPACK_SPACE)

#: Where a zip holding the pack files is unpacked before they are read: beside the data, removed
#: when the window that read them closes (``desktop/offline_pack.py``).
UNPACK_DIRNAME = 'offline-unpack'
UNPACK_MARGIN = 50 * 1024 * 1024


class PackError(Exception):
    """These files cannot be used as a data pack. ``key`` and ``values`` let a window translate
    the sentence before it is filled; ``str(e)`` is the English one."""

    def __init__(self, key: str, **values):
        super().__init__(key.format(**values))
        self.key, self.values = key, values


class PackReadError(Exception):
    """A member of a pack could not be read (a CRC mismatch, a drive taken out)."""


# ── Names ───────────────────────────────────────────────────────────


def pack_name(sequence: int, set_name: str, k: int = 1, n: int = 1) -> str:
    if set_name not in SETS:
        raise ValueError(f"unknown set {set_name!r}")
    return f"GenizahSearch-data-{sequence}-{set_name}" + (f"-{k}of{n}" if n > 1 else "") + ".zip"


def offline_tag(sequence: int) -> str:
    return f"{OFFLINE_TAG_PREFIX}{sequence}"


def set_of(spec: dc.ArtifactSpec) -> str:
    """The set an artifact is packed in: the index, the letter-level index, the recommended
    databases (with those that complete them), the optional ones (visual similarity), or the corpus."""
    if spec.kind == dc.INDEX:
        return 'index'
    if spec.kind == dc.PASSAGE:
        return 'letter-level'
    if spec.kind == dc.FILE:
        return 'corpus'
    return 'databases' if spec.with_the_databases else 'visual'


def part_name(url: str) -> str:
    """The release asset name of a part's link: the member it is stored under in a pack."""
    try:
        return posixpath.basename(urlparse(url or '').path)
    except ValueError:
        return ''


def safe_member(name: str) -> bool:
    """A plain file name at the zip's root: no folder, no ``..``, no drive, no leading dot."""
    return bool(_SAFE_NAME.match(name or ''))


def beside_dir() -> str:
    """``data-packs`` in the program's folder (``Config.BASE_DIR``: the installed app's folder,
    or the checkout's root when run from source)."""
    from shared.config import Config
    return os.path.join(Config.BASE_DIR, BESIDE_DIRNAME)


def beside_packs(folder: Optional[str] = None) -> List[str]:
    """The pack files Setup copied beside the program, sorted; none when the folder is absent."""
    folder = folder or beside_dir()
    try:
        names = sorted(os.listdir(folder))
    except OSError:
        return []
    return [os.path.join(folder, n) for n in names
            if PACK_RE.match(n) and os.path.isfile(os.path.join(folder, n))]


def newest_generation(paths: Sequence[str]) -> List[str]:
    """Of the pack files beside the program, those of the newest update list, by the sequence in
    their names (``PACK_RE``). Setup copies each release's packs there, and an earlier release's
    can stay (they are deleted only once all they hold is installed): opened together, two
    generations carry different lists and every file would be refused. The files kept are still
    verified as a whole (``open_pack``), so a misnamed file is caught there."""
    by_seq = {}
    for path in paths:
        m = PACK_RE.match(os.path.basename(path))
        if m:
            by_seq.setdefault(int(m.group('seq')), []).append(path)
    return sorted(by_seq[max(by_seq)]) if by_seq else []


# ── README.txt ──────────────────────────────────────────────────────


_SET_WORDS = {
    'index': ("the search index", "אינדקס החיפוש"),
    'letter-level': ("the letter-level index", "האינדקס לחיפוש ברמת האות"),
    'databases': ("the recommended research databases", "מאגרי המחקר המומלצים"),
    'visual': ("the optional databases (visual similarity)", "המאגרים שאינם חובה (דמיון חזותי)"),
    'corpus': ("the transcriptions (Transcriptions.txt)", "התעתיקים (Transcriptions.txt)"),
}


def readme_text(sequence: int, set_name: str, files: Sequence[Tuple[str, Sequence[str]]],
                attributions: Sequence[Tuple[str, dict]] = ()) -> str:
    """The README of every file of one set: ``files`` is ``[(pack file name, [part names])]``,
    ``attributions`` ``[(label, the list entry's attribution)]``."""
    en, he = _SET_WORDS[set_name]
    listing = [f"  {name}: {', '.join(parts)}" for name, parts in files]
    credit = []
    for label, att in attributions:
        text = str(att.get('text') or '').strip()
        lines_of = text.splitlines() if text else []
        url, lic = str(att.get('url') or ''), str(att.get('license') or '')
        if url and url not in text:
            lines_of.append(url)
        if lic and lic not in text:
            lines_of.append(f"({lic})")
        credit.append(f"  {label}:")
        credit += [f"    {line}" for line in lines_of]
    lines = [
        "Dicta Genizah Search Pro -- offline data pack",
        f"Update list {sequence}, set \"{set_name}\": {en}.",
        "",
        "How to install",
        "1. Save every file of this set in one folder, as they are (do not unzip them), and bring",
        "   the folder to the computer (a zip file of the folder works too).",
        "2. In the program: Settings, then Manage data..., then From a folder or zip file... Choose",
        "   the folder (or the zip file). The program checks the signed update list inside the files",
        "   as it checks a download, and installs what they hold.",
        "On a computer that never goes online: put these files in one folder with the program's",
        "installer (GenizahSearchPro_..._Setup.exe) and run Setup there. When the program first",
        "starts, it installs them without asking.",
        "",
        "The files of this set, and the parts each holds:",
        *listing,
    ]
    if credit:
        lines += ["", "Attribution:", *credit]
    lines += [
        "",
        "----------------------------------------------------------------------",
        "",
        "Dicta Genizah Search Pro - חבילת נתונים לא-מקוונת",
        f"רשימת עדכונים {sequence}, ערכה \"{set_name}\": {he}.",
        "",
        "התקנה",
        "1. שמרו את כל הקבצים של ערכה זו בתיקייה אחת כמו שהם (אל תחלצו אותם), והביאו את התיקייה למחשב",
        "   (אפשר גם קובץ zip של התיקייה).",
        "2. בתוכנה: הגדרות, \"ניהול נתונים...\", \"מתיקייה או מקובץ zip...\". בחרו את התיקייה (או את קובץ ה-zip).",
        "   התוכנה בודקת את רשימת העדכונים החתומה שבקבצים כפי שהיא בודקת הורדה, ומתקינה את מה שיש בהם.",
        "במחשב שאינו מתחבר לאינטרנט: שימו את הקבצים בתיקייה אחת עם קובץ ההתקנה של התוכנה",
        "(GenizahSearchPro_..._Setup.exe) והפעילו את ההתקנה משם. בהפעלה הראשונה התוכנה מתקינה אותם",
        "בלי לשאול.",
        "",
        "רשימת הקבצים של ערכה זו, והחלקים שבכל אחד מהם, מופיעה למעלה.",
    ]
    if credit:
        lines.append("הייחוס מופיע למעלה.")
    return '\n'.join(lines) + '\n'


def readme_holders(text: str) -> Dict[str, str]:
    """``{part name: pack file name}`` from a README's file list (informational only: the README
    is not signed)."""
    out = {}
    for line in (text or '').splitlines():
        m = _README_LINE.match(line)
        if m:
            for part in m.group(2).split(','):
                part = part.strip()
                if part:
                    out.setdefault(part, m.group(1))
    return out


# ── Writing (the builder, and test fakes) ───────────────────────────


def _zip_info(name: str, size: int) -> zipfile.ZipInfo:
    info = zipfile.ZipInfo(name, date_time=ZIP_DATE)
    info.compress_type = zipfile.ZIP_STORED
    info.create_system = 3                      # the same bytes whichever system builds it
    info.external_attr = 0o100644 << 16
    info.file_size = size
    return info


def write_zip(path: str, members: Iterable[Tuple[str, Union[bytes, str]]]) -> None:
    """A store-only zip at ``path`` with ``members`` (``(name, bytes or a file's path)``), sorted by
    name, each with the fixed timestamp: the same members give the same bytes. Written to a
    temporary name and then moved into place."""
    members = sorted(members, key=lambda m: m[0])
    tmp = path + '.tmp'
    try:
        with zipfile.ZipFile(tmp, 'w', compression=zipfile.ZIP_STORED, allowZip64=False) as zf:
            for name, src in members:
                size = len(src) if isinstance(src, bytes) else os.path.getsize(src)
                with zf.open(_zip_info(name, size), 'w') as out:
                    if isinstance(src, bytes):
                        out.write(src)
                    else:
                        with open(src, 'rb') as f:
                            shutil.copyfileobj(f, out, CHUNK)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise


# ── Reading ─────────────────────────────────────────────────────────


class _ZipSource:
    def __init__(self, path: str):
        self.path, self.label = path, os.path.basename(path)
        try:
            with zipfile.ZipFile(path) as zf:
                infos = zf.infolist()
        except zipfile.BadZipFile:
            raise PackError(NOT_A_PACK, name=self.label) from None
        except (OSError, ValueError, EOFError) as e:
            raise PackError(UNREADABLE, name=self.label, detail=str(e)) from e
        self.members = {i.filename: i.file_size for i in infos if not i.is_dir()}

    def open(self, name: str):
        zf = zipfile.ZipFile(self.path)
        try:
            stream = zf.open(name)
        except BaseException:
            zf.close()
            raise
        return _Closing(stream, zf)


class _FolderSource:
    def __init__(self, folder: str, envelope: Optional[str] = None):
        self.path, self.label = folder, os.path.basename(os.path.normpath(folder)) or folder
        try:
            names = os.listdir(folder)
        except OSError as e:
            raise PackError(UNREADABLE, name=self.label, detail=str(e)) from e
        self.members = {}
        for n in names:
            p = os.path.join(folder, n)
            if os.path.isfile(p) and (envelope is None or n == envelope or not ENVELOPE_RE.match(n)):
                self.members[n] = os.path.getsize(p)

    def open(self, name: str):
        return open(os.path.join(self.path, name), 'rb')


class _Closing(io.RawIOBase):
    """A member's stream that also closes the zip it was opened from."""

    def __init__(self, stream, zf):
        super().__init__()
        self._stream, self._zf = stream, zf

    def readable(self):
        return True

    def read(self, n=-1):
        return self._stream.read(n)

    def close(self):
        try:
            self._stream.close()
        finally:
            self._zf.close()
            super().close()


def _read_small(source, name: str) -> bytes:
    if source.members.get(name, 0) > _MAX_SMALL_MEMBER:
        raise PackError(NOT_A_PACK, name=source.label)
    try:
        with source.open(name) as f:
            return f.read()
    except (zipfile.BadZipFile, OSError, EOFError, KeyError) as e:
        raise PackError(UNREADABLE, name=source.label, detail=str(e)) from e


def _source(path: str):
    if os.path.isdir(path):
        return _FolderSource(path)
    if ENVELOPE_RE.match(os.path.basename(path)) and os.path.isfile(path):
        return _FolderSource(os.path.dirname(os.path.abspath(path)), envelope=os.path.basename(path))
    if not os.path.isfile(path):
        raise PackError(UNREADABLE, name=os.path.basename(path) or path, detail="no such file")
    return _ZipSource(path)


# ── What the user chose: a folder, a zip of the pack files, or the files ──


def pack_files_in(folder: str) -> List[str]:
    """The pack files in ``folder`` and in the folders directly inside it, sorted by name."""
    found = []
    try:
        entries = sorted(os.scandir(folder), key=lambda e: e.name)
    except OSError:
        return []
    for entry in entries:
        if entry.is_file() and PACK_RE.match(entry.name):
            found.append(entry.path)
        elif entry.is_dir():
            try:
                found += [e.path for e in sorted(os.scandir(entry.path), key=lambda e: e.name)
                          if e.is_file() and PACK_RE.match(e.name)]
            except OSError:
                continue
    return found


def zipped_packs(path: str) -> List[Tuple[str, int]]:
    """The pack files a zip holds (a zip of the folder they were saved in), with their sizes;
    [] when ``path`` is not a zip, is a pack file itself, or holds none."""
    if PACK_RE.match(os.path.basename(path)):
        return []
    try:
        with zipfile.ZipFile(path) as zf:
            infos = zf.infolist()
    except (zipfile.BadZipFile, OSError, ValueError, EOFError):
        return []
    if any(ENVELOPE_RE.match(posixpath.basename(i.filename)) for i in infos):
        return []                                    # a pack itself, whatever its name
    return [(i.filename, i.file_size) for i in infos
            if not i.is_dir() and PACK_RE.match(posixpath.basename(i.filename))]


def expand(paths: Iterable[str], scratch: str, *, free: Callable[[str], Optional[int]] = None,
           cancelled: Callable[[], bool] = lambda: False,
           on_unpack: Callable[[str], None] = lambda name: None) -> List[str]:
    """What the user chose, as the files to read. A folder that holds pack files gives them; a zip
    that holds them (a zip of that folder) gives them unpacked into ``scratch``, emptied first, when
    the disk has room (scratch is emptied once, and each zip goes into a folder of its own, so
    several chosen together all stay readable); anything else is kept for :func:`open_pack` to
    accept or refuse (a pack file, a folder of published assets, an update list)."""
    free = free or _free_bytes
    out: List[str] = []
    unpacked = 0                      # zips unpacked so far: each into its own folder under scratch
    for path in paths:
        if not path:
            continue
        if os.path.isdir(path):
            if any(ENVELOPE_RE.match(n) for n in _names(path)):
                out.append(path)                         # the published assets, as a release has them
                continue
            found = pack_files_in(path)
            if not found:
                raise PackError(NO_PACK_FILES, name=os.path.basename(os.path.normpath(path)) or path)
            out += found
            continue
        members = zipped_packs(path) if os.path.isfile(path) else []
        if not members:
            out.append(path)
            continue
        need = sum(size for _n, size in members) + UNPACK_MARGIN
        have = free(scratch)
        if have is not None and need > have:
            raise PackError(UNPACK_SPACE, name=os.path.basename(path), need=_size(need), free=_size(have))
        on_unpack(os.path.basename(path))
        if not unpacked:
            shutil.rmtree(scratch, ignore_errors=True)     # what an earlier reading left, once
        unpacked += 1
        into = os.path.join(scratch, str(unpacked))        # two zips may hold files of one name
        os.makedirs(into, exist_ok=True)
        with zipfile.ZipFile(path) as zf:
            for name, _size_ in members:
                target = os.path.join(into, posixpath.basename(name))
                with zf.open(name) as src, open(target, 'wb') as dst:
                    while True:
                        if cancelled():
                            raise PackError(NOTHING_CHOSEN)
                        block = src.read(CHUNK)
                        if not block:
                            break
                        dst.write(block)
                out.append(target)
    return out


def _names(folder: str) -> List[str]:
    try:
        return os.listdir(folder)
    except OSError:
        return []


def _free_bytes(folder: str) -> Optional[int]:
    where = os.path.abspath(folder)
    while not os.path.exists(where):
        parent = os.path.dirname(where)
        if parent == where:
            break
        where = parent
    try:
        return shutil.disk_usage(where).free
    except OSError:
        return None


def _size(n: int) -> str:
    return f"{n / 1024 ** 3:.1f} GB" if n >= 1024 ** 3 else f"{n / 1024 ** 2:.1f} MB"


@dataclass
class Presence:
    """What these files hold of one artifact's parts (numbered from 1, in the list's order)."""
    name: str
    parts: List[str]
    present: List[int] = field(default_factory=list)
    missing: List[int] = field(default_factory=list)
    holders: Dict[int, str] = field(default_factory=dict)   # a missing part -> the file README names

    @property
    def status(self) -> str:
        if not self.present:
            return NOT_IN_FILES
        return INCOMPLETE if self.missing else COMPLETE


class Pack:
    """One or more sources that carry the same envelope. :meth:`verify` before anything else."""

    def __init__(self, sources: list, envelope: bytes, envelope_name: str):
        self.sources = sources
        self.envelope, self.envelope_name = envelope, envelope_name
        self.sequence = envelope_sequence(envelope_name)
        self.manifest: Optional[dict] = None
        self._allowed: set = set()
        self._where: Dict[str, Tuple[object, int]] = {}
        self.holders: Dict[str, str] = {}
        for src in sources:
            for name, size in src.members.items():
                self._where.setdefault(name, (src, size))
            if README_NAME in src.members:
                try:
                    text = _read_small(src, README_NAME).decode('utf-8', errors='replace')
                except PackError:
                    continue
                for part, holder in readme_holders(text).items():
                    self.holders.setdefault(part, holder)

    @property
    def labels(self) -> List[str]:
        return [s.label for s in self.sources]

    def verify(self, *, keys=None, revoked=None, state_file: Optional[str] = None,
               shipped_floor: Optional[int] = None) -> dm.ManifestResult:
        """The envelope through the network path's own check; the floor is checked, not written."""
        result = dm.accept_envelope(self.envelope, self.sequence, keys=keys, revoked=revoked,
                                    state_file=state_file, shipped_floor=shipped_floor, write_floor=False)
        if result.status == dm.VERIFIED:
            self.manifest = result.manifest
            self._allowed = {n for entry in _entries(result.manifest).values() for n in _part_names(entry)}
        return result

    def accept(self, state_file: str, shipped_floor: Optional[int] = None) -> None:
        """The user installs from this pack: its sequence becomes this computer's floor (as an
        online list does when it is read). Raises ``data_state.RollbackRefused`` or OSError."""
        data_state.accept_sequence(state_file, self.sequence, shipped_floor)

    def presence(self) -> Dict[str, Presence]:
        """For every artifact the verified list names: which of its parts these files hold."""
        out = {}
        for name, entry in _entries(self.manifest or {}).items():
            parts = _part_names(entry)
            p = Presence(name, parts)
            for n, part in enumerate(parts, 1):
                if part in self._where and part in self._allowed:
                    p.present.append(n)
                else:
                    p.missing.append(n)
                    if part in self.holders:
                        p.holders[n] = self.holders[part]
            out[name] = p
        return out

    def get(self, url: str, **_kw) -> 'PackResponse':
        """The network ``get`` of the download code, served from the member named by the link's
        basename. Only a part of the verified list is opened."""
        name = part_name(url)
        if name not in self._allowed:
            raise PackReadError(f"{name or url} is not a part of the verified update list")
        if name not in self._where:
            raise PackReadError(f"{name} is not in these files")
        src, size = self._where[name]
        try:
            stream = src.open(name)
        except (zipfile.BadZipFile, OSError, KeyError, RuntimeError, EOFError) as e:
            raise PackReadError(f"{src.label}: {e}") from e
        return PackResponse(stream, size, src.label)


class PackResponse:
    """What the download code reads from a ``requests`` response: the status, the length, the
    content in chunks, and ``close``."""

    status_code = 200

    def __init__(self, stream, size: int, label: str):
        self._stream, self._label = stream, label
        self.headers = {'content-length': str(size)}

    def raise_for_status(self) -> None:
        return None

    def iter_content(self, chunk_size: Optional[int] = None):
        while True:
            try:
                data = self._stream.read(chunk_size or CHUNK)
            except (zipfile.BadZipFile, OSError, EOFError) as e:
                raise PackReadError(f"{self._label}: {e}") from e
            if not data:
                return
            yield data

    def close(self) -> None:
        try:
            self._stream.close()
        except OSError:
            pass


def _entries(manifest: dict) -> Dict[str, dict]:
    arts = manifest.get('artifacts') if isinstance(manifest, dict) else None
    return {k: v for k, v in (arts or {}).items() if isinstance(v, dict)}


def _part_names(entry: dict) -> List[str]:
    parts = entry.get('parts') if isinstance(entry.get('parts'), list) else []
    names = [part_name(p.get('url', '')) if isinstance(p, dict) else '' for p in parts]
    return [n for n in names if safe_member(n)] if all(safe_member(n) for n in names) else []


def open_pack(paths: Iterable[str]) -> Pack:
    """The sources at ``paths`` as one pack; PackError when one is not a data pack or they do
    not carry the same update list."""
    paths = [p for p in paths if p]
    if not paths:
        raise PackError(NOTHING_CHOSEN)
    sources, envelope, env_name, first = [], None, None, None
    for path in paths:
        src = _source(path)
        names = sorted(n for n in src.members if ENVELOPE_RE.match(n))
        if not names:
            raise PackError(NOT_A_PACK, name=src.label)
        for name in names:
            body = _read_small(src, name)
            if envelope is None:
                envelope, env_name, first = body, name, src.label
            elif body != envelope:
                raise PackError(DIFFERENT_LISTS, a=f"{first}: {env_name}", b=f"{src.label}: {name}")
        sources.append(src)
    return Pack(sources, envelope, env_name)


# ── What the files hold, against what is installed ──────────────────


@dataclass
class Row:
    """One artifact of the verified list in the confirmation."""
    name: str
    status: str
    action: Optional[str] = None      # dc.DOWNLOAD | dc.UPDATE | dc.REPAIR, for a complete one
    offer: Optional[dm.Offer] = None
    detail: str = ''                  # not for this version: the reason
    missing_part: int = 0             # incomplete: the first part not in these files ...
    holder: str = ''                  # ... and the file README.txt says holds it
    disk: dc.DiskState = field(default_factory=dc.DiskState)

    @property
    def complete(self) -> bool:
        return self.status == COMPLETE

    @property
    def checked(self) -> bool:
        """Ticked at first: a complete install or update; a repair only when asked."""
        return self.complete and self.action != dc.REPAIR


def action_for(spec: dc.ArtifactSpec, disk: dc.DiskState, offer: dm.Offer) -> Optional[str]:
    """What installing ``offer`` would do (never an older version than the installed one), or
    None when the installed version is newer. The Data Manager's own rule
    (``data_catalog.decide``)."""
    if spec.kind in dc.INDEX_KINDS:
        if not disk.present:
            return dc.DOWNLOAD
        if disk.source == dc.DOWNLOADED and dm.is_newer(offer.version, disk.version):
            return dc.UPDATE
        return dc.REPAIR if dm.version_allows(offer.version, disk.version, repair=True) else None
    if disk.status == dc.ABSENT:
        return dc.DOWNLOAD
    if disk.status in (dc.CORRUPT, dc.INCOMPATIBLE):
        return dc.REPAIR if dm.version_allows(offer.version, disk.version, repair=True) else None
    if dm.version_allows(offer.version, disk.version, repair=False):
        return dc.UPDATE
    if disk.version and not dm.version_allows(offer.version, disk.version, repair=True):
        return None
    return dc.REPAIR


def rows(pack: Pack, disk: Mapping[str, dc.DiskState], app_version: str) -> List[Row]:
    """Every artifact of the verified list this build knows, in the catalogue's order."""
    problems: dict = {}
    offers = dm.offers(pack.manifest or {}, app_version, lambda n: dc.spec(n) is not None, problems)
    presence = pack.presence()
    out = []
    for s in dc.SPECS:
        p = presence.get(s.name)
        if p is None:
            continue
        here = disk.get(s.name) or dc.DiskState()
        if p.status == NOT_IN_FILES:
            out.append(Row(s.name, NOT_IN_FILES, disk=here))
            continue
        offer = offers.get(s.name)
        if offer is not None and s.kind == dc.PASSAGE and not dc.passage_offer_fits(offer):
            offer, problems[s.name] = None, "made with another layout than this version of the app reads"
        if offer is None:
            out.append(Row(s.name, NOT_FOR_APP, detail=problems.get(s.name, ''), disk=here))
            continue
        if p.status == INCOMPLETE:
            n = p.missing[0]
            out.append(Row(s.name, INCOMPLETE, offer=offer, missing_part=n, holder=p.holders.get(n, ''),
                           disk=here))
            continue
        action = action_for(s, here, offer)
        out.append(Row(s.name, COMPLETE if action else NEWER_INSTALLED, action, offer, disk=here))
    return out


@dataclass
class Look:
    """What a look at some files found: a pack that verified and its rows, or why not."""
    ok: bool
    detail: str = ''
    status: str = ''                  # the list's status when it was refused (data_manifest)
    error: Optional[PackError] = None
    pack: Optional[Pack] = None
    rows: List[Row] = field(default_factory=list)


def look(paths: Iterable[str], *, data_dir: Optional[str] = None, index_dir: Optional[str] = None,
         keys=None, revoked=None, shipped_floor: Optional[int] = None, app_version: Optional[str] = None,
         inspect: Optional[Callable[[dc.ArtifactSpec], dc.DiskState]] = None) -> Look:
    """Open ``paths``, verify their list against this computer (writing nothing) and compare what
    they hold with what is installed. Off the UI thread: it opens files."""
    if app_version is None:
        from version import APP_VERSION as app_version
    try:
        pack = open_pack(paths)
    except PackError as e:
        return Look(False, str(e), error=e)
    data_dir = data_dir or dc.user_data_dir()
    state_file = data_state.state_path(data_dir)
    result = pack.verify(keys=keys, revoked=revoked, state_file=state_file, shipped_floor=shipped_floor)
    if result.status != dm.VERIFIED:
        LOGGER.warning("Offline data pack %s refused: %s (%s)", ", ".join(pack.labels), result.status, result.detail)
        return Look(False, result.detail, status=result.status, pack=pack)
    if inspect is None:
        from shared.config import Config
        state, _ = data_state.load_state(state_file)

        def inspect(s):
            return dc.inspect_artifact(s, data_dir, state=state, index_dir=index_dir or Config.INDEX_DIR)
    disk = {}
    for s in dc.SPECS:
        try:
            disk[s.name] = inspect(s)
        except Exception as e:                                       # noqa: BLE001
            LOGGER.exception("Offline data pack: inspecting %s failed", s.name)
            disk[s.name] = dc.DiskState(status=dc.CORRUPT, detail=f"could not be inspected: {e}")
    found = rows(pack, disk, app_version)
    LOGGER.info("Offline data pack %s: list %s verified; %s", ", ".join(pack.labels), pack.sequence,
                ", ".join(f"{r.name} {r.status}" + (f" ({r.action})" if r.action else '') for r in found))
    return Look(True, pack=pack, rows=found)
