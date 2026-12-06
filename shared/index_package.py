# -*- coding: utf-8 -*-
"""The prebuilt search index as a download: packed by the publisher, unpacked and checked by the app.

**The package** (``pack``, run by ``scripts/build_index_package.py``): a tar of

    tantivy_db/...        the main index with its seams, its marker and its build record
    browse_map.pkl        the browse map built with it
    FILES.json            {name: {"bytes": N, "sha256": "..."}} for every file above
    ATTRIBUTION.txt       the corpus's CC BY attribution

compressed with zstd and split into parts of at most 1,900 MiB. It is refused unless the index's
build record (``shared/index_provenance.py``) agrees with the index, with the corpus and catalogue
given, and with the packaging checkout. The list entry carries the record unchanged and the
SHA-256 of its bytes.

**The install** (``desktop/index_download.py``): once every part's SHA-256 has matched, the parts
are streamed through zstd into ``tantivy_db.download`` and ``browse_map.pkl.download``
(``extract``: regular files only, every name under the expected places, no absolute path, no
``..``, no link, no more bytes than the entry says); ``verify_staged`` checks every file against
``FILES.json``, ``FILES.json`` against the entry, the build record against the entry and against
this build (format, schema, analyzers, tantivy, builder), and opens the index for its document
count; ``promote_download`` renames the two into ``tantivy_db.new`` / ``browse_map.pkl.new``, the
layout of a build beside the live index, which ``shared/index_swap.py`` swaps in and recovers
after a crash. An interrupted download or unpack leaves the live index untouched.

``browse_map.pkl`` is a pickle: it is read only after the chain above (a signed list, the parts'
SHA-256, ``FILES.json``) has authenticated it.
"""
from __future__ import annotations

import io
import json
import os
import shutil
import tarfile
from typing import Callable, Iterable, List, Optional, Tuple

import zstandard

from shared import index_provenance as prov
from shared.index_swap import DOWNLOAD_SUFFIX

FILES_NAME = 'FILES.json'
ATTRIBUTION_NAME = 'ATTRIBUTION.txt'
SOURCE_FILE = 'index_source.json'
DB_ROOT = 'tantivy_db'
BROWSE_MAP_NAME = 'browse_map.pkl'
LOCK_FILES = ('.tantivy-meta.lock', '.tantivy-writer.lock')
ATTRIBUTION = (
    "This search index is built from: Stoekl Ben Ezra, Daniel, Luigi Bambaci, Benjamin Kiessling, "
    "Hayim Lapin, Nurit Ezer, Elena Lolli, Marina Rustow, et al. MiDRASH Automatic Transcriptions. "
    "Data set. Zenodo, 2025. https://doi.org/10.5281/zenodo.17734473, licensed CC BY 4.0 "
    "(https://creativecommons.org/licenses/by/4.0/). Indexed for Dicta Genizah Search Pro.\n")
ATTRIBUTION_ENTRY = {'text': ATTRIBUTION.strip(), 'url': 'https://doi.org/10.5281/zenodo.17734473',
                     'license': 'CC BY 4.0'}


class PackageError(Exception):
    """The index cannot be packed, or a downloaded one cannot be used; ``str(e)`` says why."""


class ExtractCancelled(Exception):
    pass


def _sha256_file(path: str) -> str:
    return prov.sha256_file(path)


# ── Packing ─────────────────────────────────────────────────────────


DOWNLOAD_URL = "https://github.com/gershuni/GenizahSearch/releases/download/"


def split_file(path: str, limit: int) -> List[str]:
    """Split ``path`` into ``<path>.part001``... of at most ``limit`` bytes (the original is
    removed); a file within the limit stays whole. Returns the files in order."""
    if os.path.getsize(path) <= limit:
        return [path]
    parts = []
    with open(path, 'rb') as src:
        while True:
            out = f"{path}.part{len(parts) + 1:03d}"
            written = 0
            with open(out, 'wb') as dst:
                while written < limit:
                    block = src.read(min(8 * 1024 * 1024, limit - written))
                    if not block:
                        break
                    dst.write(block)
                    written += len(block)
            if written == 0:
                os.remove(out)
                break
            parts.append(out)
    os.remove(path)
    return parts


def part_entries(files: List[str], tag: str) -> List[dict]:
    """The list's part entries for files to be published on release ``tag``."""
    return [{'url': f"{DOWNLOAD_URL}{tag}/{os.path.basename(p)}", 'bytes': os.path.getsize(p),
             'sha256': _sha256_file(p)} for p in files]


def index_files(index_dir: str) -> List[Tuple[str, str]]:
    """``(archive name, path)`` of every file the package holds, in a stable order."""
    db = os.path.join(index_dir, DB_ROOT)
    out = []
    for root, dirs, files in os.walk(db):
        dirs.sort()
        for name in sorted(files):
            if name in LOCK_FILES:
                continue
            path = os.path.join(root, name)
            rel = os.path.relpath(path, db).replace(os.sep, '/')
            out.append((f"{DB_ROOT}/{rel}", path))
    out.append((BROWSE_MAP_NAME, os.path.join(index_dir, BROWSE_MAP_NAME)))
    return out


def packing_problems(index_dir: str, corpus: Iterable[str], libraries_csv: str) -> List[str]:
    """Why this index may not be packaged (empty: it may)."""
    db = os.path.join(index_dir, DB_ROOT)
    if not os.path.isdir(db):
        return [f"no index at {db}"]
    problems = prov.check_against_index(db)
    record, _raw = prov.read_provenance(db)
    if record is None:
        return problems
    problems += prov.check_inputs(record, corpus, libraries_csv)
    problems += [f"this checkout differs from the build: {p}" for p in prov.compat_problems(record)]
    if not os.path.isfile(os.path.join(index_dir, BROWSE_MAP_NAME)):
        problems.append("browse_map.pkl is missing beside the index")
    return problems


def _add_bytes(tar: tarfile.TarFile, name: str, data: bytes) -> None:
    info = tarfile.TarInfo(name)
    info.size = len(data)
    info.mode = 0o644
    tar.addfile(info, io.BytesIO(data))


def pack(index_dir: str, out_dir: str, *, corpus: Iterable[str], libraries_csv: str, version: str,
         tag: str, app: str = '', level: int = 19, limit: Optional[int] = None,
         split: Optional[Callable] = None, log=print) -> dict:
    """Write the package's parts to ``out_dir`` and return the list entry for it."""
    from shared.data_manifest import PART_LIMIT, parse_version
    if parse_version(version) is None:
        raise PackageError(f"version {version!r} is not a version")
    corpus = list(corpus)
    problems = packing_problems(index_dir, corpus, libraries_csv)
    if problems:
        raise PackageError("; ".join(problems))
    db = os.path.join(index_dir, DB_ROOT)
    record, raw = prov.read_provenance(db)
    files = index_files(index_dir)
    listing = {name: {'bytes': os.path.getsize(path), 'sha256': _sha256_file(path)} for name, path in files}
    files_json = (json.dumps(listing, indent=1, sort_keys=True) + '\n').encode('utf-8')
    os.makedirs(out_dir, exist_ok=True)
    archive = os.path.join(out_dir, f"main-index-{version}.tar.zst")
    cctx = zstandard.ZstdCompressor(level=level, write_checksum=True, threads=-1)
    with open(archive, 'wb') as fout, cctx.stream_writer(fout) as zout, \
            tarfile.open(fileobj=zout, mode='w|', format=tarfile.PAX_FORMAT) as tar:
        for name, path in files:
            info = tar.gettarinfo(path, arcname=name)
            info.uid = info.gid = 0
            info.uname = info.gname = ''
            with open(path, 'rb') as f:
                tar.addfile(info, f)
        _add_bytes(tar, FILES_NAME, files_json)
        _add_bytes(tar, ATTRIBUTION_NAME, ATTRIBUTION.encode('utf-8'))
    parts = (split or split_file)(archive, limit or PART_LIMIT)
    entry = {'kind': 'tantivy-index', 'version': version, 'app': app, 'compression': 'zstd',
             'format': 'tar', 'unpacked_bytes': sum(v['bytes'] for v in listing.values()) + len(files_json)
             + len(ATTRIBUTION.encode('utf-8')),
             'files_sha256': prov.sha256_bytes(files_json), 'parts': part_entries(parts, tag),
             'provenance': record, 'provenance_sha256': prov.sha256_bytes(raw),
             'attribution': ATTRIBUTION_ENTRY}
    log(f"main-index {version}: {entry['unpacked_bytes']:,} bytes in {len(listing)} files -> "
        f"{sum(p['bytes'] for p in entry['parts']):,} in {len(parts)} part(s)")
    return entry


# ── Unpacking ───────────────────────────────────────────────────────


class _Joined(io.RawIOBase):
    """The parts read one after another as one stream."""

    def __init__(self, paths: List[str]):
        self._paths = list(paths)
        self._f = None

    def readable(self):
        return True

    def readinto(self, b):
        while True:
            if self._f is None:
                if not self._paths:
                    return 0
                self._f = open(self._paths.pop(0), 'rb')
            n = self._f.readinto(b)
            if n:
                return n
            self._f.close()
            self._f = None

    def close(self):
        if self._f is not None:
            self._f.close()
            self._f = None
        super().close()


def staging_paths(index_dir: str) -> Tuple[str, str]:
    return (os.path.join(index_dir, DB_ROOT + DOWNLOAD_SUFFIX),
            os.path.join(index_dir, BROWSE_MAP_NAME + DOWNLOAD_SUFFIX))


def discard_download(index_dir: str) -> None:
    db, bmap = staging_paths(index_dir)
    shutil.rmtree(db, ignore_errors=True)
    for path in (bmap, os.path.join(index_dir, FILES_NAME + DOWNLOAD_SUFFIX)):
        try:
            os.remove(path)
        except OSError:
            pass


def _target(name: str, index_dir: str) -> Optional[str]:
    """Where an archive member goes, or None when the name is not one a package holds."""
    db, bmap = staging_paths(index_dir)
    if name == BROWSE_MAP_NAME:
        return bmap
    if name == FILES_NAME:
        return os.path.join(index_dir, FILES_NAME + DOWNLOAD_SUFFIX)
    if name == ATTRIBUTION_NAME:
        return os.path.join(db, ATTRIBUTION_NAME)
    if not name.startswith(DB_ROOT + '/'):
        return None
    rel = name[len(DB_ROOT) + 1:]
    parts = rel.split('/')
    if not rel or any(p in ('', '.', '..') for p in parts) or '\\' in rel or ':' in rel:
        return None
    return os.path.join(db, *parts)


def extract(parts: List[str], index_dir: str, *, max_bytes: int,
            cancelled: Callable[[], bool] = lambda: False,
            progress: Callable[[int, int], None] = lambda done, total: None) -> None:
    """Unpack the verified parts into the download staging (see the module docstring). Raises
    PackageError for anything a package never holds; ExtractCancelled. The staging is removed
    on any failure."""
    discard_download(index_dir)
    db, _bmap = staging_paths(index_dir)
    os.makedirs(db)
    written = 0
    try:
        with _Joined(parts) as raw, zstandard.ZstdDecompressor().stream_reader(raw) as zin, \
                tarfile.open(fileobj=zin, mode='r|') as tar:
            for member in tar:
                if cancelled():
                    raise ExtractCancelled()
                name = member.name
                if os.path.isabs(name) or name.startswith('/'):
                    raise PackageError(f"the package holds an absolute path: {name}")
                target = _target(name, index_dir)
                if target is None:
                    raise PackageError(f"the package holds a file it should not: {name}")
                if member.isdir():
                    os.makedirs(target, exist_ok=True)
                    continue
                if not member.isfile():
                    raise PackageError(f"the package holds a link or a device: {name}")
                written += member.size
                if written > max_bytes:
                    raise PackageError("the package unpacks to more than the update list says")
                os.makedirs(os.path.dirname(target), exist_ok=True)
                src = tar.extractfile(member)
                with open(target, 'xb') as out:
                    for chunk in iter(lambda: src.read(1024 * 1024), b''):
                        if cancelled():
                            raise ExtractCancelled()
                        out.write(chunk)
                progress(written, max_bytes)
    except (tarfile.TarError, zstandard.ZstdError, EOFError) as e:
        discard_download(index_dir)
        raise PackageError(f"the package is damaged: {e}") from e
    except FileExistsError as e:
        discard_download(index_dir)
        raise PackageError(f"the package holds a name twice: {e.filename}") from e
    except BaseException:
        discard_download(index_dir)
        raise


def verify_staged(index_dir: str, entry: dict, libraries_csv: Optional[str] = None) -> str:
    """Check the unpacked index (see the module docstring). Returns a note for the user (the
    catalogue it was built against differs from this app's) or ''; raises PackageError."""
    db, bmap = staging_paths(index_dir)
    files_path = os.path.join(index_dir, FILES_NAME + DOWNLOAD_SUFFIX)
    try:
        with open(files_path, 'rb') as f:
            files_raw = f.read()
        listing = json.loads(files_raw.decode('utf-8'))
    except (OSError, ValueError, UnicodeDecodeError) as e:
        raise PackageError(f"the package's file list is missing or unreadable: {e}") from e
    if prov.sha256_bytes(files_raw) != entry.get('files_sha256'):
        raise PackageError("the package's file list does not match the update list")
    if not isinstance(listing, dict):
        raise PackageError("the package's file list is not a list of files")
    found = set()
    for root, _dirs, files in os.walk(db):
        for name in files:
            rel = os.path.relpath(os.path.join(root, name), db).replace(os.sep, '/')
            if rel != ATTRIBUTION_NAME:
                found.add(f"{DB_ROOT}/{rel}")
    if os.path.isfile(bmap):
        found.add(BROWSE_MAP_NAME)
    if found != set(listing):
        raise PackageError("the unpacked files are not the ones the package lists")
    for name, want in listing.items():
        path = bmap if name == BROWSE_MAP_NAME else os.path.join(db, *name.split('/')[1:])
        if os.path.getsize(path) != want.get('bytes') or _sha256_file(path) != want.get('sha256'):
            raise PackageError(f"{name} does not match the package's file list")
    record, raw = prov.read_provenance(db)
    if record is None:
        raise PackageError("the downloaded index has no build record")
    if prov.sha256_bytes(raw) != entry.get('provenance_sha256') or record != entry.get('provenance'):
        raise PackageError("the downloaded index's build record does not match the update list")
    problems = prov.compat_problems(record)
    if prov.schema_hash_of(db) != record.get('schema_hash'):
        problems.append("schema_hash: the index's meta.json differs from its build record")
    if problems:
        raise PackageError("the downloaded index does not fit this version of the app: " + "; ".join(problems))
    try:
        docs = prov.num_docs_of(db)
    except Exception as e:                                            # noqa: BLE001
        raise PackageError(f"the downloaded index does not open: {e}") from e
    if docs != record.get('num_docs'):
        raise PackageError(f"the downloaded index holds {docs} documents, its build record says "
                           f"{record.get('num_docs')}")
    note = ''
    libs = record.get('libraries_csv') or {}
    if libraries_csv and os.path.isfile(libraries_csv) and libs.get('sha256') and \
            prov.sha256_file(libraries_csv) != libs.get('sha256'):
        note = ("built against another version of the catalogue (libraries.csv) than this app's; "
                "searching works, some shelfmarks may read differently until the next index")
    return note


def write_source(index_dir: str, entry: dict, sequence: int, note: str = '') -> None:
    """``tantivy_db.download/index_source.json``: where this index came from, for the screen."""
    db, _bmap = staging_paths(index_dir)
    record = entry.get('provenance') or {}
    data = {'source': 'downloaded', 'version': entry.get('version'), 'sequence': sequence,
            'built': record.get('created'), 'corpus': record.get('corpus'),
            'attribution': entry.get('attribution') or ATTRIBUTION_ENTRY, 'note': note}
    with open(os.path.join(db, SOURCE_FILE), 'w', encoding='utf-8') as f:
        json.dump(data, f, indent=1, ensure_ascii=False)


def promote_download(index_dir: str) -> None:
    """The verified download becomes the staged build that ``swap_in_staged_index`` puts in
    place. The caller makes sure no local build is staging at the same time."""
    from shared.index_swap import staged_browse_map_path, staged_index_path
    db, bmap = staging_paths(index_dir)
    staged = staged_index_path(index_dir)
    if os.path.isdir(staged):
        shutil.rmtree(staged)
    os.replace(db, staged)
    os.replace(bmap, staged_browse_map_path(os.path.join(index_dir, BROWSE_MAP_NAME)))
    try:
        os.remove(os.path.join(index_dir, FILES_NAME + DOWNLOAD_SUFFIX))
    except OSError:
        pass

