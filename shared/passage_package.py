# -*- coding: utf-8 -*-
"""The letter-level (passage) index as a download: packed by the publisher, unpacked and checked by
the app. The search index's own package (``shared/index_package.py``) is the model.

**The package** (``pack``, run by ``scripts/build_passage_package.py``): a tar of

    passage_index/...     the index's files (``FILES``, and ``excluded_records.tsv`` when the
                          build wrote it)
    FILES.json            {name: {"bytes": N, "sha256": "..."}} for every file above
    ATTRIBUTION.txt       the corpus's CC BY attribution

compressed with zstd and split into parts of at most 1,900 MiB. It is refused unless the index
opens (``shared/passage_index.py::open_index``: layout, counts, sizes), was built by this
checkout's layout, and was built from the transcriptions file given (its manifest records each
source's SHA-256). The list entry carries the manifest's SHA-256, its layout, counts and corpus
sources.

**The install** (``desktop/passage_download.py``): once every part's SHA-256 has matched, the
parts are streamed through zstd into ``<root>/passage_index.download`` (``extract``: regular
files only, only the names a package holds, no more bytes than the entry says);
``verify_staged`` checks every file against ``FILES.json``, ``FILES.json`` and the manifest against
the entry, the layout against this build, and opens the index; ``write_source`` records where it
came from (``index_source.json``, which the Data Manager reads). The lifecycle then swaps it in
like a local build (``desktop/passage_lifecycle.py::run_install_and_swap``). An interrupted
download or unpack leaves the live index untouched; nothing here touches ``current/``.

No Qt; ``root`` is always explicit (production: ``Config.PASSAGE_INDEX_DIR``).
"""
from __future__ import annotations

import json
import os
import shutil
import tarfile
from typing import Callable, Iterable, List, Optional, Tuple

import zstandard

from shared import index_provenance as prov
from shared.export_utils import midrash_attribution
from shared.index_package import (ATTRIBUTION_NAME, FILES_NAME, ExtractCancelled, PackageError, _add_bytes,
                                  _Joined, part_entries, split_file)
from shared.passage_builder import EXCLUDED_NAME
from shared.passage_index import (GRAM_OFFSETS_NAME, MANIFEST_NAME, POSTINGS_NAME, RECORD_IDS_NAME,
                                  RECORDS_NAME, STREAMS_NAME, layout_fingerprint, open_index)

NAME = 'letter-level-index'          # the list's key (``shared/data_catalog.py``)
KIND = 'passage-index'               # the entry's kind (``shared/data_manifest.py::parse_offer``)
ROOT = 'passage_index'               # the folder the files are under in the package
LIVE_DIRNAME = 'current'             # = desktop/passage_lifecycle.py::LIVE_DIRNAME (a test pins it)
DOWNLOAD_DIRNAME = 'passage_index.download'
SOURCE_FILE = 'index_source.json'
#: The files every index holds; ``EXCLUDED_NAME`` is packed too when the build wrote it.
FILES = (MANIFEST_NAME, GRAM_OFFSETS_NAME, POSTINGS_NAME, STREAMS_NAME, RECORDS_NAME, RECORD_IDS_NAME)
OPTIONAL_FILES = (EXCLUDED_NAME,)
ATTRIBUTION = midrash_attribution(
    "This letter-level search index is made from the MiDRASH Automatic Transcriptions: it holds "
    "their letters arranged for searching (indexed for Dicta Genizah Search Pro), not the file as "
    "published.")
ATTRIBUTION_ENTRY = {'text': ATTRIBUTION.strip(), 'url': 'https://doi.org/10.5281/zenodo.17734473',
                     'license': 'CC BY 4.0'}


# ── Reading an index's own record ───────────────────────────────────


def read_manifest(index_dir: str) -> Tuple[Optional[dict], bytes]:
    """``(manifest, its bytes)`` of the index at ``index_dir``; ``(None, b'')`` when unreadable."""
    try:
        with open(os.path.join(index_dir, MANIFEST_NAME), 'rb') as f:
            raw = f.read()
        manifest = json.loads(raw.decode('utf-8'))
    except (OSError, ValueError, UnicodeDecodeError):
        return None, b''
    return (manifest, raw) if isinstance(manifest, dict) else (None, b'')


def corpus_sources(manifest: Optional[dict]) -> List[dict]:
    """The transcriptions files the index was built from: ``[{'path', 'bytes', 'sha256'}]``."""
    sources = ((manifest or {}).get('corpus') or {}).get('sources') or []
    return [s for s in sources if isinstance(s, dict)]


def source_record(index_dir: str) -> Optional[dict]:
    """``index_source.json`` of the index at ``index_dir``: the record ``write_source`` left in a
    downloaded index, or None (a local build writes none)."""
    try:
        with open(os.path.join(index_dir, SOURCE_FILE), encoding='utf-8') as f:
            record = json.load(f)
    except (OSError, ValueError):
        return None
    return record if isinstance(record, dict) else None


def index_bytes(index_dir: str) -> int:
    """The size on disk of the index's files."""
    total = 0
    for name in FILES + OPTIONAL_FILES + (SOURCE_FILE, ATTRIBUTION_NAME):
        try:
            total += os.path.getsize(os.path.join(index_dir, name))
        except OSError:
            pass
    return total


# ── Packing ─────────────────────────────────────────────────────────


def index_files(index_dir: str) -> List[Tuple[str, str]]:
    """``(archive name, path)`` of every file the package holds, in a stable order."""
    out = [(f"{ROOT}/{n}", os.path.join(index_dir, n)) for n in FILES]
    out += [(f"{ROOT}/{n}", os.path.join(index_dir, n)) for n in OPTIONAL_FILES
            if os.path.isfile(os.path.join(index_dir, n))]
    return out


def packing_problems(index_dir: str, corpus: Iterable[str]) -> List[str]:
    """Why the index at ``index_dir`` may not be packaged (empty: it may)."""
    if not os.path.isdir(index_dir):
        return [f"no letter-level index at {index_dir}"]
    missing = [n for n in FILES if not os.path.isfile(os.path.join(index_dir, n))]
    if missing:
        return [f"the index lacks {', '.join(missing)}"]
    manifest, _raw = read_manifest(index_dir)
    if manifest is None:
        return ["its manifest.json cannot be read"]
    problems = []
    if manifest.get('layout') != layout_fingerprint():
        problems.append("it was built with another layout than this checkout reads")
    idx = open_index(index_dir)
    if idx is None:
        problems.append("it does not open (a missing or truncated file, or another layout)")
    else:
        idx.close()
    built = {(os.path.basename(s.get('path', '')), s.get('bytes'), s.get('sha256')) for s in corpus_sources(manifest)}
    if not built:
        problems.append("its manifest names no transcriptions file it was built from")
    for path in corpus:
        if not os.path.isfile(path):
            problems.append(f"{path} does not exist")
            continue
        mine = (os.path.basename(path), os.path.getsize(path), prov.sha256_file(path))
        if mine not in built:
            problems.append(f"it was not built from {path} (another size or SHA-256)")
    return problems


def pack(index_dir: str, out_dir: str, *, corpus: Iterable[str], version: str, tag: str, app: str = '',
         level: int = 19, limit: Optional[int] = None, split: Optional[Callable] = None, log=print) -> dict:
    """Write the package's parts to ``out_dir`` and return the list entry for it. ``index_dir`` is
    the index itself (``<root>/current`` on the computer that built it)."""
    from shared.data_manifest import PART_LIMIT, parse_version
    if parse_version(version) is None:
        raise PackageError(f"version {version!r} is not a version")
    corpus = list(corpus)
    if not corpus:
        raise PackageError("give the transcriptions file the index was built from (--corpus)")
    problems = packing_problems(index_dir, corpus)
    if problems:
        raise PackageError("; ".join(problems))
    manifest, raw = read_manifest(index_dir)
    files = index_files(index_dir)
    listing = {name: {'bytes': os.path.getsize(path), 'sha256': prov.sha256_file(path)} for name, path in files}
    files_json = (json.dumps(listing, indent=1, sort_keys=True) + '\n').encode('utf-8')
    attribution = ATTRIBUTION.encode('utf-8')
    os.makedirs(out_dir, exist_ok=True)
    archive = os.path.join(out_dir, f"{NAME}-{version}.tar.zst")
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
        _add_bytes(tar, ATTRIBUTION_NAME, attribution)
    parts = (split or split_file)(archive, limit or PART_LIMIT)
    entry = {'kind': KIND, 'version': version, 'app': app, 'compression': 'zstd', 'format': 'tar',
             'unpacked_bytes': sum(v['bytes'] for v in listing.values()) + len(files_json) + len(attribution),
             'files_sha256': prov.sha256_bytes(files_json), 'parts': part_entries(parts, tag),
             'manifest_sha256': prov.sha256_bytes(raw), 'layout': manifest.get('layout'),
             'counts': manifest.get('counts'), 'corpus': corpus_sources(manifest),
             'attribution': ATTRIBUTION_ENTRY}
    log(f"{NAME} {version}: {entry['unpacked_bytes']:,} bytes in {len(listing)} files -> "
        f"{sum(p['bytes'] for p in entry['parts']):,} in {len(parts)} part(s)")
    return entry


# ── Unpacking ───────────────────────────────────────────────────────


def staging_path(root: str) -> str:
    return os.path.join(root, DOWNLOAD_DIRNAME)


def _files_path(root: str) -> str:
    return os.path.join(root, DOWNLOAD_DIRNAME + '.' + FILES_NAME)


def discard_download(root: str) -> None:
    shutil.rmtree(staging_path(root), ignore_errors=True)
    try:
        os.remove(_files_path(root))
    except OSError:
        pass


def _target(name: str, root: str) -> Optional[str]:
    """Where an archive member goes, or None when the name is not one a package holds."""
    staging = staging_path(root)
    if name == FILES_NAME:
        return _files_path(root)
    if name == ATTRIBUTION_NAME:
        return os.path.join(staging, ATTRIBUTION_NAME)
    head, _, rest = name.partition('/')
    if head == ROOT and rest in FILES + OPTIONAL_FILES:
        return os.path.join(staging, rest)
    return None


def extract(parts: List[str], root: str, *, max_bytes: int, cancelled: Callable[[], bool] = lambda: False,
            progress: Callable[[int, int], None] = lambda done, total: None) -> None:
    """Unpack the verified parts into ``<root>/passage_index.download``. Raises PackageError for
    anything a package never holds; ExtractCancelled. The staging is removed on any failure."""
    discard_download(root)
    os.makedirs(staging_path(root))
    written = 0
    try:
        with _Joined(parts) as raw, zstandard.ZstdDecompressor().stream_reader(raw) as zin, \
                tarfile.open(fileobj=zin, mode='r|') as tar:
            for member in tar:
                if cancelled():
                    raise ExtractCancelled()
                name = member.name
                target = _target(name, root)
                if target is None:
                    raise PackageError(f"the package holds a file it should not: {name}")
                if not member.isfile():
                    raise PackageError(f"the package holds a link, a device or a folder: {name}")
                written += member.size
                if written > max_bytes:
                    raise PackageError("the package unpacks to more than the update list says")
                src = tar.extractfile(member)
                with open(target, 'xb') as out:
                    for chunk in iter(lambda: src.read(1024 * 1024), b''):
                        if cancelled():
                            raise ExtractCancelled()
                        out.write(chunk)
                progress(written, max_bytes)
    except (tarfile.TarError, zstandard.ZstdError, EOFError) as e:
        discard_download(root)
        raise PackageError(f"the package is damaged: {e}") from e
    except FileExistsError as e:
        discard_download(root)
        raise PackageError(f"the package holds a name twice: {e.filename}") from e
    except BaseException:
        discard_download(root)
        raise


def verify_staged(root: str, entry: dict) -> None:
    """Check the unpacked index (see the module docstring); raises PackageError."""
    staging = staging_path(root)
    try:
        with open(_files_path(root), 'rb') as f:
            files_raw = f.read()
        listing = json.loads(files_raw.decode('utf-8'))
    except (OSError, ValueError, UnicodeDecodeError) as e:
        raise PackageError(f"the package's file list is missing or unreadable: {e}") from e
    if prov.sha256_bytes(files_raw) != entry.get('files_sha256'):
        raise PackageError("the package's file list does not match the update list")
    if not isinstance(listing, dict):
        raise PackageError("the package's file list is not a list of files")
    found = {f"{ROOT}/{n}" for n in os.listdir(staging) if n != ATTRIBUTION_NAME}
    if found != set(listing) or not {f"{ROOT}/{n}" for n in FILES} <= found:
        raise PackageError("the unpacked files are not the ones the package lists")
    for name, want in listing.items():
        path = os.path.join(staging, name.split('/', 1)[1])
        if not isinstance(want, dict) or os.path.getsize(path) != want.get('bytes') or \
                prov.sha256_file(path) != want.get('sha256'):
            raise PackageError(f"{name} does not match the package's file list")
    manifest, raw = read_manifest(staging)
    if manifest is None or prov.sha256_bytes(raw) != entry.get('manifest_sha256'):
        raise PackageError("the downloaded index's manifest does not match the update list")
    if manifest.get('layout') != layout_fingerprint():
        raise PackageError("the downloaded letter-level index does not fit this version of the app "
                           "(another layout)")
    idx = open_index(staging)
    if idx is None:
        raise PackageError("the downloaded letter-level index does not open")
    idx.close()


def write_source(root: str, entry: dict, sequence: int) -> None:
    """``passage_index.download/index_source.json``: where this index came from, for the screen.
    It goes into ``current/`` with the index; a local build replaces it with one that has none."""
    data = {'source': 'downloaded', 'version': entry.get('version'), 'sequence': sequence,
            'corpus': entry.get('corpus'), 'attribution': entry.get('attribution') or ATTRIBUTION_ENTRY}
    with open(os.path.join(staging_path(root), SOURCE_FILE), 'w', encoding='utf-8') as f:
        json.dump(data, f, indent=1, ensure_ascii=False)
    try:
        os.remove(_files_path(root))           # checked; the index's own files stay
    except OSError:
        pass
