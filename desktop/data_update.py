# -*- coding: utf-8 -*-
"""The desktop's research-data update: from the manifest check to an honest summary.

After install the app can replace its research databases ("sidecars") with newer
copies offered by the signed update list on the ``data-latest`` GitHub release
(``data-manifest-<seq>.signed.json``: ``shared/data_manifest.py``, ``shared/data_signing.py``).
The Data Manager (``desktop/data_manager.py``) and the startup offer both run through here:

* ``check_manifest`` -- the list check. Its result says whether there are updates, none,
  whether the check failed or was rate-limited (the unauthenticated GitHub API allows 60
  requests an hour per address), whether nothing is published to read now, or whether the
  list could not be verified (signature, key, floor), so the log never reads a failure as
  "up to date". The unsigned ``sidecar-versions.json`` that older builds read is never read.
  It offers updates only: a database with no file on this computer is not offered at every
  start (the first-run box, the Data Manager and the "Install ..." buttons offer it); one whose
  file is there but damaged or of another schema is (its version reads as unknown).
* ``fetch_verified`` / ``install_verified`` -- one file: its parts streamed in order (each
  checked against Content-Length, the list's size and SHA-256), decompressed when the list
  says ``zstd``, written to ``<target>.tmp``; the result's size and SHA-256 compared with the
  list, then opened as SQLite and given a ``PRAGMA quick_check``. Only a verified file
  replaces the installed one, with one ``os.replace`` (the previous file stays until that
  has succeeded). The ``.tmp`` is removed on every failure.
* ``DataUpdateRun`` -- the run: the queue, each file's state (queued / downloading /
  verifying / replaced / failed with its reason / cancelled), kept apart from the
  file on disk (``InstalledFile``: present, version, bundled or downloaded, opens),
  the progress dialog
  with Cancel, and the summary of what was updated and what failed. The services
  are released and the scholarly transcriptions' index suspended once when the run
  starts, and released and resumed once when it ends, whatever the outcome.

An offline data pack (``shared/offline_pack.py``, ``desktop/offline_pack.py``) goes through the same
run: its thread factory gives each download thread the pack's ``get``, so every check above is
the same; ``from_file`` changes only the words ("Installing ... from the file"), and a read error
from the pack is "The file could not be read", not a network failure.

Windows keeps an open SQLite file from being replaced, so the order is always:
close every connection to it (``release_sidecar_handles``), replace, reopen (the
services open lazily on their next use).
"""
from __future__ import annotations

import hashlib
import logging
import os
import shutil
import sqlite3
import threading
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, List, NamedTuple, Optional
from urllib.parse import urlparse

import requests
import zstandard
from PyQt6.QtCore import QObject, Qt, QThread, QTimer, pyqtSignal
from PyQt6.QtWidgets import (QDialog, QHBoxLayout, QLabel, QListWidget, QMessageBox, QProgressBar,
                             QPushButton, QVBoxLayout)

from desktop.data_wording import isolated, ltr, network_reason, size_text
from desktop.gui_threads import _keep_until_finished
from genizah_core import tr
from shared import data_catalog, data_http, data_signing, data_state
from shared.offline_pack import PackReadError
from shared.thread_local_db import sqlite_file_uri
from shared.data_manifest import (NOT_INSTALLED, VERSION_UNKNOWN, is_newer, parse_version,  # noqa: F401
                                  url_allowed, version_allows)
from version import APP_VERSION

logger = logging.getLogger("genizah." + __name__)

RELEASE_URL = "https://api.github.com/repos/gershuni/GenizahSearch/releases/tags/data-latest"
# Every download must come from the project's own release assets.
ALLOWED_PATH_PREFIX = "/gershuni/GenizahSearch/"

CHUNK_BYTES = 256 * 1024
# (connect, read) seconds: a stalled read gives up after a minute instead of ten.
DOWNLOAD_TIMEOUT = (15, 60)
DISK_MARGIN_BYTES = 50 * 1024 * 1024
SQLITE_HEADER = b"SQLite format 3\x00"


class Sidecar(NamedTuple):
    """Where one database lives and which service reads it."""
    subdir: str      # under <data dir>/ and the bundled project root alike
    module: str
    getter: str      # get_*_service(): .is_available(), .get_version()
    reset: str       # reset_*_service(): closes its connection, reopens on next use
    version_tables: tuple = ('meta',)   # where get_version() reads key 'version', in its order


# Only databases whose service reads ``%LOCALAPPDATA%/GenizahSearchPro/data/<subdir>/<name>``
# first and exposes ``get_version()`` the same way. tests/test_data_update.py checks every
# entry against the service module's own _SIDECAR_DIR / _SIDECAR_FILENAME.
SIDECARS: Dict[str, Sidecar] = {
    'pgp.db': Sidecar('pgp_data', 'shared.document_service', 'get_pgp_service', 'reset_pgp_service'),
    'fjms_enrichment.db': Sidecar('fist_data', 'shared.fjms_service', 'get_fjms_service',
                                  'reset_fjms_service'),
    'nli_crossref.db': Sidecar('nli_data', 'shared.nli_crossref_service', 'get_nli_crossref_service',
                               'reset_nli_crossref_service'),
    'fgp_transcriptions.db': Sidecar('fgp_data', 'shared.fgp_service', 'get_fgp_service',
                                     'reset_fgp_service', ('fgp_meta', 'meta')),
}

# The state of one update ATTEMPT (UpdateItem.state). The database on disk has a state of
# its own (InstalledFile): a failed or cancelled attempt leaves it as it was.
QUEUED = 'queued'
DOWNLOADING = 'downloading'
VERIFYING = 'verifying'
REPLACED = 'replaced'
FAILED = 'failed'
CANCELLED = 'cancelled'

# Where the database the app reads comes from (InstalledFile.source).
BUNDLED = 'bundled'
DOWNLOADED = 'downloaded'


def user_data_dir() -> str:
    """Where downloaded databases go (the bundled location is read-only)."""
    return data_catalog.user_data_dir()


# ── Versions ────────────────────────────────────────────────────────
# parse_version, is_newer and version_allows are shared/data_manifest.py's (imported above).


def _service(name: str):
    import importlib
    spec = SIDECARS[name]
    return getattr(importlib.import_module(spec.module), spec.getter)()


def local_version(name: str) -> Optional[str]:
    """The version of ``name`` the app reads now, or None (missing or unreadable). A database
    without a service version is read as the catalogue reads it (its own version, else the
    version it was installed as)."""
    if name not in SIDECARS:
        spec = data_catalog.spec(name)
        if spec is None or spec.kind == data_catalog.INDEX:
            return None
        try:
            state, _ = data_state.load_state(data_state.state_path(user_data_dir()))
            disk = data_catalog.inspect_artifact(spec, state=state)
        except Exception:
            logger.debug("Data update: inspecting %s failed", name, exc_info=True)
            return None
        return disk.version if disk.status == data_catalog.INSTALLED else None
    try:
        svc = _service(name)
        if svc.is_available():
            return svc.get_version()
    except Exception:
        logger.debug("Data update: reading the local version of %s failed", name, exc_info=True)
    return None


@dataclass
class InstalledFile:
    """The database on disk that the app reads, apart from any update attempt: what a
    data manager lists, removes or repairs."""
    present: bool = False
    version: Optional[str] = None
    source: Optional[str] = None       # BUNDLED | DOWNLOADED | None (absent)
    path: Optional[str] = None
    opens: Optional[bool] = None       # its service opened it and found its tables; None: not looked at
    checked: Optional[bool] = None     # PRAGMA quick_check passed; None: not run (a run never
                                       # runs it on the UI thread: seconds on a 400 MB file)


def inspect_installed(name: str, data_dir: Optional[str] = None) -> InstalledFile:
    """What the app reads for ``name`` now: the downloaded copy under ``data_dir`` or the
    bundled one, and whether its service opens it."""
    if name not in SIDECARS:
        spec = data_catalog.spec(name)
        if spec is None or spec.kind == data_catalog.INDEX:
            return InstalledFile()
        disk = data_catalog.inspect_artifact(spec, data_dir=data_dir or user_data_dir())
        if not disk.present:
            return InstalledFile(path=disk.path)
        return InstalledFile(present=True, version=disk.version,
                             source=DOWNLOADED if disk.source == data_catalog.DOWNLOADED else BUNDLED,
                             path=disk.path, opens=disk.status == data_catalog.INSTALLED)
    downloaded = os.path.join(data_dir or user_data_dir(), SIDECARS[name].subdir, name)
    try:
        svc = _service(name)
        path = getattr(svc, '_db_path', None)
        opens = bool(svc.is_available())
        version = svc.get_version() if opens else None
    except Exception:
        logger.debug("Data update: inspecting %s failed", name, exc_info=True)
        return InstalledFile()
    if not path or not os.path.isfile(path):
        return InstalledFile(path=path)
    try:
        same = os.path.isfile(downloaded) and os.path.samefile(path, downloaded)
    except OSError:
        same = False
    return InstalledFile(present=True, version=version, source=DOWNLOADED if same else BUNDLED,
                         path=path, opens=opens)


def release_sidecar_handles(on_reset: Optional[Callable[[], None]] = None) -> None:
    """Close every connection the app holds to a database this module can replace.

    The services reopen on their next use. ``shared.metadata_manager`` keeps copies of
    its own (GS-89); ``on_reset`` is the window's cache of corpus-wide PGP / edition
    sets (``genizah_app.reset_catalog_filter_sets``)."""
    import importlib
    for name, spec in SIDECARS.items():
        try:
            getattr(importlib.import_module(spec.module), spec.reset)()
        except Exception:
            logger.exception("Data update: closing %s failed", name)
    for spec in data_catalog.SPECS:           # the listed databases with no entry above
        if spec.reset and spec.name not in SIDECARS:
            try:
                module, _, func = spec.reset.partition(':')
                getattr(importlib.import_module(module), func)()
            except Exception:
                logger.exception("Data update: closing %s failed", spec.name)
    try:
        from shared.metadata_manager import reset_sidecar_services
        reset_sidecar_services()
    except Exception:
        logger.exception("Data update: closing the metadata manager's databases failed")
    try:
        # The title lookups hold pgp.db, fjms_enrichment.db and libraries_translations.db open
        # for the session; on Windows an open file cannot be replaced.
        from desktop.title_helpers import reset_title_service
        reset_title_service()
    except Exception:
        logger.exception("Data update: closing the title lookups' databases failed")
    if on_reset is not None:
        try:
            on_reset()
        except Exception:
            logger.exception("Data update: resetting the window's caches failed")


# ── The manifest ────────────────────────────────────────────────────


@dataclass
class UpdateItem:
    """One database in a run: the ATTEMPT's state (``state``, ``reason``) and, apart from
    it, the file on disk (``on_disk``, read before the run and again after it)."""
    name: str
    subdir: str
    url: str
    current: str = ''
    available: str = ''
    size_mb: float = 0
    sha256: str = ''
    bytes: Optional[int] = None
    kind: str = 'sqlite'                # 'sqlite' or 'file' (the corpus: no database checks)
    parts: list = field(default_factory=list)   # [{url, bytes, sha256}], in order
    compression: str = 'none'
    sequence: int = 0                   # the signed list's sequence that offered it
    state: str = QUEUED
    reason: str = ''
    retryable: bool = False
    room_folder: str = ''                # the attempt failed for room in this folder
    note: str = ''
    done: int = 0                       # bytes downloaded so far / expected (0: unknown)
    total: int = 0
    file_version: Optional[str] = None   # the version the downloaded file itself reports
    on_disk: InstalledFile = field(default_factory=InstalledFile)

    @classmethod
    def from_dict(cls, d: dict) -> 'UpdateItem':
        size = d.get('bytes')
        parts = [dict(p) for p in d.get('parts') or [] if isinstance(p, dict)]
        seq = d.get('sequence')
        return cls(name=d.get('name', ''), subdir=d.get('subdir', ''), url=d.get('url', ''),
                   current=str(d.get('current', '') or ''), available=str(d.get('available', '') or ''),
                   size_mb=d.get('size_mb') or 0, sha256=str(d.get('sha256') or '').strip().lower(),
                   bytes=size if isinstance(size, int) and size > 0 else None, parts=parts,
                   kind=d.get('kind') or 'sqlite',
                   compression=d.get('compression') or 'none',
                   sequence=seq if isinstance(seq, int) and seq > 0 else 0)


class ManifestCheck(NamedTuple):
    status: str          # 'updates' | 'none' | 'rate_limited' | 'failed' | 'unavailable' | 'unverified'
    updates: list        # dicts, as SidecarUpdateThread.update_available carries them
    detail: str = ''
    manifest: Optional[dict] = None     # the verified list (for the Data Manager)
    sequence: Optional[int] = None


def release_url() -> str:
    """The release whose list is read: ``data-latest``, or for a hand test another
    release of the same repository named by ``GENIZAH_DATA_RELEASE_URL`` (ignored, with a
    log line, unless it is that repository's releases API)."""
    override = os.environ.get('GENIZAH_DATA_RELEASE_URL', '').strip()
    if not override:
        return RELEASE_URL
    p = urlparse(override)
    if p.scheme == 'https' and p.hostname == 'api.github.com' and \
            p.path.startswith('/repos' + ALLOWED_PATH_PREFIX + 'releases/'):
        logger.info("Data update: reading the list of %s (GENIZAH_DATA_RELEASE_URL)", override)
        return override
    logger.warning("Data update: GENIZAH_DATA_RELEASE_URL is not this project's releases API; ignored")
    return RELEASE_URL


def _file_sha256(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(4 * 1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def same_as_offer(name: str, offer, state_file: str) -> bool:
    """Whether the copy the app reads of ``name`` is byte for byte the list's file (its size, then
    its SHA-256). Such a copy has no version of its own (an earlier installer left it) but needs no
    download: an upgrade does not download what it has. A match is kept in the
    state (``data_state.record_matched``), so the next start, the Data Manager and the offline
    pack read the version from there (``data_catalog.matched_version``) without hashing again."""
    spec = data_catalog.spec(name)
    sha = str(getattr(offer, 'sha256', '') or '').lower()
    if spec is None or spec.kind not in (data_catalog.SQLITE, data_catalog.FILE) or not sha:
        return False
    downloaded, bundled = data_catalog.paths(spec)
    path = downloaded if os.path.isfile(downloaded) else bundled
    try:
        st = os.stat(path)
        if st.st_size != getattr(offer, 'bytes', None) or _file_sha256(path) != sha:
            return False
    except OSError:
        return False
    data_state.record_matched(state_file, name, file=path, size=st.st_size, mtime_ns=st.st_mtime_ns,
                              sha256=sha, version=offer.version)
    logger.info("Data update: %s here is the list's version %s, byte for byte; not offered", name,
                offer.version)
    return True


def check_manifest(get=None, versions: Optional[Callable[[str], Optional[str]]] = None,
                   release_url: str = RELEASE_URL, *, state_file: Optional[str] = None,
                   keys=None, revoked=None, shipped_floor: Optional[int] = None,
                   app_version: str = APP_VERSION,
                   absent: Optional[Callable[[str], bool]] = None,
                   identical: Optional[Callable[[str, object], bool]] = None,
                   completes: Optional[Callable[[str], bool]] = None) -> ManifestCheck:
    """Read and verify the newest signed list and list the databases newer than the installed
    ones (never an older one: ``version_allows``). A database whose file is ``absent`` (no file
    on disk: ``data_catalog.missing``) is not offered, unless it ``completes`` data that is here
    (``data_catalog.completes_installed``: "not installed"); one that is there without a readable
    version is, as "installed (version unknown)", unless it is ``identical`` to the list's file
    (``same_as_offer``)."""
    from shared import data_manifest
    versions = versions or local_version
    absent = absent or data_catalog.missing
    completes = completes or data_catalog.completes_installed
    if state_file is None:
        state_file = data_state.state_path(user_data_dir())
    if identical is None:
        def identical(name, offer):
            return same_as_offer(name, offer, state_file)
    result = data_manifest.read_manifest(get, release_url=release_url, state_file=state_file, keys=keys,
                                         revoked=revoked, shipped_floor=shipped_floor)
    if result.status != data_manifest.VERIFIED:
        return ManifestCheck(result.status, [], result.detail, sequence=result.sequence)

    def known(name):
        spec = data_catalog.spec(name)
        if spec is not None and spec.kind == data_catalog.FILE:
            return versions(name) is not None   # offered at startup only once it is installed
        return spec is not None and spec.kind == data_catalog.SQLITE and (not absent(name) or completes(name))

    updates = []
    for name, offer in data_manifest.offers(result.manifest, app_version, known).items():
        current = versions(name)
        if not version_allows(offer.version, current, repair=False):
            continue
        here = data_catalog.spec(name).kind == data_catalog.FILE or not absent(name)
        if current is None and here and identical(name, offer):
            continue
        updates.append(offer.as_update(data_catalog.spec(name).subdir, current, installed=here))
    return ManifestCheck('updates' if updates else 'none', updates, manifest=result.manifest,
                         sequence=result.sequence)


def log_manifest_check(result: ManifestCheck) -> None:
    """One log line that tells a failed check from an up-to-date one."""
    if result.status == 'updates':
        logger.info("Data update check: %d update(s) available: %s", len(result.updates),
                    ", ".join(f"{u['name']} {u['available']}" for u in result.updates))
    elif result.status == 'none':
        logger.info("Data update check: research data is up to date")
    elif result.status == 'rate_limited':
        logger.warning("Data update check: NOT checked -- %s", result.detail)
    elif result.status == 'unavailable':
        logger.info("Data update check: NOT checked -- the update list is unavailable now (%s)", result.detail)
    elif result.status == 'unverified' and result.detail == data_signing.NO_KEY_PINNED:
        logger.info("Data update check: NOT checked -- this build has no key to verify the update list")
    elif result.status == 'unverified':
        logger.warning("Data update check: FAILED -- the update list could not be verified: %s", result.detail)
    else:
        logger.warning("Data update check: FAILED -- %s", result.detail)


def reopen_shelf_tree(main_win) -> None:
    """Open the shelf tree again once its file may have been replaced or removed.

    ``release_sidecar_handles`` closes it with the other databases, and the desktop only peeks
    at it (``shelfmark_tree_picker.shelf_tree_service``), so without this Pick from the shelf and
    previous / next in shelf order are gone until a restart. Off the UI thread, as at start; a
    parent without ``_on_shelf_tree_opened`` is left alone."""
    on_opened = getattr(main_win, '_on_shelf_tree_opened', None)
    if on_opened is None:
        return
    from desktop.widgets import shelfmark_tree_picker as shelf_picker
    opener = shelf_picker.ShelfTreeOpener(main_win)
    opener.opened.connect(on_opened)
    main_win._shelf_tree_opener = opener   # held, as the one started at startup is
    opener.start()


_tmp_cleaned: set = set()
_tmp_clean_lock = threading.Lock()


def clean_stale_tmp(data_dir: Optional[str] = None) -> None:
    """Remove the ``.tmp`` files a killed app left in *data_dir*, once per process and before
    this process downloads anything there. The startup check and the first download run both
    call it; whichever comes first cleans. The first-run box can start a download before the
    startup check runs, and a later cleanup would delete the file that download is writing."""
    folder = os.path.abspath(data_dir or user_data_dir())
    with _tmp_clean_lock:
        if folder in _tmp_cleaned:
            return
        _tmp_cleaned.add(folder)
        for name, spec in SIDECARS.items():
            _remove(os.path.join(folder, spec.subdir, name + '.tmp'))
        for spec in data_catalog.SPECS:
            if spec.kind != data_catalog.INDEX and spec.name not in SIDECARS:
                _remove(os.path.join(folder, spec.subdir, spec.name + '.tmp'))


class SidecarUpdateThread(QThread):
    """The list check off the UI thread; ``update_available`` only when there are updates,
    ``checked`` always (with the ManifestCheck)."""

    update_available = pyqtSignal(list)   # dicts: name, current, available, size_mb, url, subdir, parts, ...
    checked = pyqtSignal(object)

    def run(self):
        clean_stale_tmp()   # a .tmp left by a killed app; never one a run of this process writes
        data_state.seed_base_floor()   # the floor outside the data folder (shared/data_state.py)
        try:
            result = check_manifest(release_url=release_url())
        except Exception as e:   # never let a convenience check crash the thread
            result = ManifestCheck('failed', [], f"unexpected error: {e}")
        log_manifest_check(result)
        self.checked.emit(result)
        if result.updates:
            self.update_available.emit(result.updates)


# ── One file: download, verify, install ─────────────────────────────


class UpdateError(Exception):
    """A failure with a reason fit for the summary. ``retryable``: trying again later may work
    (the network, the disk, a file in use); a wrong size or checksum will not. ``room_folder``:
    the folder that has not enough room, so the window can offer to move the data."""

    def __init__(self, message: str, retryable: bool = False, room_folder: Optional[str] = None):
        super().__init__(message)
        self.retryable = retryable
        self.room_folder = room_folder


class DownloadCancelled(Exception):
    pass


def _remove(path: str) -> None:
    try:
        os.remove(path)
    except FileNotFoundError:
        pass
    except OSError:
        logger.warning("Data update: could not remove %s", path, exc_info=True)


def _size(n: int) -> str:
    """``n`` bytes in MB with the unit, isolated (0 reads "0.0 MB", not blank)."""
    return size_text(n) or ltr("0.0 MB")


def file_version(path: str, tables=('meta',)) -> Optional[str]:
    """The version a database file reports, read where its service reads it."""
    return data_catalog.file_version(path, tables)


def check_sqlite(path: str, cancelled: Callable[[], bool] = lambda: False) -> None:
    """Raise UpdateError unless ``path`` is a SQLite database that passes ``quick_check``."""
    with open(path, 'rb') as f:
        if f.read(len(SQLITE_HEADER)) != SQLITE_HEADER:
            raise UpdateError(tr("The downloaded file is not a database."))
    conn = None
    try:
        # immutable=1: a read-only look that creates no -wal / -shm files beside it.
        conn = sqlite3.connect(sqlite_file_uri(path, "mode=ro&immutable=1"), uri=True)
        conn.set_progress_handler(lambda: 1 if cancelled() else 0, 100_000)
        rows = conn.execute("PRAGMA quick_check").fetchall()
    except sqlite3.Error as e:
        if cancelled():
            raise DownloadCancelled() from e
        raise UpdateError(tr("The downloaded database is damaged: {detail}").format(detail=e)) from e
    finally:
        if conn is not None:
            conn.close()
    if [r[0] for r in rows] != ['ok']:
        raise UpdateError(tr("The downloaded database is damaged: {detail}").format(
            detail="; ".join(str(r[0]) for r in rows[:3])))


def check_reader(path: str, name: str) -> None:
    """Raise UpdateError when this build's reader refuses the verified file (a schema it does
    not serve): the installed file stays."""
    spec = data_catalog.spec(name)
    if spec is None or not spec.check:
        return
    status, _version, detail = data_catalog.check_sqlite_file(path, spec)
    if status != data_catalog.INSTALLED:
        raise UpdateError(tr("This version of the app cannot read the downloaded file: {detail}").format(
            detail=detail))


def fetch_verified(item: UpdateItem, tmp_path: str, *, get=None,
                   progress: Callable[[int, int], None] = lambda done, total: None,
                   stage: Callable[[str], None] = lambda s: None,
                   cancelled: Callable[[], bool] = lambda: False) -> None:
    """Download ``item`` to ``tmp_path`` and verify it. Raises UpdateError (with a reason)
    or DownloadCancelled; ``tmp_path`` is removed on any failure."""
    try:
        _fetch_verified(item, tmp_path, get or data_http.get, progress, stage, cancelled)
    except BaseException:
        _remove(tmp_path)
        raise


def _parts_of(item: UpdateItem) -> list:
    if item.parts:
        return item.parts
    return [{'url': item.url, 'bytes': item.bytes, 'sha256': item.sha256}]


def _content_length(resp) -> Optional[int]:
    try:
        return int(resp.headers.get('content-length', ''))
    except (TypeError, ValueError):
        return None


def _check_disk(folder: str, need: int) -> None:
    free = shutil.disk_usage(folder).free
    if need and free < need + DISK_MARGIN_BYTES:
        raise UpdateError(tr("Not enough disk space: {need} needed, {free} free.").format(
            need=size_text(need + DISK_MARGIN_BYTES), free=size_text(free) or ltr("0.0 MB")), retryable=True,
            room_folder=folder)


def _fetch_verified(item, tmp_path, get, progress, stage, cancelled):
    parts = _parts_of(item)
    if any(not url_allowed(p.get('url', '')) for p in parts):
        raise UpdateError(tr("The download link is not a GenizahSearch release."))
    folder = os.path.dirname(tmp_path)
    os.makedirs(folder, exist_ok=True)
    sizes = [p.get('bytes') for p in parts]
    expected_total = sum(sizes) if all(isinstance(n, int) and n > 0 for n in sizes) else None
    decomp = zstandard.ZstdDecompressor().decompressobj() if item.compression == 'zstd' else None
    out_digest = hashlib.sha256()
    out_done = 0
    done = 0
    with open(tmp_path, 'wb') as f:
        for index, part in enumerate(parts):
            want = part.get('bytes') if isinstance(part.get('bytes'), int) and part.get('bytes') > 0 else None
            want_sha = str(part.get('sha256') or '').lower()
            try:
                resp = get(part['url'], stream=True, timeout=DOWNLOAD_TIMEOUT, allow_redirects=True)
                resp.raise_for_status()
            except PackReadError as e:
                raise UpdateError(tr("The file could not be read: {detail}").format(detail=e)) from e
            except requests.RequestException as e:
                raise UpdateError(tr("Network error: {detail}").format(detail=network_reason(e, started=False)),
                                  retryable=True) from e
            try:
                length = _content_length(resp)
                if length is not None and want is not None and length != want:
                    raise UpdateError(tr("The server's file size ({got} bytes) does not match the "
                                         "update list ({want} bytes).").format(got=length, want=want))
                if index == 0:
                    need = item.bytes or expected_total or (length if len(parts) == 1 else None) \
                        or int((item.size_mb or 0) * 1024 * 1024)
                    _check_disk(folder, need)
                part_digest = hashlib.sha256()
                part_done = 0
                try:
                    for chunk in resp.iter_content(chunk_size=CHUNK_BYTES):
                        if cancelled():
                            raise DownloadCancelled()
                        if not chunk:
                            continue
                        part_digest.update(chunk)
                        part_done += len(chunk)
                        done += len(chunk)
                        try:
                            data = decomp.decompress(chunk) if decomp is not None else chunk
                        except zstandard.ZstdError as e:
                            raise UpdateError(tr("The downloaded file is damaged (it does not "
                                                 "decompress): {detail}").format(detail=e)) from e
                        if data:
                            f.write(data)
                            out_digest.update(data)
                            out_done += len(data)
                            if item.bytes is not None and out_done > item.bytes:
                                raise UpdateError(tr("The downloaded file is larger than the update list says."))
                        progress(done, expected_total or (length if len(parts) == 1 else 0) or 0)
                except PackReadError as e:
                    # An offline data pack: a CRC mismatch or a drive taken out, not the network.
                    raise UpdateError(tr("The file could not be read: {detail}").format(detail=e)) from e
                except requests.RequestException as e:
                    raise UpdateError(tr("The download stopped: {detail}").format(detail=network_reason(e)),
                                      retryable=True) from e
            finally:
                close = getattr(resp, 'close', None)
                if close is not None:
                    close()
            if length is not None and part_done != length:
                raise UpdateError(tr("The download is incomplete: {got} of {want} bytes.").format(
                    got=part_done, want=length), retryable=True)
            if want is not None and part_done != want:
                raise UpdateError(tr("The downloaded file's size ({got} bytes) does not match the update "
                                     "list ({want} bytes).").format(got=part_done, want=want))
            if want_sha and part_digest.hexdigest() != want_sha:
                raise UpdateError(tr("The downloaded file's checksum does not match the update list."))
    if decomp is not None and not decomp.eof:
        raise UpdateError(tr("The downloaded file is damaged (it does not decompress): {detail}").format(
            detail="the compressed data ends early"))

    stage(VERIFYING)
    if item.bytes is not None and out_done != item.bytes:
        raise UpdateError(tr("The downloaded file's size ({got} bytes) does not match the update "
                             "list ({want} bytes).").format(got=out_done, want=item.bytes))
    if item.sha256 and out_digest.hexdigest() != item.sha256:
        raise UpdateError(tr("The downloaded file's checksum does not match the update list."))
    if item.kind == data_catalog.FILE:
        if cancelled():
            raise DownloadCancelled()
        return                              # a plain file (the corpus): size and SHA-256 are its check
    check_sqlite(tmp_path, cancelled)
    check_reader(tmp_path, item.name)
    spec = SIDECARS.get(item.name)
    cspec = data_catalog.spec(item.name)
    tables = spec.version_tables if spec else (cspec.version_tables if cspec else ('meta',))
    item.file_version = file_version(tmp_path, tables) if tables else None
    if cancelled():
        raise DownloadCancelled()


def while_in_use(change: Callable[[], None]) -> None:
    """Do *change* (replace or remove a file), again for a moment where the file is open: a search that is
    running can open it once more after it was closed (``release_sidecar_handles``)."""
    for wait in (0.05, 0.1, 0.2, 0.3):
        try:
            return change()
        except PermissionError:
            time.sleep(wait)
    return change()


def read_again(name: str) -> None:
    """The file *name* was replaced or removed. What a running search read of it in between goes too (a small
    file is read whole, shared/text_corrections.py)."""
    spec = data_catalog.spec(name)
    if spec is None or not spec.reset or name in SIDECARS:
        return
    import importlib
    module, _, func = spec.reset.partition(':')
    try:
        getattr(importlib.import_module(module), func)()
    except Exception:
        logger.exception("Data update: closing %s failed", name)


def install_verified(tmp_path: str, target: str) -> None:
    """Replace ``target`` with the verified ``tmp_path`` in one step. On failure the
    installed file is untouched and ``tmp_path`` removed. Every connection to ``target``
    must be closed first (Windows refuses to replace an open file)."""
    try:
        while_in_use(lambda: os.replace(tmp_path, target))
    except PermissionError as e:
        _remove(tmp_path)
        raise UpdateError(tr("The installed file is in use. Restart the app and update again."),
                          retryable=True) from e
    except OSError as e:
        _remove(tmp_path)
        logger.warning("Data update: installing %s failed", target, exc_info=True)
        # The OS's words without the path (it is in the log).
        raise UpdateError(tr("Could not install the file: {detail}").format(
            detail=e.strerror or type(e).__name__)) from e


# The .tmp of each download given up on while its thread still runs (DataUpdateRun._detach);
# removed by that thread as it ends. A new run waits for its file's entry to go.
_FINISHING: set = set()


class SidecarDownloadThread(QThread):
    """Download and verify one database to ``<target>.tmp``; installing is the run's."""

    progress_signal = pyqtSignal(object, object)   # bytes done, bytes expected (0: unknown); may pass 2 GB
    stage_signal = pyqtSignal(str)                 # VERIFYING
    finished_signal = pyqtSignal(str, str, str)    # 'verified'|'failed'|'cancelled', tmp path or reason, name

    def __init__(self, item: UpdateItem, tmp_path: str, get=None):
        super().__init__()
        self.item = item
        self.tmp_path = tmp_path
        self.sidecar_name = item.name
        self._get = get
        self._cancelled = False

    def cancel(self):
        self._cancelled = True

    def run(self):
        try:
            fetch_verified(self.item, self.tmp_path, get=self._get,
                           progress=self.progress_signal.emit, stage=self.stage_signal.emit,
                           cancelled=lambda: self._cancelled)
        except DownloadCancelled:
            self.finished_signal.emit(CANCELLED, '', self.sidecar_name)
        except UpdateError as e:
            if self._cancelled:   # a read cut short after Cancel is the cancel, not a failure
                self.finished_signal.emit(CANCELLED, '', self.sidecar_name)
                return
            self.item.retryable = e.retryable
            self.item.room_folder = e.room_folder or ''
            self.finished_signal.emit(FAILED, str(e), self.sidecar_name)
        except Exception as e:
            logger.exception("Data update: downloading %s failed", self.sidecar_name)
            self.finished_signal.emit(FAILED, tr("Unexpected error: {detail}").format(detail=e),
                                      self.sidecar_name)
        else:
            self.finished_signal.emit('verified', self.tmp_path, self.sidecar_name)


# ── The summary ─────────────────────────────────────────────────────


def state_label(state: str) -> str:
    return {QUEUED: tr("Waiting"), DOWNLOADING: tr("Downloading"), VERIFYING: tr("Verifying"),
            REPLACED: tr("Updated"), FAILED: tr("Failed"), CANCELLED: tr("Cancelled")}.get(state, state)


def disk_line(item: UpdateItem) -> str:
    """What stays on disk after an attempt that did not replace the file."""
    disk = item.on_disk
    if not disk.present:
        return tr("Not installed.")
    if disk.version:
        return tr("Not updated; version {version} stays in use.").format(version=ltr(disk.version))
    return tr("Not updated; the installed copy stays in use.")


def new_install(item: UpdateItem) -> bool:
    """The item was not on this computer before the run (``Offer.as_update``)."""
    return item.current == NOT_INSTALLED


def item_name(item: UpdateItem) -> str:
    """The item's plain name (``data_catalog``'s label), or its file name when the catalogue has none."""
    s = data_catalog.spec(item.name)
    return tr(s.label) if s is not None else item.name


def item_line(item: UpdateItem) -> str:
    state = tr("Installed") if item.state == REPLACED and new_install(item) else state_label(item.state)
    version = f" {ltr(item.available)}" if item.available else ""
    line = f"{item_name(item)}{version}: {state}"
    if item.reason:
        line += f" — {item.reason}"
    if item.state in (FAILED, CANCELLED):
        line += f" {disk_line(item)}"
    if item.note:
        line += f" ({item.note})"
    return line


def summarize(items: List[UpdateItem]):
    """(headline, lines) for the end of a run."""
    states = [i.state for i in items]
    installed = states.count(REPLACED)
    if FAILED in states:
        headline = (tr("Some of the research data could not be updated.") if installed
                    else tr("The research data could not be updated."))
    elif CANCELLED in states:
        headline = (tr("The update was cancelled. The files already updated are in use.") if installed
                    else tr("The update was cancelled. Nothing was changed."))
    elif items and all(new_install(i) for i in items):
        headline = tr("The research data is installed.")
    else:
        headline = tr("Research data has been updated. New data will be used immediately.")
    return headline, [item_line(i) for i in items]


# ── The run ─────────────────────────────────────────────────────────


def current_text(item: UpdateItem, n: int, total: int, from_file: bool = False) -> str:
    """The line naming the file a run is at: downloading it, installing it from an offline data
    pack (``from_file``), or verifying it."""
    if item.state == VERIFYING:
        text = tr("Verifying {name} ({n} of {total})...")
    elif from_file:
        text = tr("Installing {name} from the file ({n} of {total})...")
    else:
        text = tr("Downloading {name} ({n} of {total})...")
    return text.format(name=item_name(item), n=n, total=total)


class DataUpdateDialog(QDialog):
    """Current file, bytes, each file's state; Cancel, then the summary and Close."""

    cancel_requested = pyqtSignal()

    def __init__(self, parent, items: List[UpdateItem], from_file: bool = False):
        super().__init__(parent)
        self.setWindowTitle(tr("Research data update"))
        self.setWindowModality(Qt.WindowModality.WindowModal)
        self.setMinimumWidth(460)
        self._items = items
        self._from_file = from_file
        self._ended = False
        lay = QVBoxLayout(self)
        self.current = QLabel(tr("Preparing..."))
        self.current.setWordWrap(True)
        lay.addWidget(self.current)
        self.bar = QProgressBar()
        self.bar.setRange(0, 1000)
        self.bar.setValue(0)
        lay.addWidget(self.bar)
        self.bytes_label = QLabel("")
        lay.addWidget(self.bytes_label)
        # Each file's line wraps: a failure's reason is long, and on one line the end of it
        # (which version stays in use) was out of sight, to the left in Hebrew.
        self.list = QListWidget()
        self.list.setWordWrap(True)
        self.list.setResizeMode(QListWidget.ResizeMode.Adjust)
        self.list.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        lay.addWidget(self.list)
        row = QHBoxLayout()
        row.addStretch(1)
        self.button = QPushButton(tr("Cancel"))
        self.button.clicked.connect(self._on_button)
        row.addWidget(self.button)
        lay.addLayout(row)
        self.refresh()

    def refresh(self):
        self.list.clear()
        for item in self._items:
            self.list.addItem(item_line(item))

    def show_current(self, item: UpdateItem):
        n = next(k for k, i in enumerate(self._items, 1) if i is item)
        self.current.setText(current_text(item, n, len(self._items), self._from_file))
        if item.state == VERIFYING:
            self.bar.setRange(0, 0)   # busy: the check reports no progress
        else:
            self.bar.setRange(0, 1000)
            self.bar.setValue(0)
            self.bytes_label.setText("")
        self.refresh()

    def show_progress(self, done: int, total: int):
        if total:
            self.bar.setValue(min(1000, int(done * 1000 / total)))
            self.bytes_label.setText(tr("{done} of {total}").format(done=_size(done), total=_size(total)))
        else:
            self.bytes_label.setText(_size(done))

    def show_cancelling(self):
        self.current.setText(tr("Cancelling..."))
        self.button.setEnabled(False)

    def show_summary(self, headline: str):
        self._ended = True
        self.current.setText(headline)
        # The bar showed the file being downloaded; at the end it would read 0 % beside
        # files that were updated. The list says what happened to each.
        self.bar.setVisible(False)
        self.bytes_label.setText("")
        self.refresh()
        self.button.setText(tr("Close"))
        self.button.setEnabled(True)

    def _on_button(self):
        if self._ended:
            self.accept()
        else:
            self.cancel_requested.emit()

    def reject(self):
        """Escape or the window's X: Cancel while running, close once the summary shows."""
        if self._ended:
            super().reject()
        else:
            self.cancel_requested.emit()


class DataUpdateRun(QObject):
    """One update run over ``updates`` (dicts from SidecarUpdateThread or the Data Manager)."""

    finished = pyqtSignal(list)   # the UpdateItems, each in its final state
    item_changed = pyqtSignal(object)   # an UpdateItem whose state or progress changed
    WAIT_MS = 500
    # A download that is receiving stops at its next chunk. One whose connection has gone
    # silent (the network off, a stalled server) is inside a read that only the read timeout
    # (DOWNLOAD_TIMEOUT, 60 s) ends: closing its socket from another thread does not wake it
    # on Windows. After this long the run ends without it (_end_without_waiting).
    CANCEL_GRACE_MS = 2000

    def __init__(self, parent, updates: list, data_dir: Optional[str] = None, *, editions=None,
                 on_reset: Optional[Callable[[], None]] = None, thread_factory=None,
                 release: Optional[Callable] = None, inspect: Optional[Callable] = None,
                 dialog: bool = True, state_file: Optional[str] = None, from_file: bool = False):
        super().__init__(parent)
        self.items = [UpdateItem.from_dict(u) for u in updates]
        # From an offline data pack (``shared/offline_pack.py``): the thread factory reads its
        # files; only the words differ ("Installing ... from the file").
        self.from_file = from_file
        self.data_dir = data_dir or user_data_dir()
        self.state_file = state_file or data_state.state_path(self.data_dir)
        self._editions = editions
        self._on_reset = on_reset
        # Looked up now, not at import: tests replace the module's own names.
        self._thread_factory = thread_factory or SidecarDownloadThread
        self._release_fn = release or release_sidecar_handles
        self._inspect = inspect or inspect_installed     # (name, data_dir) -> InstalledFile
        self._current: Optional[UpdateItem] = None
        self.thread = None
        self.cancel_requested = False
        self.started = False
        self.ended = False
        self.dialog = DataUpdateDialog(parent, self.items, from_file) if dialog else None
        if self.dialog is not None:
            self.dialog.cancel_requested.connect(self.cancel)

    def _read_disk(self):
        for item in self.items:
            try:
                item.on_disk = self._inspect(item.name, self.data_dir)
            except Exception:
                logger.exception("Data update: inspecting %s failed", item.name)
                item.on_disk = InstalledFile()

    def target(self, item: UpdateItem) -> str:
        return os.path.join(self.data_dir, item.subdir, item.name)

    def is_active(self) -> bool:
        return self.started and not self.ended

    def _release(self):
        self._release_fn(self._on_reset)

    def start(self):
        """Close the databases' connections, stop the scholarly transcriptions' index (it
        holds the FGP database and the NLI crossref open while it reads them) and start
        downloading once its running pass has ended."""
        if self.started:
            return
        self.started = True
        clean_stale_tmp(self.data_dir)   # before this run writes a .tmp, never after
        self._read_disk()             # what is installed before anything changes
        self._release()
        if self._editions is not None:
            self._editions.suspend('sidecars')
        if self.dialog is not None:
            self.dialog.open()
        self._wait_for_editions()

    def _wait_for_editions(self):
        if self.ended:
            return
        if not self.cancel_requested and self._editions is not None and self._editions.busy():
            QTimer.singleShot(self.WAIT_MS, self._wait_for_editions)
            return
        self._next()

    def _next(self):
        if self.ended:
            return
        item = next((i for i in self.items if i.state == QUEUED), None)
        if item is None or self.cancel_requested:
            self._end()
            return
        if self.target(item) + '.tmp' in _FINISHING:
            # A cancelled download of this file is still waiting on its connection and
            # writes that .tmp until its read times out; it removes the file when it ends.
            QTimer.singleShot(self.WAIT_MS, self._next)
            return
        self._current = item
        item.state = DOWNLOADING
        self.item_changed.emit(item)
        if self.dialog is not None:
            self.dialog.show_current(item)
        # Called from the previous thread's finished slot, while it may still be running.
        if self.thread is not None:
            _keep_until_finished(self.thread)
        t = self._thread_factory(item, self.target(item) + '.tmp')
        t.progress_signal.connect(self._on_progress)
        t.stage_signal.connect(self._on_stage)
        t.finished_signal.connect(self._on_finished)
        self.thread = t
        t.start()

    def _on_progress(self, done, total):
        if self._current is not None:
            self._current.done, self._current.total = int(done), int(total)
            self.item_changed.emit(self._current)
        if self.dialog is not None and not self.cancel_requested:
            self.dialog.show_progress(int(done), int(total))

    def _on_stage(self, stage):
        if self._current is not None and stage == VERIFYING:
            self._current.state = VERIFYING
            self.item_changed.emit(self._current)
            if self.dialog is not None and not self.cancel_requested:
                self.dialog.show_current(self._current)

    def _on_finished(self, outcome: str, detail: str, name: str):
        item = self._current
        if self.ended or item is None or item.name != name:
            return
        self._current = None
        if outcome == 'verified':
            if self.cancel_requested:
                _remove(detail)
                item.state = CANCELLED
            else:
                try:
                    self._release()   # anything reopened since the start lets go first
                    install_verified(detail, self.target(item))
                    read_again(item.name)
                    item.state = REPLACED
                    self._record(item)
                    if item.name == data_catalog.CORPUS_NAME:
                        data_catalog.write_corpus_attribution(self.target(item))
                        data_catalog.use_downloaded_corpus(self.target(item))
                except UpdateError as e:
                    item.state, item.reason, item.retryable = FAILED, str(e), e.retryable
        elif outcome == CANCELLED:
            item.state = CANCELLED
        else:
            item.state, item.reason = FAILED, detail
        logger.info("Data update: %s", item_line(item))
        self.item_changed.emit(item)
        self._next()

    def _record(self, item: UpdateItem) -> None:
        """The installed version is the floor for the next update or repair of this file."""
        if not item.sequence:
            return
        try:
            data_state.record_installed(self.state_file, item.name, item.available, item.sha256, item.sequence)
        except OSError:
            logger.exception("Data update: recording the installed version of %s failed", item.name)

    def cancel(self):
        """Stop after the file being downloaded; files already installed stay."""
        if self.ended or self.cancel_requested:
            return
        self.cancel_requested = True
        if self.dialog is not None:
            self.dialog.show_cancelling()
        running = self.thread is not None and self._current is not None
        if running:
            self.thread.cancel()      # its finished slot ends the run
            QTimer.singleShot(self.CANCEL_GRACE_MS, self._end_without_waiting)
        elif self.started:
            self._next()              # still waiting for the editions index

    def _end_without_waiting(self):
        """Cancel has not stopped the download: its read waits on a silent connection.
        The run ends now, as cancelled; the thread ends on its own and its .tmp is removed
        then, and a new run of the same file waits for that (``_FINISHING``)."""
        if self.ended or self._current is None:
            return
        item = self._current
        self._current = None
        self._detach(self.thread, remove_tmp=True)
        item.state = CANCELLED
        logger.info("Data update: %s (its download was still waiting on the network %d ms after Cancel)",
                    item_line(item), self.CANCEL_GRACE_MS)
        self.item_changed.emit(item)
        self._end()

    @staticmethod
    def _detach(t, remove_tmp: bool) -> None:
        """Stop listening to ``t``, ask it to stop, and keep it until it has finished.

        A file verified just before may have its 'verified' result still queued: the slot
        that installs or removes it is disconnected here, and the thread's cancel flag no
        longer reaches it. So with ``remove_tmp`` the ``.tmp`` is removed once the thread
        has finished -- at once if it already has, else from its own ``finished`` (direct,
        in the thread, after run() returns: never while it is being written)."""
        if t is None:
            return
        for sig in (t.finished_signal, t.progress_signal, t.stage_signal):
            try:
                sig.disconnect()
            except (TypeError, RuntimeError):
                pass
        t.cancel()
        tmp = getattr(t, 'tmp_path', None)
        if remove_tmp and tmp:
            if t.isRunning():
                _FINISHING.add(tmp)

                def done(tmp=tmp):
                    _remove(tmp)
                    _FINISHING.discard(tmp)
                t.finished.connect(done, Qt.ConnectionType.DirectConnection)
            if not t.isRunning():     # finished before the connection, or never started
                _remove(tmp)
                _FINISHING.discard(tmp)
        _keep_until_finished(t)

    def _end(self):
        if self.ended:
            return
        self.ended = True
        for item in self.items:
            if item.state == QUEUED:
                item.state = CANCELLED
        self._release()               # the services reopen on the new files
        reopen_shelf_tree(self.parent())
        if self._editions is not None:
            self._editions.resume('sidecars')
        self._read_disk()             # and after: unchanged unless the file was replaced
        for item in self.items:
            if item.state == REPLACED and item.file_version and item.on_disk.version != item.file_version:
                item.note = tr("installed, but the app still reads version {version}").format(
                    version=ltr(item.on_disk.version) if item.on_disk.version else tr("none"))
        headline, lines = summarize(self.items)
        logger.info("Data update finished: %s | %s", headline, " | ".join(lines))
        if self.dialog is not None:
            self.dialog.show_summary(headline)
        self.finished.emit(self.items)

    def shutdown(self):
        """The window is closing: stop the download, keep its thread until it has finished,
        report nothing, and leave no ``.tmp`` behind (``_detach``)."""
        was_running_item = not self.ended and self._current is not None
        self.ended = True
        self._detach(self.thread, remove_tmp=was_running_item)
        if self.dialog is not None:
            try:
                self.dialog.cancel_requested.disconnect()
            except (TypeError, RuntimeError):
                pass
            self.dialog.hide()


MANAGE = 'manage'   # the offer's third answer: open the Data Manager instead


def ask_offer(parent, text):
    """The offer's question: True (Yes), MANAGE (Open Data Manager) or False (No)."""
    box = QMessageBox(QMessageBox.Icon.Question, tr("Data Update Available"), text, parent=parent)
    yes = box.addButton(QMessageBox.StandardButton.Yes)
    manage = box.addButton(tr("Open Data Manager"), QMessageBox.ButtonRole.ActionRole)
    box.addButton(QMessageBox.StandardButton.No)
    box.exec()
    clicked = box.clickedButton()
    return True if clicked is yes else (MANAGE if clicked is manage else False)


def offer_data_update(parent, updates: list, previous: Optional[DataUpdateRun] = None, *,
                      editions=None, on_reset=None, ask=None) -> Optional[DataUpdateRun]:
    """Ask whether to download ``updates``; on Yes start a run and return it, on "Open Data
    Manager" open it. A run already in progress is left alone and returned."""
    if not updates:
        return previous
    if previous is not None and previous.is_active():
        logger.info("Data update: a run is already in progress; new offer ignored")
        return previous
    lines, total_mb = [], 0
    for u in updates:
        current = u.get('current', '')
        if current == NOT_INSTALLED:
            current = tr("not installed")
        elif current == VERSION_UNKNOWN:
            current = tr("installed (version unknown)")
        lines.append("  - " + ltr(f"{u['name']}: {isolated(current)} → {u.get('available', '')} "
                                  f"({u.get('size_mb', 0)} MB)"))
        total_mb += u.get('size_mb', 0) or 0
    msg = (tr("New research data available:") + "\n\n" + "\n".join(lines)
           + f"\n\n{tr('Total download:')} {ltr(f'{total_mb} MB')}\n\n" + tr("Download now?"))
    answer = ask(msg) if ask is not None else ask_offer(parent, msg)
    if answer == MANAGE:
        from desktop.data_manager import open_data_manager
        open_data_manager(parent)
        return previous
    if not answer:
        return previous
    run = DataUpdateRun(parent, updates, editions=editions, on_reset=on_reset)
    run.start()
    return run
