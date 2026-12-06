# -*- coding: utf-8 -*-
"""The desktop's research-data update: from the manifest check to an honest summary.

After install the app can replace its research databases ("sidecars") with newer
copies listed in ``sidecar-versions.json`` on the ``data-latest`` GitHub release
(``{name: {version, size_mb, url[, sha256, bytes]}}``). This module owns that path,
built as the first stage of an in-app data manager:

* ``check_manifest`` -- the manifest check. Its result says whether there are
  updates, none, or whether the check itself failed or was rate-limited (the
  unauthenticated GitHub API allows 60 requests an hour per address), so the log
  never reads a failure as "up to date".
* ``fetch_verified`` / ``install_verified`` -- one file: streamed to ``<target>.tmp``,
  its byte count checked against Content-Length and the manifest's optional
  ``bytes``, its optional ``sha256`` compared, then opened as SQLite and given a
  ``PRAGMA quick_check``. Only a verified file replaces the installed one, with one
  ``os.replace`` (the previous file stays until that has succeeded). The ``.tmp``
  is removed on every failure.
* ``DataUpdateRun`` -- the run: the queue, each file's state (queued / downloading /
  verifying / replaced / failed with its reason / cancelled), kept apart from the
  file on disk (``InstalledFile``: present, version, bundled or downloaded, opens),
  the progress dialog
  with Cancel, and the summary of what was updated and what failed. The services
  are released and the scholarly transcriptions' index suspended once when the run
  starts, and released and resumed once when it ends, whatever the outcome.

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
from dataclasses import dataclass, field
from typing import Callable, Dict, List, NamedTuple, Optional
from urllib.parse import urlparse

import requests
from PyQt6.QtCore import QObject, Qt, QThread, QTimer, pyqtSignal
from PyQt6.QtWidgets import (QDialog, QHBoxLayout, QLabel, QListWidget, QMessageBox, QProgressBar,
                             QPushButton, QVBoxLayout)

from desktop.gui_threads import _keep_until_finished
from genizah_core import tr
from shared.thread_local_db import sqlite_file_uri

logger = logging.getLogger(__name__)

RELEASE_URL = "https://api.github.com/repos/gershuni/GenizahSearch/releases/tags/data-latest"
MANIFEST_ASSET = "sidecar-versions.json"
# Every download must come from the project's own release assets.
ALLOWED_HOST = "github.com"
ALLOWED_PATH_PREFIX = "/gershuni/GenizahSearch/"

CHUNK_BYTES = 256 * 1024
# (connect, read) seconds: a stalled read gives up after a minute instead of ten.
DOWNLOAD_TIMEOUT = (15, 60)
MANIFEST_TIMEOUT = 10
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
    return os.path.join(os.environ.get('LOCALAPPDATA', os.path.expanduser('~')),
                        'GenizahSearchPro', 'data')


# ── Versions ────────────────────────────────────────────────────────


def parse_version(text):
    """``packaging.version.Version`` of ``text`` (a leading ``v`` allowed), or None.

    A release named outside PEP 440 with a numeric head (``11.6.1-hotfix``,
    ``11.6.1-hotfix2``) reads as a post-release of that head, so it is later than
    ``11.6.1``, never earlier; a name with no numeric head (``data-latest``) is None."""
    import re

    from packaging.version import InvalidVersion, Version
    if not isinstance(text, str) or not text.strip():
        return None
    text = text.strip().lstrip('vV')
    try:
        return Version(text)
    except InvalidVersion:
        pass
    m = re.match(r'^(\d+(?:\.\d+)*)[-_.+]?(.*)$', text)
    if not m:
        return None
    digits = re.search(r'\d+', m.group(2) or '')
    try:
        return Version(f"{m.group(1)}.post{digits.group(0) if digits else 0}")
    except InvalidVersion:
        return None


def is_newer(remote: str, local: Optional[str]) -> bool:
    """True when ``remote`` is a later version than ``local``. Nothing installed (or an
    unreadable local version) makes any readable remote version newer; an unreadable
    remote version is never newer."""
    r = parse_version(remote)
    if r is None:
        if remote:
            logger.warning("Data update: manifest version %r is not a version; skipped", remote)
        return False
    loc = parse_version(local) if local else None
    return loc is None or r > loc


def _service(name: str):
    import importlib
    spec = SIDECARS[name]
    return getattr(importlib.import_module(spec.module), spec.getter)()


def local_version(name: str) -> Optional[str]:
    """The version of ``name`` the app reads now, or None (missing or unreadable)."""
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
    try:
        from shared.metadata_manager import reset_sidecar_services
        reset_sidecar_services()
    except Exception:
        logger.exception("Data update: closing the metadata manager's databases failed")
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
    state: str = QUEUED
    reason: str = ''
    note: str = ''
    file_version: Optional[str] = None   # the version the downloaded file itself reports
    on_disk: InstalledFile = field(default_factory=InstalledFile)

    @classmethod
    def from_dict(cls, d: dict) -> 'UpdateItem':
        size = d.get('bytes')
        return cls(name=d.get('name', ''), subdir=d.get('subdir', ''), url=d.get('url', ''),
                   current=str(d.get('current', '') or ''), available=str(d.get('available', '') or ''),
                   size_mb=d.get('size_mb') or 0, sha256=str(d.get('sha256') or '').strip().lower(),
                   bytes=size if isinstance(size, int) and size > 0 else None)


class ManifestCheck(NamedTuple):
    status: str          # 'updates' | 'none' | 'rate_limited' | 'failed'
    updates: list        # dicts, as SidecarUpdateThread.update_available carries them
    detail: str = ''


def url_allowed(url: str) -> bool:
    """Only https links to the project's own GitHub releases."""
    try:
        p = urlparse(url or '')
    except ValueError:
        return False
    return p.scheme == 'https' and p.hostname == ALLOWED_HOST and p.path.startswith(ALLOWED_PATH_PREFIX)


def _rate_limited(resp) -> Optional[str]:
    """A detail line when ``resp`` is GitHub's rate limit, else None."""
    headers = getattr(resp, 'headers', {}) or {}
    if resp.status_code == 429 or (resp.status_code == 403 and headers.get('X-RateLimit-Remaining') == '0'):
        reset = headers.get('X-RateLimit-Reset', '')
        when = ''
        if str(reset).isdigit():
            import time
            when = f"; it resets in about {max(0, int(reset) - int(time.time())) // 60 + 1} min"
        return f"GitHub API rate limit reached (HTTP {resp.status_code}{when})"
    return None


def release_url() -> str:
    """The release whose manifest is read: ``data-latest``, or for a hand test another
    release of the same repository named by ``GENIZAH_DATA_RELEASE_URL`` (ignored, with a
    log line, unless it is that repository's releases API)."""
    override = os.environ.get('GENIZAH_DATA_RELEASE_URL', '').strip()
    if not override:
        return RELEASE_URL
    p = urlparse(override)
    if p.scheme == 'https' and p.hostname == 'api.github.com' and \
            p.path.startswith('/repos' + ALLOWED_PATH_PREFIX + 'releases/'):
        logger.info("Data update: reading the manifest of %s (GENIZAH_DATA_RELEASE_URL)", override)
        return override
    logger.warning("Data update: GENIZAH_DATA_RELEASE_URL is not this project's releases API; ignored")
    return RELEASE_URL


def check_manifest(get=None, versions: Optional[Callable[[str], Optional[str]]] = None,
                   release_url: str = RELEASE_URL) -> ManifestCheck:
    """Read the release's manifest and list the databases newer than the installed ones."""
    get = get or requests.get
    versions = versions or local_version
    try:
        resp = get(release_url, timeout=MANIFEST_TIMEOUT, headers={'Accept': 'application/vnd.github+json'})
    except Exception as e:
        return ManifestCheck('failed', [], f"release lookup failed: {e}")
    limited = _rate_limited(resp)
    if limited:
        return ManifestCheck('rate_limited', [], limited)
    if resp.status_code != 200:
        return ManifestCheck('failed', [], f"release lookup returned HTTP {resp.status_code}")
    try:
        assets = resp.json().get('assets', [])
        manifest_url = next((a.get('browser_download_url') for a in assets
                             if a.get('name') == MANIFEST_ASSET), None)
    except Exception as e:
        return ManifestCheck('failed', [], f"release response unreadable: {e}")
    if not manifest_url:
        return ManifestCheck('failed', [], f"the release has no {MANIFEST_ASSET}")
    try:
        mresp = get(manifest_url, timeout=MANIFEST_TIMEOUT)
    except Exception as e:
        return ManifestCheck('failed', [], f"manifest download failed: {e}")
    if mresp.status_code != 200:
        return ManifestCheck('failed', [], f"manifest download returned HTTP {mresp.status_code}")
    try:
        manifest = mresp.json()
    except Exception as e:
        return ManifestCheck('failed', [], f"manifest is not JSON: {e}")
    if not isinstance(manifest, dict):
        return ManifestCheck('failed', [], "manifest is not a JSON object")

    updates = []
    for name, info in manifest.items():
        spec = SIDECARS.get(name)
        if spec is None:
            continue
        if not isinstance(info, dict):
            logger.warning("Data update: manifest entry for %s is not an object; skipped", name)
            continue
        url = info.get('url', '')
        if not url_allowed(url):
            logger.warning("Data update: manifest URL for %s is not a project release asset; skipped", name)
            continue
        current = versions(name)
        remote = str(info.get('version', '') or '')
        if not is_newer(remote, current):
            continue
        entry = {'name': name, 'current': current or 'not installed', 'available': remote,
                 'size_mb': info.get('size_mb', 0) or 0, 'url': url, 'subdir': spec.subdir}
        if info.get('sha256'):
            entry['sha256'] = str(info['sha256'])
        if isinstance(info.get('bytes'), int):
            entry['bytes'] = info['bytes']
        updates.append(entry)
    return ManifestCheck('updates' if updates else 'none', updates)


def log_manifest_check(result: ManifestCheck) -> None:
    """One log line that tells a failed check from an up-to-date one."""
    if result.status == 'updates':
        logger.info("Data update check: %d update(s) available: %s", len(result.updates),
                    ", ".join(f"{u['name']} {u['available']}" for u in result.updates))
    elif result.status == 'none':
        logger.info("Data update check: research data is up to date")
    elif result.status == 'rate_limited':
        logger.warning("Data update check: NOT checked -- %s", result.detail)
    else:
        logger.warning("Data update check: FAILED -- %s", result.detail)


class SidecarUpdateThread(QThread):
    """The manifest check off the UI thread; ``update_available`` only when there are updates."""

    update_available = pyqtSignal(list)   # dicts: name, current, available, size_mb, url, subdir[, sha256, bytes]

    def run(self):
        for name, spec in SIDECARS.items():   # a .tmp left by a killed app (this check runs before any run)
            _remove(os.path.join(user_data_dir(), spec.subdir, name + '.tmp'))
        try:
            result = check_manifest(release_url=release_url())
        except Exception as e:   # never let a convenience check crash the thread
            result = ManifestCheck('failed', [], f"unexpected error: {e}")
        log_manifest_check(result)
        if result.updates:
            self.update_available.emit(result.updates)


# ── One file: download, verify, install ─────────────────────────────


class UpdateError(Exception):
    """A failure with a reason fit for the summary."""


class DownloadCancelled(Exception):
    pass


def _remove(path: str) -> None:
    try:
        os.remove(path)
    except FileNotFoundError:
        pass
    except OSError:
        logger.warning("Data update: could not remove %s", path, exc_info=True)


def _mb(n: int) -> str:
    return f"{n / (1024 * 1024):.1f}"


def file_version(path: str, tables=('meta',)) -> Optional[str]:
    """The version a database file reports, read where its service reads it."""
    conn = None
    try:
        conn = sqlite3.connect(sqlite_file_uri(path, "mode=ro&immutable=1"), uri=True)
        for table in tables:
            try:
                row = conn.execute(f"SELECT value FROM {table} WHERE key = 'version'").fetchone()
            except sqlite3.Error:
                continue
            if row and row[0]:
                return str(row[0])
    except sqlite3.Error:
        return None
    finally:
        if conn is not None:
            conn.close()
    return None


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


def fetch_verified(item: UpdateItem, tmp_path: str, *, get=None,
                   progress: Callable[[int, int], None] = lambda done, total: None,
                   stage: Callable[[str], None] = lambda s: None,
                   cancelled: Callable[[], bool] = lambda: False) -> None:
    """Download ``item`` to ``tmp_path`` and verify it. Raises UpdateError (with a reason)
    or DownloadCancelled; ``tmp_path`` is removed on any failure."""
    try:
        _fetch_verified(item, tmp_path, get or requests.get, progress, stage, cancelled)
    except BaseException:
        _remove(tmp_path)
        raise


def _fetch_verified(item, tmp_path, get, progress, stage, cancelled):
    if not url_allowed(item.url):
        raise UpdateError(tr("The download link is not a GenizahSearch release."))
    folder = os.path.dirname(tmp_path)
    os.makedirs(folder, exist_ok=True)
    try:
        resp = get(item.url, stream=True, timeout=DOWNLOAD_TIMEOUT, allow_redirects=True)
        resp.raise_for_status()
    except requests.RequestException as e:
        raise UpdateError(tr("Network error: {detail}").format(detail=e)) from e
    try:
        try:
            length = int(resp.headers.get('content-length', ''))
        except (TypeError, ValueError):
            length = None
        if length is not None and item.bytes is not None and length != item.bytes:
            raise UpdateError(tr("The server's file size ({got} bytes) does not match the "
                                 "update list ({want} bytes).").format(got=length, want=item.bytes))
        expected = length if length is not None else item.bytes
        need = expected if expected is not None else int((item.size_mb or 0) * 1024 * 1024)
        free = shutil.disk_usage(folder).free
        if need and free < need + DISK_MARGIN_BYTES:
            raise UpdateError(tr("Not enough disk space: {need} MB needed, {free} MB free.").format(
                need=_mb(need + DISK_MARGIN_BYTES), free=_mb(free)))

        digest = hashlib.sha256()
        done = 0
        with open(tmp_path, 'wb') as f:
            try:
                for chunk in resp.iter_content(chunk_size=CHUNK_BYTES):
                    if cancelled():
                        raise DownloadCancelled()
                    if chunk:
                        f.write(chunk)
                        digest.update(chunk)
                        done += len(chunk)
                        progress(done, expected or 0)
            except requests.RequestException as e:
                raise UpdateError(tr("The download stopped: {detail}").format(detail=e)) from e
    finally:
        close = getattr(resp, 'close', None)
        if close is not None:
            close()

    stage(VERIFYING)
    if length is not None and done != length:
        raise UpdateError(tr("The download is incomplete: {got} of {want} bytes.").format(got=done, want=length))
    if item.bytes is not None and done != item.bytes:
        raise UpdateError(tr("The downloaded file's size ({got} bytes) does not match the update "
                             "list ({want} bytes).").format(got=done, want=item.bytes))
    if item.sha256 and digest.hexdigest() != item.sha256:
        raise UpdateError(tr("The downloaded file's checksum does not match the update list."))
    check_sqlite(tmp_path, cancelled)
    spec = SIDECARS.get(item.name)
    item.file_version = file_version(tmp_path, spec.version_tables if spec else ('meta',))
    if cancelled():
        raise DownloadCancelled()


def install_verified(tmp_path: str, target: str) -> None:
    """Replace ``target`` with the verified ``tmp_path`` in one step. On failure the
    installed file is untouched and ``tmp_path`` removed. Every connection to ``target``
    must be closed first (Windows refuses to replace an open file)."""
    try:
        os.replace(tmp_path, target)
    except PermissionError as e:
        _remove(tmp_path)
        raise UpdateError(tr("The installed file is in use. Restart the app and update again.")) from e
    except OSError as e:
        _remove(tmp_path)
        raise UpdateError(tr("Could not install the file: {detail}").format(detail=e)) from e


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
        return tr("Not updated; version {version} stays in use.").format(version=disk.version)
    return tr("Not updated; the installed copy stays in use.")


def item_line(item: UpdateItem) -> str:
    line = f"{item.name} {item.available}: {state_label(item.state)}"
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
    else:
        headline = tr("Research data has been updated. New data will be used immediately.")
    return headline, [item_line(i) for i in items]


# ── The run ─────────────────────────────────────────────────────────


class DataUpdateDialog(QDialog):
    """Current file, bytes, each file's state; Cancel, then the summary and Close."""

    cancel_requested = pyqtSignal()

    def __init__(self, parent, items: List[UpdateItem]):
        super().__init__(parent)
        self.setWindowTitle(tr("Research data update"))
        self.setWindowModality(Qt.WindowModality.WindowModal)
        self.setMinimumWidth(460)
        self._items = items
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
        self.list = QListWidget()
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
        text = (tr("Verifying {name} ({n} of {total})...") if item.state == VERIFYING
                else tr("Downloading {name} ({n} of {total})..."))
        self.current.setText(text.format(name=item.name, n=n, total=len(self._items)))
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
            self.bytes_label.setText(tr("{done} MB of {total} MB").format(done=_mb(done), total=_mb(total)))
        else:
            self.bytes_label.setText(tr("{done} MB").format(done=_mb(done)))

    def show_cancelling(self):
        self.current.setText(tr("Cancelling..."))
        self.button.setEnabled(False)

    def show_summary(self, headline: str):
        self._ended = True
        self.current.setText(headline)
        self.bar.setRange(0, 1000)
        self.bar.setValue(1000 if all(i.state == REPLACED for i in self._items) else 0)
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
    """One update run over ``updates`` (dicts from SidecarUpdateThread)."""

    finished = pyqtSignal(list)   # the UpdateItems, each in its final state
    WAIT_MS = 500

    def __init__(self, parent, updates: list, data_dir: Optional[str] = None, *, editions=None,
                 on_reset: Optional[Callable[[], None]] = None, thread_factory=None,
                 release: Optional[Callable] = None, inspect: Optional[Callable] = None,
                 dialog: bool = True):
        super().__init__(parent)
        self.items = [UpdateItem.from_dict(u) for u in updates]
        self.data_dir = data_dir or user_data_dir()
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
        self.dialog = DataUpdateDialog(parent, self.items) if dialog else None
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
        self._current = item
        item.state = DOWNLOADING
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
        if self.dialog is not None and not self.cancel_requested:
            self.dialog.show_progress(int(done), int(total))

    def _on_stage(self, stage):
        if self._current is not None and stage == VERIFYING:
            self._current.state = VERIFYING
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
                    item.state = REPLACED
                except UpdateError as e:
                    item.state, item.reason = FAILED, str(e)
        elif outcome == CANCELLED:
            item.state = CANCELLED
        else:
            item.state, item.reason = FAILED, detail
        logger.info("Data update: %s", item_line(item))
        self._next()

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
        elif self.started:
            self._next()              # still waiting for the editions index

    def _end(self):
        if self.ended:
            return
        self.ended = True
        for item in self.items:
            if item.state == QUEUED:
                item.state = CANCELLED
        self._release()               # the services reopen on the new files
        if self._editions is not None:
            self._editions.resume('sidecars')
        self._read_disk()             # and after: unchanged unless the file was replaced
        for item in self.items:
            if item.state == REPLACED and item.file_version and item.on_disk.version != item.file_version:
                item.note = tr("installed, but the app still reads version {version}").format(
                    version=item.on_disk.version or tr("none"))
        headline, lines = summarize(self.items)
        logger.info("Data update finished: %s | %s", headline, " | ".join(lines))
        if self.dialog is not None:
            self.dialog.show_summary(headline)
        self.finished.emit(self.items)

    def shutdown(self):
        """The window is closing: stop the download, keep its thread until it has finished,
        report nothing, and leave no ``.tmp`` behind.

        A file verified just before the close may have its 'verified' result still queued:
        the slot that installs or removes it is disconnected here, and the thread's cancel
        flag no longer reaches it. So the ``.tmp`` is removed once the
        thread has finished -- at once if it already has, else from its own ``finished``
        (direct, in the thread, after run() returns: never while it is being written)."""
        was_running_item = not self.ended and self._current is not None
        self.ended = True
        t = self.thread
        if t is not None:
            for sig in (t.finished_signal, t.progress_signal, t.stage_signal):
                try:
                    sig.disconnect()
                except (TypeError, RuntimeError):
                    pass
            t.cancel()
            tmp = getattr(t, 'tmp_path', None)
            if was_running_item and tmp:
                t.finished.connect(lambda: _remove(tmp), Qt.ConnectionType.DirectConnection)
                if not t.isRunning():     # finished before the connection, or never started
                    _remove(tmp)
            _keep_until_finished(t)
        if self.dialog is not None:
            try:
                self.dialog.cancel_requested.disconnect()
            except (TypeError, RuntimeError):
                pass
            self.dialog.hide()


def offer_data_update(parent, updates: list, previous: Optional[DataUpdateRun] = None, *,
                      editions=None, on_reset=None, ask=None) -> Optional[DataUpdateRun]:
    """Ask whether to download ``updates``; on Yes start a run and return it. A run
    already in progress is left alone and returned."""
    if not updates:
        return previous
    if previous is not None and previous.is_active():
        logger.info("Data update: a run is already in progress; new offer ignored")
        return previous
    lines, total_mb = [], 0
    for u in updates:
        lines.append(f"  - {u['name']}: {u.get('current', '')} → {u.get('available', '')} "
                     f"({u.get('size_mb', 0)} MB)")
        total_mb += u.get('size_mb', 0) or 0
    msg = (tr("New research data available:") + "\n\n" + "\n".join(lines)
           + f"\n\n{tr('Total download:')} {total_mb} MB\n\n" + tr("Download now?"))
    if ask is None:
        def ask(text):
            return QMessageBox.question(
                parent, tr("Data Update Available"), text,
                QMessageBox.StandardButton.Yes | QMessageBox.StandardButton.No
            ) == QMessageBox.StandardButton.Yes
    if not ask(msg):
        return previous
    run = DataUpdateRun(parent, updates, editions=editions, on_reset=on_reset)
    run.start()
    return run
