# -*- coding: utf-8 -*-
"""The search index as a download: the default way to get it, the local build kept as fallback.

**The thread** (:class:`IndexDownloadThread`, never the UI thread) downloads the parts the
verified list names into ``<INDEX_DIR>/downloads/main-index-<version>/`` -- a part resumes
with an HTTP ``Range`` request, is checked for its size and SHA-256 when complete (once more
from scratch on a mismatch) and is then kept for a later resume -- and only when every part has
matched, unpacks and checks the index (``shared/index_package.py``: ``extract``,
``verify_staged``, ``write_source``) into ``tantivy_db.download``. Cancel and a closing app keep
the parts and drop the half-unpacked index.

**The lifecycle** (:class:`IndexDownload`, on the UI thread): it refuses to start beside a local
build (and a local build cannot take its staging, which has its own name), suspends the
scholarly transcriptions' index, shows its progress in the main window's index bar, and when
the thread is done promotes the download to ``tantivy_db.new`` and swaps it in through
``desktop/index_install.py`` once nothing reads the open index; the editions index is then
resumed and checked against the new browse map. An interrupted download, unpack or check leaves
the index the user had; ``shared/index_swap.py::recover_index_dirs`` clears a crash's leftovers.

**From an offline data pack** (``desktop/offline_pack.py``): the same lifecycle with
``from_file`` (its words only) and a thread whose ``get`` reads the pack, so each part is copied
into the parts folder through :func:`fetch_part`, which hashes it, and the package's checks are
the same.

**No index at all** (:func:`offer_index_setup`, at startup): the Search buttons (the Search tab's
and Parallels Search's) are turned off with the reason (:func:`mark_no_index`), the index bar says
so, and the first-run box (``desktop/first_run_data.py``) offers the index with the research
databases that are missing, or the local build from Transcriptions.txt.
"""
from __future__ import annotations

import hashlib
import logging
import os
import shutil
from typing import Optional

import requests
from PyQt6.QtCore import QObject, QThread, QTimer, pyqtSignal
from PyQt6.QtWidgets import QMessageBox

from desktop import index_install
from desktop.gui_threads import _keep_until_finished
from genizah_core import tr
from shared import data_http
from shared import index_package as ip
from shared.config import Config
from shared.data_manifest import url_allowed
from shared.offline_pack import PackReadError
from shared.index_swap import discard_staged_index, live_index_path
from shared.tantivy_commit import index_ready

logger = logging.getLogger("genizah." + __name__)

CHUNK = 1024 * 1024
TIMEOUT = (15, 60)
DISK_MARGIN = 512 * 1024 * 1024
RETRY_MS = 1000
DOWNLOAD = 'download'
UNPACK = 'unpack'
CHECK = 'check'


class DownloadError(Exception):
    """A failure with a reason for the user. ``room_folder``: the folder that has not enough
    room, so the window can offer to move the data."""

    def __init__(self, message: str = '', room_folder: Optional[str] = None):
        super().__init__(message)
        self.room_folder = room_folder


def offer_move_for_room(win, title: str, text: str, folder: Optional[str]) -> bool:
    """After a download ended for want of room in ``folder``: the message with "Move the data to
    another drive..." (desktop/data_move_ask.py), when the data, and ``folder`` with it, can be
    moved. Whether it was shown; when not, the caller says the failure as before."""
    from desktop import data_move_ask  # noqa: PLC0415 (it imports the start gate and the move)
    if not folder or not data_move_ask.can_offer(folder):
        return False
    data_move_ask.space_warning(win if hasattr(win, 'isVisible') else None, title, text, folder=folder,
                                restart=lambda: data_move_ask.restart_program(None, win))
    return True


class Cancelled(Exception):
    pass


def parts_dir(index_dir: str, version: str) -> str:
    return os.path.join(index_dir, 'downloads', f"main-index-{version}")


def index_present(index_dir: Optional[str] = None) -> bool:
    """A search index in its place, one the program opens: not a folder without its ``meta.json``
    nor one whose build did not finish (shared/tantivy_commit.py::index_ready)."""
    return index_ready(live_index_path(index_dir or Config.INDEX_DIR))


def entry_of(offer) -> dict:
    """The list entry the package checks read, from a verified ``Offer``."""
    entry = dict(offer.extra)
    entry['version'] = offer.version
    entry['parts'] = [{'url': p.url, 'bytes': p.bytes, 'sha256': p.sha256} for p in offer.parts]
    return entry


def _sha256_of(path: str) -> str:
    h = hashlib.sha256()
    with open(path, 'rb') as f:
        for chunk in iter(lambda: f.read(CHUNK), b''):
            h.update(chunk)
    return h.hexdigest()


#: What a part that never matches its SHA-256 is said to be part of (``fetch_part``'s ``mismatch``).
PART_MISMATCH = "A part of the search index does not match the update list."


def fetch_part(get, part, folder: str, number: int, cancelled, progress, mismatch: str = PART_MISMATCH) -> str:
    """The part's file, downloaded or resumed and checked. Raises DownloadError / Cancelled.
    ``mismatch``: the words (a translation key) for a part that does not match, twice."""
    done_path = os.path.join(folder, f"part{number:03d}")
    ok_path = done_path + '.ok'
    if os.path.isfile(done_path) and os.path.isfile(ok_path):
        try:
            with open(ok_path, encoding='ascii') as f:
                if f.read().strip() == part.sha256 and os.path.getsize(done_path) == part.bytes:
                    progress(part.bytes)
                    return done_path
        except OSError:
            pass
    if not url_allowed(part.url):
        raise DownloadError(tr("The download link is not a GenizahSearch release."))
    partial = done_path + '.partial'
    for attempt in (1, 2):
        have = os.path.getsize(partial) if os.path.isfile(partial) else 0
        if have > part.bytes:
            os.remove(partial)
            have = 0
        headers = {'Range': f"bytes={have}-"} if have else {}
        try:
            resp = get(part.url, stream=True, timeout=TIMEOUT, allow_redirects=True, headers=headers)
            if have and resp.status_code == 200:         # the server sent the whole file again
                have = 0
                mode = 'wb'
            elif have and resp.status_code == 206:
                mode = 'ab'
            else:
                resp.raise_for_status()
                mode = 'wb'
            with open(partial, mode) as f:
                got = have
                progress(got)
                for chunk in resp.iter_content(chunk_size=CHUNK):
                    if cancelled():
                        raise Cancelled()
                    if chunk:
                        f.write(chunk)
                        got += len(chunk)
                        if got > part.bytes:
                            break
                        progress(got)
        except PackReadError as e:
            # An offline data pack (shared/offline_pack.py): its file, not the network.
            raise DownloadError(tr("The file could not be read: {detail}").format(detail=e)) from e
        except requests.RequestException as e:
            raise DownloadError(tr("Network error: {detail}").format(detail=e)) from e
        finally:
            close = getattr(locals().get('resp'), 'close', None)
            if close is not None:
                close()
        if os.path.getsize(partial) == part.bytes and _sha256_of(partial) == part.sha256:
            os.replace(partial, done_path)
            with open(ok_path, 'w', encoding='ascii') as f:
                f.write(part.sha256)
            return done_path
        os.remove(partial)                                  # wrong size or checksum: once more, whole
        if attempt == 2:
            raise DownloadError(tr(mismatch))
    raise DownloadError(tr(mismatch))


class IndexDownloadThread(QThread):
    progress = pyqtSignal(str, object, object)     # stage, done, total (bytes; may pass 2 GB)
    finished_signal = pyqtSignal(str, str)         # 'ready' | 'failed' | 'cancelled', note or reason

    def __init__(self, offer, index_dir: str, sequence: int = 0, get=None, libraries_csv: Optional[str] = None):
        super().__init__()
        self.offer = offer
        self.index_dir = index_dir
        self.sequence = sequence
        self._get = get
        self.libraries_csv = libraries_csv
        self._cancel = False
        self.room_folder: Optional[str] = None     # set when it failed for want of room there

    def request_cancel(self):
        self._cancel = True

    def cancelled(self):
        return self._cancel

    def run(self):
        try:
            note = self.work()
        except (Cancelled, ip.ExtractCancelled):
            ip.discard_download(self.index_dir)
            self.finished_signal.emit('cancelled', '')
        except (DownloadError, ip.PackageError) as e:
            ip.discard_download(self.index_dir)
            self.room_folder = getattr(e, 'room_folder', None)
            self.finished_signal.emit('failed', str(e))
        except Exception as e:                                       # noqa: BLE001
            logger.exception("Index download failed")
            ip.discard_download(self.index_dir)
            self.finished_signal.emit('failed', tr("Unexpected error: {detail}").format(detail=e))
        else:
            self.finished_signal.emit('ready', note)

    def work(self) -> str:
        offer, entry = self.offer, entry_of(self.offer)
        folder = parts_dir(self.index_dir, offer.version)
        os.makedirs(folder, exist_ok=True)
        total = offer.download_bytes
        unpacked = int(entry.get('unpacked_bytes') or 0)
        have = sum(os.path.getsize(os.path.join(folder, n)) for n in os.listdir(folder)
                   if not n.endswith('.ok'))
        need = max(total - have, 0) + unpacked + DISK_MARGIN
        free = shutil.disk_usage(self.index_dir).free
        if free < need:
            raise DownloadError(tr("Not enough disk space: {need} GB needed, {free} GB free.").format(
                need=f"{need / 1024 ** 3:.1f}", free=f"{free / 1024 ** 3:.1f}"), room_folder=self.index_dir)
        get = self._get or data_http.get
        files, before = [], 0
        for n, part in enumerate(offer.parts, 1):
            files.append(fetch_part(get, part, folder, n, self.cancelled,
                                    lambda got, base=before: self.progress.emit(DOWNLOAD, base + got, total)))
            before += part.bytes
        self.progress.emit(UNPACK, 0, unpacked)
        ip.extract(files, self.index_dir, max_bytes=unpacked, cancelled=self.cancelled,
                   progress=lambda d, t: self.progress.emit(UNPACK, d, t))
        self.progress.emit(CHECK, 0, 0)
        note = ip.verify_staged(self.index_dir, entry, self.libraries_csv)
        ip.write_source(self.index_dir, entry, self.sequence, note)
        if self.cancelled():
            raise Cancelled()
        return note


class IndexDownload(QObject):
    """One download of the index for the window ``win`` (see the module docstring)."""

    finished = pyqtSignal(bool, str)     # installed?, note or reason ('' when cancelled)
    # stage (DOWNLOAD, UNPACK, CHECK), bytes done, bytes in all: the first-run window and the Data
    # Manager follow it (``stage``, ``done``, ``total`` hold the last).
    progressed = pyqtSignal(str, object, object)

    def __init__(self, win, offer, *, index_dir: Optional[str] = None, thread_factory=None, ask=None,
                 from_file: bool = False):
        super().__init__(win if isinstance(win, QObject) else None)
        self.win = win
        self.offer = offer
        # From an offline data pack: the thread factory reads its files; only the words differ.
        self.from_file = from_file
        self.index_dir = index_dir or Config.INDEX_DIR
        self._thread_factory = thread_factory or IndexDownloadThread
        self._ask = ask                      # tests: message boxes replaced
        self.thread = None
        self.started = False
        self.ended = False
        self._worker_done = False        # the worker has reported: an install may be waiting
        self._promoted = False           # the download is tantivy_db.new, waiting to swap
        self._cancel_requested = False
        self.stage, self.done, self.total = '', 0, 0

    def is_active(self) -> bool:
        return self.started and not self.ended

    def _bar(self, text: str, percent: Optional[int] = None):
        bar = getattr(self.win, 'index_rebuild_bar', None)
        if bar is None:
            return
        bar.set_message(text)
        if percent is not None:
            bar.bar.setValue(max(0, min(100, percent)))
        bar.setVisible(True)

    def _say(self, kind: str, text: str):
        if self._ask is not None:
            self._ask(kind, text)
            return
        box = QMessageBox.information if kind == 'info' else QMessageBox.critical
        box(self.win if hasattr(self.win, 'isVisible') else None, tr("Search index"), text)

    def start(self) -> bool:
        if self.started:
            return False
        if getattr(self.win, '_index_build_running', lambda: False)():
            self._say('error', tr("The search index is being built on this computer; download it when the "
                                  "build has ended."))
            return False
        self.started = True
        editions = getattr(self.win, '_editions_index', None)
        if editions is not None:
            editions.suspend('index download')
        self._bar(tr("Installing the search index from the file...") if self.from_file
                  else tr("Downloading the search index..."), 0)
        t = self._thread_factory(self.offer, self.index_dir, getattr(self.offer, 'sequence', 0),
                                 libraries_csv=Config.LIBRARIES_CSV)
        t.progress.connect(self._on_progress)
        t.finished_signal.connect(self._on_finished)
        self.thread = t
        t.start()
        return True

    def _on_progress(self, stage, done, total):
        if self.ended:
            return
        self.stage, self.done, self.total = stage, int(done or 0), int(total or 0)
        self.progressed.emit(stage, self.done, self.total)
        keep = tr("Searching uses the current index meanwhile.") if index_present(self.index_dir) else \
            tr("Searching is unavailable until it is installed.")
        if stage == DOWNLOAD and total:
            pct = int(int(done) * 100 / int(total))
            text = (tr("Copying the search index from the file: {pct}% ({done} of {total} GB). {keep}")
                    if self.from_file else
                    tr("Downloading the search index: {pct}% ({done} of {total} GB). {keep}"))
            self._bar(text.format(pct=pct, done=f"{int(done) / 1024 ** 3:.1f}", total=f"{int(total) / 1024 ** 3:.1f}",
                                  keep=keep), pct)
        elif stage == UNPACK:
            pct = int(int(done) * 100 / int(total)) if total else 0
            self._bar(tr("Unpacking the search index: {pct}%. {keep}").format(pct=pct, keep=keep), pct)
        else:
            self._bar(tr("Checking the downloaded search index... {keep}").format(keep=keep))

    def _on_finished(self, outcome, detail):
        if self.ended:
            return
        self._worker_done = True
        if outcome == 'ready' and self._cancel_requested:
            self._drop_pending()             # Cancel came as the worker was finishing
        elif outcome == 'ready':
            self._install(detail)
        elif outcome == 'cancelled':
            self._finish(None, '')
        else:
            self._finish(False, detail)

    def _install(self, note: str):
        if self.ended:
            return
        if getattr(self.win, '_index_build_running', lambda: False)():
            self._bar(tr("The downloaded search index is ready; it takes over when the local build ends."))
            QTimer.singleShot(RETRY_MS, lambda: self._install(note))
            return
        try:
            ip.promote_download(self.index_dir)
            self._promoted = True
        except OSError as e:
            ip.discard_download(self.index_dir)
            self._finish(False, tr("Could not put the downloaded index in place: {detail}").format(detail=e))
            return
        self._swap(note)

    def _swap(self, note: str):
        if self.ended:
            return
        outcome, detail = index_install.swap_staged_now(self.win)
        if outcome == index_install.BUSY:
            self._bar(tr("The new search index is ready; it takes over when the current search ends."))
            QTimer.singleShot(RETRY_MS, lambda: self._swap(note))
            return
        if outcome == index_install.FAILED:
            discard_staged_index(Config.INDEX_DIR, Config.BROWSE_MAP)
            self._finish(False, tr("The new search index could not be put in place; the index you had is "
                                   "still in use.") + f"\n\n{detail}")
            return
        shutil.rmtree(parts_dir(self.index_dir, self.offer.version), ignore_errors=True)
        self._finish(True, note)

    def _finish(self, installed, detail: str):
        if self.ended:
            return
        self.ended = True
        bar = getattr(self.win, 'index_rebuild_bar', None)
        if bar is not None:
            bar.finish()
        editions = getattr(self.win, '_editions_index', None)
        if editions is not None:
            editions.resume('index download')
        if index_present(self.index_dir):
            set_available = getattr(self.win, '_set_search_available', None)
            if set_available is not None:
                set_available(True)
            show = getattr(self.win, '_show_index_format', None)
            if show is not None:
                show()
        else:
            mark_no_index(self.win)
        room = None
        if installed:
            text = tr("The search index is installed.")
            if detail:
                text += "\n\n" + tr("Note: {note}").format(note=tr(detail))
            self._say('info', text)
        elif installed is False:
            text = (tr("The search index could not be installed from the file; the index you had is "
                       "unchanged.") if self.from_file else
                    tr("The search index could not be downloaded; the index you had is unchanged.")) + f"\n\n{detail}"
            room = getattr(self.thread, 'room_folder', None)
            if not room:
                self._say('error', text)
        logger.info("Index download ended: %s %s", {True: 'installed', False: 'failed', None: 'cancelled'}[installed],
                    detail)
        self.finished.emit(bool(installed), detail)
        # Not enough room: said once the download has ended, with the move when it can be offered.
        if room and not offer_move_for_room(self.win, tr("Search index"), text, room):
            self._say('error', text)

    def cancel(self):
        """Stop the download, or an install still waiting (for a local build or a search to end):
        what was staged is discarded, nothing is installed, and the parts stay for a later
        download. A cancel during the download itself ends through the worker's 'cancelled'."""
        if not self.is_active():
            return
        self._cancel_requested = True
        if not self._worker_done:
            if self.thread is not None:
                self.thread.request_cancel()
            return
        self._drop_pending()

    def _drop_pending(self):
        """The worker has finished: drop the staging it left (promoted or not) and end."""
        if self._promoted:
            discard_staged_index(Config.INDEX_DIR, Config.BROWSE_MAP)
        else:
            ip.discard_download(self.index_dir)
        self._finish(None, '')

    def shutdown(self):
        """The window is closing: stop, keep the thread until it has finished, show nothing.
        The parts stay for a resume; the thread drops what it had unpacked."""
        self.ended = True
        t = self.thread
        if t is not None:
            for sig in (t.progress, t.finished_signal):
                try:
                    sig.disconnect()
                except (TypeError, RuntimeError):
                    pass
            t.request_cancel()
            _keep_until_finished(t)


# ── The window's entry points ───────────────────────────────────────


def active(win) -> Optional[IndexDownload]:
    dl = getattr(win, '_index_download', None)
    return dl if dl is not None and dl.is_active() else None


def start_index_download(win, offer, **kw) -> Optional[IndexDownload]:
    """Start downloading ``offer`` (a verified ``Offer`` for the index) for ``win``."""
    if active(win) is not None:
        return active(win)
    dl = IndexDownload(win, offer, **kw)
    if dl.start():
        win._index_download = dl
        return dl
    return None


def shutdown_for(win) -> None:
    dl = getattr(win, '_index_download', None)
    if dl is not None:
        dl.shutdown()


def build_may_start(win, *, at_exit: bool = False, say=None) -> bool:
    """Whether a local build may start now (``GenizahGUI._start_index_build``). While an index
    download is active -- downloading, unpacking, or promoted to ``tantivy_db.new`` and waiting
    for a search to end -- a build beside the live index would discard that staging and leave
    its own unfinished one for the waiting swap: refused, with the reason. At exit the download
    is abandoned instead (its parts stay for a resume) and the build the user asked for runs."""
    dl = active(win)
    if dl is None:
        return True
    if at_exit:
        dl.shutdown()
        discard_staged_index(Config.INDEX_DIR, Config.BROWSE_MAP)
        return True
    text = tr("The search index is being downloaded. Build it on this computer when the download "
              "has ended, or cancel the download in the Data Manager.")
    if say is not None:
        say(text)
    else:
        QMessageBox.information(win if hasattr(win, 'isVisible') else None, tr("Search index"), text)
    return False


NO_INDEX = "There is no search index on this computer yet, so searching is off."
SET_UP = "Set up the research data..."


def mark_no_index(win) -> None:
    """The Search buttons (the Search tab's and Parallels Search's) off, with the reason as their
    tooltip and in the index bar."""
    for name in ('btn_search', 'btn_comp_run'):
        btn = getattr(win, name, None)
        if btn is not None:
            btn.setEnabled(False)
            btn.setToolTip(tr(NO_INDEX))
    bar = getattr(win, 'index_rebuild_bar', None)
    if bar is not None:
        bar.set_message(tr(NO_INDEX))
        if hasattr(bar, 'set_action'):
            bar.set_action(tr(SET_UP), lambda: reopen_setup(win))   # the first-run window again
        bar.setVisible(True)


def reopen_setup(win):
    """The no-index bar's button: the first-run window again, for what is still missing."""
    from desktop.first_run_data import reopen_setup as reopen
    return reopen(win)


def offer_index_setup(win):
    """At startup: the first-run box when the index or a recommended database is missing."""
    from desktop.first_run_data import offer_setup
    return offer_setup(win)
