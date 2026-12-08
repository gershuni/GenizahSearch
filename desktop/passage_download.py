# -*- coding: utf-8 -*-
"""The letter-level index as a download (a local build stays the other way to get it).

**The thread** (:class:`PassageDownloadThread`, never the UI thread) downloads the parts the
verified list names into ``<root>/downloads/letter-level-index-<version>/`` with the search
index's own :func:`desktop.index_download.fetch_part` (resumed with an HTTP ``Range`` request,
checked for size and SHA-256, kept for a later resume), and only when every part has matched
unpacks and checks the index into ``<root>/passage_index.download``
(``shared/passage_package.py``). Then it puts it in place through
``desktop/passage_lifecycle.py::run_install_and_swap``: the lifecycle's lock, the window's release
seam (the open index is closed on the UI thread, once no letter-level search reads it: while one
does, the thread waits for it without asking, ``passage_lifecycle.readers_active``, and a release
refused by a search that started meanwhile is tried again after ``RETRY_SECONDS``) and the
two-phase swap with its rollback, as a local build is put in place. Cancel and a closing app keep
the parts and drop the unpacked index; an interrupted download, unpack or check leaves the index
the user had. A lock of its own (``DOWNLOAD_LOCK_NAME``), held for the whole run, refuses a second
window's download into the same folder.

**The lifecycle** (:class:`PassageDownload`, on the UI thread): refuses to start beside a local
build of the letter-level index, connects the window's release seam while it runs, and when the
thread is done installs what the swap returned into the window's letter-level state (as the end
of a local build does), so letter-level search uses it at once. The Data Manager follows its
``progressed`` and ``finished`` like the search index's download.

**From an offline data pack** (``desktop/offline_pack.py``): the same lifecycle with
``from_file`` (its words only) and a thread whose ``get`` reads the pack.

``root`` is ``Config.PASSAGE_INDEX_DIR`` (``passage_lifecycle.passage_root()``), under the index
folder, so the uninstaller removes the parts with it.
"""
from __future__ import annotations

import logging
import os
import shutil
import time
from typing import Optional

from PyQt6.QtCore import QObject, QThread, pyqtSignal
from PyQt6.QtWidgets import QMessageBox

from desktop import passage_lifecycle
from desktop.gui_threads import _keep_until_finished
from desktop.index_download import (CHECK, DISK_MARGIN, DOWNLOAD, UNPACK, Cancelled, DownloadError, fetch_part,
                                     offer_move_for_room)
from genizah_core import tr
from shared import data_http
from shared import index_package as ip
from shared import passage_package as pp

logger = logging.getLogger("genizah." + __name__)

INSTALL = 'install'          # the stage after the check: the swap, once no search reads the index
#: While a letter-level search holds the open index, the swap is tried again this often (seconds).
RETRY_SECONDS = 2.0
#: How often a waiting download looks whether a letter-level search still reads the index.
READER_POLL_SECONDS = 0.5
#: Held by a download for its whole run (parts, staging, check, retries): a second window of the
#: app, downloading into the same folder, would otherwise share and delete the first one's files.
DOWNLOAD_LOCK_NAME = 'passage_download.lock'
PART_MISMATCH = "A part of the letter-level index does not match the update list."


def parts_dir(root: str, version: str) -> str:
    return os.path.join(root, 'downloads', f"{pp.NAME}-{version}")


def entry_of(offer) -> dict:
    """The list entry the package checks read, from a verified ``Offer``."""
    entry = dict(offer.extra)
    entry['version'] = offer.version
    entry['parts'] = [{'url': p.url, 'bytes': p.bytes, 'sha256': p.sha256} for p in offer.parts]
    return entry


class PassageDownloadThread(QThread):
    progress = pyqtSignal(str, object, object)     # stage, done, total (bytes; may pass 2 GB)
    finished_signal = pyqtSignal(str, object)      # 'done' (a BuildAndSwapResult) | 'failed' (reason) | 'cancelled'

    def __init__(self, offer, root: str, sequence: int = 0, get=None, release_live_state=None):
        super().__init__()
        self.offer = offer
        self.root = root
        self.sequence = sequence
        self._get = get
        self._release = release_live_state
        self._cancel = False
        self.room_folder: Optional[str] = None     # set when it failed for want of room there

    def request_cancel(self):
        self._cancel = True

    def cancelled(self):
        return self._cancel

    def run(self):
        try:
            lock = passage_lifecycle.acquire_lock(self.root, DOWNLOAD_LOCK_NAME)
        except OSError as e:
            # Nothing was touched (no staging of another download's either): reported like any
            # failure, so the window and the Data Manager see the end.
            logger.warning("Letter-level index download: its lock cannot be taken", exc_info=True)
            self.finished_signal.emit('failed', tr("The letter-level index's folder cannot be written to: "
                                                   "{detail}").format(detail=e))
            return
        if lock is None:
            self.finished_signal.emit('failed', tr(
                "The letter-level index is being downloaded by another window of the app."))
            return
        try:
            self._run_locked()
        finally:
            passage_lifecycle.release_lock(lock)

    def _run_locked(self):
        try:
            result = self.work()
        except (Cancelled, ip.ExtractCancelled):
            pp.discard_download(self.root)
            self.finished_signal.emit('cancelled', None)
        except (DownloadError, ip.PackageError) as e:
            pp.discard_download(self.root)
            self.room_folder = getattr(e, 'room_folder', None)
            self.finished_signal.emit('failed', str(e))
        except Exception as e:                                       # noqa: BLE001
            logger.exception("Letter-level index download failed")
            pp.discard_download(self.root)
            self.finished_signal.emit('failed', tr("Unexpected error: {detail}").format(detail=e))
        else:
            self.finished_signal.emit('done', result)

    def work(self):
        offer, entry = self.offer, entry_of(self.offer)
        folder = parts_dir(self.root, offer.version)
        os.makedirs(folder, exist_ok=True)
        total = offer.download_bytes
        unpacked = int(entry.get('unpacked_bytes') or 0)
        have = sum(os.path.getsize(os.path.join(folder, n)) for n in os.listdir(folder)
                   if not n.endswith('.ok'))
        need = max(total - have, 0) + unpacked + DISK_MARGIN
        free = shutil.disk_usage(self.root).free
        if free < need:
            raise DownloadError(tr("Not enough disk space: {need} GB needed, {free} GB free.").format(
                need=f"{need / 1024 ** 3:.1f}", free=f"{free / 1024 ** 3:.1f}"), room_folder=self.root)
        get = self._get or data_http.get
        files, before = [], 0
        for n, part in enumerate(offer.parts, 1):
            files.append(fetch_part(get, part, folder, n, self.cancelled,
                                    lambda got, base=before: self.progress.emit(DOWNLOAD, base + got, total),
                                    mismatch=PART_MISMATCH))
            before += part.bytes
        self.progress.emit(UNPACK, 0, unpacked)
        pp.extract(files, self.root, max_bytes=unpacked, cancelled=self.cancelled,
                   progress=lambda d, t: self.progress.emit(UNPACK, d, t))
        self.progress.emit(CHECK, 0, 0)
        pp.verify_staged(self.root, entry)
        pp.write_source(self.root, entry, self.sequence)
        if self.cancelled():
            raise Cancelled()
        self.progress.emit(INSTALL, 0, 0)
        while True:
            self._wait_for_readers()
            result = passage_lifecycle.run_install_and_swap(
                self.root, pp.staging_path(self.root), release_live_state=self._release,
                cancel_check=self.cancelled)
            if result.status != 'readers_active' or not os.path.isdir(pp.staging_path(self.root)):
                break
            # A search started between the look and the release: wait for it too.
            if result.index is not None:
                result.index.close()
            self._sleep(RETRY_SECONDS)
        pp.discard_download(self.root)          # what the swap did not take (locked, refused): nothing kept
        if result.status == 'installed':
            shutil.rmtree(folder, ignore_errors=True)
        return result


    def _sleep(self, seconds: float):
        for _ in range(max(1, int(seconds * 10))):
            if self.cancelled():
                raise Cancelled()
            time.sleep(0.1)

    def _wait_for_readers(self):
        """Until no letter-level search holds the live index: looked at here, without waiting
        on the UI thread, so the window stays responsive while a long search runs (the release
        the swap asks for drains readers on the UI thread for up to 5 seconds)."""
        while passage_lifecycle.readers_active():
            self._sleep(READER_POLL_SECONDS)


class PassageDownload(QObject):
    """One download of the letter-level index for the window ``win`` (see the module docstring)."""

    finished = pyqtSignal(bool, str)                # installed?, reason ('' when cancelled or installed)
    progressed = pyqtSignal(str, object, object)    # stage, bytes done, bytes in all (``stage``... hold the last)

    def __init__(self, win, offer, *, root: Optional[str] = None, thread_factory=None, ask=None,
                 from_file: bool = False):
        super().__init__(win if isinstance(win, QObject) else None)
        self.win = win
        self.offer = offer
        self.from_file = from_file
        self.root = root or passage_lifecycle.passage_root()
        self._thread_factory = thread_factory or PassageDownloadThread
        self._ask = ask                      # tests: message boxes replaced
        self.thread = None
        self.started = False
        self.ended = False
        self.stage, self.done, self.total = '', 0, 0

    def is_active(self) -> bool:
        return self.started and not self.ended

    def _say(self, kind: str, text: str):
        if self._ask is not None:
            self._ask(kind, text)
            return
        if getattr(self.win, '_close_pending', False):
            return
        box = QMessageBox.information if kind == 'info' else QMessageBox.warning
        box(self.win if hasattr(self.win, 'isVisible') else None, tr("Letter-level index"), text)

    def _status(self, text: str):
        label = getattr(self.win, 'status_label', None)
        if label is not None:
            label.setText(text)

    def start(self) -> bool:
        if self.started:
            return False
        if getattr(self.win, '_passage_build_in_flight', False):
            self._say('error', tr("The letter-level index is being built on this computer; download it when "
                                  "the build has ended."))
            return False
        seam = getattr(self.win, '_passage_release_seam', None)
        requested = getattr(self.win, '_passage_release_requested', None)
        slot = getattr(self.win, '_on_passage_release_requested', None)
        if seam is None or requested is None or slot is None:
            logger.error("Letter-level index download: the window has no release seam")
            return False
        try:
            os.makedirs(self.root, exist_ok=True)
        except OSError as e:
            self._say('error', tr("The letter-level index's folder cannot be written to: {detail}").format(
                detail=e))
            return False
        try:
            requested.disconnect()
        except TypeError:
            pass
        requested.connect(slot)
        self.started = True
        self._status(tr("Installing the letter-level index from the file...") if self.from_file
                     else tr("Downloading the letter-level index..."))
        t = self._thread_factory(self.offer, self.root, getattr(self.offer, 'sequence', 0),
                                 release_live_state=seam)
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

    def _disconnect_seam(self):
        requested = getattr(self.win, '_passage_release_requested', None)
        slot = getattr(self.win, '_on_passage_release_requested', None)
        if requested is not None and slot is not None:
            try:
                requested.disconnect(slot)
            except TypeError:
                pass

    def _on_finished(self, outcome, payload):
        if self.ended:
            return
        self._disconnect_seam()
        if outcome == 'cancelled':
            self._finish(None, '')
            return
        if outcome == 'failed':
            self._finish(False, str(payload or ''))
            return
        result = payload
        status = getattr(result, 'status', '')
        index = getattr(result, 'index', None)
        if getattr(self.win, '_close_pending', False):
            # Install nothing during a close (as the end of a build): the next start opens what
            # the swap left on disk.
            if index is not None:
                index.close()
            self._finish(status == 'installed', '')
            return
        if index is not None:
            passage_lifecycle.install_passage_state(
                passage_lifecycle.PassageState(index=index, live_dir=getattr(result, 'live_dir', '')))
        for name in ('_honour_deferred_comp_method', '_apply_default_comp_method', '_revalidate_comp_method'):
            step = getattr(self.win, name, None)
            if step is not None:
                step()
        if status == 'installed':
            self._finish(True, '')
            return
        logger.warning("Letter-level index download ended as %r", status)
        if status == 'release_timed_out':
            reload = getattr(self.win, '_start_passage_load', None)
            if reload is not None:
                reload()                 # the abandoned release may still land: read the disk again
        if status == 'locked':
            reason = tr("The letter-level index is being built or replaced by another window; download it "
                        "again when that has ended.")
        else:
            reason = tr("The downloaded letter-level index could not be put in place; the index you had is "
                        "still in use.")
        self._finish(False, reason)

    def _finish(self, installed, detail: str):
        if self.ended:
            return
        self.ended = True
        room = None
        if installed:
            self._status(tr("The letter-level index is ready."))
            self._say('info', tr("The letter-level index is installed."))
        elif installed is False:
            self._status('')
            text = (tr("The letter-level index could not be installed from the file; the index you "
                       "had is unchanged.") if self.from_file else
                    tr("The letter-level index could not be downloaded; the index you had is "
                       "unchanged.")) + (f"\n\n{detail}" if detail else '')
            room = getattr(self.thread, 'room_folder', None)
            if not room:
                self._say('error', text)
        else:
            self._status('')
        logger.info("Letter-level index download ended: %s %s",
                    {True: 'installed', False: 'failed', None: 'cancelled'}[installed], detail)
        self.finished.emit(bool(installed), detail)
        # Not enough room: said once the download has ended (never during a close), with the move
        # when it can be offered.
        if room and not getattr(self.win, '_close_pending', False) \
                and not offer_move_for_room(self.win, tr("Letter-level index"), text, room):
            self._say('error', text)

    def cancel(self):
        """Stop it: the parts stay for a later download, what was unpacked goes. A swap already
        under way finishes (the lifecycle's own cancel points decide)."""
        if self.is_active() and self.thread is not None:
            self.thread.request_cancel()

    def shutdown(self):
        """The window is closing for good: stop, keep the thread until it has finished, show
        nothing. (A close waits for a running download first: ``cancel_for_close``.)"""
        self.ended = True
        self._disconnect_seam()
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


def active(win) -> Optional[PassageDownload]:
    dl = getattr(win, '_passage_download', None)
    return dl if dl is not None and dl.is_active() else None


def start_passage_download(win, offer, **kw) -> Optional[PassageDownload]:
    """Start downloading ``offer`` (a verified ``Offer`` for the letter-level index) for ``win``."""
    if active(win) is not None:
        return active(win)
    dl = PassageDownload(win, offer, **kw)
    if dl.start():
        win._passage_download = dl
        return dl
    return None


def running(win) -> bool:
    """Its thread still runs (a close waits for it, as for a build)."""
    dl = getattr(win, '_passage_download', None)
    t = getattr(dl, 'thread', None)
    return t is not None and t.isRunning()


def cancel_for_close(win) -> None:
    """A committed close: stop the download; the close waits for its thread to end."""
    dl = active(win)
    if dl is not None:
        dl.cancel()


def shutdown_for(win) -> None:
    dl = getattr(win, '_passage_download', None)
    if dl is not None:
        dl.shutdown()
