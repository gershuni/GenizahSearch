# -*- coding: utf-8 -*-
"""Install research data from an offline data pack: "From a folder or zip file...", and the first
start with pack files beside the program.

A pack (``shared/offline_pack.py``) is the signed update list and its parts in zip files, for a
computer that cannot reach GitHub. Three ways in, one window (:class:`PackDialog`):

* **From a folder or zip file...** in the Data Manager, and **No internet on this computer?** in
  the first-run box (``desktop/first_run_data.py::INSTALL_FROM_FILE``): the user picks the folder
  the pack files were saved in (:func:`pick_folder`) or one or more files (:func:`pick_files`: a
  zip of that folder, the pack zips, or a ``data-manifest-*.signed.json`` whose folder holds the
  release's assets). The window opens at once and reads them in a thread (:class:`LookThread`):
  the envelope is verified as an online list is, with the floor only checked, and every artifact
  the list names is listed as complete (ticked, except a repair), incomplete (a part is in another
  file of the pack), not for this version of the app, installed version is newer, or not in these
  files. A list that does not verify refuses everything, in the online words.
* **Install** (:class:`PackInstall`): the pack's sequence becomes this computer's floor, then the
  databases go in one ``DataUpdateRun``, the index in its own ``IndexDownload`` and the
  letter-level index in its own ``PassageDownload`` (``desktop/passage_download.py``), each with a
  thread that reads the pack (``Pack.get``) instead of the network. So every check is the
  download's own; only the words say "from the file". The window shows each item's progress and
  what happened to it; one failure does not stop the others. When a database that was missing is
  installed, the first run's restart question follows (``first_run_data.after_install``).
* **At the first start** with data missing (:func:`install_beside`, called by
  ``first_run_data.offer_setup``): pack files Setup copied beside the program
  (``shared/offline_pack.py::beside_dir``) are installed the same way, without a click and without
  the network. A refusal says why and the first-run box follows. After a fully successful
  install the copied files are deleted (Setup makes their folder writable for users; where an
  older Setup did not, they stay until the program is uninstalled); after anything less they are
  kept, for the next try.
"""
from __future__ import annotations

import logging
import os
import shutil
import time
import uuid
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional

from PyQt6.QtCore import QObject, Qt, QThread, pyqtSignal
from PyQt6.QtWidgets import (QCheckBox, QDialog, QFileDialog, QHBoxLayout, QLabel, QProgressBar, QPushButton,
                             QVBoxLayout, QWidget)

from desktop import data_manager, data_update, index_download, passage_download
from desktop.data_wording import ltr, rtl, size_text
from desktop.gui_threads import _keep_until_finished
from genizah_core import tr
from shared import data_catalog as dc
from shared import data_manifest, data_state
from shared import offline_pack as op

logger = logging.getLogger("genizah." + __name__)

INSTALLING = 'installing'      # a row's state while its parts are read from the file


def message(e: op.PackError) -> str:
    """A PackError in the reader's language: its sentence is translated before it is filled."""
    return tr(e.key).format(**{k: ltr(v) for k, v in e.values.items()})


def pick_files(parent=None) -> List[str]:
    """"A zip file...": a zip of the folder the pack files were saved in, or the pack files
    themselves (several may be chosen), or an update list whose folder holds the assets."""
    start = op.beside_dir() if op.beside_packs() else ''
    paths, _filter = QFileDialog.getOpenFileNames(
        parent, tr("Choose a zip file"), start,
        tr("Zip files") + " (*.zip data-manifest-*.signed.json);;" + tr("All files") + " (*)")
    return list(paths)


def pick_folder(parent=None) -> List[str]:
    """"A folder...": the folder the pack files were saved in."""
    start = op.beside_dir() if op.beside_packs() else ''
    path = QFileDialog.getExistingDirectory(parent, tr("Choose the folder"), start)
    return [path] if path else []


def unpack_dir(data_dir: str) -> str:
    """Where a zip of the pack files is unpacked while they are read and installed: one folder
    in it for each window (:func:`own_unpack_dir`)."""
    return os.path.join(data_dir, op.UNPACK_DIRNAME)


#: A window's unpack folder older than this is one a crash left: no window stays open so long.
UNPACK_STALE_S = 2 * 24 * 3600


def own_unpack_dir(data_dir: str) -> str:
    """A folder of its own for one window, so two windows open together never remove each other's
    files (Codex on #260); the folders a crash left, days old, go first."""
    root = unpack_dir(data_dir)
    now = time.time()
    try:
        for entry in os.scandir(root):
            if entry.is_dir() and now - entry.stat().st_mtime > UNPACK_STALE_S:
                shutil.rmtree(entry.path, ignore_errors=True)
    except OSError:
        pass
    return os.path.join(root, uuid.uuid4().hex[:12])


class LookThread(QThread):
    """``shared/offline_pack.py::look`` off the UI thread, after the chosen folder or zip has
    given its pack files (``op.expand``: a zip of them is unpacked first, which takes a while)."""

    looked = pyqtSignal(object)   # op.Look
    unpacking = pyqtSignal(str)   # the zip being unpacked

    def __init__(self, paths, data_dir: str, index_dir: Optional[str] = None, scratch: Optional[str] = None):
        super().__init__()
        self.paths, self.data_dir, self.index_dir = list(paths), data_dir, index_dir
        self.scratch = scratch
        self.stopped = False

    def run(self):
        try:
            result = look_chosen(self.paths, self.data_dir, self.index_dir, on_unpack=self.unpacking.emit,
                                 cancelled=lambda: self.stopped, scratch=self.scratch)
        except Exception as e:                                       # noqa: BLE001
            logger.exception("Offline data pack: reading the files failed")
            result = op.Look(False, f"unexpected error: {e}")
        self.looked.emit(result)


def look_chosen(paths, data_dir: str, index_dir: Optional[str] = None, *, on_unpack=lambda name: None,
                cancelled=lambda: False, scratch: Optional[str] = None) -> op.Look:
    """What the user chose (a folder, a zip of the pack files, the files), read and verified; a zip
    is unpacked into ``scratch`` (the window's own folder)."""
    try:
        files = op.expand(paths, scratch or own_unpack_dir(data_dir), on_unpack=on_unpack, cancelled=cancelled)
    except op.PackError as e:
        return op.Look(False, str(e), error=e)
    return op.look(files, data_dir=data_dir, index_dir=index_dir)


# ── The install ─────────────────────────────────────────────────────


class PackInstall(QObject):
    """One install from a verified pack: the databases in one run, the index in its own download,
    both reading the pack's files. ``states`` holds each name's attempt (the run's own states, and
    ``INSTALLING`` while its parts are read); ``ended`` names what had no file before and is
    installed now."""

    run_created = pyqtSignal(object)    # the DataUpdateRun, before it starts
    changed = pyqtSignal(str)           # a name whose state or progress changed
    ended = pyqtSignal(list)

    def __init__(self, win, pack: op.Pack, rows: List[op.Row], *, data_dir: str,
                 index_dir: Optional[str] = None, shipped_floor: Optional[int] = None):
        super().__init__(win if isinstance(win, QObject) else None)
        self.win, self.pack, self.rows = win, pack, list(rows)
        self.data_dir, self.index_dir, self.shipped_floor = data_dir, index_dir, shipped_floor
        self.states: Dict[str, str] = {r.name: data_update.QUEUED for r in self.rows}
        self.reasons: Dict[str, str] = {}
        self.progress: Dict[str, tuple] = {}
        self.current: Optional[str] = None      # the line naming the file the run is at
        self.run = None
        self.index = None
        self.letter = None                      # the letter-level index's PassageDownload
        self._pending = set()
        self.done = False

    def _db_thread(self, item, tmp):
        return data_update.SidecarDownloadThread(item, tmp, get=self.pack.get)

    def _index_thread(self, offer, index_dir, sequence=0, **kw):
        return index_download.IndexDownloadThread(offer, index_dir, sequence, get=self.pack.get, **kw)

    def _passage_thread(self, offer, root, sequence=0, **kw):
        return passage_download.PassageDownloadThread(offer, root, sequence, get=self.pack.get, **kw)

    def start(self) -> str:
        """Write the pack's floor, then start; '' when started, else why nothing started."""
        state_file = data_state.state_path(self.data_dir)
        try:
            self.pack.accept(state_file, self.shipped_floor)
        except data_state.RollbackRefused as e:
            return tr("The update list could not be verified; nothing was downloaded and the installed data "
                      "stays in use.") + f" ({ltr(str(e))})"
        except OSError as e:
            return tr("The update list could not be read; your installed data is unchanged.") + f" ({ltr(str(e))})"
        databases = [r for r in self.rows if dc.spec(r.name).kind not in dc.INDEX_KINDS]
        index_rows = [r for r in self.rows if dc.spec(r.name).kind == dc.INDEX]
        letter_rows = [r for r in self.rows if dc.spec(r.name).kind == dc.PASSAGE]
        # Every part is pending before any starts: one may end before another has begun.
        self._pending = (({'run'} if databases else set()) | ({'index'} if index_rows else set())
                         | ({'letter-level'} if letter_rows else set()))
        if databases:
            self._start_run(databases)
        for row in index_rows:
            self._start_index(row)
        for row in letter_rows:
            self._start_passage(row)
        if not self._pending:
            self._finish()
        return ''

    def _start_run(self, rows):
        active = getattr(self.win, '_data_update', None) if self.win is not None else None
        if active is not None and active.is_active():
            for r in rows:
                self._set(r.name, data_update.FAILED, tr("An update is already running."))
            self._pending.discard('run')
            return
        updates = [r.offer.as_update(dc.spec(r.name).subdir, r.disk.version or '', installed=r.disk.present)
                   for r in rows]
        run = data_update.DataUpdateRun(
            self.win, updates, self.data_dir, thread_factory=self._db_thread, dialog=False, from_file=True,
            editions=getattr(self.win, '_editions_index', None) if self.win is not None else None,
            on_reset=data_manager.window_on_reset(self.win))
        self.run = run
        if self.win is not None:
            self.win._data_update = run            # closeEvent stops it (shutdown)
        run.item_changed.connect(self._on_item)
        run.finished.connect(self._on_run_finished)
        self.run_created.emit(run)
        run.start()

    def _start_index(self, row):
        if self.win is None or index_download.active(self.win) is not None:
            self._set(row.name, data_update.FAILED, tr("The search index is already being downloaded."))
            self._pending.discard('index')
            return
        said = []
        self._set(row.name, INSTALLING)
        # index_download.start_index_download, with the end connected before the thread starts.
        dl = index_download.IndexDownload(self.win, row.offer, index_dir=self.index_dir,
                                          thread_factory=self._index_thread, from_file=True,
                                          ask=lambda kind, text: said.append((kind, text)))
        dl.finished.connect(lambda ok, detail, n=row.name: self._on_index_finished(n, said, ok, detail))
        self.index = dl
        if not dl.start():
            self.index = None
            self._pending.discard('index')
            self._set(row.name, data_update.FAILED, said[-1][1] if said else tr("Failed"))
            return
        self.win._index_download = dl              # the window's own: closeEvent stops it
        if dl.thread is not None and not dl.ended:
            dl.thread.progress.connect(lambda stage, done, total, n=row.name: self._on_index_progress(n, done, total))

    def _start_passage(self, row):
        """The letter-level index: its own download reading the pack, swapped in like a build."""
        if self.win is None or passage_download.active(self.win) is not None or \
                getattr(self.win, '_passage_build_in_flight', False):
            self._set(row.name, data_update.FAILED,
                      tr("The letter-level index is already being downloaded or built."))
            self._pending.discard('letter-level')
            return
        said = []
        self._set(row.name, INSTALLING)
        dl = passage_download.PassageDownload(self.win, row.offer, root=dc.passage_root(self.index_dir),
                                              thread_factory=self._passage_thread, from_file=True,
                                              ask=lambda kind, text: said.append((kind, text)))
        dl.finished.connect(lambda ok, detail, n=row.name: self._on_passage_finished(n, said, ok, detail))
        dl.progressed.connect(lambda stage, done, total, n=row.name: self._on_index_progress(n, done, total))
        self.letter = dl
        if not dl.start():
            self.letter = None
            self._pending.discard('letter-level')
            self._set(row.name, data_update.FAILED, said[-1][1] if said else tr("Failed"))
            return
        if not dl.ended:
            self.win._passage_download = dl        # the window's own: the Data Manager follows it

    def _on_passage_finished(self, name, said, ok, detail):
        if ok:
            self._set(name, data_update.REPLACED)
        elif detail:
            self._set(name, data_update.FAILED, detail)
        else:
            self._set(name, data_update.CANCELLED)
        for kind, text in said:
            logger.info("Offline data pack: the letter-level index: %s: %s", kind, text)
        self._part_ended('letter-level')

    def _set(self, name, state, reason=''):
        self.states[name] = state
        if reason:
            self.reasons[name] = reason
        self.changed.emit(name)

    def _on_item(self, item):
        if item.state == data_update.DOWNLOADING:
            n = next((k for k, i in enumerate(self.run.items, 1) if i is item), 0)
            self.current = data_update.current_text(item, n, len(self.run.items), from_file=True)
            self.progress[item.name] = (item.done, item.total)
            self._set(item.name, INSTALLING)
        elif item.state == data_update.VERIFYING:
            n = next((k for k, i in enumerate(self.run.items, 1) if i is item), 0)
            self.current = data_update.current_text(item, n, len(self.run.items), from_file=True)
            self._set(item.name, data_update.VERIFYING)
        else:
            self._set(item.name, item.state, item.reason)

    def _on_run_finished(self, items):
        for item in items:
            self.states[item.name] = item.state
            if item.reason:
                self.reasons[item.name] = item.reason
        self.current = None
        self._part_ended('run')

    def _on_index_progress(self, name, done, total):
        self.progress[name] = (int(done), int(total))
        self.changed.emit(name)

    def _on_index_finished(self, name, said, ok, detail):
        if ok:
            self._set(name, data_update.REPLACED)
        elif detail:
            self._set(name, data_update.FAILED, detail)
        else:
            self._set(name, data_update.CANCELLED)
        for kind, text in said:
            logger.info("Offline data pack: the search index: %s: %s", kind, text)
        self._part_ended('index')

    def _part_ended(self, part):
        self._pending.discard(part)
        if not self._pending:
            self._finish()

    def _finish(self):
        if self.done:
            return
        self.done = True
        installed = [r.name for r in self.rows
                     if r.action == dc.DOWNLOAD and self.states.get(r.name) == data_update.REPLACED]
        logger.info("Offline data pack %s: %s", self.pack.sequence,
                    ", ".join(f"{n} {s}" for n, s in self.states.items()))
        self.ended.emit(installed)

    def all_installed(self) -> bool:
        return self.done and all(s == data_update.REPLACED for s in self.states.values())

    def cancel(self):
        if self.run is not None and self.run.is_active():
            self.run.cancel()
        if self.index is not None and self.index.is_active():
            self.index.cancel()
        if self.letter is not None and self.letter.is_active():
            self.letter.cancel()


# ── The window ──────────────────────────────────────────────────────


def row_text(row: op.Row) -> str:
    """What these files hold of ``row``'s artifact, against what is installed."""
    version = ltr(row.offer.version) if row.offer is not None else ''
    if row.status == op.COMPLETE:
        return {dc.DOWNLOAD: tr("complete in these files: install version {version}"),
                dc.UPDATE: tr("complete in these files: update to version {version}"),
                dc.REPAIR: tr("complete in these files: install version {version} again (repair)")
                }[row.action].format(version=version)
    if row.status == op.INCOMPLETE:
        if row.holder:
            return tr("incomplete: part {n} is in another file of this pack ({file})").format(
                n=row.missing_part, file=ltr(row.holder))
        return tr("incomplete: part {n} is in another file of this pack").format(n=row.missing_part)
    if row.status == op.NOT_FOR_APP:
        return tr("not for this version of the app")
    if row.status == op.NEWER_INSTALLED:
        return tr("the installed version is newer")
    return tr("not in these files")


def state_text(state: str, reason: str = '', progress=None) -> str:
    """An item's attempt, as the window shows it while and after it installs."""
    if state == INSTALLING:
        done, total = progress or (0, 0)
        return tr("Installing from the file...") + (f" {ltr(f'{done * 100 // max(total, 1)}%')}" if total else '')
    words = {data_update.QUEUED: tr("Waiting"), data_update.VERIFYING: tr("Verifying"),
             data_update.REPLACED: tr("Installed"), data_update.FAILED: tr("Failed"),
             data_update.CANCELLED: tr("Cancelled")}.get(state, state)
    return f"{words} — {reason}" if reason else words


class PackDialog(QDialog):
    """The look, the confirmation and the progress of one install from a pack.

    ``auto`` (the first start, with pack files beside the program): no confirmation, every ticked
    item installs as soon as the files have verified, and the window closes by itself when all of
    it has gone in. Construction starts nothing; :meth:`start_look` reads the files in a thread."""

    run_created = pyqtSignal(object)
    install_ended = pyqtSignal(list)

    def __init__(self, win, paths, parent=None, *, auto: bool = False, data_dir: Optional[str] = None,
                 index_dir: Optional[str] = None, ask_restart: bool = True):
        host = parent if parent is not None else (win if isinstance(win, QWidget) else None)
        super().__init__(host)
        self.win, self.paths, self.auto = win, list(paths), auto
        self.data_dir = data_dir or dc.user_data_dir()
        self.index_dir = index_dir
        self.ask_restart = ask_restart
        self.scratch = own_unpack_dir(self.data_dir)     # a zip of the pack files is unpacked here
        self.result_look: Optional[op.Look] = None
        self.install: Optional[PackInstall] = None
        self.checks: Dict[str, QCheckBox] = {}
        self.states: Dict[str, QLabel] = {}
        self.refusal = ''
        self.installed: List[str] = []
        self._threads = []
        self.setWindowTitle(tr("Set up the research data") if auto else tr("From a folder or zip file"))
        self.setMinimumWidth(620)
        lay = QVBoxLayout(self)
        self.heading = QLabel(tr("Installing the research data from the data pack files beside the program...")
                              if auto else tr("Reading the files..."))
        self.heading.setWordWrap(True)
        font = self.heading.font()
        font.setBold(True)
        self.heading.setFont(font)
        lay.addWidget(self.heading)
        self.files = QLabel(", ".join(ltr(os.path.basename(p)) for p in self.paths))
        self.files.setWordWrap(True)
        if rtl():      # file names alone would align as left-to-right text: keep the window's side
            self.files.setAlignment(Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignAbsolute
                                    | Qt.AlignmentFlag.AlignVCenter)
        lay.addWidget(self.files)
        self.status = QLabel(tr("Reading the files..."))
        self.status.setWordWrap(True)
        lay.addWidget(self.status)
        # Board 9: no room to unpack a zip beside the data, which can be moved.
        moving = QHBoxLayout()
        self.move_line = QLabel()
        self.move_line.setWordWrap(True)
        self.move_line.setVisible(False)
        moving.addWidget(self.move_line, 1)
        self.btn_move_data = QPushButton()
        self.btn_move_data.setObjectName('move data')
        self.btn_move_data.setVisible(False)
        self.btn_move_data.clicked.connect(lambda _=False: self.move_data())
        moving.addWidget(self.btn_move_data)
        lay.addLayout(moving)
        self.items_box = QWidget()
        self.items_layout = QVBoxLayout(self.items_box)
        self.items_layout.setContentsMargins(12, 4, 4, 4)
        lay.addWidget(self.items_box)
        self.current = QLabel()
        self.current.setWordWrap(True)
        lay.addWidget(self.current)
        self.bar = QProgressBar()
        self.bar.setRange(0, 0)
        self.bar.setVisible(False)
        lay.addWidget(self.bar)
        lay.addStretch(1)
        row = QHBoxLayout()
        row.addStretch(1)
        self.btn_install = QPushButton(tr("Install"))
        self.btn_install.setObjectName('install')
        self.btn_install.setDefault(True)
        self.btn_install.clicked.connect(lambda _=False: self.start_install())
        row.addWidget(self.btn_install)
        self.btn_close = QPushButton(tr("Cancel"))
        self.btn_close.setObjectName('close')
        self.btn_close.clicked.connect(lambda _=False: self.reject())
        row.addWidget(self.btn_close)
        lay.addLayout(row)
        self.refresh()

    # -- the look
    def start_look(self):
        t = LookThread(self.paths, self.data_dir, self.index_dir, scratch=self.scratch)
        t.looked.connect(self._on_looked)
        t.unpacking.connect(self._on_unpacking)
        self._threads = [x for x in self._threads if x.isRunning()] + [t]
        t.start()

    def look_now(self):
        """The look on this thread (tests, and nothing else)."""
        self._on_looked(look_chosen(self.paths, self.data_dir, self.index_dir, on_unpack=self._on_unpacking,
                                    scratch=self.scratch))

    def _on_unpacking(self, name: str):
        self.status.setText(tr("Unpacking {name}... This takes a few minutes.").format(name=ltr(name)))

    def _on_looked(self, result: op.Look):
        self.result_look = result
        if not result.ok:
            self.refusal = self._refusal_text(result)
            logger.warning("Offline data pack refused: %s", result.detail)
            if result.error is not None and result.error.key == op.UNPACK_SPACE:
                self._offer_move(self.scratch)
        self._fill_rows()
        self.refresh()
        if self.auto and result.ok:
            if self.selected():
                self.start_install()
            else:
                self.refusal = tr("The data pack files beside the program hold none of the missing data.")
                self.refresh()

    def _offer_move(self, folder: str):
        """No room in ``folder``: "Or move the research data to a drive with more room." and "Move
        the data to another drive..." under the refusal, when the data, and ``folder`` with it,
        can be moved."""
        from desktop import data_move_ask  # noqa: PLC0415 (it imports the start gate and the move)
        if not data_move_ask.can_offer(folder):
            return
        self.move_line.setText(data_move_ask.offer_text(folder))
        self.btn_move_data.setText(data_move_ask.move_label())
        self.move_line.setVisible(True)
        self.btn_move_data.setVisible(True)

    def move_data(self):
        """"Move the data to another drive...": the move's questions; the restart closes this window
        and the main window."""
        from desktop import data_move_ask  # noqa: PLC0415
        return data_move_ask.ask(self, restart=lambda: data_move_ask.restart_program(
            self, self.win if isinstance(self.win, QWidget) else None))

    @staticmethod
    def _refusal_text(result: op.Look) -> str:
        if result.error is not None:
            return message(result.error)
        if result.status == data_manifest.FAILED:
            # From files, not the network: no "check your connection"; the reason is a local
            # file's error, which the reader can act on.
            return tr("The update list could not be read; your installed data is unchanged.") + f" ({ltr(result.detail)})"
        if result.status:
            return data_manager.banner_text(data_manager.ListResult(result.status, detail=result.detail))
        return tr("These files could not be read.") + f" ({ltr(result.detail)})"

    def _fill_rows(self):
        while self.items_layout.count():
            w = self.items_layout.takeAt(0).widget()
            if w is not None:
                w.deleteLater()
        self.checks, self.states = {}, {}
        look = self.result_look
        for r in (look.rows if look is not None and look.ok else []):
            s = dc.spec(r.name)
            line = QWidget()
            h = QHBoxLayout(line)
            h.setContentsMargins(0, 0, 0, 0)
            if r.complete:
                box = QCheckBox(tr(s.label))
                box.setObjectName(f"item:{r.name}")
                box.setChecked(r.checked)
                box.toggled.connect(lambda _on: self.refresh())
                self.checks[r.name] = box
                h.addWidget(box)
            else:
                name = QLabel(tr(s.label))
                name.setObjectName(f"item:{r.name}")
                name.setEnabled(False)
                h.addWidget(name)
            h.addStretch(1)
            words = row_text(r)
            if r.complete and r.offer is not None and r.offer.download_bytes:
                words += f" ({size_text(r.offer.download_bytes)})"
            state = QLabel(words)
            state.setObjectName(f"state:{r.name}")
            h.addWidget(state)
            self.states[r.name] = state
            self.items_layout.addWidget(line)

    def rows(self) -> List[op.Row]:
        return self.result_look.rows if self.result_look is not None and self.result_look.ok else []

    def selected(self) -> List[op.Row]:
        return [r for r in self.rows() if r.name in self.checks and self.checks[r.name].isChecked()]

    # -- what shows
    def refresh(self):
        look = self.result_look
        running = self.install is not None and not self.install.done
        ended = self.install is not None and self.install.done
        if look is None:
            self.status.setText(tr("Reading the files..."))
        elif self.refusal:
            self.status.setText(self.refusal)
        elif ended:
            self.status.setText(self._summary())
        elif running:
            self.status.setText(tr("Installing the research data from the files..."))
        else:
            self.status.setText(tr("Update list {seq} verified. Tick what to install; what is not complete in "
                                   "these files cannot be installed from them.").format(seq=ltr(look.pack.sequence)))
        if not self.auto and look is not None:
            self.heading.setText(tr("Install research data from these files"))
        elif self.auto and (self.refusal or ended):
            self.heading.setText(tr("The data pack files beside the program"))
        self.items_box.setVisible(bool(self.rows()))
        line = (self.install.current or '') if self.install is not None else ''
        self.current.setVisible(running and bool(line))
        self.current.setText(line)
        self.bar.setVisible(running)
        can_install = look is not None and look.ok and not self.refusal and self.install is None
        self.btn_install.setVisible(can_install and not self.auto)
        self.btn_install.setEnabled(can_install and bool(self.selected()))
        for box in self.checks.values():
            box.setEnabled(self.install is None)
        self.btn_close.setText(tr("Cancel") if (running or (self.install is None and not self.refusal and
                                                            look is not None and look.ok)) else tr("Close"))
        if look is None and not self.auto:
            self.btn_close.setText(tr("Cancel"))

    def _summary(self) -> str:
        states = list(self.install.states.values())
        done = states.count(data_update.REPLACED)
        if data_update.FAILED in states:
            return (tr("Some of the research data could not be installed from the files.") if done
                    else tr("The research data could not be installed from the files."))
        if data_update.CANCELLED in states:
            return (tr("The installation was cancelled. What was already installed is in use.") if done
                    else tr("The installation was cancelled. Nothing was changed."))
        return tr("The research data from the files is installed.")

    def _show_state(self, name: str):
        label = self.states.get(name)
        if label is None or self.install is None:
            return
        label.setText(state_text(self.install.states.get(name, ''), self.install.reasons.get(name, ''),
                                 self.install.progress.get(name)))
        self.refresh()

    # -- install
    def start_install(self):
        rows = self.selected()
        if not rows or self.install is not None or self.result_look is None:
            return
        for r in rows:
            if dc.spec(r.name).kind == dc.INDEX and not data_manager.confirm_replace_index(self, r.disk):
                self.checks[r.name].setChecked(False)   # the index built here stays, unticked;
                return                                  # the rest is installed when asked again
        self.install = PackInstall(self.win, self.result_look.pack, rows, data_dir=self.data_dir,
                                   index_dir=self.index_dir)
        self.install.run_created.connect(self.run_created)
        self.install.changed.connect(self._show_state)
        self.install.ended.connect(self._on_ended)
        for r in self.rows():
            if r.name not in self.install.states and r.name in self.states:
                self.states[r.name].setText(row_text(r) if not r.complete else tr("not chosen"))
        for r in rows:
            self._show_state(r.name)
        self.refresh()
        reason = self.install.start()
        if reason:
            self.refusal = reason
            self.install = None
            self.refresh()

    def _on_ended(self, installed):
        self.installed = list(installed)
        for name in self.install.states:
            self._show_state(name)
        self.refresh()
        self.install_ended.emit(list(installed))
        if self.auto and self.install.all_installed():
            self.accept()
            return
        if self.ask_restart and installed:
            from desktop import first_run_data
            first_run_data.after_install(self.win, installed, parent=self)

    def fully_installed(self) -> bool:
        """Every artifact the files hold went in: verified, none incomplete, every one installed."""
        look = self.result_look
        return (look is not None and look.ok and self.install is not None and self.install.all_installed()
                and not any(r.status == op.INCOMPLETE for r in look.rows))

    def reject(self):
        """Cancel while installing (what is installed stays), close otherwise."""
        if self.install is not None and not self.install.done:
            self.install.cancel()
            return
        super().reject()

    def done(self, r):
        for t in self._threads:
            if t.isRunning():
                t.stopped = True
                try:
                    t.looked.disconnect(self._on_looked)
                except (TypeError, RuntimeError):
                    pass
                _keep_until_finished(t)
        if not any(t.isRunning() for t in self._threads):
            # What a zip gave up while it was read and installed: this window's folder only (a
            # thread still unpacking keeps it; a crash's is cleared days later by own_unpack_dir).
            shutil.rmtree(self.scratch, ignore_errors=True)
            try:
                os.rmdir(unpack_dir(self.data_dir))          # the parent too, once no window has one
            except OSError:
                pass
        self._threads = []
        super().done(r)


def install_from_file(win, parent=None, *, pick: Optional[Callable] = None, data_dir: Optional[str] = None,
                      index_dir: Optional[str] = None) -> Optional[PackDialog]:
    """"From a folder or zip file..." (and the first-run box's "No internet on this computer?"):
    the folder or files the user picks, read in a thread, then the confirmation. None when nothing
    was picked."""
    host = parent if parent is not None else (win if isinstance(win, QWidget) else None)
    paths = (pick or pick_files)(host)
    if not paths:
        return None
    logger.info("Offline data pack: installing from %s", ", ".join(os.path.basename(p) for p in paths))
    dlg = PackDialog(win, paths, host, data_dir=data_dir, index_dir=index_dir)
    dlg.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose, host is not None)
    if win is not None:
        win._pack_dialog = dlg
    dlg.show()
    dlg.start_look()
    return dlg


# ── The first start, with pack files beside the program ─────────────


@dataclass
class Beside:
    """What the first start did with the pack files beside the program."""
    ok: bool = False                  # the files verified
    installed: List[str] = field(default_factory=list)   # missing before, installed now
    removed: bool = False             # the copied files were deleted
    reason: str = ''


def _run_modal(dlg: PackDialog) -> None:
    dlg.start_look()
    dlg.exec()


def install_beside(win, paths: List[str], *, data_dir: Optional[str] = None, index_dir: Optional[str] = None,
                   run_box: Optional[Callable[[PackDialog], None]] = None) -> Beside:
    """Install what the pack files beside the program hold, without a click and without the
    network, in a window that shows the progress and closes by itself when all of it went in.
    ``run_box`` shows the window and returns when it is closed (tests replace it)."""
    logger.info("First run: installing from the data pack files beside the program: %s",
                ", ".join(os.path.basename(p) for p in paths))
    dlg = PackDialog(win, paths, auto=True, data_dir=data_dir, index_dir=index_dir, ask_restart=False)
    dlg.setModal(True)
    (run_box or _run_modal)(dlg)
    look = dlg.result_look
    out = Beside(ok=bool(look is not None and look.ok), installed=list(dlg.installed), reason=dlg.refusal)
    if dlg.fully_installed():
        out.removed = remove_beside(paths)
    return out


def remove_beside(paths: List[str]) -> bool:
    """Delete the pack files Setup copied beside the program, once all they hold is installed.
    Setup makes that folder writable for users (``[Dirs]`` in CompileScriptGenizah.iss); where it
    is not (an older Setup), they stay until the program is uninstalled (the uninstaller removes
    the folder). True when every one went."""
    gone = True
    for path in paths:
        try:
            os.remove(path)
        except FileNotFoundError:
            continue
        except OSError as e:
            gone = False
            logger.info("First run: the data pack file %s stays beside the program (%s); the uninstaller "
                        "removes it", os.path.basename(path), e.strerror or type(e).__name__)
    if gone and paths:
        try:
            os.rmdir(os.path.dirname(paths[0]))
        except OSError:
            pass
    return gone
