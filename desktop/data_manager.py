# -*- coding: utf-8 -*-
"""The Data Manager: every database and index the app can use, with what is installed and why.

One row per ``shared/data_catalog.py::SPECS`` entry: what it gives the user, the installed
version, where it comes from (downloaded, built on this computer, left in the program's folder by
an earlier version of the app -- "in the program folder" when run from source -- or missing), its
size, a status word and the actions that are valid now:

* *Install … data* / *Update* / *Repair*: a run of ``desktop/data_update.py::DataUpdateRun``
  over the verified list's offer (never an older version than the installed one);
* *Remove*: only a downloaded copy; the app falls back to a copy in the program's folder, if
  any, and the confirmation names both versions;
* *Check*: a full ``PRAGMA quick_check``, off the UI thread;
* *Build from Transcriptions.txt*: the search index's local build (the main window's own
  confirmation follows; nothing starts from here without that click);
* *From a folder or zip file...* (below the table): the offline data the user brought, the
  folder the pack files were saved in or a zip of it, checked as a download is
  (``desktop/offline_pack.py``); its run overlays the rows ("Installing from the file").

Opening the screen inspects the files off the UI thread (cheap checks only) and reads the signed
update list (``shared/data_manifest.py``) in another thread. A list that cannot be verified shows a
banner and offers nothing; what is installed stays. The attempt's states (queued, downloading,
verifying, cancelled, failed or retryable) overlay the row while a run is active.

Opened from Settings → Data ("Manage data…"), from the update offer's
"Open Data Manager" and from the first-run box (``open_data_manager``; the box hands over the
list it has read, so it is not read twice). The box's Download calls :meth:`DataManagerDialog.install`
with the items the user ticked: one run for the databases and the index's own download, the
machinery of "Update all"; ``install_ended`` then names what was missing and is now installed.
"""
from __future__ import annotations

import logging
import os
import sys
from typing import Dict, Iterable, Optional, Tuple

from PyQt6 import sip
from PyQt6.QtCore import Qt, QThread, pyqtSignal
from PyQt6.QtWidgets import (QAbstractItemView, QApplication, QDialog, QHBoxLayout, QHeaderView, QLabel,
                             QMenu, QMessageBox, QProgressBar, QPushButton, QTableWidget, QTableWidgetItem, QVBoxLayout,
                             QWidget)

from desktop import data_update
from desktop.data_wording import amount_text, detail_text, ltr, size_text
from desktop.gui_threads import _keep_until_finished
from genizah_core import tr
from shared import data_catalog as dc
from shared import data_manifest, data_signing, data_state
from version import APP_VERSION

logger = logging.getLogger("genizah." + __name__)

COLUMNS = ("Data", "Installed", "Source", "Size", "Status", "")
CANCEL_DOWNLOAD = 'cancel'      # the index row's action while its download runs
INSTALLING = 'installing'       # a row's status while a run reads it from an offline data pack


def corpus_available() -> bool:
    from shared.config import Config
    return os.path.isfile(getattr(Config, 'FILE_V8', '') or '')


def offline_pack_pickers():
    """``(the folder picker, the zip picker)`` of ``desktop/offline_pack.py``, looked up when used."""
    from desktop import offline_pack
    return offline_pack.pick_folder, offline_pack.pick_files


def confirm_replace_index(parent, disk: dc.DiskState) -> bool:
    """Before a download replaces the search index: when it was built on this computer, ask
    (``data_catalog.replacing_built_index``), with keeping it the default. An index built here may
    hold the V0.7 pages, which the downloaded one does not. True: go ahead."""
    text = dc.replacing_built_index(disk)
    if not text:
        return True
    box = QMessageBox(QMessageBox.Icon.Warning, tr("Replace the search index?"), tr(text),
                      QMessageBox.StandardButton.NoButton, parent)
    replace = box.addButton(tr("Replace it"), QMessageBox.ButtonRole.AcceptRole)
    keep = box.addButton(tr("Keep the one built here"), QMessageBox.ButtonRole.RejectRole)
    replace.setObjectName('replace index')
    keep.setObjectName('keep index')
    box.setDefaultButton(keep)
    box.setEscapeButton(keep)
    box.exec()
    return box.clickedButton() is replace


def window_on_reset(main_win):
    """The window's cache reset after databases are replaced (``reset_catalog_filter_sets`` of
    the module that defines the window; found without importing it a second time)."""
    module = sys.modules.get(type(main_win).__module__) if main_win is not None else None
    return getattr(module, 'reset_catalog_filter_sets', None)


# ── Background work ─────────────────────────────────────────────────


class InspectThread(QThread):
    """Every artifact's state on disk; ``deep`` names one to give a full quick_check."""

    inspected = pyqtSignal(object)   # {name: DiskState}

    def __init__(self, data_dir: str, deep: Optional[str] = None, index_dir: Optional[str] = None):
        super().__init__()
        self.data_dir, self.deep, self.index_dir = data_dir, deep, index_dir
        self._cancelled = False

    def cancel(self):
        self._cancelled = True

    def run(self):
        state, _ = data_state.load_state(data_state.state_path(self.data_dir))
        out = {}
        for s in dc.SPECS:
            try:
                out[s.name] = dc.inspect_artifact(s, self.data_dir, state=state, deep=(s.name == self.deep),
                                                  index_dir=self.index_dir, cancelled=lambda: self._cancelled)
            except Exception as e:                                   # noqa: BLE001
                logger.exception("Data manager: inspecting %s failed", s.name)
                out[s.name] = dc.DiskState(status=dc.CORRUPT, detail=f"could not be inspected: {e}")
        self.inspected.emit(out)


class ListResult:
    def __init__(self, status: str, offers: Optional[dict] = None, detail: str = '',
                 sequence: Optional[int] = None, problems: Optional[dict] = None):
        self.status, self.offers, self.detail = status, offers or {}, detail
        self.sequence, self.problems = sequence, problems or {}


def read_list(data_dir: str, get=None, release_url: Optional[str] = None, keys=None, revoked=None,
              shipped_floor=None, app_version: str = APP_VERSION, fresh: bool = False) -> ListResult:
    """The verified list's offers for every artifact this build lists. ``fresh``: read anew rather
    than take a read of the last few minutes (``data_manifest.MEMO_SECONDS``)."""
    result = data_manifest.read_manifest(get, release_url=release_url or data_update.release_url(),
                                         state_file=data_state.state_path(data_dir), keys=keys,
                                         revoked=revoked, shipped_floor=shipped_floor, fresh=fresh)
    if result.status != data_manifest.VERIFIED:
        # The reason goes to the log: a read that failed shows the reader a plain sentence only.
        logger.warning("Data manager: the update list was not read (%s): %s", result.status, result.detail)
        return ListResult(result.status, detail=result.detail, sequence=result.sequence)
    problems = {}
    offers = data_manifest.offers(result.manifest, app_version, lambda n: dc.spec(n) is not None, problems)
    return ListResult(result.status, offers, sequence=result.sequence, problems=problems)


class ListThread(QThread):
    listed = pyqtSignal(object)   # ListResult

    def __init__(self, data_dir: str, fresh: bool = False):
        super().__init__()
        self.data_dir = data_dir
        self.fresh = fresh

    def run(self):
        try:
            result = read_list(self.data_dir, fresh=self.fresh)
        except Exception as e:                                       # noqa: BLE001
            logger.exception("Data manager: reading the update list failed")
            result = ListResult(data_manifest.FAILED, detail=f"unexpected error: {e}")
        self.listed.emit(result)


# ── Wording ─────────────────────────────────────────────────────────


def status_label(status: str) -> str:
    return {dc.ABSENT: tr("Not installed"), dc.INSTALLED: tr("Installed"), dc.CORRUPT: tr("Damaged"),
            dc.INCOMPATIBLE: tr("Incompatible"), dc.REMOVABLE: tr("Installed (removable)"),
            dc.QUEUED: tr("Waiting"), dc.DOWNLOADING: tr("Downloading"), dc.VERIFYING: tr("Verifying"),
            INSTALLING: tr("Installing from the file..."),
            dc.CANCELLED: tr("Cancelled"), dc.RETRYABLE: tr("Failed (try again)"),
            dc.FAILED: tr("Failed")}.get(status, status)


def row_label(s: dc.ArtifactSpec) -> str:
    """The Data column: the item's name; for the transcriptions, also what they are for."""
    if s.name == dc.CORPUS_NAME:
        return tr(s.label) + "\n" + tr("Only to build the index on this computer")
    return tr(s.label)


def index_fraction(dl) -> Optional[float]:
    """How far the index download is (0 to 1) while it downloads, else None."""
    total = getattr(dl, 'total', 0) or 0
    if dl is None or getattr(dl, 'stage', '') != 'download' or not total:
        return None
    return min(1.0, max(0.0, (getattr(dl, 'done', 0) or 0) / total))


def index_progress_text(dl) -> str:
    """The index row's words while it downloads, unpacks or is checked; '' before it reports."""
    stage, done, total = getattr(dl, 'stage', ''), getattr(dl, 'done', 0) or 0, getattr(dl, 'total', 0) or 0
    if stage == 'download' and total:
        return tr("Downloading {pct}%: {amount}").format(pct=int(done * 100 / total), amount=amount_text(done, total))
    if stage == 'unpack':
        return tr("Unpacking")
    if stage == 'check':
        return tr("Checking")
    if stage == 'install':
        return tr("Putting it in place")
    return ''


def source_label(source: Optional[str], frozen: Optional[bool] = None) -> str:
    """Where the copy the app reads comes from. A copy in the program's folder was left by an
    earlier version of the installed app (the installer carries no research data), or is the
    checkout's own file when run from source (``data_catalog.bundled_word``)."""
    return {dc.BUNDLED: tr(dc.bundled_word(frozen)), dc.DOWNLOADED: tr("downloaded"),
            dc.BUILT_HERE: tr("built here")}.get(source, tr("missing"))


def action_label(action: str, spec: dc.ArtifactSpec) -> str:
    if action == dc.DOWNLOAD:
        return tr("Download")
    return {CANCEL_DOWNLOAD: tr("Cancel download"), dc.UPDATE: tr("Update"), dc.REPAIR: tr("Repair"),
            dc.REMOVE: tr("Remove"),
            dc.CHECK: tr("Check"), dc.BUILD: tr("Build from Transcriptions.txt")}.get(action, action)


def banner_text(result: Optional[ListResult]) -> str:
    """What the Data Manager and the first-run window say about the list. A read that failed says
    so in a plain sentence: the HTTP library's exception, in ``result.detail``, is for the log
    (``read_list``), not for the reader. A list read but not saved here (``STATE_NOT_SAVED``) is a
    disk's fault, not the connection's, and its sentence says so."""
    if result is None:
        return tr("Reading the update list...")
    if result.status == data_manifest.VERIFIED:
        return tr("Update list {seq} verified.").format(seq=ltr(result.sequence))
    if result.status == data_manifest.UNVERIFIED and result.detail == data_signing.NO_KEY_PINNED:
        return tr("This version of the app cannot download data updates: it has no key to verify the "
                  "update list. Your installed data stays in use.")
    if result.status == data_manifest.UNVERIFIED:
        return tr("The update list could not be verified; nothing was downloaded and the installed data "
                  "stays in use.") + f" ({ltr(result.detail)})"
    if result.status == data_manifest.UNAVAILABLE:
        return tr("The update list is unavailable right now; try later. Your installed data is unchanged.")
    if result.status == data_manifest.RATE_LIMITED:
        return tr("GitHub is limiting requests from this address; try again later.") + f" ({ltr(result.detail)})"
    if (result.detail or '').startswith(data_manifest.STATE_NOT_SAVED):
        return tr("The update list was read but could not be saved on this computer. Check that the data "
                  "folder can be written to and that the disk has free space, then try again.")
    return tr("The update list could not be read. Check your connection and try again.")


def overlay(row: dc.Row, item, from_file: bool = False) -> dc.Row:
    """The row while a run holds ``item`` (an UpdateItem) for it; ``from_file``: the run reads an
    offline data pack, so the row says "Installing from the file", not "Downloading"."""
    if item is None:
        return row
    state = item.state
    if state in (data_update.QUEUED, data_update.DOWNLOADING, data_update.VERIFYING):
        detail = row.detail
        if state == data_update.DOWNLOADING and item.total:
            detail = ltr(f"{item.done * 100 // max(item.total, 1)}%")
        if state == data_update.DOWNLOADING and from_file:
            state = INSTALLING
        return dc.Row(row.name, state, detail, (), row.disk, row.offer)
    if state == data_update.CANCELLED:
        return dc.Row(row.name, dc.CANCELLED, row.detail, row.actions, row.disk, row.offer)
    if state == data_update.FAILED:
        return dc.Row(row.name, dc.RETRYABLE if item.retryable else dc.FAILED, item.reason, row.actions,
                      row.disk, row.offer)
    return row


# ── The window ──────────────────────────────────────────────────────


class DataManagerDialog(QDialog):
    """The table of artifacts. ``start_inspection`` / ``start_list`` are explicit (the window's
    construction starts nothing); ``open_data_manager`` starts both."""

    #: After :meth:`install`: the names that had no file before it and are installed now.
    install_ended = pyqtSignal(list)

    def __init__(self, main_win=None, data_dir: Optional[str] = None, parent=None):
        super().__init__(parent if parent is not None else (main_win if isinstance(main_win, QWidget) else None))
        self.main_win = main_win
        self.data_dir = data_dir or dc.user_data_dir()
        self.setWindowTitle(tr("Data Manager"))
        self.setMinimumSize(820, 420)
        self.disk: Dict[str, dc.DiskState] = {}
        self.list_result: Optional[ListResult] = None
        self.rows: Dict[str, dc.Row] = {}
        self.run = None
        self._threads = []
        self.checking: Optional[str] = None      # the item a Check is reading
        self.checked: set = set()                # items whose Check found nothing wrong
        self._followed = None                    # the index download whose progress the row shows
        self._followed_passage = None            # the letter-level index's download, likewise
        self._followed_run = None                # a database run another window started
        self._button_rows: Dict[int, tuple] = {}  # row -> its buttons as shown, rebuilt only when they change
        lay = QVBoxLayout(self)
        self.banner = QLabel(banner_text(None))
        self.banner.setWordWrap(True)
        lay.addWidget(self.banner)
        # Board 9: a database that failed for want of room in a folder that moves with the data.
        moving = QHBoxLayout()
        self.move_line = QLabel()
        self.move_line.setWordWrap(True)
        self.move_line.setVisible(False)
        moving.addWidget(self.move_line, 1)
        self.btn_move_data = QPushButton()
        self.btn_move_data.setVisible(False)
        self.btn_move_data.clicked.connect(lambda _=False: self.move_data())
        moving.addWidget(self.btn_move_data)
        lay.addLayout(moving)
        self.table = QTableWidget(len(dc.SPECS), len(COLUMNS))
        self.table.setHorizontalHeaderLabels([tr(c) if c else "" for c in COLUMNS])
        self.table.setEditTriggers(QAbstractItemView.EditTrigger.NoEditTriggers)
        self.table.setSelectionBehavior(QAbstractItemView.SelectionBehavior.SelectRows)
        self.table.verticalHeader().setVisible(False)
        # The name takes what is left; every other column is as wide as its text and its
        # buttons (at a fixed 100 px, "Remove" read "emov" and the install button lost its name).
        header = self.table.horizontalHeader()
        header.setSectionResizeMode(0, QHeaderView.ResizeMode.Stretch)
        for column in range(1, len(COLUMNS)):
            header.setSectionResizeMode(column, QHeaderView.ResizeMode.ResizeToContents)
        lay.addWidget(self.table)
        bottom = QHBoxLayout()
        self.btn_check = QPushButton(tr("Check for updates"))
        self.btn_check.clicked.connect(lambda _=False: self.start_list(fresh=True))   # never a kept read
        bottom.addWidget(self.btn_check)
        self.btn_update_all = QPushButton(tr("Update all"))
        self.btn_update_all.clicked.connect(self.update_all)
        bottom.addWidget(self.btn_update_all)
        # The research data from files brought on a USB drive: the folder they were saved in, or a
        # zip of it (or the files themselves). Not "install" or "file": it is a folder of several.
        self.btn_from_file = QPushButton(tr("From a folder or zip file..."))
        self.btn_from_file.setObjectName('from file')
        menu = QMenu(self.btn_from_file)
        menu.addAction(tr("A folder..."), lambda: self.install_from_file(pick=offline_pack_pickers()[0]))
        menu.addAction(tr("A zip file..."), lambda: self.install_from_file(pick=offline_pack_pickers()[1]))
        self.btn_from_file.setMenu(menu)
        bottom.addWidget(self.btn_from_file)
        bottom.addStretch(1)
        close = QPushButton(tr("Close"))
        close.clicked.connect(self.close)
        bottom.addWidget(close)
        lay.addLayout(bottom)
        self.refresh()

    # -- background work
    def _keep(self, thread: QThread) -> QThread:
        self._threads = [t for t in self._threads if t.isRunning()]
        self._threads.append(thread)
        return thread

    def start_inspection(self, deep: Optional[str] = None):
        from shared.config import Config
        t = self._keep(InspectThread(self.data_dir, deep, Config.INDEX_DIR))
        t.inspected.connect(lambda disk, checked=deep: self._on_inspected(disk, checked))
        t.start()

    def start_list(self, fresh: bool = False):
        self.list_result = None
        self.banner.setText(banner_text(None))
        t = self._keep(ListThread(self.data_dir, fresh=fresh))
        t.listed.connect(self._on_listed)
        t.start()

    def _on_inspected(self, disk, checked: Optional[str] = None):
        self.disk.update(disk)
        if checked is not None and checked == self.checking:
            self.checking = None
            ok = disk.get(checked)
            if ok is not None and ok.status in (dc.INSTALLED, dc.REMOVABLE):
                self.checked.add(checked)
        self.refresh()

    def _on_listed(self, result):
        self.list_result = result
        self.banner.setText(banner_text(result))
        self.refresh()

    # -- rows
    def _run_item(self, name):
        """This window's run's item for ``name`` (its states overlay the row), or the item of the
        window's active run (the first-run window's), or None."""
        run = self.run if self.run is not None else self.active_run()
        for item in (getattr(run, 'items', None) or []):
            if item.name == name:
                return item
        return None

    def active_run(self):
        run = getattr(self.main_win, '_data_update', None) if self.main_win is not None else None
        if run is None:
            run = self.run
        return run if run is not None and run.is_active() else None

    def _index_downloading(self) -> bool:
        from desktop import index_download
        return self.main_win is not None and index_download.active(self.main_win) is not None

    def compute_rows(self) -> Dict[str, dc.Row]:
        offers = self.list_result.offers if self.list_result is not None else {}
        rows = {}
        for s in dc.SPECS:
            disk = self.disk.get(s.name, dc.DiskState(detail=tr("checking...")))
            row = dc.decide(s, disk, offers.get(s.name), corpus_available=corpus_available())
            if s.kind == dc.INDEX and self.index_busy():
                downloading = self._index_downloading()
                row = dc.Row(row.name, dc.DOWNLOADING if downloading else row.status,
                             tr("in progress: see the bar at the top of the main window"),
                             (CANCEL_DOWNLOAD,) if downloading else (), row.disk, row.offer)
            elif s.kind == dc.PASSAGE and self.passage_busy():
                downloading = self._passage_downloading()
                row = dc.Row(row.name, dc.DOWNLOADING if downloading else row.status,
                             '' if downloading else tr("being built on this computer"),
                             (CANCEL_DOWNLOAD,) if downloading else (), row.disk, row.offer)
            rows[s.name] = overlay(row, self._run_item(s.name), getattr(self.run, 'from_file', False))
        return rows

    def refresh(self):
        self.rows = self.compute_rows()
        busy = self.active_run() is not None
        self._follow_index_download()
        self._follow_passage_download()
        self._follow_run()
        for r, s in enumerate(dc.SPECS):
            row = self.rows[s.name]
            label = QTableWidgetItem(row_label(s))
            label.setToolTip(tr(s.powers))
            self.table.setItem(r, 0, label)
            self.table.setRowHidden(r, bool(s.follows) and not row.disk.present and row.offer is None)
            self.table.setItem(r, 1, QTableWidgetItem(ltr(row.disk.version or "")))
            self.table.setItem(r, 2, QTableWidgetItem(source_label(row.disk.source) if row.disk.present
                                                      else source_label(None)))
            size = size_text(row.disk.size)          # installed: its size on disk
            if not row.disk.present and row.offer is not None and row.offer.download_bytes:
                size = tr("{mb} to download").format(mb=size_text(row.offer.download_bytes))
            self.table.setItem(r, 3, QTableWidgetItem(size))
            self._set_status(r, s, row)
            # A new cell widget shows at the table's top-left until Qt places it: rebuilt on every
            # progress tick, the buttons flickered over the first row (2026-12-07). Only when they change.
            buttons = self.button_states(s, row, busy)
            if self._button_rows.get(r) != buttons:
                self._button_rows[r] = buttons
                self.table.setCellWidget(r, 5, self._buttons(s, buttons))
        self.table.resizeRowsToContents()
        self.btn_update_all.setEnabled(any(
            dc.UPDATE in row.actions and not self._busy_for(dc.spec(n), busy)
            for n, row in self.rows.items()))
        self.widen_to_contents()

    def status_text(self, s: dc.ArtifactSpec, row: dc.Row) -> str:
        """The Status column: a Check's progress and its result, the transcriptions when the index
        is there, the index download's figures, else the state's word."""
        if s.name == self.checking:
            return tr("Checking...")
        if s.name in self.checked and row.status in (dc.INSTALLED, dc.REMOVABLE):
            return tr("Checked just now: OK")
        if s.name == dc.CORPUS_NAME and row.status == dc.ABSENT and any(
                other.disk.present for n, other in self.rows.items() if dc.spec(n).kind == dc.INDEX):
            return tr("Not needed: the index is installed")
        if s.kind in dc.INDEX_KINDS and row.status == dc.DOWNLOADING:
            return index_progress_text(self._download_of(s)) or status_label(row.status)
        return status_label(row.status)

    def row_progress(self, s: dc.ArtifactSpec, row: dc.Row) -> Optional[Tuple[str, float]]:
        """``(words, fraction)`` while ``s`` downloads (or is installed from a file) with a known
        size: the index through its followed download, a database through its run's item."""
        if s.kind in dc.INDEX_KINDS:
            if row.status != dc.DOWNLOADING:
                return None
            dl = self._download_of(s)
            fraction = index_fraction(dl)
            return None if fraction is None else (index_progress_text(dl), fraction)
        item = self._run_item(s.name)
        if item is None or item.state != data_update.DOWNLOADING or not item.total:
            return None
        fraction = min(1.0, max(0.0, item.done / item.total))
        if row.status == INSTALLING:
            return tr("Installing from the file: {pct}%").format(pct=int(fraction * 100)), fraction
        return tr("Downloading {pct}%: {amount}").format(pct=int(fraction * 100),
                                                         amount=amount_text(item.done, item.total)), fraction

    def _set_status(self, r: int, s: dc.ArtifactSpec, row: dc.Row):
        """The Status column: its words, or while a download runs its figures over a thin bar.
        The bar's cell widget is made once and updated in place (see refresh)."""
        progress = self.row_progress(s, row)
        item = QTableWidgetItem("" if progress else self.status_text(s, row))
        item.setToolTip(detail_text(row.detail))
        self.table.setItem(r, 4, item)
        holder = self.table.cellWidget(r, 4)
        if progress is None:
            if holder is not None:
                self.table.removeCellWidget(r, 4)
            return
        words = holder.findChild(QLabel, 'progress words') if holder is not None else None
        bar = holder.findChild(QProgressBar, 'progress bar') if holder is not None else None
        if words is None or bar is None:
            holder = QWidget()
            v = QVBoxLayout(holder)
            v.setContentsMargins(4, 2, 4, 2)
            v.setSpacing(2)
            words = QLabel()
            words.setObjectName('progress words')
            bar = QProgressBar()
            bar.setObjectName('progress bar')
            bar.setRange(0, 1000)
            bar.setTextVisible(False)
            bar.setMaximumHeight(6)
            v.addWidget(words)
            v.addWidget(bar)
            self.table.setCellWidget(r, 4, holder)
        words.setText(progress[0])
        bar.setValue(int(progress[1] * 1000))

    def _follow_index_download(self):
        """Follow the window's index download, whoever started it (this window, or the first-run
        window), so its row shows how far it is."""
        from desktop import index_download
        dl = index_download.active(self.main_win) if self.main_win is not None else None
        if dl is not None and dl is not self._followed:
            self._follow(dl)
        elif dl is None and self._followed is not None and not self._followed.is_active():
            self._followed = None

    def _follow_passage_download(self):
        """Follow the window's letter-level download, whoever started it, as the index's."""
        from desktop import passage_download
        dl = passage_download.active(self.main_win) if self.main_win is not None else None
        if dl is not None and dl is not self._followed_passage:
            self._followed_passage = dl
            dl.progressed.connect(self._on_index_progress)
            dl.finished.connect(self._on_index_finished)
        elif dl is None and self._followed_passage is not None and not self._followed_passage.is_active():
            self._followed_passage = None

    def _download_of(self, s: dc.ArtifactSpec):
        """The followed download of an index row."""
        return self._followed_passage if s.kind == dc.PASSAGE else self._followed

    def _follow_run(self):
        """Follow the window's database run when another window started it (the first-run
        window's): its rows change with it, and the files are read again when it ends."""
        run = self.active_run()
        if run is None or run is self.run or run is self._followed_run:
            return
        self._followed_run = run
        run.item_changed.connect(self._on_followed_item)
        run.finished.connect(self._on_followed_run_finished)

    def _on_followed_item(self, *_):
        if not sip.isdeleted(self):
            self.refresh()

    def _on_followed_run_finished(self, *_):
        if not sip.isdeleted(self):
            self.start_inspection()

    def _follow(self, dl):
        """Show ``dl``'s progress on the index row, and read the files again when it ends."""
        self._followed = dl
        for signal, slot in (('progressed', self._on_index_progress), ('finished', self._on_index_finished)):
            if getattr(dl, signal, None) is not None:
                getattr(dl, signal).connect(slot)

    def _on_index_finished(self, *_):
        """The followed download has ended (this window's or the first-run window's): read the
        files again, so the row shows the index installed, or as it was."""
        if not sip.isdeleted(self):
            self.start_inspection()

    def _on_index_progress(self, *_):
        if not sip.isdeleted(self):
            self.refresh()                        # cells are updated in place, buttons only when they change

    def widen_to_contents(self, available=None):
        """Wide enough for every column's contents and the names, up to the screen's free
        width (``available``, a QRect; the window's screen by default); never narrower than
        it is, so a width the user chose stays. Past the screen the table scrolls sideways."""
        if available is None:
            screen = self.screen() or QApplication.primaryScreen()
            if screen is None:
                return
            available = screen.availableGeometry()
        table = self.table
        need = max(table.sizeHintForColumn(0), table.horizontalHeader().sectionSizeHint(0))
        for column in range(1, table.columnCount()):
            need += max(table.sizeHintForColumn(column), table.horizontalHeader().sectionSizeHint(column))
        margins = self.layout().contentsMargins()
        width = need + 2 * table.frameWidth() + table.verticalScrollBar().sizeHint().width() \
            + margins.left() + margins.right()
        width = min(width, available.width())
        if width > self.width():
            self.resize(width, self.height())

    def button_states(self, s: dc.ArtifactSpec, row: dc.Row, busy: bool) -> tuple:
        """``((action, words, enabled), ...)`` for the row's buttons."""
        out = []
        for action in row.actions:
            if s.kind in dc.INDEX_KINDS:
                enabled = action == CANCEL_DOWNLOAD or not self._busy_for(s, busy)
            else:
                enabled = (not busy or action == dc.CHECK) and not (action == dc.CHECK and self.checking == s.name)
            out.append((action, action_label(action, s), enabled))
        return tuple(out)

    def _buttons(self, s: dc.ArtifactSpec, buttons: tuple) -> QWidget:
        box = QWidget()
        lay = QHBoxLayout(box)
        lay.setContentsMargins(2, 0, 2, 0)
        for action, words, enabled in buttons:
            b = QPushButton(words)
            b.setObjectName(f"{s.name}:{action}")
            b.setEnabled(enabled)
            b.clicked.connect(lambda _=False, name=s.name, a=action: self.act(name, a))
            lay.addWidget(b)
        lay.addStretch(1)
        return box

    # -- actions
    def act(self, name: str, action: str):
        s = dc.spec(name)
        row = self.rows.get(name)
        if s is None or row is None or action not in row.actions:
            return
        if action == CANCEL_DOWNLOAD:
            from desktop import index_download, passage_download
            dl = (passage_download if s.kind == dc.PASSAGE else index_download).active(self.main_win)
            if dl is not None:
                dl.cancel()
        elif action in (dc.DOWNLOAD, dc.UPDATE, dc.REPAIR) and s.kind == dc.INDEX:
            if confirm_replace_index(self, row.disk):
                self.start_index_download(row.offer)
        elif action in (dc.DOWNLOAD, dc.UPDATE, dc.REPAIR) and s.kind == dc.PASSAGE:
            self.start_passage_download(row.offer)
        elif action == dc.BUILD and s.kind == dc.PASSAGE:
            if self.main_win is not None and hasattr(self.main_win, 'run_passage_index_build'):
                self.main_win.run_passage_index_build()
        elif action in (dc.DOWNLOAD, dc.UPDATE, dc.REPAIR):
            self.start_run([row.offer.as_update(s.subdir, row.disk.version or '')])
        elif action == dc.REMOVE:
            self.remove(s, row.disk)
        elif action == dc.CHECK:
            self.checking = name                  # "Checking...", then "Checked just now: OK" or the problem
            self.checked.discard(name)
            self.refresh()
            self.start_inspection(deep=name)
        elif action == dc.BUILD and self.main_win is not None and hasattr(self.main_win, 'run_indexing'):
            self.main_win.run_indexing()

    def index_busy(self) -> bool:
        """A download of the index or a local build is running."""
        from desktop import index_download
        win = self.main_win
        return win is not None and (index_download.active(win) is not None
                                    or getattr(win, '_index_build_running', lambda: False)())

    def passage_busy(self) -> bool:
        """A download of the letter-level index or a local build of it is running."""
        from desktop import passage_download
        win = self.main_win
        return win is not None and (passage_download.active(win) is not None
                                    or bool(getattr(win, '_passage_build_in_flight', False)))

    def _passage_downloading(self) -> bool:
        from desktop import passage_download
        return self.main_win is not None and passage_download.active(self.main_win) is not None

    def _busy_for(self, s: dc.ArtifactSpec, run_busy: bool) -> bool:
        """Whether ``s``'s row waits: an index for its own download or build, a database for
        the database run."""
        if s.kind == dc.INDEX:
            return self.index_busy()
        if s.kind == dc.PASSAGE:
            return self.passage_busy()
        return run_busy

    def start_passage_download(self, offer):
        from desktop import passage_download
        if self.main_win is None or self.passage_busy():
            return None
        dl = passage_download.start_passage_download(self.main_win, offer)
        self.refresh()                    # follows it (_follow_passage_download)
        return dl

    def start_index_download(self, offer):
        from desktop import index_download
        if self.main_win is None or self.index_busy():
            return None
        dl = index_download.start_index_download(self.main_win, offer)
        if dl is not None:
            self._follow(dl)              # its progress, and its end (_on_index_finished)
        self.refresh()
        return dl

    def update_all(self):
        """Every database with an update goes to one run; the index (a package, not a database)
        to its own download, which runs beside the database run."""
        updates, index_offer = [], None
        for n, row in self.rows.items():
            if dc.UPDATE not in row.actions:
                continue
            if dc.spec(n).kind == dc.INDEX:
                index_offer = row.offer
            elif dc.spec(n).kind == dc.PASSAGE:
                self.start_passage_download(row.offer)
            else:
                updates.append(row.offer.as_update(dc.spec(n).subdir, row.disk.version or ''))
        if updates:
            self.start_run(updates)
        if index_offer is not None:
            self.start_index_download(index_offer)

    def install(self, names: Iterable[str]) -> bool:
        """Install ``names`` from the list this window has read: the databases in one run, each
        index in its own download beside it (what Update all does, for a chosen set). When both
        have ended, ``install_ended`` names those that had no file before and are installed now.
        False when nothing could start (no verified offer for any of them, or a run already
        active)."""
        from desktop import index_download
        offers = self.list_result.offers if self.list_result is not None else {}
        updates, index_offer, passage_offer, absent = [], None, None, set()
        for name in names:
            s, offer = dc.spec(name), offers.get(name)
            if s is None or offer is None:
                continue
            if s.kind == dc.PASSAGE:
                passage_offer = offer
                if not dc.inspect_artifact(s).present:
                    absent.add(name)
            elif s.kind == dc.INDEX:
                index_offer = offer
                if not index_download.index_present():
                    absent.add(name)
            else:
                version = self.disk.get(name, dc.DiskState()).version or ''
                present = not dc.missing(name, self.data_dir)
                updates.append(offer.as_update(s.subdir, version, installed=present))
                if not present:
                    absent.add(name)
        job = {'absent': absent, 'pending': set(), 'installed': []}
        if updates:
            run = self.start_run(updates)
            if run is not None:
                job['pending'].add('run')
                run.finished.connect(lambda items, j=job: self._install_part_ended(j, 'run', [
                    i.name for i in items if i.state == data_update.REPLACED]))
        if index_offer is not None:
            dl = self.start_index_download(index_offer)
            if dl is not None:
                job['pending'].add('index')
                dl.finished.connect(lambda ok, _detail, j=job: self._install_part_ended(
                    j, 'index', ['main-index'] if ok else []))
        if passage_offer is not None:
            dl = self.start_passage_download(passage_offer)
            if dl is not None:
                job['pending'].add('letter-level')
                dl.finished.connect(lambda ok, _detail, j=job: self._install_part_ended(
                    j, 'letter-level', [dc.LETTER_LEVEL_NAME] if ok else []))
        return bool(job['pending'])

    def _install_part_ended(self, job, part: str, installed):
        if part not in job['pending']:
            return
        job['pending'].discard(part)
        job['installed'] += [n for n in installed if n in job['absent']]
        if not job['pending']:
            self.install_ended.emit(list(job['installed']))

    def start_run(self, updates):
        if self.active_run() is not None:
            QMessageBox.information(self, tr("Data Manager"), tr("An update is already running."))
            return None
        run = data_update.DataUpdateRun(
            self.main_win, updates, self.data_dir,
            editions=getattr(self.main_win, '_editions_index', None) if self.main_win is not None else None,
            on_reset=window_on_reset(self.main_win), dialog=False)
        self.run = run
        self._offer_move(())                      # an earlier run's offer goes with its summary
        if self.main_win is not None:
            self.main_win._data_update = run       # closeEvent stops it (shutdown)
        run.item_changed.connect(lambda _item: self.refresh())
        run.finished.connect(self._on_run_finished)
        run.start()
        self.refresh()
        return run

    def install_from_file(self, pick=None):
        """"From a folder or zip file...": the offline data the user picks (``desktop/offline_pack.py``).
        Its run overlays the rows as this window's own runs do; the files are inspected again when
        it has ended."""
        from desktop import offline_pack
        dlg = offline_pack.install_from_file(self.main_win, parent=self, pick=pick, data_dir=self.data_dir)
        if dlg is not None:
            dlg.run_created.connect(self._adopt_run)
            dlg.install_ended.connect(lambda _names: self.start_inspection())
        return dlg

    def _adopt_run(self, run):
        self.run = run
        run.item_changed.connect(lambda _item: self.refresh())
        run.finished.connect(lambda _items: self.refresh())
        self.refresh()

    def _on_run_finished(self, items):
        headline, lines = data_update.summarize(items)
        self.banner.setText(headline + "\n" + "\n".join(lines))
        self._offer_move(items)
        self.start_inspection()

    def _offer_move(self, items):
        """Board 9: when a database failed for want of room in a folder that moves with the data,
        "Or move the research data to a drive with more room." and "Move the data to another
        drive..." under the summary; otherwise neither."""
        from desktop import data_move_ask  # noqa: PLC0415 (it imports the start gate and the move)
        folder = next((i.room_folder for i in items or () if i.state == data_update.FAILED and i.room_folder), '')
        offer = bool(folder) and data_move_ask.can_offer(folder)
        self.move_line.setText(data_move_ask.offer_text(folder) if offer else '')
        self.btn_move_data.setText(data_move_ask.move_label())
        self.move_line.setVisible(offer)
        self.btn_move_data.setVisible(offer)

    def move_data(self):
        """"Move the data to another drive...": the move's questions; the restart closes this window
        and the main window."""
        from desktop import data_move_ask  # noqa: PLC0415
        return data_move_ask.ask(self, restart=lambda: data_move_ask.restart_program(
            self, self.main_win if isinstance(self.main_win, QWidget) else None))

    def remove(self, s: dc.ArtifactSpec, disk: dc.DiskState, confirm=None):
        if disk.source != dc.DOWNLOADED or not disk.path:
            return False
        text = dc.remove_confirmation(s, disk, tr=tr, value=ltr)
        if confirm is None:
            def confirm(t):
                return QMessageBox.question(self, tr("Remove"), t) == QMessageBox.StandardButton.Yes
        if not confirm(text):
            return False
        data_update.release_sidecar_handles(window_on_reset(self.main_win))
        try:
            for suffix in ('', '-wal', '-shm'):
                if os.path.exists(disk.path + suffix):
                    data_update.while_in_use(lambda path=disk.path + suffix: os.remove(path))
            data_update.read_again(s.name)
            if s.name == dc.CORPUS_NAME and os.path.exists(dc.corpus_attribution_path(disk.path)):
                os.remove(dc.corpus_attribution_path(disk.path))   # its credit goes with it
        except OSError:
            # The OS's own words and the path go to the log; the window says what to do.
            logger.warning("Data manager: removing %s failed", s.name, exc_info=True)
            QMessageBox.warning(self, tr("Remove"), tr("The file is in use. Restart the app and remove it "
                                                       "again."))
            return False
        finally:
            data_update.reopen_shelf_tree(self.main_win)   # the copy left, or none
        data_state.forget_installed(data_state.state_path(self.data_dir), s.name)
        logger.info("Data manager: removed the downloaded %s (%s)", s.name, disk.version or 'no version')
        self.start_inspection()
        return True

    def closeEvent(self, event):
        for t in self._threads:
            if t.isRunning():
                if hasattr(t, 'cancel'):
                    t.cancel()
                _keep_until_finished(t)
        self._threads = []
        super().closeEvent(event)


def open_data_manager(main_win, focus: Optional[str] = None, over: Optional[QWidget] = None,
                      list_result: Optional[ListResult] = None) -> DataManagerDialog:
    """Show the window's Data Manager (one per window), inspecting and reading the list anew.

    ``over`` is the modal dialog it was opened from (Settings). The manager then opens as that
    dialog's modal child: Windows keeps it in front of the dialog when the app is activated again,
    and it closes before the dialog can. Closed, it belongs to the window again.

    ``list_result`` is a list already read (the first-run box's): it is shown, not read again."""
    dlg = getattr(main_win, '_data_manager', None) if main_win is not None else None
    if dlg is not None and sip.isdeleted(dlg):
        dlg = None
    if dlg is None:
        dlg = DataManagerDialog(main_win)
        if main_win is not None:
            main_win._data_manager = dlg
    if over is not None:
        _show_over(dlg, over, main_win if isinstance(main_win, QWidget) else None)
    dlg.start_inspection()
    if list_result is not None:
        dlg._on_listed(list_result)
    else:
        dlg.start_list()
    dlg.show()
    dlg.raise_()
    if focus is not None:
        names = [s.name for s in dc.SPECS]
        if focus in names:
            dlg.table.selectRow(names.index(focus))
    return dlg


def _show_over(dlg: DataManagerDialog, over: QWidget, window: Optional[QWidget]) -> None:
    """Make ``dlg`` a window-modal child of ``over`` until it is closed, then the main window's again."""
    flags = dlg.windowFlags()
    dlg.setParent(over, flags)
    dlg.setWindowModality(Qt.WindowModality.WindowModal)

    def back(_result=0):
        dlg.finished.disconnect(back)
        dlg.setWindowModality(Qt.WindowModality.NonModal)
        if window is not None and not sip.isdeleted(window):
            dlg.setParent(window, dlg.windowFlags())

    dlg.finished.connect(back)


def missing(name: str, data_dir: Optional[str] = None) -> bool:
    """``shared/data_catalog.py::missing``: no copy of ``name`` on disk (no file is opened)."""
    return dc.missing(name, data_dir)


def settings_state(name: str, data_dir: Optional[str] = None) -> Tuple[bool, Optional[str]]:
    """``(installed, version)`` for a Settings data row, without a whole-file check on the UI
    thread. A database whose service reports a version (``data_update.SIDECARS``) is asked, as
    before: it is installed when the service opens it. Another counts as installed when its file
    is there; its version is the one its download recorded, if any."""
    if missing(name, data_dir):
        return False, None
    if name in data_update.SIDECARS:
        version = data_update.local_version(name)
        return version is not None, version
    s = dc.spec(name)
    data_dir = data_dir or dc.user_data_dir()
    if s is None or not os.path.isfile(dc.paths(s, data_dir)[0]):
        return True, None
    state, _ = data_state.load_state(data_state.state_path(data_dir))
    rec = (state.get('installed') or {}).get(name)
    version = rec.get('version') if isinstance(rec, dict) else None
    return True, version if isinstance(version, str) else None


def settings_summary(data_dir: Optional[str] = None, index_dir: Optional[str] = None):
    """The Settings "Research data" box: ``(words, state, installed)`` for the search index, the
    recommended databases together, and each optional database. File checks only (the index's
    own record is a small file): fit for the UI thread."""
    index = next(s for s in dc.SPECS if s.kind == dc.INDEX)
    disk = dc.inspect_artifact(index, data_dir, index_dir=index_dir)
    state = tr("Installed")
    if not disk.present:
        state = tr("Not installed")
    elif disk.version:
        state = tr("Installed · {version}").format(version=ltr(disk.version))
    lines = [(tr(index.label), state, disk.present)]
    recommended = dc.recommended_specs(kind=dc.SQLITE)
    have = sum(not missing(s.name, data_dir) for s in recommended)
    lines.append((tr("Research databases"), tr("{done} of {count} installed").format(done=have, count=len(recommended)),
                  have == len(recommended)))
    for s in dc.SPECS:
        if s.kind == dc.SQLITE and not s.with_the_databases:
            present = not missing(s.name, data_dir)
            lines.append((tr(s.label), tr("Installed") if present else tr("Not installed (optional)"), present))
    return lines


def shelf_button_shown(offered: bool) -> bool:
    """Pick from the shelf shows when the tree is served, and also when it is switched on but its
    file is missing (the click then offers to install it, rather than the button being absent)."""
    if offered:
        return True
    from shared.shelfmark_tree_service import shelfmark_tree_enabled
    return shelfmark_tree_enabled() and missing('shelfmark_tree.db')


def hint_if_missing(parent, name: str, ask=None) -> bool:
    """``install_hint`` when ``name`` is missing from disk; False (nothing shown) otherwise."""
    return missing(name) and install_hint(parent, name, ask=ask)


def install_hint(parent, name: str, ask=None) -> bool:
    """"<label> data is not installed": offer to open the Data Manager at its row. True when
    the manager was opened."""
    s = dc.spec(name)
    if s is None:
        return False
    text = tr("{label} data is not installed on this computer.").format(label=tr(s.label)) + "\n\n" + \
        tr("Open the Data Manager to install it?")
    if ask is None:
        def ask(t):
            return QMessageBox.question(parent, tr("Install {label} data").format(label=tr(s.label)), t) \
                == QMessageBox.StandardButton.Yes
    if not ask(text):
        return False
    main_win = parent.window() if isinstance(parent, QWidget) else parent
    open_data_manager(main_win, focus=name)
    return True

