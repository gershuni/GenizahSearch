# -*- coding: utf-8 -*-
"""The first run without research data: one question, then the Data Manager does the work.

The installer carries the program and its core files only; the search index and the research
databases come through the signed update list (``shared/data_manifest.py``). At startup,
:func:`offer_setup` (reached through ``index_download.offer_index_setup`` in the window's
``on_startup_finished``, before the startup prompts) does this:

1. It asks the disk only, opening no file: is the search index absent, or a recommended database
   (``ArtifactSpec.recommended``) without a file? Nothing missing: nothing is shown. An upgraded
   installation keeps the copies an earlier version left in the program's folder, so it sees no
   question.
2. With no index, Search and Analyze are turned off with the reason (``index_download.mark_no_index``).
   Then, when Setup copied offline data pack files beside the program (``data-packs``: a computer
   that never goes online), they are installed at once, without a click and without the network,
   through the same check as "Install from file..." (``desktop/offline_pack.py::install_beside``);
   the restart question follows when a database went in. Whatever is still missing afterwards
   (a pack that did not verify, an incomplete set) goes on to the steps below.
3. With only databases missing and "Do not ask again" ticked earlier (app config
   ``data_setup_declined``), nothing is shown. While the index is missing the box always shows.
4. The modal box reads the update list in a thread (``data_manager.ListThread``; a read of the last
   few minutes serves) and then lists every missing item the list offers, each with a checkbox,
   its download size and its size on disk: the recommended ones ticked, the others (visual
   similarity, the corpus) not. When the index is missing and the list offers it and the
   transcriptions (``Transcriptions.txt``, not on this computer), the index's row has two ways:
   **Download the search index** (chosen) or, for a slow connection, **download the transcriptions
   and build the index on this computer**; the transcriptions then have no row of their own.
   **Download (N MB)** follows the ticks and that choice; it is off when nothing is
   ticked or the disk is short (the run's own sentence). **Choose in the Data Manager...** and
   **Later**. A recommended item the list does not offer is named on a line of its own. A list
   that cannot be used says why in the Data Manager's words and where the offline data pack is,
   with **Build from Transcriptions.txt** (when that file is on this computer and the index is
   missing), **Try again** (a fresh read) and **Later**. **Install from file...** is there
   throughout, also while the list is being read (``desktop/offline_pack.py``).
5. Download opens the Data Manager with the list already read and calls its ``install(names)``:
   one run for the databases and the index's own download, the machinery of "Update all". When
   both have ended and a database that was missing is installed, :func:`offer_restart` asks to
   restart (the language change's path): Catalog mode, the PGP tags list and the title
   translations read their data only when the app starts.
6. With "build here", the run takes the transcriptions in place of the index's download, and the
   disk check counts the index the build will write (its size on disk, as the list gives it, and
   the index download's margin). When the transcriptions are installed, :func:`after_download`
   starts the window's own build (``run_indexing``, as **Build from Transcriptions.txt** does: its
   confirmation, then ``desktop/index_rebuild_bar.py``), before the restart question, which the
   transcriptions do not ask for (the build reads them, not the app's start). A restart while the
   build runs waits for it to end (the window's close does).

Nothing is downloaded without a click; constructing the box starts nothing, and the list is read
in a thread.
"""
from __future__ import annotations

import logging
import os
import shutil
from dataclasses import dataclass
from typing import Callable, Iterable, List, Optional, Tuple

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import (QCheckBox, QDialog, QHBoxLayout, QLabel, QMessageBox, QPushButton, QRadioButton,
                             QVBoxLayout, QWidget)

from desktop import data_manager, index_download, offline_pack
from desktop.data_update import DISK_MARGIN_BYTES
from desktop.data_wording import ltr, size_text
from desktop.gui_threads import _keep_until_finished
from desktop.single_instance import relaunch_looks_possible, request_restart
from genizah_core import load_app_config, save_app_config, tr
from shared import data_catalog as dc
from shared import data_manifest
from shared.offline_pack import PACKS_URL, beside_packs, newest_generation

logger = logging.getLogger(__name__)

DECLINED_KEY = 'data_setup_declined'
INDEX_NAME = next(s.name for s in dc.SPECS if s.kind == dc.INDEX)

# The box's answers (FirstRunDialog.choice)
DOWNLOAD = 'download'
MANAGE = 'manage'
BUILD = 'build'
LATER = 'later'
FROM_FILE = 'from file'
PACKS = 'packs'          # installed from the pack files beside the program, with no box

#: A callable ``(win) -> None`` that installs research data from files the user picks (an
#: offline data pack, checked as a download is). None: the box shows no "Install from file...".
INSTALL_FROM_FILE: Optional[Callable] = offline_pack.install_from_file


@dataclass
class Item:
    """One missing item the verified list offers."""
    name: str
    kind: str
    recommended: bool
    download: int        # bytes to download
    disk: int            # bytes on disk once installed


# ── What is missing (file checks only) ──────────────────────────────


def missing_now(data_dir: Optional[str] = None, index_dir: Optional[str] = None) -> Tuple[bool, List[str]]:
    """``(the index is absent, the recommended databases with no file)``. No file is opened."""
    index_absent = not index_download.index_present(index_dir)
    absent = [s.name for s in dc.recommended_specs() if s.kind != dc.INDEX and dc.missing(s.name, data_dir)]
    return index_absent, absent


def offered_items(list_result, index_absent: bool, data_dir: Optional[str] = None) -> Tuple[List[Item], List[str]]:
    """``(the missing items the list offers, the recommended missing ones it does not)``."""
    offers = list_result.offers if list_result is not None else {}
    items, not_offered = [], []
    for s in dc.SPECS:
        absent = index_absent if s.kind == dc.INDEX else dc.missing(s.name, data_dir)
        if not absent:
            continue
        offer = offers.get(s.name)
        if offer is None:
            if s.recommended:
                not_offered.append(s.name)
            continue
        disk = int(offer.extra.get('unpacked_bytes') or 0) if s.kind == dc.INDEX else offer.bytes
        items.append(Item(s.name, s.kind, s.recommended, offer.download_bytes, disk))
    return items, not_offered


# ── Disk space ──────────────────────────────────────────────────────


def _existing(path: str) -> str:
    path = os.path.abspath(path)
    while not os.path.exists(path):
        parent = os.path.dirname(path)
        if parent == path:
            break
        path = parent
    return path


def volume_free(folder: str):
    """``(a key naming the volume that holds folder, its free bytes)``; free is None when unknown."""
    where = _existing(folder)
    try:
        return os.stat(where).st_dev, shutil.disk_usage(where).free
    except OSError:
        return where, None


def disk_problem(items: Iterable[Item], data_dir: str, index_dir: Optional[str] = None,
                 volume: Callable = None) -> str:
    """The run's own sentence when a volume has too little room for ``items``, else ''. A database
    needs its size and 50 MB (``data_update.DISK_MARGIN_BYTES``); the index its parts, its unpacked
    size and 512 MB (``index_download.DISK_MARGIN``); an index built here has no parts."""
    from shared.config import Config
    volume = volume or volume_free
    needs = {}
    for it in items:
        if it.kind == dc.INDEX:
            folder, need = index_dir or Config.INDEX_DIR, it.download + it.disk + index_download.DISK_MARGIN
        else:
            folder, need = data_dir, it.disk + DISK_MARGIN_BYTES
        key, free = volume(folder)
        if free is None:
            continue
        entry = needs.setdefault(key, [0, free])
        entry[0] += need
    for need, free in needs.values():
        if need > free:
            return tr("Not enough disk space: {need} needed, {free} free.").format(
                need=size_text(need), free=size_text(free) or ltr("0.0 MB"))
    return ''


# ── The box ─────────────────────────────────────────────────────────


def size_line(download: int, disk: int) -> str:
    return tr("{download} to download, {disk} on disk").format(
        download=size_text(download) or ltr("0.0 MB"), disk=size_text(disk) or ltr("0.0 MB"))


def heading_text(index_absent: bool, databases_absent: bool) -> str:
    if index_absent and databases_absent:
        return tr("The search index and the research databases are not on this computer yet.")
    if index_absent:
        return tr("There is no search index on this computer, and searching needs one.")
    return tr("Some of the research databases are not on this computer yet.")


class FirstRunDialog(QDialog):
    """The first-run box. Construction starts nothing; :meth:`start_list` reads the list."""

    def __init__(self, win=None, index_absent: bool = True, absent: Iterable[str] = (), *,
                 data_dir: Optional[str] = None, index_dir: Optional[str] = None, volume: Callable = None):
        super().__init__(win if isinstance(win, QWidget) else None)
        self.win = win
        self.index_absent = index_absent
        self.absent = list(absent)
        self.data_dir = data_dir or dc.user_data_dir()
        self.index_dir = index_dir
        self._volume = volume
        self.list_result = None
        self.items: List[Item] = []
        self.not_offered: List[str] = []
        self.checks = {}
        self.sizes = {}
        # The index row's two ways (None unless offered: see build_offered)
        self.radio_download: Optional[QRadioButton] = None
        self.radio_build: Optional[QRadioButton] = None
        self.build_note: Optional[QLabel] = None
        self.choice: Optional[str] = None
        self._threads = []
        self.setWindowTitle(tr("Set up the research data"))
        self.setModal(True)
        self.setMinimumWidth(560)
        lay = QVBoxLayout(self)
        self.heading = QLabel(heading_text(index_absent, bool(self.absent)))
        self.heading.setWordWrap(True)
        font = self.heading.font()
        font.setBold(True)
        self.heading.setFont(font)
        lay.addWidget(self.heading)
        self.status = QLabel()
        self.status.setWordWrap(True)
        lay.addWidget(self.status)
        self.items_box = QWidget()
        self.items_layout = QVBoxLayout(self.items_box)
        self.items_layout.setContentsMargins(12, 4, 4, 4)
        lay.addWidget(self.items_box)
        self.total = QLabel()
        lay.addWidget(self.total)
        self.not_offered_label = QLabel()
        self.not_offered_label.setWordWrap(True)
        lay.addWidget(self.not_offered_label)
        self.offline_hint = QLabel()
        self.offline_hint.setWordWrap(True)
        self.offline_hint.setTextInteractionFlags(self.offline_hint.textInteractionFlags()
                                                  | Qt.TextInteractionFlag.TextSelectableByMouse)
        lay.addWidget(self.offline_hint)
        self.disk_label = QLabel()
        self.disk_label.setWordWrap(True)
        self.disk_label.setStyleSheet("color: #c0392b;")
        lay.addWidget(self.disk_label)
        self.dont_ask = QCheckBox(tr("Do not ask again"))
        self.dont_ask.setVisible(not index_absent)     # while the index is missing the box always shows
        lay.addWidget(self.dont_ask)
        row = QHBoxLayout()
        self.btn_download = self._button(DOWNLOAD, tr("Download"), row)
        self.btn_download.setDefault(True)
        self.btn_manage = self._button(MANAGE, tr("Choose in the Data Manager..."), row)
        self.btn_from_file = self._button(FROM_FILE, tr("Install from file..."), row)
        self.btn_build = self._button(BUILD, tr("Build from Transcriptions.txt"), row)
        self.btn_retry = QPushButton(tr("Try again"))
        self.btn_retry.setObjectName('retry')
        self.btn_retry.clicked.connect(lambda _=False: self.start_list(fresh=True))
        row.addWidget(self.btn_retry)
        row.addStretch(1)
        self.btn_later = self._button(LATER, tr("Later"), row)
        lay.addLayout(row)
        self.refresh()

    def _button(self, choice: str, text: str, row) -> QPushButton:
        b = QPushButton(text)
        b.setObjectName(choice)
        b.clicked.connect(lambda _=False, c=choice: self.answer(c))
        row.addWidget(b)
        return b

    # -- the list
    def start_list(self, fresh: bool = False):
        self.list_result = None
        self.refresh()
        t = data_manager.ListThread(self.data_dir, fresh=fresh)
        t.listed.connect(self._on_listed)
        self._threads = [x for x in self._threads if x.isRunning()] + [t]
        t.start()

    def _on_listed(self, result):
        self.list_result = result
        if result.status == data_manifest.VERIFIED:
            self.items, self.not_offered = offered_items(result, self.index_absent, self.data_dir)
        else:
            self.items, self.not_offered = [], []
        self._fill_items()
        self.refresh()

    def _fill_items(self):
        self.radio_download = self.radio_build = self.build_note = None
        while self.items_layout.count():
            w = self.items_layout.takeAt(0).widget()
            if w is not None:
                w.deleteLater()
        self.checks, self.sizes = {}, {}
        build = self.build_offered()
        for it in self.items:
            if build and it.name == dc.CORPUS_NAME:
                continue                     # the index row's second way, not a row of its own
            s = dc.spec(it.name)
            line = QWidget()
            h = QHBoxLayout(line)
            h.setContentsMargins(0, 0, 0, 0)
            box = QCheckBox(tr(s.label))
            box.setObjectName(f"item:{it.name}")
            box.setToolTip(tr(s.powers))
            box.setChecked(it.recommended)
            box.toggled.connect(lambda _on: self.refresh())
            h.addWidget(box)
            h.addStretch(1)
            size = QLabel(size_line(it.download, it.disk))
            size.setObjectName(f"size:{it.name}")
            h.addWidget(size)
            self.items_layout.addWidget(line)
            self.checks[it.name] = box
            self.sizes[it.name] = size
            if build and it.name == INDEX_NAME:
                self.items_layout.addWidget(self._index_ways(it, self._item(dc.CORPUS_NAME)))

    def _index_ways(self, index: Item, corpus: Item) -> QWidget:
        """Under the index's row: download it (chosen), or download the transcriptions and build it."""
        ways = QWidget()
        v = QVBoxLayout(ways)
        v.setContentsMargins(24, 0, 0, 4)
        v.setSpacing(2)
        self.radio_download = QRadioButton(tr("Download the search index ({size})").format(
            size=size_text(index.download) or ltr("0.0 MB")))
        self.radio_download.setObjectName('index:download')
        self.radio_download.setChecked(True)
        self.radio_build = QRadioButton(tr("Slow connection? Download the transcriptions ({size}) and build the "
                                           "index on this computer").format(
            size=size_text(corpus.download) or ltr("0.0 MB")))
        self.radio_build.setObjectName('index:build')
        self.radio_build.setToolTip(tr(dc.spec(dc.CORPUS_NAME).powers))
        self.radio_build.toggled.connect(lambda _on: self.refresh())
        self.build_note = QLabel(tr("The build starts when the download ends; it takes a while and keeps the "
                                    "processor busy."))
        self.build_note.setWordWrap(True)
        self.build_note.setStyleSheet("color: #666;")
        v.addWidget(self.radio_download)
        v.addWidget(self.radio_build)
        note = QHBoxLayout()                  # under the radio button's words, on either side
        note.addSpacing(22)
        note.addWidget(self.build_note, 1)
        v.addLayout(note)
        return ways

    def _item(self, name: str) -> Optional[Item]:
        return next((it for it in self.items if it.name == name), None)

    def build_offered(self) -> bool:
        """The index is missing, the list offers it and the transcriptions, which are not on this
        computer, and the window can build: the index's row offers to build it here."""
        return (self.index_absent and self._item(INDEX_NAME) is not None
                and self._item(dc.CORPUS_NAME) is not None and not data_manager.corpus_available()
                and callable(getattr(self.win, 'run_indexing', None)))

    def building(self) -> bool:
        """"Build here" is chosen and the index is ticked."""
        index = self.checks.get(INDEX_NAME)
        return (self.radio_build is not None and self.radio_build.isChecked()
                and index is not None and index.isChecked())

    def selected(self) -> List[str]:
        """What Download installs: the ticked items; with "build here", the transcriptions in place
        of the index."""
        build = self.building()
        return [it.name for it in self.items
                if (build and it.name == dc.CORPUS_NAME)
                or (self.checks.get(it.name) is not None and self.checks[it.name].isChecked()
                    and not (build and it.name == INDEX_NAME))]

    def selected_items(self) -> List[Item]:
        """What the totals and the disk check count: the items Download installs, and with "build
        here" the index the build writes (nothing to download, its size on disk)."""
        chosen = set(self.selected())
        items = [it for it in self.items if it.name in chosen]
        if self.building():
            index = self._item(INDEX_NAME)
            items.append(Item(index.name, index.kind, index.recommended, 0, index.disk))
        return items

    def disk_problem(self) -> str:
        return disk_problem(self.selected_items(), self.data_dir, self.index_dir, self._volume)

    # -- what shows
    def refresh(self):
        result = self.list_result
        verified = result is not None and result.status == data_manifest.VERIFIED
        failed = result is not None and not verified
        chosen = self.selected_items() if verified else []
        download = sum(it.download for it in chosen)
        disk = sum(it.disk for it in chosen)
        problem = self.disk_problem() if chosen else ''
        if result is None:
            self.status.setText(data_manager.banner_text(None))
        elif failed:
            self.status.setText(data_manager.banner_text(result))
        elif self.items:
            self.status.setText(tr("Download what you need now; the recommended items are ticked. You can add "
                                   "or remove data later in the Data Manager."))
        else:
            self.status.setText(tr("The update list offers none of the missing data now."))
        self.items_box.setVisible(verified and bool(self.items))
        if self.radio_build is not None:
            index, corpus = self._item(INDEX_NAME), self._item(dc.CORPUS_NAME)
            on = self.checks[INDEX_NAME].isChecked()
            for w in (self.radio_download, self.radio_build, self.build_note):
                w.setEnabled(on)
            self.sizes[INDEX_NAME].setText(size_line(corpus.download, corpus.disk + index.disk) if self.building()
                                           else size_line(index.download, index.disk))
        self.total.setVisible(bool(chosen))
        if chosen:
            self.total.setText(tr("In all: {download} to download, about {disk} on disk.").format(
                download=size_text(download) or ltr("0.0 MB"), disk=size_text(disk) or ltr("0.0 MB")))
        names = ", ".join(tr(dc.spec(n).label) for n in self.not_offered)
        self.not_offered_label.setVisible(verified and bool(self.not_offered))
        self.not_offered_label.setText(tr("The update list does not offer these now: {names}.").format(names=names)
                                       if names else "")
        self.disk_label.setVisible(bool(problem))
        self.disk_label.setText(problem)
        self.btn_download.setVisible(verified)
        self.btn_download.setText(tr("Download ({size})").format(size=size_text(download)) if chosen
                                  else tr("Download"))
        self.btn_download.setEnabled(bool(chosen) and not problem)
        self.btn_manage.setVisible(verified)
        self.btn_from_file.setVisible(INSTALL_FROM_FILE is not None)
        self.offline_hint.setVisible(failed and INSTALL_FROM_FILE is not None)
        self.offline_hint.setText(tr("On another computer, download the offline data pack from {url}, then choose "
                                     "Install from file...").format(url=ltr(PACKS_URL)))
        self.btn_build.setVisible(failed and self.index_absent and data_manager.corpus_available())
        self.btn_retry.setVisible(failed)

    # -- answers
    def answer(self, choice: str):
        self.choice = choice
        self.accept()

    def done(self, r):
        """Closed (any button, Escape, the window's X): a list read still running is kept until it
        ends, and its answer no longer reaches this box."""
        for t in self._threads:
            if t.isRunning():
                try:
                    t.listed.disconnect(self._on_listed)
                except (TypeError, RuntimeError):
                    pass
                _keep_until_finished(t)
        self._threads = []
        super().done(r)


def _run_modal(box: FirstRunDialog) -> None:
    box.start_list()
    box.exec()


def offer_setup(win, *, data_dir: Optional[str] = None, index_dir: Optional[str] = None,
                run_box: Optional[Callable[[FirstRunDialog], None]] = None, volume: Callable = None,
                packs_dir: Optional[str] = None, run_packs: Optional[Callable] = None) -> Optional[str]:
    """At startup: the pack files beside the program, then the first-run box, when the index or a
    recommended database is missing (see the module docstring). Returns the answer (None when
    nothing was shown; ``PACKS`` when the pack files beside the program left nothing missing).
    ``run_box`` / ``run_packs`` show the box / the pack window and return when it is closed
    (tests replace them); ``packs_dir`` is the folder Setup copies pack files into."""
    index_absent, absent = missing_now(data_dir, index_dir)
    if not index_absent and not absent:
        return None
    if index_absent:
        index_download.mark_no_index(win)
    found = beside_packs(packs_dir)
    packs = newest_generation(found)     # an earlier release's packs may still be there
    if len(packs) < len(found):
        logger.info("First run: an earlier release's data pack files stay unused: %s",
                    ", ".join(os.path.basename(p) for p in found if p not in packs))
    if packs:
        beside = offline_pack.install_beside(win, packs, data_dir=data_dir, index_dir=index_dir, run_box=run_packs)
        if beside.installed and after_install(win, beside.installed):
            return PACKS                                   # restarting
        index_absent, absent = missing_now(data_dir, index_dir)
        if not index_absent and not absent:
            return PACKS
        logger.info("First run: still missing after the data pack files: %s",
                    ", ".join((['main-index'] if index_absent else []) + absent))
    if not index_absent and load_app_config().get(DECLINED_KEY):
        logger.info("First run: %s missing; not asked (Do not ask again)", ", ".join(absent))
        return None
    logger.info("First run: %s missing; asking", ", ".join((['main-index'] if index_absent else []) + absent))
    box = FirstRunDialog(win, index_absent, absent, data_dir=data_dir, index_dir=index_dir, volume=volume)
    (run_box or _run_modal)(box)
    return act(win, box)


def act(win, box: FirstRunDialog) -> str:
    """Do what the box's answer asks."""
    choice = box.choice or LATER
    if not box.index_absent and box.dont_ask.isChecked():
        save_app_config({DECLINED_KEY: True})
    if choice == DOWNLOAD:
        names, build = box.selected(), box.building()
        dlg = data_manager.open_data_manager(win, list_result=box.list_result)
        _once(dlg.install_ended, lambda installed: after_download(win, installed, build, parent=dlg))
        if build:
            logger.info("First run: the search index is built here once the transcriptions are in")
        if not dlg.install(names):
            logger.warning("First run: nothing could start for %s", ", ".join(names))
    elif choice == MANAGE:
        data_manager.open_data_manager(win, list_result=box.list_result)
    elif choice == BUILD and hasattr(win, 'run_indexing'):
        win.run_indexing()
    elif choice == FROM_FILE and INSTALL_FROM_FILE is not None:
        INSTALL_FROM_FILE(win)
    logger.info("First run: %s", choice)
    return choice


def _once(signal, slot) -> None:
    """Connect ``slot`` to ``signal`` for one emission."""
    def fire(*args):
        try:
            signal.disconnect(fire)
        except (TypeError, RuntimeError):
            pass
        slot(*args)
    signal.connect(fire)


def after_download(win, installed: List[str], build: bool, parent=None, inform=None) -> bool:
    """After the box's Download. With "build here" (``build``), the transcriptions installed start
    the window's own build. A restart then would have to wait for the whole build (the window's
    close waits for it, with no Cancel), so instead of the restart question a note says the parts
    read at start come with the next start; it is shown only when a missing database went in.
    Without the transcriptions, nothing is built and :func:`after_install` asks as usual."""
    databases = [n for n in installed if n != dc.CORPUS_NAME]
    if not build:
        return after_install(win, installed, parent=parent)
    if dc.CORPUS_NAME not in installed:
        logger.warning("First run: the transcriptions were not installed; the search index is not built")
        return after_install(win, databases, parent=parent)
    win.run_indexing()
    if any(dc.spec(n) is not None and dc.spec(n).kind != dc.INDEX for n in databases):
        text = tr("Catalog mode, the PGP tags list and title translations will be ready the next time you "
                  "start the app.")
        if inform is None:
            owner = parent if isinstance(parent, QWidget) else (win if isinstance(win, QWidget) else None)

            def inform(t):
                QMessageBox.information(owner, tr("Set up the research data"), t)
        inform(text)
    return False


def after_install(win, installed: List[str], parent=None, ask=None) -> bool:
    """After the first run's downloads: the restart question when a database that was missing is
    installed (the index is swapped in while the app runs; it needs no restart)."""
    if not any(dc.spec(n) is not None and dc.spec(n).kind != dc.INDEX for n in installed):
        return False
    return offer_restart(win, parent=parent, ask=ask)


def offer_restart(win, parent=None, ask=None) -> bool:
    """Ask to restart; on Yes, restart as the language change does (``request_restart``, then the
    window closes and saves the session). True when the restart was requested."""
    owner = parent if isinstance(parent, QWidget) else (win if isinstance(win, QWidget) else None)
    text = tr("Some parts of the app read their data only when it starts (Catalog mode, the PGP tags list, "
              "title translations). Restart now?")
    if ask is None:
        def ask(t):
            return QMessageBox.question(owner, tr("Set up the research data"), t) == QMessageBox.StandardButton.Yes
    if not ask(text):
        return False
    if not relaunch_looks_possible():
        QMessageBox.warning(owner, tr("Could not restart"),
                            tr("The application cannot restart itself right now. The new data will be used "
                               "the next time you start it."))
        return False
    request_restart()
    close = getattr(win, 'close', None)
    if close is not None:
        close()
    return True
