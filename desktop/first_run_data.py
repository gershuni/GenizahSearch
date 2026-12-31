# -*- coding: utf-8 -*-
"""The first run without research data: one window, from the choice to the restart.

The installer carries the program and its core files only; the search index and the research
databases come through the signed update list (``shared/data_manifest.py``). At startup,
:func:`offer_setup` (reached through ``index_download.offer_index_setup`` in the window's
``on_startup_finished``, before the startup prompts) does this:

1. It asks the disk only, opening no file: is the search index absent, or a recommended database
   (``ArtifactSpec.recommended``) without a file? Nothing missing: nothing is shown. An upgraded
   installation keeps the copies an earlier version left in the program's folder, so it sees no
   window.
2. With no index, the Search buttons (the Search tab's and Parallels Search's) are turned off with
   the reason (``index_download.mark_no_index``). Then, when Setup copied offline data pack files
   beside the program (``data-packs``: a computer that never goes online), they are installed
   without the network, through the same check as "From a folder or zip file..."
   (``desktop/offline_pack.py::install_beside``). Until the place was chosen once
   (``LOCATION_CONFIRMED_KEY``), and while the data can be moved, :class:`PackPlaceDialog`
   asks first, with the same "Kept in:" row: **Install here**, **Change...** (the move, then the
   restart; nothing installs now) or **Later** (nothing installs, nothing more is shown);
   the restart question follows when a database went in. Whatever is still missing afterwards
   (a pack that did not verify, an incomplete set) goes on to the steps below.
3. With only databases missing, and each of them one that "Do not ask again" was ticked for (app
   config ``data_setup_declined`` and ``data_setup_declined_names``), nothing is shown: the answer
   was about those, and a database that a later version adds is offered once more. While the index
   is missing the window always shows. With the index here, the update list is read before the
   window opens, for up to ``LIST_WAIT_MS``, and a list that offers none of the missing databases
   opens nothing (:func:`_run_at_startup`): there is nothing to choose. The next start asks again.
   Which version a user comes from is settled before it opens (``desktop/whats_new.py``): this
   window may restart the program, and a new installation gets no What's New bar.
4. The window (:class:`FirstRunDialog`), modal while the user chooses, reads the update list in a
   thread (``data_manager.ListThread``; a read of the last few minutes serves). One option, one
   panel (2026-12-07; there were two ways): **Indexes** (the missing search index the list offers,
   ticked; the **Letter-level search index**, ticked, with "Fast parallels in Parallels Search",
   when it is missing too and the list offers one of this build's layout; the **MiDRASH
   transcriptions file** under them, unticked, its line saying it is not needed while every index
   is downloaded, and highlighted as recommended, naming which, when an index is left out, which is
   then built from it on this computer) and **Research data** (the missing recommended databases
   under one tickbox that ticks or unticks them all, with **choose one by one** on the same line for
   their own tickboxes; visual similarity unticked). A note says a slow connection can leave an
   index out. The panel's last line gives what is downloaded and its size on disk (with the index
   built here counted); **Download (N GB)** follows the ticks, and is off when nothing is ticked or
   the disk is short (the run's own sentence). **No internet on this computer?** opens a page in
   the same window: where the offline data is, three steps, and **Choose the folder...** /
   **Choose a zip file...** (the folder the files were saved in, or a zip of it), with **Back**.
   Under the panel, **Kept in:** gives the data's folder and its drive's free space, with
   **Change...** while the data can be moved (``data_move_ask``): the move's questions, then the
   restart, which closes this window first (answer ``MOVE``) and starts nothing; before anything is
   downloaded only the folder is chosen and checked, with no question about moving and no word of
   it after the restart (:func:`ask_move`). When the drive has
   too little room, the red line names the drive and offers **Keep it on another drive...**, the
   same questions. Data that goes in from this window records the folder as chosen
   (``LOCATION_CONFIRMED_KEY``). A recommended item the list does not offer is named on a line of
   its own. A list that cannot be
   used says why in the Data Manager's words, with **Build from Transcriptions.txt** (when that
   file is on this computer and the index is missing), **Retry** (a fresh read) and **Later**.
   English | עברית in the corner saves the other language and restarts the app (nothing has
   started yet).
5. Download closes the modal choice and shows the same window again, not modal, at its second
   stage (:class:`FirstRunInstall`): one run for the databases (``data_update.DataUpdateRun``) and
   the index's own download, the machinery of the Data Manager's "Update all"; one bar for all of
   it, the bytes done, a time left once it can be estimated, and each part's state. **Hide** keeps
   it going (the bar at the top of the main window shows the index); **Cancel download** stops it.
6. When both have ended the window comes back at its last stage: what is installed, in plain words,
   with **Restart now** / **Restart later** when a database that was missing went in (Catalog mode,
   the PGP tags list and the title translations read their data only when the app starts; the
   restart is the language change's path); failures with their reasons; or the cancel.
7. With the search index left out, the run takes the transcriptions (ticked, or already here) in
   place of the index's download, and the disk check counts the index the build will write (its
   size on disk, as the list gives it, and the index download's margin). When the run has ended,
   the window's own build starts (``run_indexing``, as **Build from Transcriptions.txt** does: its
   confirmation, then ``desktop/index_rebuild_bar.py``), and the last stage says so instead of
   offering a restart: a restart while the build runs would wait for it to end. With nothing to
   download, the button is **Build from Transcriptions.txt** and the build starts at once. The
   letter-level index left out is built the same way (``run_passage_index_build``, its figures
   already stated), after the search index's build when there is one
   (``GenizahGUI._after_index_build``): one build at a time. Downloaded, it comes in its own
   download beside the search index's (``desktop/passage_download.py``). The letter-level index
   alone missing never opens this window: its own question does (``desktop/passage_offer.py``).

Nothing is downloaded without a click; constructing the window starts nothing, and the list is read
in a thread.
"""
from __future__ import annotations

import logging
import ntpath
import os
import shutil
import time
from collections import deque
from dataclasses import dataclass
from typing import Callable, Dict, Iterable, List, Optional, Tuple

from PyQt6.QtCore import QEvent, QEventLoop, QObject, Qt, QTimer, pyqtSignal
from PyQt6.QtWidgets import (QCheckBox, QDialog, QFrame, QHBoxLayout, QLabel, QLayout, QLineEdit, QMessageBox,
                             QProgressBar, QPushButton, QVBoxLayout, QWidget)

import genizah_core
from desktop import data_manager, data_update, index_download, offline_pack, passage_download, whats_new
from desktop.data_update import DISK_MARGIN_BYTES
from desktop.data_wording import amount_text, ltr, size_text
from desktop.gui_threads import _keep_until_finished
from desktop.single_instance import relaunch_looks_possible, request_restart
from genizah_core import load_app_config, save_app_config, save_language, tr
from shared import data_catalog as dc
from shared import data_manifest
from shared.offline_pack import PACKS_URL, beside_packs, newest_generation

logger = logging.getLogger("genizah." + __name__)

DECLINED_KEY = 'data_setup_declined'
#: The databases the window offered when "Do not ask again" was ticked (:func:`declined_names`).
DECLINED_NAMES_KEY = 'data_setup_declined_names'
#: Those it could offer up to 12.7.0, which kept the answer alone.
DECLINED_BEFORE_NAMES = ('pgp.db', 'fjms_enrichment.db', 'nli_crossref.db', 'fgp_transcriptions.db',
                         'catalog_text.db', 'shelfmark_tree.db', 'libraries_translations.db')
#: Set once data went in from this window (a download, a build, files brought): the user has seen
#: where the data is kept (the "Kept in:" row) and chose it. Pack files found beside the program
#: install without a window; while this is unset, they ask first (data location, d3b).
LOCATION_CONFIRMED_KEY = 'data_location_confirmed'
INDEX_NAME = next(s.name for s in dc.SPECS if s.kind == dc.INDEX)
LETTER_NAME = dc.LETTER_LEVEL_NAME        # the letter-level index (decision 0013, 2026-12-07)
LIST_WAIT_MS = 5000                       # how long the start waits for the list before the window opens without it
MIN_WIDTH = 640                           # the window's least width; wider when a row needs it

# The window's answers (FirstRunDialog.choice)
DOWNLOAD = 'download'
BUILD = 'build'
LATER = 'later'
FROM_FILE = 'from file'
LANGUAGE = 'language'    # the other language was chosen: saved, then the app restarts
PACKS = 'packs'          # installed from the pack files beside the program, with no box
MOVE = 'move'            # "Change..." asked for the data to move: the program restarts to move it
INSTALL = 'install'      # the pack files beside the program: Install here (PackPlaceDialog)

# The one tickbox for the missing recommended databases (each has its own under it, on request)
DATABASES = 'databases'

# The window's stages
CHOOSE = 'choose'
DOWNLOADING = 'downloading'
FINISHED = 'finished'

LANGUAGES = (('en', 'English'), ('he', 'עברית'))

#: A callable ``(win, pick=...) -> None`` that installs research data from files the user brought
#: (the offline data, checked as a download is). None: the box offers no "No internet on this computer?".
INSTALL_FROM_FILE: Optional[Callable] = offline_pack.install_from_file
#: The pickers of the "No internet on this computer?" page (tests replace them): the folder the
#: files were saved in, and a zip of it (or the files themselves).
PICK_FOLDER: Callable = offline_pack.pick_folder
PICK_FILES: Callable = offline_pack.pick_files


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


def offered_items(list_result, index_absent: bool, data_dir: Optional[str] = None,
                  index_dir: Optional[str] = None) -> Tuple[List[Item], List[str]]:
    """``(the missing items the list offers, the recommended missing ones it does not)``. The
    letter-level index is missing when its folder holds no index (file checks only); it never
    opens this window on its own (``missing_now``: the question at startup does)."""
    offers = list_result.offers if list_result is not None else {}
    items, not_offered = [], []
    for s in dc.SPECS:
        if s.kind == dc.INDEX:
            absent = index_absent
        elif s.kind == dc.PASSAGE:
            absent = not dc.inspect_artifact(s, index_dir=index_dir).present
        else:
            absent = dc.missing(s.name, data_dir)
        if not absent:
            continue
        offer = offers.get(s.name)
        if offer is not None and s.kind == dc.PASSAGE and not dc.passage_offer_fits(offer):
            offer = None                                  # made for another version of the app
        if offer is None:
            if s.recommended:
                not_offered.append(s.name)
            continue
        disk = int(offer.extra.get('unpacked_bytes') or 0) if s.kind in dc.INDEX_KINDS else offer.bytes
        items.append(Item(s.name, s.kind, s.with_the_databases, offer.download_bytes, disk))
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


def drive_letter(folder: str) -> str:
    """The drive letter ``folder`` is on (``C:``); '' where paths have none."""
    return ntpath.splitdrive(os.path.abspath(folder))[0]


def disk_problem(items: Iterable[Item], data_dir: str, index_dir: Optional[str] = None,
                 volume: Callable = None) -> str:
    """The run's own sentence when a volume has too little room for ``items``, else ''; it names the
    drive when the folder has a letter. A database needs its size and 50 MB
    (``data_update.DISK_MARGIN_BYTES``); the index its parts, its unpacked size and 512 MB
    (``index_download.DISK_MARGIN``); an index built here has no parts."""
    from shared.config import Config
    volume = volume or volume_free
    needs = {}
    for it in items:
        if it.kind in dc.INDEX_KINDS:
            folder, need = index_dir or Config.INDEX_DIR, it.download + it.disk + index_download.DISK_MARGIN
        else:
            folder, need = data_dir, it.disk + DISK_MARGIN_BYTES
        key, free = volume(folder)
        if free is None:
            continue
        entry = needs.setdefault(key, [0, free, folder])
        entry[0] += need
    for need, free, folder in needs.values():
        if need > free:
            sizes = dict(need=size_text(need), free=size_text(free) or ltr("0.0 MB"))
            drive = drive_letter(folder).rstrip(':')      # the sentence's own colon follows it
            if drive:
                return tr("Not enough disk space on drive {drive}: {need} needed, {free} free.").format(
                    drive=ltr(drive), **sizes)
            return tr("Not enough disk space: {need} needed, {free} free.").format(**sizes)
    return ''


# ── Where the data is kept (data location, d3 and d3b) ─────────────


def can_move_data() -> bool:
    """Whether a move can be asked for (``data_move_ask.can_ask``); False when it cannot be told."""
    from desktop import data_move_ask  # noqa: PLC0415 (it imports the start gate and the move)
    try:
        return data_move_ask.can_ask()
    except Exception:                     # the window shows without the offer, never fails
        logger.exception("First run: could not tell whether the data can be moved")
        return False


def build_kept_row(dialog, can_move: bool) -> QWidget:
    """"Kept in:", the data's folder (read-only, left to right) and Change... (shown when
    ``can_move``; it calls ``dialog.change_location``); under them, the free space of its drive.
    Sets ``kept_row``, ``kept_label``, ``kept_folder``, ``kept_free`` and ``btn_change`` on
    ``dialog``."""
    from desktop import data_location_pick as pick  # noqa: PLC0415
    from desktop import data_move_ask  # noqa: PLC0415
    from shared import data_location as dl  # noqa: PLC0415
    root = dl.root()
    dialog.kept_row = QWidget()
    dialog.kept_row.setObjectName('kept_row')
    column = QVBoxLayout(dialog.kept_row)
    column.setContentsMargins(0, 0, 0, 0)
    column.setSpacing(2)
    line = QHBoxLayout()
    dialog.kept_label = QLabel(tr("Kept in:"))
    line.addWidget(dialog.kept_label)
    dialog.kept_folder = QLineEdit(root)
    dialog.kept_folder.setReadOnly(True)
    dialog.kept_folder.setLayoutDirection(Qt.LayoutDirection.LeftToRight)   # a path, in a Hebrew window too
    dialog.kept_folder.setCursorPosition(0)
    line.addWidget(dialog.kept_folder, 1)
    dialog.btn_change = QPushButton(tr("Change..."))
    dialog.btn_change.setObjectName('change')
    dialog.btn_change.clicked.connect(lambda _=False: dialog.change_location())
    dialog.btn_change.setVisible(can_move)
    line.addWidget(dialog.btn_change)
    column.addLayout(line)
    free = pick.system().free_bytes(_existing(root))
    dialog.kept_free = QLabel(tr("Drive {drive} has {free} free.").format(
        drive=ltr(data_move_ask._drive(root)), free=size_text(free) or ltr("0.0 MB"))
        if free is not None else "")
    dialog.kept_free.setStyleSheet("color: palette(placeholder-text);")
    dialog.kept_free.setVisible(free is not None)
    column.addWidget(dialog.kept_free)
    return dialog.kept_row


def nothing_downloaded(data_dir: Optional[str] = None, index_dir: Optional[str] = None) -> bool:
    """No index and no file of the update list in the data folder (file checks only): what a
    change of folder moves is the settings, the log and the lists. A copy in the program's folder
    stays where it is, so it does not count."""
    if index_download.index_present(index_dir):
        return False
    for s in dc.SPECS:
        if s.kind == dc.PASSAGE:
            if dc.inspect_artifact(s, index_dir=index_dir).present:
                return False
        elif s.kind != dc.INDEX and os.path.isfile(dc.paths(s, data_dir)[0]):
            return False
    return True


def ask_move(dialog) -> None:
    """The move's questions (``data_move_ask.ask``) over ``dialog``; their restart sets its answer to
    ``MOVE`` and closes it first, so nothing starts, then the program, which moves the data when it
    starts again. Before anything is downloaded the folder is only chosen (``quiet``): no
    confirmation of the move, and no word of it after the restart, only the new folder here."""
    from desktop import data_move_ask  # noqa: PLC0415

    def restart() -> bool:
        dialog.choice = MOVE
        return data_move_ask.restart_program(dialog, dialog.win)
    quiet = nothing_downloaded(getattr(dialog, 'data_dir', None), getattr(dialog, 'index_dir', None))
    data_move_ask.ask(dialog, restart=restart, quiet=quiet)


class PackPlaceDialog(QDialog):
    """Pack files beside the program, before they install: where the data goes (d3b). Install here
    (``INSTALL``), Change... (``MOVE``, through :func:`ask_move`) or Later (``choice`` None)."""

    def __init__(self, win=None):
        super().__init__(win if isinstance(win, QWidget) else None)
        self.win = win
        self.choice: Optional[str] = None
        self.setWindowTitle(tr("Set up the research data"))
        self.setModal(True)
        self.setMinimumWidth(520)
        lay = QVBoxLayout(self)
        self.text = QLabel(tr("The research data that Setup copied beside the program is ready to install."))
        self.text.setWordWrap(True)
        lay.addWidget(self.text)
        lay.addWidget(build_kept_row(self, can_move_data()))
        foot = QHBoxLayout()
        foot.addStretch(1)
        self.btn_later = QPushButton(tr("Later"))
        self.btn_later.setObjectName(LATER)
        self.btn_later.clicked.connect(lambda _=False: self.reject())
        foot.addWidget(self.btn_later)
        self.btn_install = QPushButton(tr("Install here"))
        self.btn_install.setObjectName(INSTALL)
        self.btn_install.setDefault(True)
        self.btn_install.clicked.connect(lambda _=False: self.answer(INSTALL))
        foot.addWidget(self.btn_install)
        lay.addLayout(foot)

    def answer(self, choice: str):
        self.choice = choice
        self.accept()

    def change_location(self):
        ask_move(self)


def ask_pack_place(win, run_place: Optional[Callable[[PackPlaceDialog], None]] = None) -> str:
    """Before the pack files beside the program install: ``INSTALL`` when the place was chosen
    before (``LOCATION_CONFIRMED_KEY``), when the data cannot be moved, or when Install here is
    clicked (which records it); otherwise ``LATER`` or ``MOVE``."""
    if load_app_config().get(LOCATION_CONFIRMED_KEY) or not can_move_data():
        return INSTALL
    box = PackPlaceDialog(win)
    (run_place or (lambda b: b.exec()))(box)
    choice = box.choice or LATER
    if choice == INSTALL:
        save_app_config({LOCATION_CONFIRMED_KEY: True})
    logger.info("First run: where the pack files beside the program go: %s", choice)
    return choice


# ── The window ──────────────────────────────────────────────────────


def size_line(download: int, disk: int, build: bool = False) -> str:
    """What a way downloads and keeps on disk (``build``: the index it builds counted)."""
    sizes = dict(download=size_text(download) or ltr("0.0 MB"), disk=size_text(disk) or ltr("0.0 MB"))
    if build:
        return tr("{download} to download, about {disk} on disk once built. The build takes a while; you can "
                  "keep using the app.").format(**sizes)
    return tr("{download} to download, about {disk} on disk").format(**sizes)


def heading_text(index_absent: bool, databases_absent: bool) -> str:
    if index_absent:
        return tr("Before you can search, the app needs its research data")
    return tr("Some of the research databases are not on this computer yet.")


def part_label(key: str, names: Iterable[str] = ()) -> str:
    """The plain name of a line: an item, or the missing recommended databases (``names``)
    together; one or two go by their own names (after an update, those the version added)."""
    names = list(names)
    if key == DATABASES and len(names) == 1:
        key = names[0]
    if key == DATABASES and len(names) == 2:
        return ", ".join(part_label(name) for name in names)
    if key == DATABASES:
        return tr("Research databases ({count})").format(count=len(names))
    s = dc.spec(key)
    return tr(s.label) if s is not None else key


def item_label(key: str, names: Iterable[str] = ()) -> str:
    """A tickbox's words: its name, and what an optional one is for."""
    if key == dc.CORPUS_NAME:
        return tr("MiDRASH transcriptions file")
    if key == LETTER_NAME:
        return tr("Letter-level search index")
    s = dc.spec(key)
    if key == DATABASES or s is None or s.kind == dc.INDEX or s.with_the_databases:
        return part_label(key, names)
    return f"{tr(s.label)}: {tr(s.powers)}"


def time_left_text(seconds: Optional[float]) -> str:
    """'' while unknown."""
    if seconds is None:
        return ''
    if seconds < 60:
        return tr("less than a minute left")
    minutes = int(round(seconds / 60))
    if minutes == 1:
        return tr("about a minute left")
    if minutes < 90:
        return tr("about {n} minutes left").format(n=minutes)
    return tr("about {n} hours left").format(n=int(round(minutes / 60)))


#: The letter-level index's line under its tickbox (the approved board).
LETTER_CAPTION = "Fast parallels in Parallels Search"


def corpus_caption(left_out: List[str], shown: List[str], corpus_ticked: bool) -> str:
    """The transcriptions' line under their tickbox: recommended when an index left out is built
    from them here (which ones), not needed when every index shown is downloaded."""
    if left_out:
        if INDEX_NAME in left_out and LETTER_NAME in left_out:
            words = tr("Recommended: both indexes will be built from it on this computer.")
        elif LETTER_NAME in left_out:
            words = tr("Recommended: the letter-level index will be built from it on this computer "
                       "(about 10 minutes).")
        else:
            words = tr("Recommended: the search index will be built from it on this computer.")
        if not corpus_ticked:
            words += " " + tr("Without it, nothing is built now; you can set it up later.")
        return words
    if INDEX_NAME in shown and LETTER_NAME in shown:
        return tr("Not needed: both indexes will be downloaded. Useful if you ever want to rebuild them.")
    if LETTER_NAME in shown:
        return tr("Not needed: the letter-level index will be downloaded. Useful if you ever want to rebuild "
                  "it.")
    return tr("Not needed: the search index will be downloaded. Useful if you ever want to rebuild it.")


class FirstRunDialog(QDialog):
    """The first-run window (see the module docstring). Construction starts nothing;
    :meth:`start_list` reads the list."""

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
        # The choice: every item's own tickbox (the databases' each, under their one tickbox)
        self.picks: Dict[str, QCheckBox] = {}
        self.db_group: Optional[QCheckBox] = None
        self.db_children: Optional[QWidget] = None
        self.db_link: Optional[QPushButton] = None
        self.databases_open = False
        self.corpus_caption: Optional[QLabel] = None
        self.corpus_row: Optional[QFrame] = None
        self.build_note: Optional[QLabel] = None
        self.line: Optional[QLabel] = None
        self.offline_open = False             # the "No internet on this computer?" page
        self._databases: List[str] = []
        self.choice: Optional[str] = None
        self.language: Optional[str] = None
        self.picked: List[str] = []           # "No internet on this computer?": the folder or files chosen
        self.stage = CHOOSE
        self.job: Optional['FirstRunInstall'] = None
        self.needs_restart = False
        self.part_labels: Dict[str, QLabel] = {}
        self._threads = []
        self._waiting: Optional[QEventLoop] = None
        self.setWindowTitle(tr("Set up the research data"))
        self.setModal(True)
        self.setMinimumWidth(MIN_WIDTH)
        self._fit_pending = False
        lay = QVBoxLayout(self)
        # Its own minimum is the content's height at the window's width (_fit_height): the layout's
        # would be the wrapped lines' height at a narrow width, about twice that.
        lay.setSizeConstraint(QLayout.SizeConstraint.SetNoConstraint)
        lay.setSpacing(10)

        top = QHBoxLayout()
        heads = QVBoxLayout()
        self.heading = QLabel(heading_text(index_absent, bool(self.absent)))
        self.heading.setWordWrap(True)
        font = self.heading.font()
        font.setBold(True)
        font.setPointSizeF(font.pointSizeF() * 1.25)
        self.heading.setFont(font)
        heads.addWidget(self.heading)
        self.subtitle = QLabel(tr("It is downloaded once and checked before use."))
        self.subtitle.setWordWrap(True)
        heads.addWidget(self.subtitle)
        top.addLayout(heads, 1)
        self.language_box = self._language_switch()
        top.addWidget(self.language_box, 0, Qt.AlignmentFlag.AlignTop)
        lay.addLayout(top)

        # The choice
        self.choose_box = QWidget()
        choose = QVBoxLayout(self.choose_box)
        choose.setContentsMargins(0, 0, 0, 0)
        self.status = QLabel()
        self.status.setWordWrap(True)
        choose.addWidget(self.status)
        self.items_box = QWidget()
        self.items_layout = QVBoxLayout(self.items_box)
        self.items_layout.setContentsMargins(0, 0, 0, 0)
        self.items_layout.setSpacing(8)
        choose.addWidget(self.items_box)
        self.not_offered_label = QLabel()
        self.not_offered_label.setWordWrap(True)
        choose.addWidget(self.not_offered_label)
        # Where the data goes, and Change... while it can be moved (data location, d3)
        self._can_move = can_move_data()
        choose.addWidget(build_kept_row(self, self._can_move))
        disk_row = QHBoxLayout()
        self.disk_label = QLabel()
        self.disk_label.setWordWrap(True)
        self.disk_label.setStyleSheet("color: #c0392b;")
        disk_row.addWidget(self.disk_label, 1)
        self.btn_elsewhere = QPushButton(tr("Keep it on another drive..."))
        self.btn_elsewhere.setObjectName('elsewhere')
        self.btn_elsewhere.clicked.connect(lambda _=False: self.change_location())
        self._as_link(self.btn_elsewhere)
        self.btn_elsewhere.setVisible(False)
        disk_row.addWidget(self.btn_elsewhere, 0, Qt.AlignmentFlag.AlignTop)
        choose.addLayout(disk_row)
        self.dont_ask = QCheckBox(tr("Do not ask again"))
        self.dont_ask.setVisible(not index_absent)     # while the index is missing the window always shows
        choose.addWidget(self.dont_ask)
        lay.addWidget(self.choose_box)
        self.offline_box = self._offline_page()
        lay.addWidget(self.offline_box)

        # The download
        self.progress_box = QWidget()
        progress = QVBoxLayout(self.progress_box)
        progress.setContentsMargins(0, 0, 0, 0)
        figures = QHBoxLayout()
        self.percent = QLabel()
        bold = self.percent.font()
        bold.setBold(True)
        self.percent.setFont(bold)
        self.amount = QLabel()
        figures.addWidget(self.percent)
        figures.addStretch(1)
        figures.addWidget(self.amount)
        progress.addLayout(figures)
        self.bar = QProgressBar()
        self.bar.setRange(0, 1000)
        self.bar.setTextVisible(False)
        progress.addWidget(self.bar)
        self.parts_layout = QVBoxLayout()
        progress.addLayout(self.parts_layout)
        self.progress_note = QLabel(tr("You can hide this window and keep using the app; the bar at the top of "
                                       "the main window shows the search index's download."))
        self.progress_note.setWordWrap(True)
        progress.addWidget(self.progress_note)
        lay.addWidget(self.progress_box)

        # What is installed
        self.finished_box = QWidget()
        finished = QVBoxLayout(self.finished_box)
        finished.setContentsMargins(0, 0, 0, 0)
        self.finished_text = QLabel()
        self.finished_text.setWordWrap(True)
        self.finished_text.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
        finished.addWidget(self.finished_text)
        self.next_text = QLabel()
        self.next_text.setWordWrap(True)
        finished.addWidget(self.next_text)
        lay.addWidget(self.finished_box)

        lay.addStretch(1)
        foot = QHBoxLayout()
        links = QVBoxLayout()
        self.btn_from_file = self._link(FROM_FILE, tr("No internet on this computer?"), links)
        foot.addLayout(links)
        foot.addStretch(1)
        self.btn_back = self._action('back', tr("Back"), self.close_offline, foot)
        self.btn_pick_folder = self._action('pick folder', tr("Choose the folder..."),
                                            lambda: self.choose_files(PICK_FOLDER), foot)
        self.btn_pick_zip = self._action('pick zip', tr("Choose a zip file..."),
                                         lambda: self.choose_files(PICK_FILES), foot)
        self.btn_build = self._action(BUILD, tr("Build from Transcriptions.txt"), self.build_here, foot)
        # "Retry", not "Try again": the website's discovery strings own that key
        # (tests/test_discovery_display_strings.py), and both read "נסה שוב".
        self.btn_retry = QPushButton(tr("Retry"))
        self.btn_retry.setObjectName('retry')
        self.btn_retry.clicked.connect(lambda _=False: self.start_list(fresh=True))
        foot.addWidget(self.btn_retry)
        self.btn_later = self._button(LATER, tr("Later"), foot)
        self.btn_download = self._button(DOWNLOAD, tr("Download"), foot)
        self.btn_download.setDefault(True)
        self.btn_cancel = self._action('cancel', tr("Cancel download"), self.cancel_download, foot)
        self.btn_hide = self._action('hide', tr("Hide"), self.hide, foot)
        self.btn_restart_later = self._action('restart later', tr("Restart later"), self.close, foot)
        self.btn_restart = self._action('restart', tr("Restart now"), self.restart_now, foot)
        self.btn_close = self._action('close', tr("Close"), self.close, foot)
        lay.addLayout(foot)
        self.refresh()

    def change_location(self):
        """Change... (or "Keep it on another drive..."): :func:`ask_move`."""
        ask_move(self)

    def _button(self, choice: str, text: str, row) -> QPushButton:
        b = QPushButton(text)
        b.setObjectName(choice)
        b.clicked.connect(lambda _=False, c=choice: self.answer(c))
        row.addWidget(b)
        return b

    def _link(self, choice: str, text: str, column) -> QPushButton:
        b = (self._action(choice, text, self.open_offline, column) if choice == FROM_FILE
             else self._button(choice, text, column))
        self._as_link(b)
        column.setAlignment(b, Qt.AlignmentFlag.AlignLeft)
        return b

    @staticmethod
    def _as_link(b: QPushButton):
        b.setFlat(True)
        b.setCursor(Qt.CursorShape.PointingHandCursor)
        b.setStyleSheet("QPushButton { border: none; padding: 0; color: palette(link); }"
                        "QPushButton:hover { text-decoration: underline; }")

    def _offline_page(self) -> QWidget:
        """"No internet on this computer?": where the research data comes from on a computer without
        internet, in three steps, and the folder or zip file to choose."""
        page = QWidget()
        v = QVBoxLayout(page)
        v.setContentsMargins(0, 0, 0, 0)
        v.setSpacing(8)
        intro = QLabel(tr("Bring the research data from another computer, on a USB drive or a shared folder."))
        intro.setWordWrap(True)
        v.addWidget(intro)
        steps = (
            tr("On a computer with internet, open {url} and download all the files of the newest offline "
               "data pack. Do not unzip them.").format(url=ltr(PACKS_URL)),
            tr("Save them all in one folder, for example on a USB drive. A zip file of that folder works too."),
            tr("Bring it to this computer and choose the folder or the zip file here. The program checks every "
               "file before it uses it, as it checks a download."),
        )
        for n, words in enumerate(steps, 1):
            row = QHBoxLayout()
            num = QLabel(f"{n}.")
            num.setAlignment(Qt.AlignmentFlag.AlignTop)
            row.addWidget(num)
            text = QLabel(words)
            text.setObjectName(f"step {n}")
            text.setWordWrap(True)
            text.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
            row.addWidget(text, 1)
            v.addLayout(row)
        tip = QLabel(tr("Installing the program on a computer without internet? Put these files in the same folder "
                        "as the installer and run it there: they go in with it, with no clicks."))
        tip.setObjectName('offline tip')
        tip.setWordWrap(True)
        tip.setFrameShape(QFrame.Shape.StyledPanel)
        tip.setContentsMargins(8, 6, 8, 6)
        v.addWidget(tip)
        return page

    def _action(self, name: str, text: str, slot, row) -> QPushButton:
        b = QPushButton(text)
        b.setObjectName(name)
        b.clicked.connect(lambda _=False: slot())
        row.addWidget(b)
        return b

    def _language_switch(self) -> QWidget:
        box = QWidget()
        h = QHBoxLayout(box)
        h.setContentsMargins(0, 0, 0, 0)
        h.setSpacing(0)
        self.lang_buttons: Dict[str, QPushButton] = {}
        for lang, name in LANGUAGES:
            b = QPushButton(name)
            b.setObjectName(f'lang:{lang}')
            b.setCheckable(True)
            b.setChecked(lang == genizah_core.CURRENT_LANG)
            b.clicked.connect(lambda _=False, chosen=lang: self.choose_language(chosen))
            h.addWidget(b)
            self.lang_buttons[lang] = b
        box.setToolTip(tr("The app restarts in the language you choose."))
        return box

    def choose_language(self, lang: str):
        if lang == genizah_core.CURRENT_LANG:
            self.lang_buttons[lang].setChecked(True)
            return
        self.language = lang
        self.answer(LANGUAGE)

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
            self.items, self.not_offered = offered_items(result, self.index_absent, self.data_dir, self.index_dir)
        else:
            self.items, self.not_offered = [], []
        if not self.index_names():
            # The transcriptions file is there to build an index from: with none missing it has no row.
            self.items = [it for it in self.items if it.name != dc.CORPUS_NAME]
        self._fill_items()
        self.refresh()
        if self._waiting is not None:
            self._waiting.quit()

    def wait_for_list(self, ms: int) -> None:
        """Wait up to ``ms`` for the list being read, with this window not shown. The main window keeps
        painting, and what is clicked in it meanwhile comes after."""
        if self.list_result is not None:
            return
        self._waiting = QEventLoop()
        QTimer.singleShot(ms, self._waiting.quit)
        self._waiting.exec(QEventLoop.ProcessEventsFlag.ExcludeUserInputEvents)
        self._waiting = None

    def nothing_to_offer(self) -> bool:
        """The list was read, and offers none of the missing databases that this window is about."""
        return (self.list_result is not None and self.list_result.status == data_manifest.VERIFIED
                and not self.index_absent and not any(it.name in self.absent for it in self.items))

    def _fill_items(self):
        """One panel: the indexes, with the transcriptions they can be built from, and the research
        data. Every recommended item is ticked; the transcriptions are not, being needed only when
        an index is left out (2026-12-07: one option where there were two ways)."""
        self.picks = {}
        self.db_group = self.db_children = self.db_link = None
        self.corpus_caption = self.corpus_row = self.build_note = self.line = None
        while self.items_layout.count():
            w = self.items_layout.takeAt(0).widget()
            if w is not None:
                w.deleteLater()
        if not self.items:
            return
        self._databases = [it.name for it in self.items if it.kind == dc.SQLITE and it.recommended]
        indexes = self.index_names()
        corpus = self._item(dc.CORPUS_NAME) is not None and bool(indexes)
        rest = [it.name for it in self.items
                if it.kind not in dc.INDEX_KINDS and it.name not in self._databases and it.name != dc.CORPUS_NAME]
        panel = QFrame()
        panel.setObjectName('choice')
        panel.setStyleSheet("QFrame#choice { border: 1px solid palette(mid); border-radius: 8px; }")
        v = QVBoxLayout(panel)
        v.setContentsMargins(14, 10, 14, 10)
        v.setSpacing(4)
        if indexes:
            v.addWidget(self._group_label(tr("Indexes")))
            for name in indexes:
                v.addLayout(self._pick_row(name, checked=True))
                if name == LETTER_NAME:
                    v.addLayout(self._caption_row(tr(LETTER_CAPTION), 'letter caption'))
            if corpus:
                self.corpus_row = QFrame()           # a frame paints the highlight's background
                self.corpus_row.setObjectName('corpus_row')
                cv = QVBoxLayout(self.corpus_row)
                cv.setContentsMargins(0, 3, 0, 3)      # its tickbox in line with the others
                cv.setSpacing(1)
                cv.addLayout(self._pick_row(dc.CORPUS_NAME, checked=False))
                self.corpus_caption = QLabel()
                self.corpus_caption.setObjectName('corpus caption')
                self.corpus_caption.setWordWrap(True)
                caption_row = QHBoxLayout()
                caption_row.addSpacing(24)          # under the tickbox's words, on either side
                caption_row.addWidget(self.corpus_caption, 1)
                cv.addLayout(caption_row)
                v.addWidget(self.corpus_row)
            if self.buildable() and (corpus or data_manager.corpus_available()):
                self.build_note = QLabel(tr("Slow connection? Leave an index out, and it is built on this computer "
                                            "from the transcriptions file instead."))
                self.build_note.setObjectName('build note')
                self.build_note.setWordWrap(True)
                v.addWidget(self.build_note)
        if self._databases or rest:
            v.addWidget(self._group_label(tr("Research data")))
            if self._databases:
                v.addLayout(self._databases_row())
                if self.db_children is not None:
                    v.addWidget(self.db_children)
            for name in rest:
                v.addLayout(self._pick_row(name, checked=False))
        self.line = QLabel()
        self.line.setObjectName('line')
        self.line.setWordWrap(True)
        v.addSpacing(4)
        v.addWidget(self.line)
        self.items_layout.addWidget(panel)

    @staticmethod
    def _group_label(text: str) -> QLabel:
        label = QLabel(text)
        font = label.font()
        font.setBold(True)
        label.setFont(font)
        return label

    def _pick_row(self, name: str, checked: bool) -> QHBoxLayout:
        box = QCheckBox(item_label(name))
        box.setObjectName(f"pick:{name}")
        s = dc.spec(name)
        if s is not None:
            box.setToolTip(f"{tr(s.label)}: {tr(s.powers)}")
        box.setChecked(checked)
        box.toggled.connect(lambda _on: self.refresh())
        self.picks[name] = box
        size = QLabel(size_text(self._item(name).download))
        size.setObjectName(f"size:{name}")
        row = QHBoxLayout()
        row.addWidget(box)
        row.addStretch(1)
        row.addWidget(size)
        return row

    @staticmethod
    def _caption_row(text: str, name: str) -> QHBoxLayout:
        """A line under a tickbox, in line with its words on either side."""
        label = QLabel(text)
        label.setObjectName(name)
        label.setWordWrap(True)
        label.setStyleSheet("color: palette(placeholder-text);")
        row = QHBoxLayout()
        row.addSpacing(24)
        row.addWidget(label, 1)
        return row

    def _databases_row(self) -> QHBoxLayout:
        """The missing recommended databases: one alone by its name; several under one tickbox that
        ticks or unticks them all (partly ticked when some are), each with its own tickbox shown by
        "choose one by one" on the same line."""
        names = self._databases
        if len(names) == 1:
            return self._pick_row(names[0], checked=True)
        self.db_group = QCheckBox(part_label(DATABASES, names))
        self.db_group.setObjectName(f"pick:{DATABASES}")
        self.db_group.setToolTip("\n".join(f"{tr(dc.spec(n).label)}: {tr(dc.spec(n).powers)}" for n in names))
        self.db_group.setChecked(True)
        self.db_group.clicked.connect(lambda _on: self._group_clicked())
        self.db_link = QPushButton()
        self.db_link.setObjectName('one by one')
        self._as_link(self.db_link)
        self.db_link.clicked.connect(lambda _=False: self.toggle_databases())
        size = QLabel(size_text(sum(self._item(n).download for n in names)))
        size.setObjectName(f"size:{DATABASES}")
        row = QHBoxLayout()
        row.addWidget(self.db_group)
        row.addSpacing(8)
        row.addWidget(self.db_link)
        row.addStretch(1)
        row.addWidget(size)
        self.db_children = QWidget()
        cl = QVBoxLayout(self.db_children)
        cl.setContentsMargins(0, 0, 0, 0)     # the indent is a leading space: margins do not mirror in Hebrew
        cl.setSpacing(2)
        for n in names:
            child = QCheckBox(tr(dc.spec(n).label))
            child.setObjectName(f"pick:{n}")
            child.setToolTip(tr(dc.spec(n).powers))
            child.setChecked(True)
            child.toggled.connect(lambda _on: self._child_toggled())
            one = QLabel(size_text(self._item(n).download))
            child_row = QHBoxLayout()
            child_row.addSpacing(24)
            child_row.addWidget(child)
            child_row.addStretch(1)
            child_row.addWidget(one)
            cl.addLayout(child_row)
            self.picks[n] = child
        return row

    def _sync_group(self):
        """The databases' own tickbox: ticked, unticked, or partly ticked as theirs are."""
        boxes = [self.picks[n] for n in self._databases]
        on = sum(b.isChecked() for b in boxes)
        state = (Qt.CheckState.Checked if on == len(boxes) else Qt.CheckState.Unchecked if not on
                 else Qt.CheckState.PartiallyChecked)
        self.db_group.blockSignals(True)
        self.db_group.setCheckState(state)
        self.db_group.blockSignals(False)

    def _group_clicked(self):
        """All of them in, or (when all were in) all out."""
        boxes = [self.picks[n] for n in self._databases]
        target = not all(b.isChecked() for b in boxes)
        for b in boxes:
            b.blockSignals(True)
            b.setChecked(target)
            b.blockSignals(False)
        self._sync_group()
        self.refresh()

    def _child_toggled(self):
        self._sync_group()
        self.refresh()

    def toggle_databases(self):
        """"choose one by one": the databases' own tickboxes under their line."""
        self.databases_open = not self.databases_open
        self.refresh()

    def _item(self, name: str) -> Optional[Item]:
        return next((it for it in self.items if it.name == name), None)

    def index_names(self) -> List[str]:
        """The missing indexes the list offers, in the list's order (the search index first)."""
        return [it.name for it in self.items if it.kind in dc.INDEX_KINDS]

    def buildable(self) -> List[str]:
        """The offered indexes this window can build here from the transcriptions."""
        can = {INDEX_NAME: callable(getattr(self.win, 'run_indexing', None)),
               LETTER_NAME: callable(getattr(self.win, 'run_passage_index_build', None))}
        return [n for n in self.index_names() if can.get(n)]

    def left_out(self) -> List[str]:
        """The indexes left out that could be built here instead."""
        return [n for n in self.buildable() if n in self.picks and not self.picks[n].isChecked()]

    def corpus_coming(self) -> bool:
        """The transcriptions will be on this computer: ticked, or there already."""
        box = self.picks.get(dc.CORPUS_NAME)
        return (box is not None and box.isChecked()) or data_manager.corpus_available()

    def builds(self) -> List[str]:
        """The indexes built here after the download: left out, with the transcriptions coming."""
        return self.left_out() if self.corpus_coming() else []

    @property
    def checks(self) -> Dict[str, QCheckBox]:
        """Every item's tickbox, by item."""
        return self.picks

    def building(self) -> bool:
        """The search index is built here once the download has ended."""
        return INDEX_NAME in self.builds()

    def building_letter(self) -> bool:
        """The letter-level index is built here once the download (and the search index's build)
        has ended."""
        return LETTER_NAME in self.builds()

    def selected(self) -> List[str]:
        """What Download installs: the ticked items."""
        return [it.name for it in self.items if it.name in self.picks and self.picks[it.name].isChecked()]

    def selected_items(self) -> List[Item]:
        """What the totals and the disk check count: the ticked items, and each index built here
        (nothing to download, its size on disk)."""
        items = [it for it in self.items if it.name in self.picks and self.picks[it.name].isChecked()]
        for name in self.builds():
            index = self._item(name)
            items.append(Item(index.name, index.kind, index.recommended, 0, index.disk))
        return items

    def space_items(self) -> List[Item]:
        """What the disk check counts: the selected items, with the letter-level index built here
        counted at what its build needs while it runs (``passage_lifecycle.estimate_build_bytes``,
        about 7.2 GB from 1.47 GB of transcriptions), not its finished size (Codex on #264: a
        computer with room for the index but not for its build was promised a build it would
        refuse)."""
        items = self.selected_items()
        if LETTER_NAME not in self.builds():
            return items
        from desktop.passage_lifecycle import estimate_build_bytes_for
        corpus = self._item(dc.CORPUS_NAME)
        if corpus is not None and self.picks.get(dc.CORPUS_NAME) is not None and \
                self.picks[dc.CORPUS_NAME].isChecked():
            size = corpus.disk
        else:
            from shared.config import Config
            try:
                size = os.path.getsize(Config.FILE_V8)
            except (OSError, TypeError):
                size = 0
        need = estimate_build_bytes_for(size) if size else 0
        return [Item(it.name, it.kind, it.recommended, it.download, max(it.disk, need))
                if it.name == LETTER_NAME and it.download == 0 else it for it in items]

    def disk_problem(self) -> str:
        return disk_problem(self.space_items(), self.data_dir, self.index_dir, self._volume)

    # -- what shows
    def refresh(self):
        self._show_stage()
        self._fit_later()

    def _fit_later(self):
        """The window's height is its content's, at its width, each time the content changes. Left
        to Qt, the window grew to its layout's size hint when the list arrived (the wrapped lines
        measured at a narrow width: about twice the height they need) and never shrank, so the
        space above the buttons stayed empty (2026-12-07). Measured once Qt has laid out what
        changed: measured at once, new lines read the height they would have at a narrow width."""
        if not self._fit_pending:
            self._fit_pending = True
            QTimer.singleShot(0, self._fit_height)

    def _fit_height(self):
        try:
            self._fit_pending = False
            lay = self.layout()
        except RuntimeError:          # the window was deleted before the fit came round
            return
        # A change climbs one layout an event pass (a row, the panel, the box, the window), each
        # keeping its old measure until then: dropping them all settles the height sooner (two
        # passes, not four), and a layout request that still finds it unfitting asks again.
        for child in self.findChildren(QWidget):
            if child.layout() is not None:
                child.layout().invalidate()
        lay.invalidate()
        lay.activate()
        # As wide as its widest row needs (the footer's link and three buttons, when the list
        # cannot be read and Transcriptions.txt is here), never narrower than MIN_WIDTH.
        least = max(MIN_WIDTH, lay.totalMinimumSize().width())
        self.setMinimumWidth(least)
        width = max(self.width(), least)
        need = (lay.totalHeightForWidth(width) if lay.hasHeightForWidth()
                else lay.totalSizeHint().height())
        self.setMinimumHeight(need)
        if (width, need) != (self.width(), self.height()):
            self.resize(width, need)

    def showEvent(self, event):
        super().showEvent(event)
        self._fit_later()         # shown, the window's text is measured with its own style

    def event(self, e):
        """A layout that changed after the fit (new rows measured once Qt has laid them out) asks
        for another, but only when the height no longer fits: the fit's own layout requests find
        it fitting and stop there (Codex on #260: answering every one kept the window re-fitting
        while idle, about 2,500 times a second)."""
        handled = super().event(e)
        if e.type() == QEvent.Type.LayoutRequest and not self._fit_pending:
            lay = self.layout()
            if lay is not None and lay.hasHeightForWidth() and \
                    lay.totalHeightForWidth(self.width()) != self.height():
                self._fit_later()
        return handled

    def _show_stage(self):
        stage = self.stage
        choosing = stage == CHOOSE
        offline = choosing and self.offline_open
        self.choose_box.setVisible(choosing and not offline)
        self.offline_box.setVisible(offline)
        self.progress_box.setVisible(stage == DOWNLOADING)
        self.finished_box.setVisible(stage == FINISHED)
        self.language_box.setVisible(choosing and not offline)
        self.subtitle.setVisible(choosing and not offline)
        self.btn_cancel.setVisible(stage == DOWNLOADING)
        self.btn_hide.setVisible(stage == DOWNLOADING)
        self.btn_restart_later.setVisible(stage == FINISHED and self.needs_restart)
        self.btn_restart.setVisible(stage == FINISHED and self.needs_restart)
        self.btn_close.setVisible(stage == FINISHED and not self.needs_restart)
        for b in (self.btn_download, self.btn_from_file, self.btn_build, self.btn_retry, self.btn_later):
            b.setVisible(choosing and not offline)
        for b in (self.btn_back, self.btn_pick_folder, self.btn_pick_zip):
            b.setVisible(offline)
        if not choosing or offline:
            return
        result = self.list_result
        verified = result is not None and result.status == data_manifest.VERIFIED
        failed = result is not None and not verified
        chosen = self.selected_items() if verified else []
        download = sum(it.download for it in chosen)
        builds = self.builds() if verified else []
        problem = self.disk_problem() if chosen else ''
        if result is None:
            self.status.setText(data_manager.banner_text(None))
        elif failed:
            self.status.setText(data_manager.banner_text(result))
        else:
            self.status.setText(tr("The update list offers none of the missing data now."))
        self.status.setVisible(not (verified and self.items))
        self.items_box.setVisible(verified and bool(self.items))
        if self.line is not None:
            self.line.setText(size_line(download, sum(it.disk for it in chosen), build=bool(builds)))
        if self.corpus_caption is not None:
            left = self.left_out()
            ticked = self.picks[dc.CORPUS_NAME].isChecked()
            self.corpus_caption.setText(corpus_caption(left, self.index_names(), ticked))
            # Highlighted while an index left out is built from it: a tint both themes can read.
            self.corpus_row.setStyleSheet("QFrame#corpus_row { background: rgba(240, 190, 60, 0.20); "
                                          "border-radius: 6px; }" if left else "")
        if self.db_children is not None:
            self.db_children.setVisible(self.databases_open)
            self.db_link.setText(tr("hide the list") if self.databases_open else tr("choose one by one"))
        names = ", ".join(tr(dc.spec(n).label) for n in self.not_offered)
        self.not_offered_label.setVisible(verified and bool(self.not_offered))
        self.not_offered_label.setText(tr("The update list does not offer these now: {names}.").format(names=names)
                                       if names else "")
        self.disk_label.setVisible(bool(problem))
        self.disk_label.setText(problem)
        self.btn_elsewhere.setVisible(bool(problem) and self._can_move)
        self.btn_download.setVisible(verified)
        if download:
            self.btn_download.setText(tr("Download ({size})").format(size=size_text(download)))
        elif builds:
            self.btn_download.setText(tr("Build from Transcriptions.txt"))     # all there but the build
        else:
            self.btn_download.setText(tr("Download"))
        self.btn_download.setEnabled(bool(chosen) and not problem)
        self.btn_from_file.setVisible(INSTALL_FROM_FILE is not None)
        self.btn_build.setVisible(failed and self.index_absent and data_manager.corpus_available())
        self.btn_retry.setVisible(failed)

    # -- the page for a computer without internet
    def open_offline(self):
        """"No internet on this computer?": the steps, and the folder or zip file to choose."""
        self.offline_open = True
        self.heading.setText(tr("No internet on this computer?"))
        self.refresh()

    def close_offline(self):
        self.offline_open = False
        self.heading.setText(heading_text(self.index_absent, bool(self.absent)))
        self.refresh()

    # -- answers
    def answer(self, choice: str):
        if choice == DOWNLOAD and not self.selected() and self.builds():
            self.build_here()                 # nothing to download: the builds alone
            return
        self.choice = choice
        self.accept()

    def choose_files(self, picker: Optional[Callable] = None):
        """The folder or zip picker over the window; it closes only once something is chosen (a
        cancelled picker leaves the window as it was)."""
        paths = (picker or PICK_FILES)(self)
        if not paths:
            return
        self.picked = list(paths)
        self.answer(FROM_FILE)

    def build_here(self):
        """"Build from Transcriptions.txt": the builds this window would start (the search index
        when the list could not be read), the search index's asking first; the window closes only
        once a build has started. The letter-level index follows the search index's build."""
        builds = self.builds() or [INDEX_NAME]
        if INDEX_NAME in builds:
            run = getattr(self.win, 'run_indexing', None)
            if not callable(run):
                return
            run()
            running = getattr(self.win, '_index_build_running', None)
            if callable(running) and not running():
                return                        # "Start indexing?" was answered No
        if LETTER_NAME in builds and not build_letter_level(self.win) and INDEX_NAME not in builds:
            return                            # refused (it said why): the window stays
        self.answer(BUILD)

    def done(self, r):
        """Closed (any button, Escape, the window's X): a list read still running is kept until it
        ends, and its answer no longer reaches this box. While it downloads, closing hides it."""
        for t in self._threads:
            if t.isRunning():
                try:
                    t.listed.disconnect(self._on_listed)
                except (TypeError, RuntimeError):
                    pass
                _keep_until_finished(t)
        self._threads = []
        super().done(r)

    # -- the download and the end
    def follow(self, job: 'FirstRunInstall'):
        """Show ``job``'s progress, then what it installed."""
        self.job = job
        job.changed.connect(self.show_progress)
        job.ended.connect(self.show_finished)
        self.stage = DOWNLOADING
        self.heading.setText(tr("Downloading the research data"))
        for key, words, state in job.parts():
            row = QHBoxLayout()
            row.addWidget(QLabel(words), 1)
            label = QLabel(state)
            label.setObjectName(f"part:{key}")
            row.addWidget(label)
            self.parts_layout.addLayout(row)
            self.part_labels[key] = label
        self.show_progress()
        self.refresh()

    def show_progress(self):
        job = self.job
        if job is None:
            return
        done, total = job.done_bytes(), job.total
        self.bar.setValue(int(done * 1000 / total) if total else 0)
        self.percent.setText(ltr(f"{int(done * 100 / total) if total else 0}%"))
        left = time_left_text(job.time_left()) if self.stage == DOWNLOADING else ''
        amount = amount_text(done, total)
        self.amount.setText(f"{amount} · {left}" if left else amount)
        for key, _words, state in job.parts():
            label = self.part_labels.get(key)
            if label is not None:
                label.setText(state)

    def show_finished(self):
        job = self.job
        corpus = not job.cancelled and (dc.CORPUS_NAME in job.installed or data_manager.corpus_available())
        build = self.building() and corpus
        letter = self.building_letter() and corpus
        declined = False
        if build and callable(getattr(self.win, 'run_indexing', None)):
            logger.info("First run: the transcriptions are in; building the search index here")
            self.win.run_indexing()                   # asks first ("Start indexing?")
            running = getattr(self.win, '_index_build_running', None)
            if callable(running) and not running():
                build, declined = False, True
                logger.info("First run: the build was not started")
        if letter:
            logger.info("First run: building the letter-level index here%s",
                        " after the search index" if build else "")
            letter = build_letter_level(self.win)
        heading, text, then, restart = finished_texts(job, build, declined, letter)
        self.heading.setText(heading)
        self.finished_text.setText(text)
        self.finished_text.setVisible(bool(text))
        self.next_text.setText(then)
        self.next_text.setVisible(bool(then))
        self.needs_restart = restart
        self.show_progress()
        self.stage = FINISHED
        self.refresh()
        self.setModal(False)
        self.show()
        self.raise_()
        self.activateWindow()

    def cancel_download(self):
        if self.job is not None:
            self.job.cancel()
        self.btn_cancel.setEnabled(False)
        self.amount.setText(tr("Cancelling..."))

    def restart_now(self):
        offer_restart(self.win, parent=self, ask=lambda _text: True)


def finished_texts(job: 'FirstRunInstall', build: bool, declined: bool = False,
                   letter: bool = False) -> Tuple[str, str, str, bool]:
    """``(heading, text, what comes next, offer a restart)`` for the window's last stage.
    ``build``: the index is being built here; ``declined``: it was to be, and the build was not
    started; ``letter``: the letter-level index is built here too (after the search index's
    build, when there is one)."""
    heading, text, then, restart = _finished_texts(job, build, declined)
    if letter and not job.cancelled:
        words = (tr("The letter-level index is built on this computer after the search index (about 10 "
                    "minutes more).") if build else
                 tr("The letter-level index is being built on this computer (about 10 minutes); its window "
                    "shows how far it is."))
        text = f"{text} {words}".strip()
        restart = False               # a restart now would wait for the build to end
    return heading, text, then, restart


def build_letter_level(win) -> bool:
    """The letter-level index built here: at once, or after the search index's build when one is
    running (``GenizahGUI._after_index_build``, called when that build has ended). The build
    states its figures in this window's place (``confirm=False``). False when it was refused at
    once (its own preflight, the disk: it said why), so the window does not say it is building."""
    run = getattr(win, 'run_passage_index_build', None)
    if not callable(run):
        return False
    running = getattr(win, '_index_build_running', None)
    if callable(running) and running():
        win._after_index_build = lambda: run(confirm=False)
        return True
    run(confirm=False)
    return getattr(win, '_passage_build_in_flight', True) is not False


def _finished_texts(job: 'FirstRunInstall', build: bool, declined: bool = False) -> Tuple[str, str, str, bool]:
    databases = any(dc.spec(n).kind == dc.SQLITE for n in job.installed if n in job.was_missing)
    at_start = tr("Catalog mode, the PGP tags list and the title translations start working after a restart.")
    if job.cancelled:
        return (tr("The download was cancelled"),
                tr("What was already installed stays in use. The rest can be downloaded from Settings › Data › "
                   "Manage data, or at the next start."), '', databases)
    if job.failed:
        lines = "\n".join(f"{part_label(name)}: {reason}" for name, reason in job.failed)
        then = tr("You can try again from Settings › Data › Manage data.")
        if build:                     # no restart while it builds: the close would wait for all of it
            then = tr("The search index is being built on this computer; the bar at the top of the main window "
                      "shows how far it is.") + " " + then
        return (tr("Some of the research data could not be installed"), lines, then, databases and not build)
    if build:
        return (tr("The search index is being built"),
                tr("The research data is installed, and the search index is being built on this computer; the "
                   "bar at the top of the main window shows how far it is. Searching works when it ends."),
                tr("Catalog mode, the PGP tags list and the title translations start working the next time you "
                   "start the app.") if databases else '', False)
    text = " ".join(t for t in ((tr("Searching works now.") if INDEX_NAME in job.installed else ''),
                                (tr("Letter-level search works now.") if LETTER_NAME in job.installed else ''),
                                (at_start if databases else '')) if t)
    then = tr("Later updates are offered at startup, and Settings › Data › Manage data shows everything "
              "that is installed.")
    if declined:
        then = tr("The search index is not built yet; the bar at the top of the main window offers to set it "
                  "up again.")
    return tr("The research data is installed"), text, then, databases


# ── The download ────────────────────────────────────────────────────


class FirstRunInstall(QObject):
    """What the window's Download started: one run for the databases and the transcriptions
    (``data_update.DataUpdateRun``, as the Data Manager's) and the index's own download; their
    bytes together, a time left, and each line's state."""

    changed = pyqtSignal()
    ended = pyqtSignal()

    WINDOW_S = 60.0      # the time left reads the rate over the last minute,
    SETTLE_S = 5.0       # once five seconds of it are there

    def __init__(self, win, list_result, names: Iterable[str], data_dir: str,
                 clock: Optional[Callable[[], float]] = None):
        super().__init__(win if isinstance(win, QObject) else None)
        self.win = win
        self.offers = list_result.offers if list_result is not None else {}
        self.names = [n for n in names if n in self.offers and dc.spec(n) is not None]
        self.data_dir = data_dir
        self.run = None
        self.download = None
        self.letter = None              # the letter-level index's download (desktop/passage_download.py)
        self.pending = set()
        self.installed: List[str] = []
        self.failed: List[Tuple[str, str]] = []
        self.cancelled = False
        self.total = sum(self.offers[n].download_bytes for n in self.names)
        # What had no file when Download was clicked: only a database among these asks for a restart
        self.was_missing = {n for n in self.names if dc.spec(n).kind in dc.INDEX_KINDS or dc.missing(n, data_dir)}
        self._clock = clock or time.monotonic
        self._samples = deque()
        self._starting = False

    def start(self) -> bool:
        """Start both parts; False when neither could start (``failed`` says why)."""
        self._starting = True
        updates, index_offer, letter_offer = [], None, None
        for name in self.names:
            s, offer = dc.spec(name), self.offers[name]
            if s.kind == dc.INDEX:
                index_offer = offer
            elif s.kind == dc.PASSAGE:
                letter_offer = offer
            else:
                updates.append(offer.as_update(s.subdir, '', installed=not dc.missing(name, self.data_dir)))
        if updates:
            busy = getattr(self.win, '_data_update', None)
            if busy is not None and busy.is_active():
                self.failed += [(u['name'], tr("An update is already running.")) for u in updates]
            else:
                run = data_update.DataUpdateRun(
                    self.win, updates, self.data_dir, editions=getattr(self.win, '_editions_index', None),
                    on_reset=data_manager.window_on_reset(self.win), dialog=False)
                self.run = run
                if self.win is not None:
                    self.win._data_update = run      # the window's close stops it
                run.item_changed.connect(lambda _item: self._changed())
                run.finished.connect(self._run_ended)
                self.pending.add('run')
                run.start()
        if index_offer is not None:
            dl = index_download.start_index_download(self.win, index_offer)
            if dl is None:
                self.failed.append((INDEX_NAME, tr("The search index could not be downloaded now.")))
            else:
                self.download = dl
                self.pending.add('index')
                progressed = getattr(dl, 'progressed', None)
                if progressed is not None:
                    progressed.connect(lambda *_: self._changed())
                dl.finished.connect(self._index_ended)
        if letter_offer is not None:
            dl = passage_download.start_passage_download(self.win, letter_offer)
            if dl is None:
                self.failed.append((LETTER_NAME, tr("The letter-level index could not be downloaded now.")))
            else:
                self.letter = dl
                self.pending.add('letter-level')
                dl.progressed.connect(lambda *_: self._changed())
                dl.finished.connect(self._letter_ended)
        self._starting = False
        self._sample()
        if self.pending:
            return True
        return False

    def cancel(self):
        self.cancelled = True
        for part in (self.run, self.download, self.letter):
            if part is not None and part.is_active() and hasattr(part, 'cancel'):
                part.cancel()

    def _run_ended(self, items):
        for item in items:
            if item.state == data_update.REPLACED:
                self.installed.append(item.name)
            elif item.state == data_update.FAILED:
                self.failed.append((item.name, item.reason or tr("Failed")))
            elif item.state == data_update.CANCELLED:
                self.cancelled = True
        self._part_ended('run')

    def _index_ended(self, ok, detail):
        if ok:
            self.installed.append(INDEX_NAME)
        elif detail:
            self.failed.append((INDEX_NAME, detail))
        else:
            self.cancelled = True        # a cancelled download ends with no reason
        self._part_ended('index')

    def _letter_ended(self, ok, detail):
        if ok:
            self.installed.append(LETTER_NAME)
        elif detail:
            self.failed.append((LETTER_NAME, detail))
        else:
            self.cancelled = True
        self._part_ended('letter-level')

    def _part_ended(self, part: str):
        self.pending.discard(part)
        self._changed()
        if not self.pending and not self._starting:
            logger.info("First run: installed %s; failed %s; %s", ", ".join(self.installed) or "nothing",
                        ", ".join(n for n, _ in self.failed) or "nothing",
                        "cancelled" if self.cancelled else "not cancelled")
            self.ended.emit()

    # -- what the window shows
    def _run_item(self, name: str):
        return next((i for i in getattr(self.run, 'items', []) if i.name == name), None)

    def part_done(self, name: str) -> int:
        """The bytes of ``name`` downloaded so far (all of them once it is past its download)."""
        full = self.offers[name].download_bytes
        if name in self.installed:
            return full
        if dc.spec(name).kind in dc.INDEX_KINDS:
            dl = self.letter if name == LETTER_NAME else self.download
            stage = getattr(dl, 'stage', '')
            if stage == index_download.DOWNLOAD:
                return min(int(getattr(dl, 'done', 0) or 0), full)
            return full if stage in (index_download.UNPACK, index_download.CHECK, passage_download.INSTALL) else 0
        item = self._run_item(name)
        if item is None:
            return 0
        if item.state in (data_update.VERIFYING, data_update.REPLACED):
            return full                   # the run marks each item as it goes; its end comes later
        return min(int(item.done or 0), full) if item.state == data_update.DOWNLOADING else 0

    def done_bytes(self) -> int:
        return sum(self.part_done(n) for n in self.names)

    def _sample(self):
        now = self._clock()
        self._samples.append((now, self.done_bytes()))
        while len(self._samples) > 2 and now - self._samples[1][0] >= self.WINDOW_S:
            self._samples.popleft()

    def time_left(self) -> Optional[float]:
        """Seconds left at the rate of the last minute; None until it can be told."""
        if len(self._samples) < 2:
            return None
        (t0, d0), (t1, d1) = self._samples[0], self._samples[-1]
        if t1 - t0 < self.SETTLE_S or d1 <= d0:
            return None
        return max(0.0, (self.total - d1) / ((d1 - d0) / (t1 - t0)))

    def _changed(self):
        self._sample()
        self.changed.emit()

    def _done(self, name: str) -> bool:
        """Installed: reported at the end, or already marked by the run."""
        item = self._run_item(name)
        return name in self.installed or (item is not None and item.state == data_update.REPLACED)

    def _state(self, name: str) -> str:
        if self._done(name):
            return tr("Installed")
        if any(n == name for n, _ in self.failed):
            return tr("Failed")
        if self.cancelled and not self.pending:
            return tr("Cancelled")
        if dc.spec(name).kind in dc.INDEX_KINDS:
            dl = self.letter if name == LETTER_NAME else self.download
            stage = getattr(dl, 'stage', '')
            if stage == index_download.DOWNLOAD and getattr(dl, 'total', 0):
                return tr("Downloading: {amount}").format(amount=amount_text(dl.done, dl.total))
            return {index_download.UNPACK: tr("Unpacking"), index_download.CHECK: tr("Checking"),
                    passage_download.INSTALL: tr("Putting it in place")}.get(stage, tr("Waiting"))
        item = self._run_item(name)
        if item is not None and item.state == data_update.DOWNLOADING and item.total:
            return tr("Downloading: {amount}").format(amount=amount_text(item.done, item.total))
        return {data_update.DOWNLOADING: tr("Downloading"), data_update.VERIFYING: tr("Verifying")}.get(
            getattr(item, 'state', ''), tr("Waiting"))

    def parts(self) -> List[Tuple[str, str, str]]:
        """``(key, words, state)`` for each line: the index, the recommended databases together,
        then each other item."""
        databases = [n for n in self.names if dc.spec(n).kind == dc.SQLITE and dc.spec(n).with_the_databases]
        lines = []
        for index in (INDEX_NAME, LETTER_NAME):
            if index in self.names:
                lines.append((index, part_label(index), self._state(index)))
        if databases:
            installed = sum(self._done(n) for n in databases)
            if installed == len(databases):
                state = tr("Installed")
            elif any(n == f for n in databases for f, _ in self.failed):
                state = tr("Failed")
            elif self.cancelled and not self.pending:
                state = tr("Cancelled")
            elif installed or any(self._run_item(n) is not None and self._run_item(n).state != data_update.QUEUED
                                  for n in databases):
                state = tr("{done} of {count} installed").format(done=installed, count=len(databases))
            else:
                state = tr("Waiting")
            lines.append((DATABASES, part_label(DATABASES, databases), state))
        for name in self.names:
            if name not in (INDEX_NAME, LETTER_NAME) and name not in databases:
                lines.append((name, part_label(name), self._state(name)))
        return lines


def _run_modal(box: FirstRunDialog) -> None:
    box.start_list()
    box.exec()


def _run_at_startup(box: FirstRunDialog) -> bool:
    """The window at startup, which nobody asked for: False, and nothing shown, when there is nothing
    to choose in it. Without the index it opens at once; a list that could not be read, or not in
    time, opens it too, to say why."""
    box.start_list()
    if not box.index_absent:
        box.wait_for_list(LIST_WAIT_MS)
        if box.nothing_to_offer():
            box.done(0)
            box.deleteLater()
            return False
    box.exec()
    return True


def offer_setup(win, *, data_dir: Optional[str] = None, index_dir: Optional[str] = None,
                run_box: Optional[Callable[[FirstRunDialog], None]] = None, volume: Callable = None,
                packs_dir: Optional[str] = None, run_packs: Optional[Callable] = None,
                run_place: Optional[Callable[[PackPlaceDialog], None]] = None) -> Optional[str]:
    """At startup: the pack files beside the program, then the first-run window, when the index or
    a recommended database is missing (see the module docstring). Returns the answer (None when
    nothing was shown; ``PACKS`` when the pack files beside the program left nothing missing).
    ``run_box`` / ``run_packs`` show the window / the pack window and return when the choice is
    made (tests replace them); ``packs_dir`` is the folder Setup copies pack files into;
    ``run_place`` shows the window that asks where they go (:func:`ask_pack_place`)."""
    index_absent, absent = missing_now(data_dir, index_dir)
    if not index_absent and not absent:
        return None
    if index_absent:
        index_download.mark_no_index(win)
        whats_new.reader_state()     # a new installation has no news (see the docstring)
    found = beside_packs(packs_dir)
    packs = newest_generation(found)     # an earlier release's packs may still be there
    if len(packs) < len(found):
        logger.info("First run: an earlier release's data pack files stay unused: %s",
                    ", ".join(os.path.basename(p) for p in found if p not in packs))
    if packs:
        place = ask_pack_place(win, run_place)
        if place != INSTALL:
            return place                               # Later (nothing installed, nothing more), or the move
        beside = offline_pack.install_beside(win, packs, data_dir=data_dir, index_dir=index_dir, run_box=run_packs)
        if beside.installed and after_install(win, beside.installed):
            return PACKS                                   # restarting
        index_absent, absent = missing_now(data_dir, index_dir)
        if not index_absent and not absent:
            return PACKS
        logger.info("First run: still missing after the data pack files: %s",
                    ", ".join((['main-index'] if index_absent else []) + absent))
    if not index_absent and set(absent) <= declined_names(load_app_config()):
        logger.info("First run: %s missing; not asked (Do not ask again)", ", ".join(absent))
        return None
    logger.info("First run: %s missing; asking", ", ".join((['main-index'] if index_absent else []) + absent))
    box = FirstRunDialog(win, index_absent, absent, data_dir=data_dir, index_dir=index_dir, volume=volume)
    if (run_box or _run_at_startup)(box) is False:
        logger.info("First run: the update list offers none of them now; not asked")
        return None
    return act(win, box)


def declined_names(config: dict) -> set:
    """The databases the reader asked not to be asked about again."""
    if not config.get(DECLINED_KEY):
        return set()
    names = config.get(DECLINED_NAMES_KEY)
    return set(names if isinstance(names, list) else DECLINED_BEFORE_NAMES)


def act(win, box: FirstRunDialog) -> str:
    """Do what the window's answer asks."""
    choice = box.choice or LATER
    if not box.index_absent and box.dont_ask.isChecked():
        names = declined_names(load_app_config()) | set(box.absent)
        save_app_config({DECLINED_KEY: True, DECLINED_NAMES_KEY: sorted(names)})
    if choice in (DOWNLOAD, BUILD) or (choice == FROM_FILE and box.picked):
        save_app_config({LOCATION_CONFIRMED_KEY: True})     # the place shown under "Kept in:"
    if choice == DOWNLOAD:
        start_download(win, box)
    elif choice == LANGUAGE and box.language:
        change_language(win, box.language)
    elif choice == FROM_FILE and INSTALL_FROM_FILE is not None and box.picked:
        INSTALL_FROM_FILE(win, pick=lambda _parent, paths=list(box.picked): paths)
    logger.info("First run: %s", choice)
    return choice


def reopen_setup(win, *, data_dir: Optional[str] = None, index_dir: Optional[str] = None,
                 run_box: Optional[Callable[[FirstRunDialog], None]] = None, volume: Callable = None) -> Optional[str]:
    """The no-index bar's "Set up the research data...": the first-run window again, for what is
    still missing (nothing, when nothing is). A window still downloading is shown instead."""
    box = getattr(win, '_first_run_box', None)
    if box is not None and box.stage == DOWNLOADING:
        box.show()
        box.raise_()
        box.activateWindow()
        return None
    index_absent, absent = missing_now(data_dir, index_dir)
    if not index_absent and not absent:
        return None
    logger.info("First run: set up again from the bar")
    box = FirstRunDialog(win, index_absent, absent, data_dir=data_dir, index_dir=index_dir, volume=volume)
    (run_box or _run_modal)(box)
    return act(win, box)


def start_download(win, box: FirstRunDialog) -> 'FirstRunInstall':
    """The window's Download: start the downloads and show the same window again, not modal, with
    their progress (the window keeps it while it is hidden)."""
    names = box.selected()
    job = FirstRunInstall(win, box.list_result, names, box.data_dir)
    box.follow(job)
    if win is not None:
        win._first_run_box = box
    if box.building() or box.building_letter():
        logger.info("First run: %s built here once the transcriptions are in",
                    " and ".join(n for n in box.builds()))
    if not job.start():
        logger.warning("First run: nothing could start for %s", ", ".join(names))
        box.show_finished()
        return job
    box.setModal(False)
    box.show()
    return job


def change_language(win, lang: str) -> bool:
    """The window's language switch: save ``lang`` and restart in it, as the main window's language
    button does (nothing has started yet). True when restarting."""
    save_language(lang)
    owner = win if isinstance(win, QWidget) else None
    if not relaunch_looks_possible():
        QMessageBox.information(owner, tr("Set up the research data"),
                                tr("The language changes the next time you start the app."))
        return False
    request_restart()
    close = getattr(win, 'close', None)
    if close is not None:
        close()
    return True


def after_install(win, installed: List[str], parent=None, ask=None) -> bool:
    """After data went in from the pack files beside the program: the restart question when a
    database that was missing is installed (the indexes are swapped in while the app runs; they need
    no restart)."""
    if not any(dc.spec(n) is not None and dc.spec(n).kind not in dc.INDEX_KINDS for n in installed):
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
            yes, no = QMessageBox.StandardButton.Yes, QMessageBox.StandardButton.No
            # Yes is the default: on Windows the question otherwise settled on No (2026-12-07).
            return QMessageBox.question(owner, tr("Set up the research data"), t, yes | no, yes) == yes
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
