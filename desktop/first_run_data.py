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
2. With no index, Search and Analyze are turned off with the reason (``index_download.mark_no_index``).
   Then, when Setup copied offline data pack files beside the program (``data-packs``: a computer
   that never goes online), they are installed at once, without a click and without the network,
   through the same check as "Install from file..." (``desktop/offline_pack.py::install_beside``);
   the restart question follows when a database went in. Whatever is still missing afterwards
   (a pack that did not verify, an incomplete set) goes on to the steps below.
3. With only databases missing and "Do not ask again" ticked earlier (app config
   ``data_setup_declined``), nothing is shown. While the index is missing the window always shows,
   and a new installation (the index missing, What's New never dismissed) does not show the What's
   New bar as well: its news are about the version, not for someone who has not used it yet.
4. The window (:class:`FirstRunDialog`), modal while the user chooses, reads the update list in a
   thread (``data_manager.ListThread``; a read of the last few minutes serves). It offers one or
   two ways, each with its tickboxes, shown only under the chosen way:
   **Download the index and the research data** (recommended: the index, the missing recommended
   databases under one tickbox that ticks or unticks them all, visual similarity unticked) and, when the index is missing, the list
   offers it and the transcriptions and ``Transcriptions.txt`` is not on this computer, **Slow
   connection? Build the index on this computer** (the transcriptions, the same databases, visual
   similarity). Each way's line gives what it downloads and its size on disk; **Download (N GB)**
   follows the ticks; it is off when nothing is ticked or the disk is short (the run's own
   sentence). Links: **No internet on this computer? Install from file...** and **Choose the
   databases one by one** (their own tickboxes under that line; **Hide the list of databases**);
   and **Later**. A recommended item the list does not offer is
   named on a line of its own. A list that cannot be used says why in the Data Manager's words and
   where the offline data pack is, with **Build from Transcriptions.txt** (when that file is on this
   computer and the index is missing), **Try again** (a fresh read) and **Later**. English | עברית
   in the corner saves the other language and restarts the app (nothing has started yet).
5. Download closes the modal choice and shows the same window again, not modal, at its second
   stage (:class:`FirstRunInstall`): one run for the databases (``data_update.DataUpdateRun``) and
   the index's own download, the machinery of the Data Manager's "Update all"; one bar for all of
   it, the bytes done, a time left once it can be estimated, and each part's state. **Hide** keeps
   it going (the bar at the top of the main window shows the index); **Cancel download** stops it.
6. When both have ended the window comes back at its last stage: what is installed, in plain words,
   with **Restart now** / **Restart later** when a database that was missing went in (Catalog mode,
   the PGP tags list and the title translations read their data only when the app starts; the
   restart is the language change's path); failures with their reasons; or the cancel.
7. With "build here", the run takes the transcriptions in place of the index's download, and the
   disk check counts the index the build will write (its size on disk, as the list gives it, and
   the index download's margin). When the transcriptions are installed, the window's own build
   starts (``run_indexing``, as **Build from Transcriptions.txt** does: its confirmation, then
   ``desktop/index_rebuild_bar.py``), and the last stage says so instead of offering a restart: a
   restart while the build runs would wait for it to end.

Nothing is downloaded without a click; constructing the window starts nothing, and the list is read
in a thread.
"""
from __future__ import annotations

import logging
import os
import shutil
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Callable, Dict, Iterable, List, Optional, Tuple

from PyQt6.QtCore import QObject, Qt, QTimer, pyqtSignal
from PyQt6.QtWidgets import (QButtonGroup, QCheckBox, QDialog, QFrame, QHBoxLayout, QLabel, QLayout, QMessageBox,
                             QProgressBar, QPushButton, QRadioButton, QVBoxLayout, QWidget)

import genizah_core
from desktop import data_manager, data_update, index_download, offline_pack
from desktop.data_update import DISK_MARGIN_BYTES
from desktop.data_wording import amount_text, ltr, size_text
from desktop.gui_threads import _keep_until_finished
from desktop.single_instance import relaunch_looks_possible, request_restart
from genizah_core import load_app_config, save_app_config, save_language, tr
from shared import data_catalog as dc
from shared import data_manifest
from shared.offline_pack import PACKS_URL, beside_packs, newest_generation

logger = logging.getLogger(__name__)

DECLINED_KEY = 'data_setup_declined'
WHATS_NEW_KEY = 'whats_new_seen'          # genizah_app.py's What's New bar
INDEX_NAME = next(s.name for s in dc.SPECS if s.kind == dc.INDEX)
MIN_WIDTH = 640                           # the window's least width; wider when a row needs it

# The window's answers (FirstRunDialog.choice)
DOWNLOAD = 'download'
BUILD = 'build'
LATER = 'later'
FROM_FILE = 'from file'
LANGUAGE = 'language'    # the other language was chosen: saved, then the app restarts
PACKS = 'packs'          # installed from the pack files beside the program, with no box

# The two ways, and the one tickbox for the missing recommended databases
WAY_DOWNLOAD = 'download'
WAY_BUILD = 'build'
DATABASES = 'databases'

# The window's stages
CHOOSE = 'choose'
DOWNLOADING = 'downloading'
FINISHED = 'finished'

LANGUAGES = (('en', 'English'), ('he', 'עברית'))

#: A callable ``(win, pick=...) -> None`` that installs research data from files the user picks
#: (an offline data pack, checked as a download is). None: the box shows no "Install from file...".
INSTALL_FROM_FILE: Optional[Callable] = offline_pack.install_from_file
#: The file picker "Install from file..." opens over the window (tests replace it).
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
    together; one alone goes by its own name."""
    names = list(names)
    if key == DATABASES and len(names) == 1:
        key = names[0]
    if key == DATABASES:
        return tr("Research databases ({count})").format(count=len(names))
    s = dc.spec(key)
    return tr(s.label) if s is not None else key


def item_label(key: str, names: Iterable[str] = ()) -> str:
    """A tickbox's words: its name, and what an optional one is for."""
    if key == dc.CORPUS_NAME:
        return tr("Transcriptions, to build the index from")
    s = dc.spec(key)
    if key == DATABASES or s is None or s.kind == dc.INDEX or s.recommended:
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


@dataclass
class Way:
    """One way to set up, as the window shows it."""
    radio: Optional[QRadioButton]
    frame: QFrame
    line: QLabel
    ticks: QWidget
    checks: Dict[str, QCheckBox] = field(default_factory=dict)   # item -> its tickbox
    group: Optional[QCheckBox] = None     # the missing recommended databases, all at once (tick or untick all)
    children: Optional[QWidget] = None    # their own tickboxes, shown by "Choose the databases one by one"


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
        self.ways: Dict[str, Way] = {}
        self.way = WAY_DOWNLOAD
        self.radio_download: Optional[QRadioButton] = None
        self.radio_build: Optional[QRadioButton] = None
        self._databases: List[str] = []
        self.choice: Optional[str] = None
        self.language: Optional[str] = None
        self.picked: List[str] = []           # "Install from file...": the files chosen
        self.stage = CHOOSE
        self.job: Optional['FirstRunInstall'] = None
        self.needs_restart = False
        self.part_labels: Dict[str, QLabel] = {}
        self._threads = []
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
        self.offline_hint = QLabel()
        self.offline_hint.setWordWrap(True)
        self.offline_hint.setTextInteractionFlags(self.offline_hint.textInteractionFlags()
                                                  | Qt.TextInteractionFlag.TextSelectableByMouse)
        choose.addWidget(self.offline_hint)
        self.disk_label = QLabel()
        self.disk_label.setWordWrap(True)
        self.disk_label.setStyleSheet("color: #c0392b;")
        choose.addWidget(self.disk_label)
        self.dont_ask = QCheckBox(tr("Do not ask again"))
        self.dont_ask.setVisible(not index_absent)     # while the index is missing the window always shows
        choose.addWidget(self.dont_ask)
        lay.addWidget(self.choose_box)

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
        self.btn_from_file = self._link(FROM_FILE, tr("No internet on this computer? Install from file..."), links)
        # The databases one by one, in this window (2026-12-07): the Data Manager it used to open
        # was more than a list of tickboxes, and closing it left the first run.
        self.databases_open = False
        self.btn_one_by_one = self._action('one by one', '', self.toggle_databases, links)
        self.btn_one_by_one.setFlat(True)
        self.btn_one_by_one.setCursor(Qt.CursorShape.PointingHandCursor)
        self.btn_one_by_one.setStyleSheet("QPushButton { border: none; padding: 0; color: palette(link); }"
                                          "QPushButton:hover { text-decoration: underline; }")
        links.setAlignment(self.btn_one_by_one, Qt.AlignmentFlag.AlignLeft)
        foot.addLayout(links)
        foot.addStretch(1)
        self.btn_build = self._action(BUILD, tr("Build from Transcriptions.txt"), self.build_here, foot)
        self.btn_retry = QPushButton(tr("Try again"))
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

    def _button(self, choice: str, text: str, row) -> QPushButton:
        b = QPushButton(text)
        b.setObjectName(choice)
        b.clicked.connect(lambda _=False, c=choice: self.answer(c))
        row.addWidget(b)
        return b

    def _link(self, choice: str, text: str, column) -> QPushButton:
        b = (self._action(choice, text, self.choose_files, column) if choice == FROM_FILE
             else self._button(choice, text, column))
        b.setFlat(True)
        b.setCursor(Qt.CursorShape.PointingHandCursor)
        b.setStyleSheet("QPushButton { border: none; padding: 0; color: palette(link); }"
                        "QPushButton:hover { text-decoration: underline; }")
        column.setAlignment(b, Qt.AlignmentFlag.AlignLeft)
        return b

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
            self.items, self.not_offered = offered_items(result, self.index_absent, self.data_dir)
        else:
            self.items, self.not_offered = [], []
        self._fill_items()
        self.refresh()

    def _fill_items(self):
        self.ways = {}
        self.radio_download = self.radio_build = None
        self.way_group = QButtonGroup(self)       # the ways' radio buttons sit in frames of their own
        while self.items_layout.count():
            w = self.items_layout.takeAt(0).widget()
            if w is not None:
                w.deleteLater()
        self._databases = [it.name for it in self.items if it.kind == dc.SQLITE and it.recommended]
        rest = [it.name for it in self.items
                if it.kind != dc.INDEX and it.name not in self._databases and it.name != dc.CORPUS_NAME]
        index = self._item(INDEX_NAME) is not None
        build = self.build_offered()
        download = ([INDEX_NAME] if index else []) + ([DATABASES] if self._databases else []) + rest
        if not build and self._item(dc.CORPUS_NAME) is not None:
            download.append(dc.CORPUS_NAME)
        ways = [(WAY_DOWNLOAD, download)]
        if build:
            ways.append((WAY_BUILD, [dc.CORPUS_NAME] + ([DATABASES] if self._databases else []) + rest))
        ways = [(way, keys) for way, keys in ways if keys]
        if self.way not in dict(ways):
            self.way = WAY_DOWNLOAD
        for way, keys in ways:
            self.ways[way] = self._way(way, keys, choose=len(ways) > 1, titled=index)
            self.items_layout.addWidget(self.ways[way].frame)

    def _way(self, way: str, keys: List[str], choose: bool, titled: bool) -> Way:
        frame = QFrame()
        frame.setObjectName(f"way_{way}")
        v = QVBoxLayout(frame)
        v.setContentsMargins(14, 10, 14, 10)
        v.setSpacing(4)
        title = (tr("Slow connection? Build the index on this computer") if way == WAY_BUILD
                 else tr("Download the index and the research data (recommended)"))
        radio = None
        if choose:
            radio = QRadioButton(title)
            radio.setObjectName(f"index:{way}")
            radio.setChecked(way == self.way)
            font = radio.font()
            font.setBold(True)
            radio.setFont(font)
            radio.toggled.connect(lambda on, chosen=way: self.choose_way(chosen) if on else None)
            self.way_group.addButton(radio)
            v.addWidget(radio)
            if way == WAY_DOWNLOAD:
                self.radio_download = radio
            else:
                self.radio_build = radio
        elif titled:
            label = QLabel(title)
            font = label.font()
            font.setBold(True)
            label.setFont(font)
            v.addWidget(label)
        indent = 24 if choose else 0
        line = QLabel()
        line.setObjectName(f"line:{way}")
        line.setWordWrap(True)
        row = QHBoxLayout()
        row.addSpacing(indent)
        row.addWidget(line, 1)
        v.addLayout(row)
        ticks = QWidget()
        tl = QVBoxLayout(ticks)
        tl.setContentsMargins(indent, 4, 0, 0)
        tl.setSpacing(2)
        result = Way(radio, frame, line, ticks)
        for key in keys:
            names = self._databases if key == DATABASES else [key]
            box = QCheckBox(item_label(key, names))
            box.setObjectName(f"{way}:{key}")
            box.setToolTip("\n".join(f"{tr(dc.spec(n).label)}: {tr(dc.spec(n).powers)}" for n in names))
            needed = key == dc.CORPUS_NAME and way == WAY_BUILD           # the build reads them
            box.setChecked(needed or key in (INDEX_NAME, DATABASES))
            box.setEnabled(not needed)
            size = QLabel(size_text(sum(self._item(n).download for n in names)))
            size.setObjectName(f"size:{way}:{key}")
            line_row = QHBoxLayout()
            line_row.addWidget(box)
            line_row.addStretch(1)
            line_row.addWidget(size)
            tl.addLayout(line_row)
            if key == DATABASES and len(names) > 1:
                result.group = box                    # ticks or unticks them all; partly ticked shows so
                result.children = QWidget()
                cl = QVBoxLayout(result.children)
                cl.setContentsMargins(0, 0, 0, 0)     # the indent is a leading space: margins do not mirror in Hebrew
                cl.setSpacing(2)
                for n in names:
                    child = QCheckBox(tr(dc.spec(n).label))
                    child.setObjectName(f"{way}:{n}")
                    child.setToolTip(tr(dc.spec(n).powers))
                    child.setChecked(True)
                    child.toggled.connect(lambda _on, w=result: self._child_toggled(w))
                    one = QLabel(size_text(self._item(n).download))
                    child_row = QHBoxLayout()
                    child_row.addSpacing(24)
                    child_row.addWidget(child)
                    child_row.addStretch(1)
                    child_row.addWidget(one)
                    cl.addLayout(child_row)
                    result.checks[n] = child
                box.clicked.connect(lambda _on, w=result: self._group_clicked(w))
                tl.addWidget(result.children)
            else:
                box.toggled.connect(lambda _on: self.refresh())
                for n in names:
                    result.checks[n] = box
        v.addWidget(ticks)
        return result

    def _sync_group(self, way: Way):
        """The databases' own tickbox: ticked, unticked, or partly ticked as theirs are."""
        boxes = [way.checks[n] for n in self._databases]
        on = sum(b.isChecked() for b in boxes)
        state = (Qt.CheckState.Checked if on == len(boxes) else Qt.CheckState.Unchecked if not on
                 else Qt.CheckState.PartiallyChecked)
        way.group.blockSignals(True)
        way.group.setCheckState(state)
        way.group.blockSignals(False)

    def _group_clicked(self, way: Way):
        """All of them in, or (when all were in) all out."""
        boxes = [way.checks[n] for n in self._databases]
        target = not all(b.isChecked() for b in boxes)
        for b in boxes:
            b.blockSignals(True)
            b.setChecked(target)
            b.blockSignals(False)
        self._sync_group(way)
        self.refresh()

    def _child_toggled(self, way: Way):
        self._sync_group(way)
        self.refresh()

    def toggle_databases(self):
        """"Choose the databases one by one": their own tickboxes under the databases' line."""
        self.databases_open = not self.databases_open
        self.refresh()

    def choose_way(self, way: str):
        self.way = way
        self.refresh()

    def _item(self, name: str) -> Optional[Item]:
        return next((it for it in self.items if it.name == name), None)

    def build_offered(self) -> bool:
        """The index is missing, the list offers it and the transcriptions, which are not on this
        computer, and the window can build: the second way, build the index here."""
        return (self.index_absent and self._item(INDEX_NAME) is not None
                and self._item(dc.CORPUS_NAME) is not None and not data_manager.corpus_available()
                and callable(getattr(self.win, 'run_indexing', None)))

    @property
    def checks(self) -> Dict[str, QCheckBox]:
        """The chosen way's tickboxes, by item."""
        way = self.ways.get(self.way)
        return way.checks if way is not None else {}

    def building(self) -> bool:
        """"Build the index on this computer" is the chosen way."""
        return self.way == WAY_BUILD and WAY_BUILD in self.ways

    def selected(self) -> List[str]:
        """What Download installs: the chosen way's ticked items."""
        checks = self.checks
        return [it.name for it in self.items if it.name in checks and checks[it.name].isChecked()]

    def _chosen_in(self, way: str) -> List[Item]:
        """What a way's totals and the disk check count: its ticked items, and for "build here" the
        index the build writes (nothing to download, its size on disk)."""
        w = self.ways[way]
        items = [it for it in self.items if it.name in w.checks and w.checks[it.name].isChecked()]
        index = self._item(INDEX_NAME)
        if way == WAY_BUILD and index is not None:
            items.append(Item(index.name, index.kind, index.recommended, 0, index.disk))
        return items

    def selected_items(self) -> List[Item]:
        return self._chosen_in(self.way) if self.way in self.ways else []

    def disk_problem(self) -> str:
        return disk_problem(self.selected_items(), self.data_dir, self.index_dir, self._volume)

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

    def _show_stage(self):
        stage = self.stage
        choosing = stage == CHOOSE
        self.choose_box.setVisible(choosing)
        self.progress_box.setVisible(stage == DOWNLOADING)
        self.finished_box.setVisible(stage == FINISHED)
        self.language_box.setVisible(choosing)
        self.subtitle.setVisible(choosing)
        self.btn_cancel.setVisible(stage == DOWNLOADING)
        self.btn_hide.setVisible(stage == DOWNLOADING)
        self.btn_restart_later.setVisible(stage == FINISHED and self.needs_restart)
        self.btn_restart.setVisible(stage == FINISHED and self.needs_restart)
        self.btn_close.setVisible(stage == FINISHED and not self.needs_restart)
        for b in (self.btn_download, self.btn_one_by_one, self.btn_from_file, self.btn_build, self.btn_retry,
                  self.btn_later):
            b.setVisible(choosing)
        if not choosing:
            return
        result = self.list_result
        verified = result is not None and result.status == data_manifest.VERIFIED
        failed = result is not None and not verified
        chosen = self.selected_items() if verified else []
        download = sum(it.download for it in chosen)
        problem = self.disk_problem() if chosen else ''
        if result is None:
            self.status.setText(data_manager.banner_text(None))
        elif failed:
            self.status.setText(data_manager.banner_text(result))
        else:
            self.status.setText(tr("The update list offers none of the missing data now."))
        self.status.setVisible(not (verified and self.ways))
        self.items_box.setVisible(verified and bool(self.ways))
        for name, way in self.ways.items():
            on = name == self.way
            way.ticks.setVisible(on)
            way.frame.setStyleSheet(f"QFrame#{way.frame.objectName()} {{ border: "
                                    f"{'2px solid palette(highlight)' if on else '1px solid palette(mid)'}; "
                                    "border-radius: 8px; }")
            items = self._chosen_in(name)
            way.line.setText(size_line(sum(it.download for it in items), sum(it.disk for it in items),
                                       build=name == WAY_BUILD))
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
        way = self.ways.get(self.way)
        grouped = verified and way is not None and way.group is not None
        self.btn_one_by_one.setVisible(grouped)
        self.btn_one_by_one.setText(tr("Hide the list of databases") if self.databases_open
                                    else tr("Choose the databases one by one"))
        for each in self.ways.values():
            if each.children is not None:
                each.children.setVisible(self.databases_open)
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

    def choose_files(self):
        """"Install from file...": the file picker over the window; it closes only once files
        are chosen (a cancelled picker leaves the window as it was)."""
        paths = PICK_FILES(self)
        if not paths:
            return
        self.picked = list(paths)
        self.answer(FROM_FILE)

    def build_here(self):
        """"Build from Transcriptions.txt": the window's build, which asks first; the window
        closes only once the build has started."""
        run = getattr(self.win, 'run_indexing', None)
        if not callable(run):
            return
        run()
        running = getattr(self.win, '_index_build_running', None)
        if callable(running) and not running():
            return                            # "Start indexing?" was answered No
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
        build = self.building() and dc.CORPUS_NAME in job.installed and not job.cancelled
        declined = False
        if build and callable(getattr(self.win, 'run_indexing', None)):
            logger.info("First run: the transcriptions are in; building the search index here")
            self.win.run_indexing()                   # asks first ("Start indexing?")
            running = getattr(self.win, '_index_build_running', None)
            if callable(running) and not running():
                build, declined = False, True
                logger.info("First run: the build was not started")
        heading, text, then, restart = finished_texts(job, build, declined)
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


def finished_texts(job: 'FirstRunInstall', build: bool, declined: bool = False) -> Tuple[str, str, str, bool]:
    """``(heading, text, what comes next, offer a restart)`` for the window's last stage.
    ``build``: the index is being built here; ``declined``: it was to be, and the build was not
    started."""
    databases = any(dc.spec(n).kind == dc.SQLITE for n in job.installed if n in job.was_missing)
    at_start = tr("Catalog mode, the PGP tags list and the title translations start working after a restart.")
    if job.cancelled:
        return (tr("The download was cancelled"),
                tr("What was already installed stays in use. The rest can be downloaded from Settings › Manage "
                   "data, or at the next start."), '', databases)
    if job.failed:
        lines = "\n".join(f"{part_label(name)}: {reason}" for name, reason in job.failed)
        then = tr("You can try again from Settings › Manage data.")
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
                                (at_start if databases else '')) if t)
    then = tr("Later updates are offered at startup, and Settings › Manage data shows everything that is "
              "installed.")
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
        self.pending = set()
        self.installed: List[str] = []
        self.failed: List[Tuple[str, str]] = []
        self.cancelled = False
        self.total = sum(self.offers[n].download_bytes for n in self.names)
        # What had no file when Download was clicked: only a database among these asks for a restart
        self.was_missing = {n for n in self.names if dc.spec(n).kind == dc.INDEX or dc.missing(n, data_dir)}
        self._clock = clock or time.monotonic
        self._samples = deque()
        self._starting = False

    def start(self) -> bool:
        """Start both parts; False when neither could start (``failed`` says why)."""
        self._starting = True
        updates, index_offer = [], None
        for name in self.names:
            s, offer = dc.spec(name), self.offers[name]
            if s.kind == dc.INDEX:
                index_offer = offer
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
        self._starting = False
        self._sample()
        if self.pending:
            return True
        return False

    def cancel(self):
        self.cancelled = True
        for part in (self.run, self.download):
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
        if dc.spec(name).kind == dc.INDEX:
            stage = getattr(self.download, 'stage', '')
            if stage == index_download.DOWNLOAD:
                return min(int(getattr(self.download, 'done', 0) or 0), full)
            return full if stage in (index_download.UNPACK, index_download.CHECK) else 0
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
        if dc.spec(name).kind == dc.INDEX:
            dl = self.download
            stage = getattr(dl, 'stage', '')
            if stage == index_download.DOWNLOAD and getattr(dl, 'total', 0):
                return tr("Downloading: {amount}").format(amount=amount_text(dl.done, dl.total))
            return {index_download.UNPACK: tr("Unpacking"),
                    index_download.CHECK: tr("Checking")}.get(stage, tr("Waiting"))
        item = self._run_item(name)
        if item is not None and item.state == data_update.DOWNLOADING and item.total:
            return tr("Downloading: {amount}").format(amount=amount_text(item.done, item.total))
        return {data_update.DOWNLOADING: tr("Downloading"), data_update.VERIFYING: tr("Verifying")}.get(
            getattr(item, 'state', ''), tr("Waiting"))

    def parts(self) -> List[Tuple[str, str, str]]:
        """``(key, words, state)`` for each line: the index, the recommended databases together,
        then each other item."""
        databases = [n for n in self.names if dc.spec(n).kind == dc.SQLITE and dc.spec(n).recommended]
        lines = []
        if INDEX_NAME in self.names:
            lines.append((INDEX_NAME, part_label(INDEX_NAME), self._state(INDEX_NAME)))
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
            if name != INDEX_NAME and name not in databases:
                lines.append((name, part_label(name), self._state(name)))
        return lines


def _run_modal(box: FirstRunDialog) -> None:
    box.start_list()
    box.exec()


def offer_setup(win, *, data_dir: Optional[str] = None, index_dir: Optional[str] = None,
                run_box: Optional[Callable[[FirstRunDialog], None]] = None, volume: Callable = None,
                packs_dir: Optional[str] = None, run_packs: Optional[Callable] = None) -> Optional[str]:
    """At startup: the pack files beside the program, then the first-run window, when the index or
    a recommended database is missing (see the module docstring). Returns the answer (None when
    nothing was shown; ``PACKS`` when the pack files beside the program left nothing missing).
    ``run_box`` / ``run_packs`` show the window / the pack window and return when the choice is
    made (tests replace them); ``packs_dir`` is the folder Setup copies pack files into."""
    index_absent, absent = missing_now(data_dir, index_dir)
    if not index_absent and not absent:
        return None
    if index_absent:
        index_download.mark_no_index(win)
        if WHATS_NEW_KEY not in load_app_config():
            dismiss = getattr(win, 'on_whats_new_dismissed', None)
            if callable(dismiss):
                dismiss()            # a new installation: no What's New bar as well (see the docstring)
                logger.info("First run: a new installation; the What's New bar is not shown")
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
    """Do what the window's answer asks."""
    choice = box.choice or LATER
    if not box.index_absent and box.dont_ask.isChecked():
        save_app_config({DECLINED_KEY: True})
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
    if box.building():
        logger.info("First run: the search index is built here once the transcriptions are in")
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
    database that was missing is installed (the index is swapped in while the app runs; it needs no
    restart)."""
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
