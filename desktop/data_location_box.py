# -*- coding: utf-8 -*-
"""The "Where the data is kept" box, first in Settings, Data & Index: the folder, how much the data
uses and how much its drive has free, Open folder, and "Move to another drive..."
(desktop/data_move_ask.py) with what moves and what stays.

* :func:`where` is what the box shows: the data folder (``data_location.root()``), and the index
  folder when that is not ``<root>\\Index`` (``GENIZAH_INDEX_DIR``, a portable copy, or the
  folder earlier versions used), with ``Config.INDEX_DIR_SOURCE``.
* :func:`fill` adds the box's widgets to a layout and returns a :class:`DataLocationBox`;
  ``refresh()`` reads the drive's free space at once and counts what the data uses on a worker
  thread (``data_location.entries_size`` over ``owned_entries``), each time Settings opens.
* The move's button and its two lines show only when a move can be asked for
  (``data_move_ask.can_ask``: the pointer in use and the base lock held), checked each time too.

Paths, sizes and drives sit in left-to-right isolates in Hebrew (``desktop.data_wording.ltr``).
"""
from __future__ import annotations

import os
import shutil
import threading
from dataclasses import dataclass
from typing import Callable, Optional

from PyQt6.QtCore import QObject, Qt, QUrl, pyqtSignal
from PyQt6.QtGui import QDesktopServices
from PyQt6.QtWidgets import QHBoxLayout, QLabel, QLineEdit, QPushButton

from genizah_core import Config, get_logger, tr
from desktop import data_move_ask
from desktop.data_wording import ltr, size_text
from shared import data_location

logger = get_logger(__name__)


@dataclass(frozen=True)
class Where:
    """The data folder, and the index folder with what decided it when it is elsewhere."""

    folder: str
    index_folder: Optional[str] = None     # None: it is <folder>\Index
    source: str = ""                       # Config.INDEX_DIR_SOURCE, when index_folder is set


def _same(a: str, b: str) -> bool:
    return os.path.normcase(os.path.abspath(a)) == os.path.normcase(os.path.abspath(b))


def where(config=Config) -> Where:
    """What the box shows, from ``Config`` as it was resolved at start."""
    folder = data_location.root()
    index = config.INDEX_DIR
    if _same(index, os.path.join(folder, "Index")):
        return Where(folder)
    return Where(folder, index, getattr(config, "INDEX_DIR_SOURCE", ""))


def note_text(place: Where) -> str:
    """Where the index folder is, and why, when it is not in the data folder; "" when it is."""
    if place.index_folder is None:
        return ""
    text = tr("Indexes, settings and lists are kept in {folder}.").format(folder=ltr(place.index_folder))
    if place.source == "GENIZAH_INDEX_DIR":
        reason = tr("Set by {name}.").format(name=ltr("GENIZAH_INDEX_DIR"))
    elif place.source == "portable":
        reason = tr("This copy keeps them beside the program.")
    elif place.source == "legacy":
        reason = tr("Earlier versions kept them there.")
    else:
        reason = ""
    return f"{text} {reason}" if reason else text


def drive_of(folder: str) -> str:
    """The drive ``folder`` is on: ``D:``, a network share's ``\\\\server\\share``, or (not on
    Windows) the mount point."""
    folder = os.path.abspath(folder)
    drive = os.path.splitdrive(folder)[0]
    if drive:
        return drive
    while not os.path.ismount(folder):
        parent = os.path.dirname(folder)
        if parent == folder:
            break
        folder = parent
    return folder


def free_bytes(folder: str) -> Optional[int]:
    """The free space on ``folder``'s drive, or ``None`` when it cannot be read."""
    try:
        return shutil.disk_usage(folder).free
    except OSError:
        return None


def usage_text(used: Optional[int], free: Optional[int], drive: str) -> str:
    """"Uses 12.3 GB. Drive D: has 80.0 GB free.", each half only when it is known."""
    def amount(n: int) -> str:
        return size_text(n) or ltr("0.0 MB")

    if used is not None and free is not None:
        return tr("Uses {size}. Drive {drive} has {free} free.").format(
            size=amount(used), drive=ltr(drive), free=amount(free))
    if free is not None:
        return tr("Drive {drive} has {free} free.").format(drive=ltr(drive), free=amount(free))
    if used is not None:
        return tr("Uses {size}.").format(size=amount(used))
    return ""


def count_used(config=Config) -> int:
    """The bytes the data set uses: every folder it owns (``owned_entries``)."""
    return data_location.entries_size(data_location.owned_entries(config.INDEX_DIR))


def open_folder(folder: str) -> bool:
    """Show ``folder`` in the file manager."""
    if not QDesktopServices.openUrl(QUrl.fromLocalFile(folder)):
        logger.warning("Could not open %s", folder)
        return False
    return True


class _Bridge(QObject):
    """Carries the worker's count to the UI thread."""
    counted = pyqtSignal(object)           # the bytes; None when the count failed


class DataLocationBox:
    """The box's widgets, and ``refresh()``, which Settings calls each time it opens."""

    def __init__(self, layout, parent=None, *, muted: str = "gray",
                 place: Optional[Where] = None, count: Optional[Callable[[], int]] = None,
                 opener: Optional[Callable[[str], bool]] = None, move: Optional[Callable[[], object]] = None,
                 can_move: Optional[Callable[[], bool]] = None):
        self._count = count or count_used
        self._open = opener or open_folder
        self._move = move
        self._can_move = can_move or data_move_ask.can_ask
        self.place = place or where()
        self._free: Optional[int] = None
        self._used: Optional[int] = None
        self._counting = False

        row = QHBoxLayout()
        self.path = QLineEdit(self.place.folder, parent)
        self.path.setObjectName("data_location_path")
        self.path.setReadOnly(True)
        # A path reads left to right in a Hebrew window too.
        self.path.setLayoutDirection(Qt.LayoutDirection.LeftToRight)
        self.path.setAlignment(Qt.AlignmentFlag.AlignLeft)
        self.path.setCursorPosition(0)
        row.addWidget(self.path, 1)
        self.open_button = QPushButton(tr("Open folder"), parent)
        self.open_button.setObjectName("data_location_open")
        self.open_button.clicked.connect(lambda: self._open(self.place.folder))
        row.addWidget(self.open_button)
        layout.addLayout(row)

        self.usage = QLabel("", parent)
        self.usage.setObjectName("data_location_usage")
        self.usage.setWordWrap(True)
        layout.addWidget(self.usage)

        self.note = QLabel(note_text(self.place), parent)
        self.note.setObjectName("data_location_note")
        self.note.setWordWrap(True)
        self.note.setStyleSheet(f"color: {muted};")
        self.note.setVisible(bool(self.note.text()))
        layout.addWidget(self.note)

        move_row = QHBoxLayout()
        self.move_button = QPushButton(tr("Move to another drive..."), parent)
        self.move_button.setObjectName("data_location_move")
        self.move_button.clicked.connect(self._ask_move)
        move_row.addWidget(self.move_button)
        self.together = QLabel(data_move_ask.together_text(), parent)
        self.together.setWordWrap(True)
        move_row.addWidget(self.together, 1)
        layout.addLayout(move_row)
        self.stays = QLabel(data_move_ask.stays_text(), parent)
        self.stays.setObjectName("data_location_stays")
        self.stays.setWordWrap(True)
        self.stays.setStyleSheet(f"color: {muted};")
        layout.addWidget(self.stays)
        self._show_move()

        self._bridge = _Bridge(parent)
        self._bridge.counted.connect(self._counted)

    def _show(self):
        self.usage.setText(usage_text(self._used, self._free, drive_of(self.place.folder)))

    def _ask_move(self):
        """The move's questions; the button stays off while they run (a second click waits)."""
        if self._move is None:
            return
        self.move_button.setEnabled(False)
        try:
            self._move()
        finally:
            self.move_button.setEnabled(True)

    def _show_move(self):
        """The move's button and lines, when a move can be asked for."""
        shown = self._move is not None and self._can_move()
        for widget in (self.move_button, self.together, self.stays):
            widget.setVisible(shown)

    def refresh(self):
        """The drive's free space now; what the data uses, counted on a worker thread. A count
        already under way is not started again: its answer is the one shown."""
        self._free = free_bytes(self.place.folder)
        self._show()
        self._show_move()
        if self._counting:
            return
        self._counting = True
        count, bridge = self._count, self._bridge

        def work():
            try:
                used = count()
            except Exception:
                logger.warning("Counting the data folder's size failed", exc_info=True)
                used = None
            try:
                bridge.counted.emit(used)
            except RuntimeError:
                logger.debug("Settings closed before the data folder was counted")

        threading.Thread(target=work, name="data-location-size", daemon=True).start()

    def _counted(self, used):
        self._counting = False
        self._used = used
        self._show()


def fill(layout, parent=None, *, muted: str = "gray", move: Optional[Callable[[], object]] = None) -> DataLocationBox:
    """Add the box's widgets to ``layout`` (the framed box's own) and return them. ``move``:
    what "Move to another drive..." does (Settings asks for the move)."""
    return DataLocationBox(layout, parent, muted=muted, move=move)
