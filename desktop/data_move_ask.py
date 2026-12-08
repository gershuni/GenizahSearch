# -*- coding: utf-8 -*-
"""Asking for a move of the research data, from Settings (plan section 3.9 item 2, boards 3 and 6).

:func:`ask` is "Move to another drive..." in the "Where the data is kept" box:

1. the folder, picked in Windows' own dialog, and its checks (desktop/data_location_pick.py), run
   off the UI thread because they walk the data;
2. a refusal says why and offers another folder; a warning (a removable drive, exFAT) can be
   accepted;
3. what is already there (section 3.7, step 4): an older copy of this data set can be used as it
   is, or deleted before the move (after its own confirmation); other data can only be used, never
   deleted;
4. room and path length, now that the older copy's room is known;
5. the confirmation (board 6): the size, both folders, the drive's free space, and the box that
   deletes the old copy once the new one is checked (ticked); Change... picks again. The
   first-run window's Change... before anything is downloaded skips it (``quiet``): there the
   user is choosing a folder, not moving data.

The answer is kept in memory and the program closes for a restart, as the language change does.
Nothing is written while the program runs. :func:`write_asked`, in ``__main__`` after the event
loop and the session save, writes the move's journal (``desktop/data_move.py``), or the pointer
for a folder used as it is, under the base lock the start gate holds, and only if the restart
still stands: a close the user cancelled cancels the move too
(``single_instance.restart_generation``). The move itself runs at the next start, in the gate.

A move is asked for only while the pointer is in use and the gate holds the base lock
(:func:`can_ask`), and only when the program can restart itself.

:func:`space_warning` and :func:`add_offer` are the same question from a "Not enough disk space"
message (section 3.9 item 3, board 9): about a folder that moves with the data, the message says
the data can go to a drive with more room, names the fixed drive with the most, and offers "Move
the data to another drive...", which runs :func:`ask`.

Paths, sizes and drives sit in left-to-right isolates in Hebrew (``desktop.data_wording.ltr``).
"""
from __future__ import annotations

import logging
import ntpath
import os
import tempfile
import threading
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Callable, Optional, Sequence, Tuple

from PyQt6.QtCore import QEventLoop, QObject, Qt, QTimer, pyqtSignal
from PyQt6.QtWidgets import (QAbstractButton, QCheckBox, QDialog, QFileDialog, QHBoxLayout, QLabel, QMessageBox,
                             QProgressDialog, QPushButton, QVBoxLayout)

import genizah_core
from desktop import data_location_gate as gate
from desktop import data_location_pick as pick
from desktop import data_move as dm
from desktop import single_instance as si
from desktop.data_wording import ltr, size_text
from genizah_core import tr
from shared import data_location as dl
from shared import data_state
from shared.config import Config

logger = logging.getLogger("genizah." + __name__)

# The answers to the questions.
GO_ON = "go_on"                      # accept a warning; in the confirmation, move
CHOOSE = "choose"                    # pick another folder
CANCEL = "cancel"
USE_FOUND = "use_found"              # use what is already in the folder, as it is
DELETE_THEN_MOVE = "delete_then_move"

#: The check's window shows only once the check has taken this long (ms).
CHECK_WINDOW_AFTER_MS = 500

# What :func:`ask` ended with.
MOVE_ASKED = "move_asked"            # the journal is written at exit
SWITCH_ASKED = "switch_asked"        # the pointer is written at exit
CANCELLED = "cancelled"              # nothing is written


def _title() -> str:
    return tr("Move the research data")


def _drive(folder: str) -> str:
    """The drive ``folder`` is on: ``D:``, or (not on Windows) its mount point."""
    drive = ntpath.splitdrive(folder)[0]
    if drive:
        return drive
    from desktop.data_location_box import drive_of  # noqa: PLC0415 (the box imports this module)
    return drive_of(folder)


def _size(n: int) -> str:
    return size_text(n) or ltr("0.0 MB")


# --------------------------------------------------------------------------- the box's lines

def together_text() -> str:
    return tr("The indexes, databases, settings, lists and My Library move together.")


def stays_text(home_folder: Optional[str] = None, temp_folder: Optional[str] = None) -> str:
    """Where login details (the profile folder) and downloaded program updates (the temporary
    folder) stay; both drives when they differ."""
    home = _drive(home_folder if home_folder is not None else str(Path.home()))
    temp = _drive(temp_folder if temp_folder is not None else tempfile.gettempdir())
    if home.casefold() == temp.casefold():
        return tr("Login details and downloaded program updates are not moved: they stay on drive {drive}."
                  ).format(drive=ltr(home))
    return tr("Login details and downloaded program updates are not moved: they stay on drives {drive} "
              "and {other}.").format(drive=ltr(home), other=ltr(temp))


# --------------------------------------------------------------------------- what is asked

@dataclass(frozen=True)
class Summary:
    """What the confirmation shows: the data's folder and size, where it goes, and the free
    space there (``None`` when it cannot be read)."""

    from_root: str
    to: str
    size: int
    free: Optional[int]


@dataclass(frozen=True)
class _Asked:
    """A move (``journal``) or a folder used as it is (``folder``, ``marker``), kept until exit,
    with the restart it waits for."""

    generation: int
    journal: Optional[dm.Journal] = None
    folder: str = ""
    marker: Optional[dl.Marker] = None
    unprotected: bool = False


_asked: Optional[_Asked] = None


def asked() -> Optional[_Asked]:
    """What is waiting for the exit, if anything."""
    return _asked


def forget_asked() -> None:
    global _asked
    _asked = None


def can_ask() -> bool:
    """Whether a move can be asked for: the pointer is in use (not ``GENIZAH_INDEX_DIR`` or a
    portable copy) and the start gate holds the base lock."""
    opened = gate.opened()
    return dl.pointer_enabled() and opened is not None and opened.base_lock is not None


# --------------------------------------------------------------------------- the questions

class _Bridge(QObject):
    done = pyqtSignal()


class Asking:
    """The questions on screen. Tests replace them."""

    def pick(self, parent) -> str:
        return QFileDialog.getExistingDirectory(parent, tr("Choose where to keep the research data"))

    #: Whether the last check's window was shown (it took more than ``CHECK_WINDOW_AFTER_MS``).
    check_window_shown = False

    def run_check(self, parent, work: Callable[[], pick.Check]) -> pick.Check:
        """``work`` (the folder checks, which walk the data) on a worker thread. Its window shows
        once the check has taken ``CHECK_WINDOW_AFTER_MS`` (a busy QProgressDialog never shows
        itself). Until the check ends no click or key is handled (they wait), so nothing else
        starts meanwhile. An error in ``work`` is raised here."""
        result = {}
        loop = QEventLoop()
        bridge = _Bridge()
        bridge.done.connect(loop.quit)
        self.check_window_shown = False

        def target():
            try:
                result["check"] = work()
            except BaseException as e:          # raised again on the UI thread
                result["error"] = e
            bridge.done.emit()

        window = QProgressDialog(tr("Checking the folder..."), "", 0, 0, parent)
        window.setWindowTitle(_title())
        window.setCancelButton(None)
        window.setWindowModality(Qt.WindowModality.ApplicationModal)

        def show():
            self.check_window_shown = True
            window.show()

        timer = QTimer()
        timer.setSingleShot(True)
        timer.timeout.connect(show)
        timer.start(CHECK_WINDOW_AFTER_MS)
        threading.Thread(target=target, name="data-move-check", daemon=True).start()
        loop.exec(QEventLoop.ProcessEventsFlag.ExcludeUserInputEvents)
        timer.stop()
        window.close()
        window.deleteLater()
        if "error" in result:
            raise result["error"]
        return result["check"]

    def _choose(self, parent, text: str, answers: Sequence[Tuple[str, str]], icon=QMessageBox.Icon.Warning) -> str:
        """A question with ``answers`` (answer, its button's label); the first is the default."""
        box = QMessageBox(parent)
        box.setIcon(icon)
        box.setWindowTitle(_title())
        box.setText(text)
        buttons = {}
        for answer, text_ in answers:
            role = (QMessageBox.ButtonRole.RejectRole if answer == CANCEL
                    else QMessageBox.ButtonRole.AcceptRole if answer in (GO_ON, USE_FOUND)
                    else QMessageBox.ButtonRole.ActionRole)
            buttons[box.addButton(text_, role)] = answer
        box.setDefaultButton(next(iter(buttons)))
        box.setEscapeButton(next(b for b, a in buttons.items() if a == CANCEL))
        box.exec()
        return buttons.get(box.clickedButton(), CANCEL)

    def refused(self, parent, check: pick.Check) -> str:
        return self._choose(parent, "\n\n".join(p.text for p in check.refused),
                            [(CHOOSE, tr("Choose another folder...")), (CANCEL, tr("Cancel"))])

    def warned(self, parent, check: pick.Check) -> str:
        return self._choose(parent, "\n\n".join(p.text for p in check.warnings),
                            [(GO_ON, tr("Use this drive")), (CHOOSE, tr("Choose another folder...")),
                             (CANCEL, tr("Cancel"))])

    def found(self, parent, check: pick.Check, answers: Sequence[str]) -> str:
        return self._choose(parent, found_text(check), [(a, found_label(check, a)) for a in answers],
                            icon=QMessageBox.Icon.Question)

    def confirm_delete_found(self, parent, check: pick.Check) -> bool:
        answer = self._choose(parent, delete_found_text(check),
                              [(DELETE_THEN_MOVE, tr("Delete it, then move")), (CANCEL, tr("Cancel"))])
        return answer == DELETE_THEN_MOVE

    def confirm(self, parent, summary: Summary) -> Tuple[str, bool]:
        """Board 6: ``(GO_ON, CHOOSE or CANCEL, whether to delete the old copy)``."""
        window = ConfirmWindow(summary, parent)
        window.exec()
        return window.answer, window.delete_box.isChecked()

    def warn_space(self, parent, title: str, text: str, offer: bool) -> str:
        """A "Not enough disk space" warning (board 9): OK, and with ``offer`` "Move the data to
        another drive..." beside it (MOVE_DATA). Without the offer, the plain warning."""
        if not offer:
            QMessageBox.warning(parent, title, text)
            return CANCEL
        box = QMessageBox(parent)
        box.setIcon(QMessageBox.Icon.Warning)
        box.setWindowTitle(title)
        box.setText(text)
        move = box.addButton(move_label(), QMessageBox.ButtonRole.ActionRole)
        ok = box.addButton(tr("OK"), QMessageBox.ButtonRole.AcceptRole)
        box.setDefaultButton(ok)
        box.setEscapeButton(ok)
        box.exec()
        return MOVE_DATA if box.clickedButton() is move else CANCEL

    def tell(self, parent, title: str, text: str) -> None:
        box = QMessageBox(parent)
        box.setIcon(QMessageBox.Icon.Warning)
        box.setWindowTitle(title)
        box.setText(text)
        box.setStandardButtons(QMessageBox.StandardButton.Ok)
        box.button(QMessageBox.StandardButton.Ok).setText(tr("OK"))
        box.exec()


def found_text(check: pick.Check) -> str:
    marker, folder = check.marker, ltr(check.folder)
    date, size = ltr(gate.date_text(marker.created)), _size(check.found_size)
    if check.found == pick.OLDER_COPY:
        return tr("{folder} already holds an older copy of your research data, from {date} ({size}). Lists and "
                  "puzzles saved only in the copy you use now are not in it.").format(
                      folder=folder, date=date, size=size) + "\n\n" + tr(
            "Use it as it is (the copy you use now stays where it is), or delete it and move your data "
            "there, or choose another folder.")
    return tr("{folder} already holds other research data, from {date} ({size}). Two sets of data are never "
              "merged.").format(folder=folder, date=date, size=size) + "\n\n" + tr(
        "Use that data instead of yours (yours stays in {current}), or choose another folder.").format(
            current=ltr(dl.root()))


def found_label(check: pick.Check, answer: str) -> str:
    if answer == USE_FOUND:
        return tr("Use this older copy") if check.found == pick.OLDER_COPY else tr("Use the data already there")
    return {DELETE_THEN_MOVE: tr("Delete the older copy, then move"), CHOOSE: tr("Choose another folder..."),
            CANCEL: tr("Cancel")}[answer]


def delete_found_text(check: pick.Check) -> str:
    return tr("Delete the older copy of your research data in {folder}, from {date} ({size})? Lists and "
              "puzzles saved only in it are lost.").format(
                  folder=ltr(check.folder), date=ltr(gate.date_text(check.marker.created)),
                  size=_size(check.found_size))


class ConfirmWindow(QDialog):
    """Board 6: what the move does, and the box that deletes the old copy (ticked)."""

    def __init__(self, summary: Summary, parent=None):
        super().__init__(parent)
        self.answer = CANCEL
        if genizah_core.CURRENT_LANG == 'he':
            self.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
        self.setWindowTitle(_title())
        self.setModal(True)
        self.setMinimumWidth(520)
        layout = QVBoxLayout(self)
        to_drive, from_drive = ltr(_drive(summary.to)), ltr(_drive(summary.from_root))
        size = _size(summary.size)

        self.heading = QLabel(tr("Move {size} to drive {drive}?").format(size=size, drive=to_drive))
        font = self.heading.font()
        font.setBold(True)
        self.heading.setFont(font)
        layout.addWidget(self.heading)
        self.source = QLabel(tr("From: {folder}").format(folder=ltr(summary.from_root)))
        layout.addWidget(self.source)
        row = QHBoxLayout()
        self.target = QLabel(tr("To: {folder}").format(folder=ltr(summary.to)))
        self.target.setWordWrap(True)
        row.addWidget(self.target, 1)
        self.change_button = QPushButton(tr("Change..."))
        self.change_button.clicked.connect(lambda: self._end(CHOOSE))
        row.addWidget(self.change_button)
        layout.addLayout(row)
        self.free = QLabel(tr("Drive {drive} has {free} free.").format(drive=to_drive, free=_size(summary.free))
                           if summary.free is not None else "")
        self.free.setVisible(summary.free is not None)
        layout.addWidget(self.free)
        self.what = QLabel(tr("The program closes, moves the data when it starts again, checks the copy, and then "
                              "opens as usual.") + " " + tr(
            "If the move is cancelled or fails, nothing changes: the data stays in {folder}.").format(
                folder=ltr(summary.from_root)))
        self.what.setWordWrap(True)
        layout.addWidget(self.what)
        self.delete_box = QCheckBox(tr("Delete the copy on {drive} once the new one is checked (frees {size} on "
                                       "{drive})").format(drive=from_drive, size=size))
        self.delete_box.setChecked(True)
        layout.addWidget(self.delete_box)

        buttons = QHBoxLayout()
        buttons.addStretch(1)
        self.cancel_button = QPushButton(tr("Cancel"))
        self.cancel_button.clicked.connect(lambda: self._end(CANCEL))
        buttons.addWidget(self.cancel_button)
        self.move_button = QPushButton(tr("Move and restart"))
        self.move_button.setDefault(True)
        self.move_button.clicked.connect(lambda: self._end(GO_ON))
        buttons.addWidget(self.move_button)
        layout.addLayout(buttons)

    def _end(self, answer: str) -> None:
        self.answer = answer
        if answer == GO_ON:
            self.accept()
        else:
            self.reject()

    def texts(self) -> str:
        """What the window says, line by line (its buttons aside)."""
        labels = (self.heading, self.source, self.target, self.free, self.what)
        return "\n".join([w.text() for w in labels if w.text()] + [self.delete_box.text()])


# --------------------------------------------------------------------------- the flow

def restart_program(dialog=None, window=None) -> bool:
    """Close the program for a restart, as the language change does: ask for the restart, close
    ``dialog`` (Settings, whose changes are already saved, or the window that asked), the windows
    it was opened from, the window's Settings when it is open, and the main ``window``, whose
    closeEvent saves the session. Whether the restart still stands once the close has run."""
    si.request_restart()
    settings = getattr(window, 'settings_dialog', None)
    if dialog is not None:
        dialog.accept()
        # The windows the asking one was opened from (the Data Manager under a pack window, Settings
        # under the Data Manager): one left open and modal holds the window's close, which waits
        # for every modal window (Codex, PR 291). Each is closed as the user would close it, so the
        # Data Manager stops its threads; Settings is accepted below.
        parent = dialog.parentWidget() if hasattr(dialog, 'parentWidget') else None
        while parent is not None and parent is not window:
            up = parent.parentWidget()       # read first: the Data Manager, closed, returns to the window
            if isinstance(parent, QDialog) and parent is not settings and parent.isVisible():
                parent.close()
            parent = up
    # A move asked for from a question Settings opened (Build / Rebuild there, a download from the
    # Data Manager it opened): Settings is modal, and the window's close waits for every modal
    # window, so it is closed too (Codex, PR 288).
    if settings is not None and settings is not dialog and settings.isVisible():
        settings.accept()
    if window is not None:
        window.close()
    return si.restart_requested()


def _keep(item: _Asked, restart: Callable[[], bool], ui: Asking, parent, result: str) -> str:
    """Keep ``item`` for the exit and close the program; a close the user cancelled cancels it."""
    global _asked
    if not restart():
        logger.info("The program did not close; the move was not asked for")
        ui.tell(parent, _title(), tr("The program did not close, so the research data was not moved."))
        return CANCELLED
    _asked = replace(item, generation=si.restart_generation())
    logger.info("Asked for at exit: %s", "a move to " + item.journal.to if item.journal else "the folder " + item.folder)
    return result


def ask(parent=None, *, restart: Callable[[], bool], ui: Optional[Asking] = None,
        system: Optional[pick.System] = None, relaunch_possible: Optional[Callable[[], bool]] = None,
        quiet: bool = False) -> str:
    """"Move to another drive...": the questions, then the restart. ``restart`` asks for it and
    closes the program, answering whether it still stands (:func:`restart_program`).
    MOVE_ASKED, SWITCH_ASKED or CANCELLED.

    ``quiet``: the first-run window's Change... before anything is downloaded, when what moves is
    the settings, the log and the lists: a folder is only chosen. No confirmation (the old copy is
    deleted once the new one is checked), and the move is quiet (``Journal.quiet``). A refusal,
    a warning and what is found in the folder are still asked about."""
    ui = ui or Asking()
    forget_asked()
    if not can_ask():
        text = (tr("This copy of the program keeps its data in a folder it was given, so the data cannot be "
                   "moved from here.") if not dl.pointer_enabled() else
                tr("The program cannot change where its research data is kept, because it cannot write to "
                   "{folder}.").format(folder=ltr(dl.base_dir())))
        ui.tell(parent, _title(), text)
        return CANCELLED
    if not (relaunch_possible or si.relaunch_looks_possible)():
        ui.tell(parent, _title(), tr("The program cannot restart itself right now, so it cannot move the "
                                     "research data."))
        return CANCELLED
    root = dl.root()
    current = dl.read_marker(root)
    if not isinstance(current, dl.Marker):
        ui.tell(parent, _title(), tr("The record of the research data in this folder cannot be read."))
        return CANCELLED
    entries = dl.owned_entries(Config.INDEX_DIR)

    while True:
        picked = ui.pick(parent)
        if not picked:
            return CANCELLED
        check = ui.run_check(parent, lambda: pick.check(picked, entries=entries, root=root, current=current,
                                                         system=system))
        if check.refused:
            if ui.refused(parent, check) == CHOOSE:
                continue
            return CANCELLED
        if check.warnings:
            answer = ui.warned(parent, check)
            if answer == CHOOSE:
                continue
            if answer != GO_ON:
                return CANCELLED

        found = None
        if check.found in (pick.OLDER_COPY, pick.OTHER_DATA):
            answers = ((USE_FOUND, DELETE_THEN_MOVE, CHOOSE, CANCEL) if check.found == pick.OLDER_COPY
                       else (USE_FOUND, CHOOSE, CANCEL))
            answer = ui.found(parent, check, answers)
            while answer == DELETE_THEN_MOVE and not ui.confirm_delete_found(parent, check):
                answer = ui.found(parent, check, answers)
            if answer == CHOOSE:
                continue
            if answer == USE_FOUND:
                item = _Asked(0, folder=check.folder, marker=check.marker, unprotected=check.unprotected)
                return _keep(item, restart, ui, parent, SWITCH_ASKED)
            if answer != DELETE_THEN_MOVE:
                return CANCELLED
            found = check.marker

        problems = check.move_problems(delete_found=found is not None)
        if problems:
            if ui.refused(parent, replace(check, refused=problems)) == CHOOSE:
                continue
            return CANCELLED

        if quiet:
            answer, delete_source = GO_ON, True
        else:
            answer, delete_source = ui.confirm(parent, Summary(root, check.folder, check.measured.bytes, check.free))
        if answer == CHOOSE:
            continue
        if answer != GO_ON:
            return CANCELLED
        journal = dm.new_journal(entries=entries, from_root=root, current=current, to=check.folder,
                                 delete_source=delete_source, unprotected=check.unprotected, found=found,
                                 quiet=quiet)
        return _keep(_Asked(0, journal=journal), restart, ui, parent, MOVE_ASKED)


# --------------------------------------------------------------------------- not enough disk space (board 9)
#
# Where the program says there is not enough room for something kept with the data, moving the
# data is a way out: the warning says so, names the fixed drive with the most room, and offers
# "Move the data to another drive...", which runs :func:`ask`.

MOVE_DATA = "move_data"


def move_label() -> str:
    return tr("Move the data to another drive...")


def can_offer(folder: str, system: Optional[pick.System] = None) -> bool:
    """Whether a warning about room in ``folder`` can offer the move: one can be asked for
    (:func:`can_ask`), and ``folder`` is inside the data a move takes, so it moves too."""
    if not can_ask():
        return False
    ci = (system or pick.system()).case_insensitive
    return any(pick.within(folder, e.source, ci) for e in dl.owned_entries(Config.INDEX_DIR))


def roomier_drive(folder: str, system: Optional[pick.System] = None) -> Optional[Tuple[str, int]]:
    """The fixed drive with the most free space, and that space, when it has more than the drive
    ``folder`` is on (so never that drive); ``None`` otherwise."""
    system = system or pick.system()
    here = system.free_bytes(folder)
    best = None
    for root in system.fixed_drives():
        free = system.free_bytes(root)
        if free is not None and (best is None or free > best[1]):
            best = (root, free)
    if best is None or here is None or best[1] <= here:
        return None
    return best


def offer_text(folder: str, system: Optional[pick.System] = None) -> str:
    """The line the warning gains: "Or move the research data to a drive with more room.", with
    the drive that has the most room."""
    line = tr("Or move the research data to a drive with more room.")
    roomier = roomier_drive(folder, system)
    if roomier:
        line += " " + tr("Drive {drive} has {free} free.").format(drive=ltr(_drive(roomier[0])),
                                                                 free=_size(roomier[1]))
    return line


def add_offer(box: QMessageBox, folder: str) -> Optional[QAbstractButton]:
    """In a question of its own that has not enough room in ``folder`` (the index rebuilt in
    place): "Move the data to another drive..." as an action, and the line at the end of the
    box's informative text (its text when it has none). The button, or ``None`` when the move
    cannot be offered."""
    if not can_offer(folder):
        return None
    line = offer_text(folder)
    if box.informativeText():
        box.setInformativeText(box.informativeText() + "\n\n" + line)
    else:
        box.setText(box.text() + "\n\n" + line)
    return box.addButton(move_label(), QMessageBox.ButtonRole.ActionRole)


def space_warning(parent, title: str, text: str, *, folder: str, restart: Callable[[], bool],
                  ui: Optional[Asking] = None, system: Optional[pick.System] = None,
                  relaunch_possible: Optional[Callable[[], bool]] = None) -> str:
    """Warn that ``folder`` has not enough room. When the data, and ``folder`` with it, can be
    moved, the warning offers the move, and choosing it asks for one (:func:`ask`). What
    :func:`ask` ended with; CANCELLED for OK."""
    ui = ui or Asking()
    offer = can_offer(folder, system)
    if offer:
        text = text + "\n\n" + offer_text(folder, system)
    if ui.warn_space(parent, title, text, offer) != MOVE_DATA:
        return CANCELLED
    return ask(parent, restart=restart, ui=ui, system=system, relaunch_possible=relaunch_possible)


# --------------------------------------------------------------------------- at exit

class _Telling(gate.Dialogs):
    """The gate's notices, as one call of ``tell(text)``."""

    def __init__(self, tell: Callable[[str], None]):
        self._tell = tell

    def tell(self, title: str, text: str, warning: bool = True) -> None:
        self._tell(text)


def _tell_at_exit(text: str) -> None:
    box = QMessageBox()
    box.setIcon(QMessageBox.Icon.Warning)
    box.setWindowTitle(_title())
    box.setText(text)
    box.setStandardButtons(QMessageBox.StandardButton.Ok)
    box.button(QMessageBox.StandardButton.Ok).setText(tr("OK"))
    box.exec()


def _inside(path: str, folder: str) -> bool:
    p, f = os.path.normcase(os.path.abspath(path)), os.path.normcase(os.path.abspath(folder))
    return p == f or p.startswith(f.rstrip("\\/") + os.sep)


def _forget_export_folder(journal: dm.Journal) -> None:
    """The folder exports were last saved to, when it is inside the data being moved: it will
    not be there after the move (or holds the old copy), so the next export starts in Documents."""
    folder = genizah_core.load_app_config().get("last_save_folder")
    if folder and any(_inside(folder, place) for place in [journal.from_root] + [e.source for e in journal.entries]):
        genizah_core.save_app_config({"last_save_folder": None})
        logger.info("Forgot the export folder %s: it is inside the data being moved", folder)


def write_asked(opened: Optional[gate.Gate], restart_requested: bool,
                tell: Optional[Callable[[str], None]] = None) -> bool:
    """At exit, after the session is saved: write what :func:`ask` kept (the journal, or the
    pointer after the adoption check), under the base lock ``opened`` holds, if the restart it
    waited for still stands. Whether it was written. What was kept is forgotten either way."""
    item = _asked
    forget_asked()
    if item is None:
        return False
    if not restart_requested or item.generation != si.restart_generation():
        logger.info("The program is not restarting for the move it asked for; nothing is written")
        return False
    base_lock = getattr(opened, "base_lock", None)
    if base_lock is None:
        logger.warning("The base lock is not held; the move asked for is not written")
        return False
    tell = tell or _tell_at_exit
    if item.journal is not None:
        try:
            _forget_export_folder(item.journal)
            dm.write_journal(item.journal)
        except OSError as e:
            logger.error("Could not write the move's journal: %s", e)
            tell(tr("The program could not record the move, so the research data was not moved. Try again."))
            return False
        logger.info("The move %s to %s is asked for", item.journal.move_id, item.journal.to)
        return True
    # Section 3.11: the update-list floor is raised to the outgoing data set's first.
    data_state.seed_base_floor()
    return gate.use_folder(item.folder, item.marker, base_lock, _Telling(tell), unprotected=item.unprotected)
