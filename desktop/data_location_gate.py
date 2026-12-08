# -*- coding: utf-8 -*-
"""The start gate: whether the desktop program may open its research data, and the locks that
keep it the only copy using that data.

``open_data`` runs in ``__main__`` once the QApplication exists and before anything in the data
folder is opened. Before it, shared/config.py and genizah_core open nothing in a data folder
that is not ready (``Config.DATA_LOCATION_STATE``). In order:

1. **The base lock** (``<base>\\location.lock``): one copy per user reads or changes where the
   data is kept. Held by another copy: the "already running" notice.
2. **The pointer and the move journal, read again.** If another copy changed either since this
   process read them at import, the program restarts.
3. **The state** (``shared/data_location.py::inspect``). When it is not ``ok``, a dialog says why
   and offers what can be done: try again, choose the folder (the same data under another drive
   letter, or an older copy of it), use the older copy or the other data found in the folder, set
   the data up again somewhere else (a new folder, checked as for a move, with a new data set
   that the first-run window then downloads into), or quit. On a drive that keeps no permissions
   (exFAT) the access rule cannot pass: the user may use the folder anyway, which the pointer
   records (``unprotected``); links are still refused. Every answer that uses a folder writes
   the pointer and restarts the program, which then reads the folder from the start. None goes
   on in this process, whose paths were fixed at import.

   A **move** asked for (``move.json``, desktop/data_move.py) runs here, in its window
   (desktop/data_move_window.py), without asking: the user asked for it before the restart. One
   that did not finish asks to continue, cancel or quit; one whose journal cannot be read, or
   that the pointer does not match, can be forgotten, which deletes nothing. A run that ends
   with the data in one place restarts the program; one that stops says why and asks again.
   After a move's switch the new copy is the data (``data_location.journal_switched``), so the
   state is ``ok``; what is left of the old copy is deleted here first, under the move's own
   locks, and a file that cannot be deleted yet waits for the next start.
4. **The data lock** (``GenizahSearchPro.lock`` in the data folder): two accounts pointed at one
   folder exclude each other. Then, the first time, the default folder's marker: a new data
   set's ids, which a copy of the data carries.
5. **The compatibility lock** (``Index\\app.lock``, desktop/single_instance.py): the only lock an
   older version of the program takes.

The locks are kept for the life of the process, and the gate that holds them is ``opened()``:
a move asked for in Settings (desktop/data_move_ask.py) is written at exit under its base lock.
When ``GENIZAH_INDEX_DIR`` or a portable folder decides where the index is, the pointer is off
and only the compatibility lock is taken, as before.

Using a folder this process did not start with needs the base lock and that folder's data lock;
if either cannot be taken, it is refused. An ordinary start runs unguarded when a lock file
cannot be created, as before.

The gate restarts the program itself (``leave``: ``request_restart``, then
``relaunch_if_requested``, as the language change does), because the usual relaunch after the
event loop is never reached. A relaunch that fails tells the user to start the program again.

``--self-test-data-location`` (``self_test``) runs ``open_data`` as ``__main__`` does, with every
dialog answered Quit, and prints what the start showed.
"""
from __future__ import annotations

import logging
import ntpath
import os
import sys
from dataclasses import dataclass, field
from datetime import datetime
from typing import List, Optional, Tuple

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QApplication, QFileDialog, QMessageBox

import genizah_core
from desktop import data_location_pick as pick
from desktop import data_move as dm
from desktop import data_move_window
from desktop.data_wording import ltr
from desktop.single_instance import (acquire_instance_lock, acquire_lock, relaunch_if_requested,
                                     request_restart)
from genizah_core import tr
from shared import data_location as dl
from shared.config import Config

logger = logging.getLogger("genizah." + __name__)

SELF_TEST_FLAG = "--self-test-data-location"

#: The gate this process went through (``opened``).
_opened = None

# What the gate decided.
GO = "go"            # the data may be opened; the gate's locks are held
QUIT = "quit"        # this copy exits
RESTART = "restart"  # this copy starts a new one (leave), then exits

# What a dialog offers (and QUIT).
TRY_AGAIN = "try_again"
CHOOSE = "choose"
USE_OLDER = "use_older"
USE_OTHER = "use_other"
CONTINUE = "continue"          # a move that did not finish
CANCEL_MOVE = "cancel_move"
FORGET = "forget"              # a move the gate cannot read or attribute
SET_UP = "set_up"              # set the data up again somewhere else

_MISSING_ANSWERS = (TRY_AGAIN, CHOOSE, SET_UP, QUIT)


def label(answer: str) -> str:
    """The button that gives ``answer``."""
    # "Retry", not "Try again": the website's discovery strings own that key
    # (tests/test_discovery_display_strings.py), and both read "נסה שוב".
    return {TRY_AGAIN: tr("Retry"), CHOOSE: tr("Choose the folder..."),
            USE_OLDER: tr("Use this older copy"), USE_OTHER: tr("Use this data"),
            CONTINUE: tr("Continue the move"), CANCEL_MOVE: tr("Cancel the move"),
            FORGET: tr("Forget the move"), SET_UP: tr("Set up the data again somewhere else..."),
            QUIT: tr("Quit")}[answer]


@dataclass(frozen=True)
class Prompt:
    """One of the gate's dialogs: for which state, what it says, and the answers it offers."""

    state: str
    text: str
    answers: Tuple[str, ...]


@dataclass
class Gate:
    """What ``open_data`` decided, the state it found, and the locks to keep while it runs."""

    outcome: str = GO
    state: str = dl.OK
    locks: List[object] = field(default_factory=list)
    #: The base lock, when it is held: a move asked for in Settings is written under it
    #: (desktop/data_move_ask.py).
    base_lock: Optional[object] = None

    def end(self, outcome: str) -> "Gate":
        self.outcome = outcome
        return self

    def release(self) -> None:
        """For the self-test: the program itself keeps its locks until it exits."""
        for lock in reversed(self.locks):
            lock.unlock()
        self.locks.clear()


def date_text(created: str) -> str:
    """A marker's ``created`` as a date (YYYY-MM-DD) in local time; as it is when it is not one."""
    try:
        return datetime.fromisoformat(created).astimezone().strftime("%Y-%m-%d")
    except (TypeError, ValueError):
        return created


def _missing_drive(folder: str) -> str:
    """``folder``'s drive letter ("D:") when that drive is not there; "" otherwise."""
    drive = ntpath.splitdrive(folder)[0]
    if len(drive) == 2 and drive[1] == ":" and not os.path.exists(drive + "\\"):
        return drive
    return ""


def prompt_for(status: dl.Status) -> Prompt:
    """The dialog for a state other than ``ok``."""
    folder = ltr(status.pointer.root) if status.pointer is not None else ""
    if status.state == dl.BROKEN:
        return Prompt(status.state, tr("The program's record of where its data is kept cannot be read.")
                      + "\n\n" + tr("If you know which folder holds your research data, choose it."),
                      _MISSING_ANSWERS)
    if status.state == dl.STALE and status.marker is not None:
        return Prompt(status.state, tr(
            "{folder} holds an older copy of your research data, from {date}, not the copy you were "
            "using. Lists and puzzles saved only in the copy you were using are not in it."
        ).format(folder=folder, date=ltr(date_text(status.marker.created))) + "\n\n" + tr(
            "To keep using the copy you were using, connect the drive that holds it and try again, "
            "or choose its folder."), (TRY_AGAIN, CHOOSE, USE_OLDER, SET_UP, QUIT))
    if status.state == dl.OTHER and status.marker is not None:
        if status.marker.state == dl.ACTIVE:
            return Prompt(status.state, tr(
                "{folder} holds other research data, not the data you were using.").format(folder=folder)
                + "\n\n" + tr("To keep using your own data, connect the drive that holds it and try "
                              "again, or choose its folder."), (TRY_AGAIN, CHOOSE, USE_OTHER, SET_UP, QUIT))
        return Prompt(status.state, tr(
            "{folder} holds a copy of the research data that was being deleted.").format(folder=folder)
            + "\n\n" + tr("If your research data is in another folder, choose it."), _MISSING_ANSWERS)
    if status.state == dl.UNSAFE:
        return Prompt(status.state, tr(
            "Other accounts on this computer can change {folder}, so the program will not open the "
            "settings in it.").format(folder=folder)
            + "\n\n" + tr("If your research data is in another folder, choose it."), _MISSING_ANSWERS)
    drive = _missing_drive(status.pointer.root) if status.pointer is not None else ""
    if drive:
        text = tr("The research data cannot be found. It is kept in {folder}, and drive {drive} is "
                  "not connected. Connect the drive and try again.").format(folder=folder, drive=ltr(drive))
    else:
        text = tr("The research data cannot be found. It is kept in {folder}, which is not there or "
                  "does not hold the program's data.").format(folder=folder)
    return Prompt(dl.MISSING, text + "\n\n" + tr("If the drive now has another letter, choose the folder on it."),
                  _MISSING_ANSWERS)


class Dialogs:
    """The gate's questions and notices, on screen. The tests and the self-test replace them."""

    def ask(self, prompt: Prompt) -> str:
        box = QMessageBox()
        box.setIcon(QMessageBox.Icon.Warning)
        box.setWindowTitle(tr("Research data"))
        box.setText(prompt.text)
        buttons = {}
        for answer in prompt.answers:
            role = (QMessageBox.ButtonRole.RejectRole if answer == QUIT
                    else QMessageBox.ButtonRole.AcceptRole if answer in (USE_OLDER, USE_OTHER, CONTINUE)
                    else QMessageBox.ButtonRole.ActionRole)
            buttons[box.addButton(label(answer), role)] = answer
        first = next(iter(buttons))
        box.setDefaultButton(first)
        box.setEscapeButton(next(b for b, a in buttons.items() if a == QUIT))
        box.exec()
        return buttons.get(box.clickedButton(), QUIT)

    def pick(self) -> str:
        return QFileDialog.getExistingDirectory(None, tr("Choose the folder that holds your research data"))

    def pick_new(self) -> str:
        """Where to set the data up again."""
        return QFileDialog.getExistingDirectory(None, tr("Choose where to keep the research data"))

    def confirm(self, text: str, yes: str) -> bool:
        box = QMessageBox()
        box.setIcon(QMessageBox.Icon.Question)
        box.setWindowTitle(tr("Research data"))
        box.setText(text)
        accept = box.addButton(yes, QMessageBox.ButtonRole.AcceptRole)
        box.setEscapeButton(box.addButton(tr("Cancel"), QMessageBox.ButtonRole.RejectRole))
        box.exec()
        return box.clickedButton() is accept

    def move(self, mover: dm.Mover, cancel: bool = False) -> dm.Outcome:
        """Run the move, or Cancel it, in its window."""
        return data_move_window.run(mover, cancel=cancel)

    def tell(self, title: str, text: str, warning: bool = True) -> None:
        box = QMessageBox()
        box.setIcon(QMessageBox.Icon.Warning if warning else QMessageBox.Icon.Information)
        box.setWindowTitle(title)
        box.setText(text)
        box.setStandardButtons(QMessageBox.StandardButton.Ok)
        box.button(QMessageBox.StandardButton.Ok).setText(tr("OK"))
        box.exec()


def _tell_running(ui: Dialogs) -> None:
    ui.tell(tr("Already running"), tr(
        "Dicta Genizah Search Pro is already open. Only one copy can run at a time, because two "
        "copies would overwrite each other's lists and settings. Switch to the open window. If none "
        "is visible, it is still starting or closing; try again in a moment."), warning=False)


def _refuse(ui: Dialogs, text: str) -> bool:
    ui.tell(tr("Research data"), text)
    return False


def _refuse_no_base_lock(ui: Dialogs) -> bool:
    return _refuse(ui, tr("The program cannot change where its research data is kept, because it "
                          "cannot write to {folder}.").format(folder=ltr(dl.base_dir())))


def _data_lock(folder: str, ui: Dialogs):
    """``folder``'s data lock, or ``None`` after saying why it cannot be taken."""
    lock, busy = acquire_lock(dl.data_lock_path(folder), wait_ms=0)
    if lock is None:
        if busy:
            _refuse(ui, tr("The research data in this folder is in use by another copy of the "
                           "program, perhaps one started by another user of this computer. "
                           "Close it, then try again."))
        else:
            _refuse(ui, tr("The program cannot write to {folder}, so it cannot use it.").format(
                folder=ltr(folder)))
    return lock


def _without_permissions(folder: str) -> bool:
    """Whether ``folder`` is on a drive that keeps no permissions (exFAT), where the access rule
    cannot pass."""
    try:
        return pick.system().file_system(folder).casefold() == "exfat"
    except OSError:
        return False


def _no_permissions_text(folder: str) -> str:
    return tr("{folder} is on a drive without permissions (exFAT): anyone who has the drive can change what "
              "the program reads from it.").format(folder=ltr(folder))


def use_folder(folder: str, marker: dl.Marker, base_lock, ui: Dialogs, unprotected: bool = False) -> bool:
    """Make ``folder``, which holds ``marker``, the data folder: after the adoption check, under
    the base lock and the folder's data lock, write the pointer. Whether it was written."""
    if base_lock is None:
        return _refuse_no_base_lock(ui)
    lock = _data_lock(folder, ui)
    if lock is None:
        return False
    try:
        # A drive whose permissions cannot be checked, already accepted for this very copy
        # ("unprotected"): its links are still checked.
        problems = dl.adoption_problems(folder, check=(lambda path: None) if unprotected else None)
        if problems and not unprotected and _without_permissions(folder):
            # Plan section 3.4: on exFAT the folder may be used anyway, the user's informed
            # choice, which the pointer records. A link still refuses it, without a question.
            problems = dl.adoption_problems(folder, check=lambda path: None)
            if not problems:
                if not ui.confirm(_no_permissions_text(folder), tr("Use it anyway")):
                    return False
                unprotected = True
        if problems:
            logger.warning("Not using %s: %s", folder, "; ".join(problems))
            return _refuse(ui, tr("Other accounts on this computer can change this folder, so the program "
                                  "will not open the settings in it. Choose another folder."))
        if dl.read_marker(folder) != marker:
            return _refuse(ui, tr("The folder changed while it was being checked. Choose it again."))
        dl.write_pointer(dl.Pointer(root=folder, dataset_id=marker.dataset_id, copy_id=marker.copy_id,
                                    unprotected=unprotected))
    except (OSError, ValueError) as e:
        logger.error("Could not record %s as the data folder: %s", folder, e)
        return _refuse(ui, tr("The program could not record where its research data is kept. Try again."))
    finally:
        lock.unlock()
    logger.info("The data folder is now %s (copy %s)", folder, marker.copy_id)
    return True


def _data_folder_in(picked: str) -> Optional[str]:
    """The data folder the user means by ``picked``: the folder itself when it has a marker, or
    the GenizahSearchPro folder inside it when that one has."""
    for folder in (picked, os.path.join(picked, dl.APP_FOLDER)):
        if os.path.lexists(dl.marker_path(folder)):
            return folder
    return None


def _choose(status: dl.Status, base_lock, ui: Dialogs) -> bool:
    """Choose the folder: the copy the pointer names under another path, or after a question,
    an older copy of its data set. With no readable pointer, any data set. Whether the pointer
    was written."""
    picked = ui.pick()
    if not picked:
        return False
    folder = _data_folder_in(os.path.abspath(picked))
    if folder is None:
        return _refuse(ui, tr("This folder does not hold the program's research data. Choose the folder "
                              "named GenizahSearchPro that holds it."))
    marker = dl.read_marker(folder)
    if not isinstance(marker, dl.Marker):
        return _refuse(ui, tr("The record of the research data in this folder cannot be read."))
    if marker.state != dl.ACTIVE:
        return _refuse(ui, tr("This folder holds a copy of the research data that was being deleted."))
    pointer = status.pointer
    if pointer is not None:
        if marker.dataset_id != pointer.dataset_id:
            return _refuse(ui, tr("This folder holds other research data, not the data you were using."))
        if marker.copy_id != pointer.copy_id and not ui.confirm(tr(
                "This folder holds an older copy of your research data, from {date}, not the copy you were "
                "using. Lists and puzzles saved only in the copy you were using are not in it. Use this "
                "older copy?").format(date=ltr(date_text(marker.created))), tr("Use this older copy")):
            return False
    same_copy = pointer is not None and marker.copy_id == pointer.copy_id
    return use_folder(folder, marker, base_lock, ui, unprotected=same_copy and pointer.unprotected)


def _set_up(status: dl.Status, base_lock, ui: Dialogs) -> bool:
    """Set up the data again somewhere else: a folder chosen and checked as for a move (plan
    section 3.7), then a new data set's marker in it and the pointer to it. The program restarts
    into the first-run window, which offers the download. A folder that already holds research
    data is offered as it is. Whether the pointer was written."""
    if base_lock is None:
        return _refuse_no_base_lock(ui)
    picked = ui.pick_new()
    if not picked:
        return False
    # The folder the pointer names counts only while it holds data: a drive that came back
    # empty (reformatted, say) may have the data set up again in the same place.
    old = status.pointer.root if status.pointer is not None else None
    if old is not None and not os.path.lexists(dl.marker_path(old)):
        old = None
    check = pick.check(picked, entries=[], root=old, current=None)
    if check.refused:
        return _refuse(ui, "\n\n".join(p.text for p in check.refused))
    if check.warnings and not ui.confirm("\n\n".join(p.text for p in check.warnings), tr("Use this drive")):
        return False
    folder = check.folder
    if check.found == pick.OTHER_DATA:
        if not ui.confirm(tr("{folder} already holds research data, from {date}. Use it?").format(
                folder=ltr(folder), date=ltr(date_text(check.marker.created))), label(USE_OTHER)):
            return False
        return use_folder(folder, check.marker, base_lock, ui, unprotected=check.unprotected)
    if not ui.confirm(tr(
            "Set up the research data again in {folder}? The program restarts and offers to download the "
            "data. The lists, puzzles and settings kept with the data you were using are not in the new "
            "folder.").format(folder=ltr(folder)), tr("Set up the data here")):
        return False
    return _new_data_folder(folder, base_lock, ui, unprotected=check.unprotected)


def _new_data_folder(folder: str, base_lock, ui: Dialogs, unprotected: bool) -> bool:
    """A new data set in ``folder``: made (private unless the user chose a drive without
    permissions) or found empty, under its data lock; its marker, then the pointer."""
    created = not os.path.lexists(folder)
    try:
        if created:
            os.makedirs(folder)
            if not unprotected:
                dl.make_private(folder)
    except OSError as e:
        logger.error("Could not make the data folder %s: %s", folder, e)
        return _refuse(ui, tr("The program cannot write to {folder}, so it cannot use it.").format(folder=ltr(folder)))
    lock = _data_lock(folder, ui)
    if lock is None:
        return False
    try:
        if not created:
            if not unprotected and set(os.listdir(folder)) <= {dl.DATA_LOCK_FILENAME}:
                dl.make_private(folder)
            # As use_folder checks a folder it adopts: the folder, the folders on the way to an entry
            # (cache for cache\puzzle; a link there would take the puzzle images outside it) and
            # what is above it, with no junction or link; and the access rule, unless the user
            # chose a drive without permissions (Codex, PR 287).
            problems = dl.adoption_problems(folder, check=(lambda path: None) if unprotected else None)
            if problems:
                logger.warning("Not setting up the data in %s: %s", folder, "; ".join(problems))
                return _refuse(ui, tr("Other accounts can change {folder}. Choose an empty folder or a new "
                                      "one.").format(folder=ltr(folder)))
        if os.path.lexists(dl.marker_path(folder)) or any(
                os.path.lexists(os.path.join(folder, name)) for name in dl.ENTRY_NAMES):
            return _refuse(ui, tr("The folder changed while it was being checked. Choose it again."))
        marker = dl.new_marker()
        dl.write_marker(folder, marker)
        dl.write_pointer(dl.Pointer(root=folder, dataset_id=marker.dataset_id, copy_id=marker.copy_id,
                                    unprotected=unprotected))
    except (OSError, ValueError) as e:
        logger.error("Could not set up the data in %s: %s", folder, e)
        return _refuse(ui, tr("The program could not record where its research data is kept. Try again."))
    finally:
        lock.unlock()
    logger.info("The data is set up again in %s (data set %s)", folder, marker.dataset_id)
    return True


# --------------------------------------------------------------------------- a move

def _mover(journal: dm.Journal, base_lock) -> dm.Mover:
    """A mover under the gate's base lock: it takes the move's other locks itself, and never
    takes the base lock a second time (which fails in one process) or releases it."""
    held = {dl.base_lock_path(): base_lock} if base_lock is not None else None
    return dm.Mover(journal, locks=dm.Locks(held=held))


def _move_prompt(journal: dm.Journal, mover: dm.Mover) -> Prompt:
    to, source = ltr(journal.to), ltr(journal.from_root)
    if mover.side() is None:
        return Prompt(dl.PENDING_MOVE, tr(
            "A move of the research data to {to} did not finish, and the record of where the data is kept "
            "names neither the folder it was moving from nor the one it was moving to.").format(to=to)
            + "\n\n" + _forget_text(), (FORGET, QUIT))
    text = tr("A move of the research data to {to} did not finish.").format(to=to)
    if mover.can_cancel():
        return Prompt(dl.PENDING_MOVE, text + "\n\n" + tr(
            "Continue it, or cancel it: the data then stays in {folder}, as it was.").format(folder=source),
            (CONTINUE, CANCEL_MOVE, QUIT))
    return Prompt(dl.PENDING_MOVE, text, (CONTINUE, QUIT))


def _forget_text() -> str:
    return tr("Forget the move: nothing is deleted, and the program uses the folder the record names.")


def _forget(journal: Optional[dm.Journal], ui: Dialogs) -> bool:
    try:
        dm.forget(journal)
    except OSError as e:
        logger.error("Could not forget the move: %s", e)
        return _refuse(ui, tr("The program could not remove its record of the move. Try again."))
    return True


def _pending_move(base_lock, ui: Dialogs, ran: List[str]) -> Optional[str]:
    """``move.json`` is there and its switch has not happened. RESTART when the data is in one
    place again, QUIT, or ``None`` to look again. ``ran``: whether a run was tried in this
    process; after one, the gate always asks, so a move that stops is not run again unasked."""
    try:
        journal = dm.read_journal()
    except dm.JournalBroken as e:
        logger.warning("The move journal cannot be read: %s", e)
        answer = ui.ask(Prompt(dl.PENDING_MOVE, tr("The record of a move of the research data cannot be read.")
                               + "\n\n" + _forget_text(), (FORGET, QUIT)))
        if answer == FORGET:
            return RESTART if _forget(None, ui) else None
        return QUIT
    if journal is None:
        return None
    mover = _mover(journal, base_lock)
    if journal.step == dm.ASKED and mover.side() == "old" and not ran:
        answer = CONTINUE                  # asked for before the restart: it runs now
    else:
        answer = ui.ask(_move_prompt(journal, mover))
    if answer == FORGET:
        return RESTART if _forget(journal, ui) else None
    if answer not in (CONTINUE, CANCEL_MOVE):
        return QUIT
    ran.append(answer)
    outcome = ui.move(mover, cancel=answer == CANCEL_MOVE)
    logger.info("The move %s ended: %s", journal.move_id, outcome.result)
    if not (journal.quiet and outcome.result == dm.MOVED and not outcome.kept):
        # A quiet move (a folder chosen at the first run) that ended well is not told; the
        # first-run window shows the new folder.
        ui.tell(data_move_window.outcome_title(outcome), data_move_window.outcome_text(journal, outcome),
                warning=outcome.result not in (dm.MOVED, dm.CANCELLED))
    if outcome.result in (dm.MOVED, dm.UNFINISHED, dm.CANCELLED):
        return RESTART
    return None


def _delete_old_copy(base_lock, ui: Dialogs) -> None:
    """After a move's switch: delete what is left of the old copy before the new one is opened
    (the import opened nothing of the old one). A file that cannot be deleted yet waits for the
    next start; a file the new copy does not hold is kept and named once."""
    try:
        journal = dm.read_journal()
    except dm.JournalBroken as e:
        logger.warning("The move journal cannot be read: %s", e)
        return
    if journal is None:
        return
    mover = _mover(journal, base_lock)
    if mover.side() != "new":
        return
    outcome = ui.move(mover)
    logger.info("Deleting the old copy of the move %s: %s", journal.move_id, outcome.result)
    if outcome.kept:
        ui.tell(data_move_window.outcome_title(outcome), data_move_window.outcome_text(journal, outcome))


def _settle(import_state: str, base_lock, ui: Dialogs, gate: Gate) -> str:
    """Step 3: GO when the data may be opened now; otherwise the dialog, until QUIT or RESTART."""
    status = dl.inspect()
    gate.state = status.state
    ran: List[str] = []
    while True:
        if status.state == dl.OK:
            # Not ready at import, so the import opened nothing in it: start again.
            return GO if import_state == dl.OK else RESTART
        if status.state == dl.PENDING_MOVE:
            outcome = _pending_move(base_lock, ui, ran)
            if outcome is not None:
                return outcome
            status = dl.inspect()
            continue
        logger.warning("The data cannot be opened (%s): %s", status.state, status.reason)
        answer = ui.ask(prompt_for(status))
        if answer == QUIT:
            return QUIT
        if answer == TRY_AGAIN and dl.location_changed():
            return RESTART
        if answer == CHOOSE and _choose(status, base_lock, ui):
            return RESTART
        if answer == SET_UP and _set_up(status, base_lock, ui):
            return RESTART
        if (answer in (USE_OLDER, USE_OTHER) and status.marker is not None and status.pointer is not None
                and status.marker.state == dl.ACTIVE
                and use_folder(status.pointer.root, status.marker, base_lock, ui)):
            return RESTART
        status = dl.inspect()


def _mark_default_folder() -> None:
    """The default data folder's marker, the first time: a new data set's ids."""
    if dl.active_pointer() is not None:
        return
    folder = dl.root()
    try:
        marker = dl.read_marker(folder)
        if marker is None:
            dl.write_marker(folder, dl.new_marker())
        elif isinstance(marker, dl.MarkerBroken):
            logger.warning("The data folder's marker cannot be read (%s); left as it is", marker.reason)
    except (OSError, ValueError) as e:
        logger.warning("Could not mark the data folder %s: %s", folder, e)


def open_data(parent_pid: Optional[int] = None, ui: Optional[Dialogs] = None) -> Gate:
    """The start gate (the module's docstring). ``parent_pid``: the copy that relaunched this
    one, whose locks this one waits for."""
    ui = ui or Dialogs()
    app = QApplication.instance()
    if app is not None and genizah_core.CURRENT_LANG == 'he':
        app.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
    gate = Gate(state=Config.DATA_LOCATION_STATE)
    if dl.pointer_enabled():
        if not os.path.isdir(dl.base_dir()):          # for the base lock, on a first start
            try:
                os.makedirs(dl.base_dir(), exist_ok=True)
            except OSError as e:
                logger.warning("Cannot create %s: %s", dl.base_dir(), e)
        base_lock, busy = acquire_lock(dl.base_lock_path(), parent_pid=parent_pid)
        if busy:
            _tell_running(ui)
            return gate.end(QUIT)
        if base_lock is not None:
            gate.locks.append(base_lock)
            gate.base_lock = base_lock
        if dl.location_changed():
            logger.info("Another copy changed where the data is kept; restarting")
            return gate.end(RESTART)
        outcome = _settle(Config.DATA_LOCATION_STATE, base_lock, ui, gate)
        if outcome != GO:
            return gate.end(outcome)
        if dl.journal_present():
            _delete_old_copy(base_lock, ui)
        data_lock, busy = acquire_lock(dl.data_lock_path(), parent_pid=parent_pid)
        if busy:
            ui.tell(tr("Research data"), tr(
                "The research data in {folder} is in use by another copy of the program, perhaps one "
                "started by another user of this computer. Close it, then start the program again."
            ).format(folder=ltr(dl.root())))
            return gate.end(QUIT)
        if data_lock is not None:
            gate.locks.append(data_lock)
        _mark_default_folder()
    lock, busy = acquire_instance_lock(Config.INDEX_DIR, parent_pid=parent_pid)
    if busy:
        _tell_running(ui)
        return gate.end(QUIT)
    if lock is not None:
        gate.locks.append(lock)
    global _opened
    _opened = gate
    return gate


def opened() -> Optional[Gate]:
    """The gate that let this process open its data, with the locks it holds; ``None`` before
    then (and when it did not)."""
    return _opened


def leave(gate: Gate, ui: Optional[Dialogs] = None) -> None:
    """When the gate asked for a restart, start the new copy now (this one exits next). It waits
    for this process to exit (``--restarted-from``) before it takes the locks. If it cannot be
    started, the user is told to start the program again."""
    if gate.outcome != RESTART:
        return
    ui = ui or Dialogs()
    request_restart()
    relaunch_if_requested(on_failure=lambda error: ui.tell(
        tr("Could not restart"), tr("The program could not restart itself. Start it again.")))


class _Answering(Dialogs):
    """The self-test's dialogs: record what the start shows, and answer Quit (no folder, no)."""

    def __init__(self) -> None:
        self.shown: List[str] = []

    def ask(self, prompt: Prompt) -> str:
        self.shown.append(prompt.state)
        return QUIT

    def pick(self) -> str:
        return ""

    def pick_new(self) -> str:
        return ""

    def confirm(self, text: str, yes: str) -> bool:
        return False

    def tell(self, title: str, text: str, warning: bool = True) -> None:
        self.shown.append("notice")

    def move(self, mover: dm.Mover, cancel: bool = False) -> dm.Outcome:
        """Never runs a move: says it did not run."""
        self.shown.append("move")
        return dm.Outcome(dm.STOPPED)


def self_test() -> int:
    """``--self-test-data-location``: ``open_data`` as ``__main__`` runs it, every dialog answered
    Quit; prints ``DATA_LOCATION_OK outcome=<..> state=<..> shown=<dialogs>``. Its locks are
    released before it returns."""
    ui = _Answering()
    try:
        gate = open_data(ui=ui)
        gate.release()
    except Exception as e:
        print(f"DATA_LOCATION_FAIL {e!r}", file=sys.stderr)
        return 1
    print(f"DATA_LOCATION_OK outcome={gate.outcome} state={gate.state} shown={','.join(ui.shown) or '-'}")
    return 0
