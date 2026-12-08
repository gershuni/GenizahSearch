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
   letter, or an older copy of it), use the older copy or the other data found in the folder, or
   quit. Every answer that uses a folder writes the pointer and restarts the program, which then
   reads the folder from the start. None goes on in this process, whose paths were fixed at
   import.
4. **The data lock** (``GenizahSearchPro.lock`` in the data folder): two accounts pointed at one
   folder exclude each other. Then, the first time, the default folder's marker: a new data
   set's ids, which a copy of the data carries.
5. **The compatibility lock** (``Index\\app.lock``, desktop/single_instance.py): the only lock an
   older version of the program takes.

The locks are kept for the life of the process. When ``GENIZAH_INDEX_DIR`` or a portable folder
decides where the index is, the pointer is off and only the compatibility lock is taken, as
before.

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
from desktop.data_wording import ltr
from desktop.single_instance import (acquire_instance_lock, acquire_lock, relaunch_if_requested,
                                     request_restart)
from genizah_core import tr
from shared import data_location as dl
from shared.config import Config

logger = logging.getLogger("genizah." + __name__)

SELF_TEST_FLAG = "--self-test-data-location"

# What the gate decided.
GO = "go"            # the data may be opened; the gate's locks are held
QUIT = "quit"        # this copy exits
RESTART = "restart"  # this copy starts a new one (leave), then exits

# What a dialog offers (and QUIT).
TRY_AGAIN = "try_again"
CHOOSE = "choose"
USE_OLDER = "use_older"
USE_OTHER = "use_other"

_MISSING_ANSWERS = (TRY_AGAIN, CHOOSE, QUIT)


def label(answer: str) -> str:
    """The button that gives ``answer``."""
    # "Retry", not "Try again": the website's discovery strings own that key
    # (tests/test_discovery_display_strings.py), and both read "נסה שוב".
    return {TRY_AGAIN: tr("Retry"), CHOOSE: tr("Choose the folder..."),
            USE_OLDER: tr("Use this older copy"), USE_OTHER: tr("Use this data"),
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

    def end(self, outcome: str) -> "Gate":
        self.outcome = outcome
        return self

    def release(self) -> None:
        """For the self-test: the program itself keeps its locks until it exits."""
        for lock in reversed(self.locks):
            lock.unlock()
        self.locks.clear()


def _date(created: str) -> str:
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
    if status.state == dl.PENDING_MOVE:
        return Prompt(status.state, tr(
            "A move of the research data has not finished, and this version of the program cannot "
            "finish it. Install the latest version of the program, then start it again."), (QUIT,))
    if status.state == dl.STALE and status.marker is not None:
        return Prompt(status.state, tr(
            "{folder} holds an older copy of your research data, from {date}, not the copy you were "
            "using. Lists and puzzles saved only in the copy you were using are not in it."
        ).format(folder=folder, date=ltr(_date(status.marker.created))) + "\n\n" + tr(
            "To keep using the copy you were using, connect the drive that holds it and try again, "
            "or choose its folder."), (TRY_AGAIN, CHOOSE, USE_OLDER, QUIT))
    if status.state == dl.OTHER and status.marker is not None:
        if status.marker.state == dl.ACTIVE:
            return Prompt(status.state, tr(
                "{folder} holds other research data, not the data you were using.").format(folder=folder)
                + "\n\n" + tr("To keep using your own data, connect the drive that holds it and try "
                              "again, or choose its folder."), (TRY_AGAIN, CHOOSE, USE_OTHER, QUIT))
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
                    else QMessageBox.ButtonRole.AcceptRole if answer in (USE_OLDER, USE_OTHER)
                    else QMessageBox.ButtonRole.ActionRole)
            buttons[box.addButton(label(answer), role)] = answer
        first = next(iter(buttons))
        box.setDefaultButton(first)
        box.setEscapeButton(next(b for b, a in buttons.items() if a == QUIT))
        box.exec()
        return buttons.get(box.clickedButton(), QUIT)

    def pick(self) -> str:
        return QFileDialog.getExistingDirectory(None, tr("Choose the folder that holds your research data"))

    def confirm(self, text: str, yes: str) -> bool:
        box = QMessageBox()
        box.setIcon(QMessageBox.Icon.Question)
        box.setWindowTitle(tr("Research data"))
        box.setText(text)
        accept = box.addButton(yes, QMessageBox.ButtonRole.AcceptRole)
        box.setEscapeButton(box.addButton(tr("Cancel"), QMessageBox.ButtonRole.RejectRole))
        box.exec()
        return box.clickedButton() is accept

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


def _use_folder(folder: str, marker: dl.Marker, base_lock, ui: Dialogs, unprotected: bool = False) -> bool:
    """Make ``folder``, which holds ``marker``, the data folder: after the adoption check, under
    the base lock and the folder's data lock, write the pointer. Whether it was written."""
    if base_lock is None:
        return _refuse(ui, tr("The program cannot change where its research data is kept, because it "
                              "cannot write to {folder}.").format(folder=ltr(dl.base_dir())))
    lock, busy = acquire_lock(dl.data_lock_path(folder), wait_ms=0)
    if lock is None:
        if busy:
            return _refuse(ui, tr("The research data in this folder is in use by another copy of the "
                                  "program, perhaps one started by another user of this computer. "
                                  "Close it, then try again."))
        return _refuse(ui, tr("The program cannot write to {folder}, so it cannot use it.").format(
            folder=ltr(folder)))
    try:
        # A drive whose permissions cannot be checked, already accepted for this very copy
        # ("unprotected"): its links are still checked.
        problems = dl.adoption_problems(folder, check=(lambda path: None) if unprotected else None)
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
                "older copy?").format(date=ltr(_date(marker.created))), tr("Use this older copy")):
            return False
    same_copy = pointer is not None and marker.copy_id == pointer.copy_id
    return _use_folder(folder, marker, base_lock, ui, unprotected=same_copy and pointer.unprotected)


def _settle(import_state: str, base_lock, ui: Dialogs, gate: Gate) -> str:
    """Step 3: GO when the data may be opened now; otherwise the dialog, until QUIT or RESTART."""
    status = dl.inspect()
    gate.state = status.state
    while True:
        if status.state == dl.OK:
            # Not ready at import, so the import opened nothing in it: start again.
            return GO if import_state == dl.OK else RESTART
        logger.warning("The data cannot be opened (%s): %s", status.state, status.reason)
        answer = ui.ask(prompt_for(status))
        if answer == QUIT:
            return QUIT
        if answer == TRY_AGAIN and dl.location_changed():
            return RESTART
        if answer == CHOOSE and _choose(status, base_lock, ui):
            return RESTART
        if (answer in (USE_OLDER, USE_OTHER) and status.marker is not None and status.pointer is not None
                and status.marker.state == dl.ACTIVE
                and _use_folder(status.pointer.root, status.marker, base_lock, ui)):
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
        if dl.location_changed():
            logger.info("Another copy changed where the data is kept; restarting")
            return gate.end(RESTART)
        outcome = _settle(Config.DATA_LOCATION_STATE, base_lock, ui, gate)
        if outcome != GO:
            return gate.end(outcome)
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
    return gate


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

    def confirm(self, text: str, yes: str) -> bool:
        return False

    def tell(self, title: str, text: str, warning: bool = True) -> None:
        self.shown.append("notice")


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
