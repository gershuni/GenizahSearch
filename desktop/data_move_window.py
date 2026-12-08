# -*- coding: utf-8 -*-
"""The move's window (plan section 3.8, board 7): it runs a move of the research data on a worker
thread and shows where the data is going, how far the move is, its steps and the time left.

* :func:`run` runs ``Mover.run()`` (or ``Mover.cancel()``) from desktop/data_move.py and returns
  its :class:`~desktop.data_move.Outcome` when it ends. The start gate calls it, before anything
  opens the data.
* Cancel is offered until the switch. It asks the move to stop at its next chunk; the move then
  undoes itself (``Outcome`` ``cancelled``). Closing the window before the switch is a Cancel;
  after it, the window cannot be closed until the old copy is deleted.
* After the switch, deleting what is left of an old copy (a later start) shows the window only
  if it takes more than a moment.
* :func:`outcome_text` and :func:`outcome_title` say how a run ended.

The time left counts the check too: every file is copied, then read back.

Paths, sizes and drives sit in left-to-right isolates in Hebrew (``desktop.data_wording.ltr``).
"""
from __future__ import annotations

import logging
import threading
import time
from typing import Callable, List, Optional, Sequence

from PyQt6.QtCore import QEventLoop, QObject, Qt, QTimer, pyqtSignal
from PyQt6.QtWidgets import QDialog, QHBoxLayout, QLabel, QProgressBar, QPushButton, QVBoxLayout

import genizah_core
from desktop import data_location_pick as pick
from desktop import data_move as dm
from desktop.data_wording import amount_text, ltr
from genizah_core import tr

logger = logging.getLogger("genizah." + __name__)

#: After the switch, deleting the rest of an old copy shows the window only past this; so does a
#: quiet move (``Journal.quiet``: a folder chosen at the first run).
AFTER_SWITCH_DELAY_MS = 500
#: The time left is shown once the move has run this long (seconds).
ESTIMATE_AFTER_S = 5
#: Progress reaches the window at most this often (seconds), and at every change of phase.
REPORT_EVERY_S = 0.1
#: Files and folders named in a message, at most.
NAMED_AT_MOST = 5

_MOVE, _CANCEL, _AFTER = "move", "cancel", "after"


def _step_text(phase: str) -> str:
    return {dm.RETIRING: tr("Delete the older copy there"), dm.COPYING: tr("Copy the data"),
            dm.CHECKING: tr("Check the copy"), dm.DELETING: tr("Delete the old copy")}[phase]


def _phases(journal: dm.Journal, mode: str) -> List[str]:
    if mode == _CANCEL:
        return []
    if mode == _AFTER:
        return [dm.DELETING]
    phases = [dm.RETIRING] if journal.found_copy_id and journal.step in (dm.ASKED, dm.RETIRING) else []
    phases += [dm.COPYING, dm.CHECKING]
    return phases + ([dm.DELETING] if journal.delete_source else [])


def _time_left(seconds: float) -> str:
    if seconds < 60:
        return tr("less than a minute left")
    minutes = round(seconds / 60)
    if minutes <= 1:
        return tr("about a minute left")
    return tr("about {n} minutes left").format(n=minutes)


class _Bridge(QObject):
    """Carries the worker thread's reports to the window's thread."""

    progress = pyqtSignal(str, object, object)
    done = pyqtSignal(object)


class MoveWindow(QDialog):
    """The window of one run. ``cancel``: it runs Cancel. ``after_switch``: only the old copy is
    left to delete. ``clock``: for the time left (tests set it)."""

    run_finished = pyqtSignal()

    def __init__(self, journal: dm.Journal, cancel: bool = False, after_switch: bool = False,
                 clock: Callable[[], float] = time.monotonic, parent=None):
        super().__init__(parent)
        self.journal = journal
        self._mode = _CANCEL if cancel else _AFTER if after_switch else _MOVE
        self._clock = clock
        self._cancel = threading.Event()
        self._switched = self._mode != _MOVE
        self._finished = False
        self._first: Optional[tuple] = None          # (clock, work) at the first report
        self._last_report = (None, 0.0)              # the worker's last (phase, time) sent
        self._bridge: Optional[_Bridge] = None
        self.outcome: Optional[dm.Outcome] = None
        self._phases = _phases(journal, self._mode)

        if genizah_core.CURRENT_LANG == 'he':
            self.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
        self.setWindowTitle(tr("Moving the research data"))
        self.setModal(True)
        self.setMinimumWidth(520)
        layout = QVBoxLayout(self)
        to, source = ltr(journal.to), ltr(journal.from_root)
        if self._mode == _CANCEL:
            heading = tr("Cancelling the move to {folder}").format(folder=to)
            note = tr("The research data stays in {folder}, as it was.").format(folder=source)
        elif self._mode == _AFTER:
            heading = tr("Deleting the old copy of the research data in {folder}").format(folder=source)
            note = tr("The research data is kept in {folder}.").format(folder=to)
        else:
            heading = tr("Moving the research data to {folder}").format(folder=to)
            note = tr("Cancel leaves everything in {folder}, as it was.").format(folder=source)
        self.heading = QLabel(heading)
        self.heading.setWordWrap(True)
        font = self.heading.font()
        font.setBold(True)
        self.heading.setFont(font)
        layout.addWidget(self.heading)

        self.bar = QProgressBar()
        self.bar.setTextVisible(False)
        self.bar.setRange(0, 0 if self._mode == _CANCEL else 1000)
        layout.addWidget(self.bar)
        self.amount = QLabel("")
        layout.addWidget(self.amount)

        self.steps = [QLabel(_step_text(phase)) for phase in self._phases]
        for label in self.steps:
            layout.addWidget(label)

        self.note = QLabel(note)
        self.note.setWordWrap(True)
        layout.addWidget(self.note)

        buttons = QHBoxLayout()
        buttons.addStretch(1)
        self.cancel_button = QPushButton(tr("Cancel"))
        self.cancel_button.clicked.connect(self._ask_cancel)
        buttons.addWidget(self.cancel_button)
        layout.addLayout(buttons)
        if self._mode != _MOVE:
            self.cancel_button.hide()

    # ------------------------------------------------------------------ what it shows

    def show_progress(self, phase: str, done: int, total: int) -> None:
        """One report of the move (on the window's thread)."""
        if phase == dm.DELETING and self._mode == _MOVE and not self._switched:
            self._switched = True
            self.cancel_button.setEnabled(False)
            self.note.setText(tr("The research data is now in {folder}. The old copy is being deleted.").format(
                folder=ltr(self.journal.to)))
        self._mark(phase)
        share = done / total if total else 1.0
        if phase == dm.COPYING:
            self.bar.setValue(int(500 * share))
        elif phase == dm.CHECKING:
            self.bar.setValue(500 + int(500 * share))
        elif self._mode != _CANCEL:
            self.bar.setValue(int(1000 * share))
        text = amount_text(done, total)
        left = self._seconds_left(phase, done, total)
        self.amount.setText(text if left is None else text + " · " + _time_left(left))

    def _mark(self, phase: str) -> None:
        if phase not in self._phases:
            return
        current = self._phases.index(phase)
        for i, (label, step) in enumerate(zip(self.steps, self._phases)):
            label.setText(("✓ " if i < current else "") + _step_text(step))
            font = label.font()
            font.setBold(i == current)
            label.setFont(font)

    def _seconds_left(self, phase: str, done: int, total: int) -> Optional[float]:
        """The copy and the check are one piece of work, twice the data; the time left is the rest
        of it at the rate seen so far in this window."""
        if phase not in (dm.COPYING, dm.CHECKING):
            return None
        work = done if phase == dm.COPYING else total + done
        now = self._clock()
        if self._first is None:
            self._first = (now, work)
            return None
        elapsed, worked = now - self._first[0], work - self._first[1]
        if elapsed < ESTIMATE_AFTER_S or worked <= 0:
            return None
        return max(0, 2 * total - work) / (worked / elapsed)

    # ------------------------------------------------------------------ Cancel, and closing

    def cancel_requested(self) -> bool:
        return self._cancel.is_set()

    def _can_cancel(self) -> bool:
        return self._mode == _MOVE and not self._switched and not self._finished

    def _ask_cancel(self) -> None:
        if not self._can_cancel() or self._cancel.is_set():
            return
        self._cancel.set()
        self.cancel_button.setEnabled(False)
        self.cancel_button.setText(tr("Cancelling..."))
        logger.info("Cancel asked for the move %s", self.journal.move_id)

    def closeEvent(self, event) -> None:  # noqa: N802 (Qt)
        if self._finished:
            event.accept()
            return
        event.ignore()
        self._ask_cancel()

    def reject(self) -> None:
        """Escape: as closing the window."""
        if self._finished:
            super().reject()
        else:
            self._ask_cancel()

    # ------------------------------------------------------------------ running

    def start(self, mover, cancel: bool = False) -> None:
        """Run ``mover`` on a worker thread; ``run_finished`` is emitted when it ends."""
        self._bridge = _Bridge()
        self._bridge.progress.connect(self.show_progress)
        self._bridge.done.connect(self._done)
        mover.progress = self._report
        mover.cancelled = self._cancel.is_set
        threading.Thread(target=self._work, args=(mover, cancel), name="data-move", daemon=True).start()

    def _report(self, phase: str, done: int, total: int) -> None:
        """On the worker thread: at a change of phase, at the end of one, and otherwise at most
        every ``REPORT_EVERY_S``."""
        now = time.monotonic()
        last_phase, last_time = self._last_report
        if phase != last_phase or done >= total or now - last_time >= REPORT_EVERY_S:
            self._last_report = (phase, now)
            self._bridge.progress.emit(phase, done, total)

    def _work(self, mover, cancel: bool) -> None:
        try:
            outcome = mover.cancel() if cancel else mover.run()
        except BaseException:
            # A fault in the program: the window must still close. The journal is where the
            # move left it, so the next start asks what to do.
            logger.exception("The move raised")
            outcome = dm.Outcome(dm.FAILED, pick.Problem("failed", tr(
                "The move stopped because of a fault in the program. The details are in the program's log.")))
        self._bridge.done.emit(outcome)

    def _done(self, outcome: dm.Outcome) -> None:
        self.outcome = outcome
        self._finished = True
        self.run_finished.emit()

    def finished_running(self) -> bool:
        return self._finished

    def show_if_running(self) -> None:
        if not self._finished:
            self.show()


def run(mover, cancel: bool = False, parent=None, clock: Callable[[], float] = time.monotonic) -> dm.Outcome:
    """Run the move (or Cancel it) in its window, and return how it ended."""
    after_switch = not cancel and mover.side() == "new"
    window = MoveWindow(mover.journal, cancel=cancel, after_switch=after_switch, clock=clock, parent=parent)
    loop = QEventLoop()
    window.run_finished.connect(loop.quit)
    window.start(mover, cancel)
    if after_switch or mover.journal.quiet:
        QTimer.singleShot(AFTER_SWITCH_DELAY_MS, window.show_if_running)
    else:
        window.show()
    if not window.finished_running():
        loop.exec()
    window.hide()
    window.deleteLater()
    return window.outcome


# --------------------------------------------------------------------------- how a run ended

def _named(paths: Sequence[str]) -> str:
    shown = [ltr(p) for p in paths[:NAMED_AT_MOST]]
    if len(paths) > NAMED_AT_MOST:
        shown.append(tr("and {n} more").format(n=len(paths) - NAMED_AT_MOST))
    return "\n".join(shown)


def outcome_title(outcome: dm.Outcome) -> str:
    if outcome.result in (dm.MOVED, dm.UNFINISHED):
        return tr("The research data was moved")
    if outcome.result == dm.CANCELLED:
        return tr("The move was cancelled")
    return tr("The move did not finish")


def outcome_text(journal: dm.Journal, outcome: dm.Outcome) -> str:
    """What the user is told when a run ends."""
    to, source = ltr(journal.to), ltr(journal.from_root)
    parts = []
    if outcome.result in (dm.MOVED, dm.UNFINISHED):
        parts.append(tr("The research data is now kept in {folder}.").format(folder=to))
        if outcome.result == dm.UNFINISHED:
            parts.append(tr("Some files of the old copy in {folder} could not be deleted yet. The program "
                            "tries again each time it starts.").format(folder=source))
        elif not journal.delete_source:
            parts.append(tr("The copy in {folder} was kept. It is an older copy now: what you save from now "
                            "on is not in it.").format(folder=source))
        elif not outcome.kept:
            parts.append(tr("The copy in {folder} was deleted.").format(folder=source))
        text = " ".join(parts)
        if outcome.kept:
            text += "\n\n" + tr("These files of the old copy in {folder} were kept, because the new copy does "
                                "not hold the same bytes:").format(folder=source) + "\n" + _named(outcome.kept)
        return text
    text = outcome.problem.text + "\n\n" if outcome.problem is not None else ""
    if outcome.result == dm.CANCELLED:
        text += tr("The move was cancelled. The research data is still in {folder}, as it was.").format(
            folder=source)
        if outcome.kept_folders:
            text += "\n\n" + tr("These folders in {folder} were kept, because they may hold work saved after the "
                                "move stopped:").format(folder=to) + "\n" + _named(outcome.kept_folders)
    elif outcome.result == dm.FAILED:
        text += tr("The research data is still in {folder}. The move is not finished: the program asks what "
                   "to do with it.").format(folder=source)
    elif outcome.problem is None:
        text += tr("The move did not run. Nothing was changed.")
    return text.rstrip()
