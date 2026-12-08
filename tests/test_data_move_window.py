# -*- coding: utf-8 -*-
"""The move's window (desktop/data_move_window.py): it runs the move on a worker thread and shows
where the data is going, how far the move is, its steps and the time left. Cancel is offered
until the switch, and closing the window before it is a Cancel. What the window says at the end
comes from :func:`outcome_text`.

The engine is replaced by a stand-in here; desktop/data_move.py has its own tests, and the start
gate's tests run the two together.
"""
from __future__ import annotations

import os
import sys
import threading

import pytest

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtCore import QEventLoop, QTimer  # noqa: E402
from PyQt6.QtGui import QCloseEvent  # noqa: E402
from PyQt6.QtWidgets import QApplication  # noqa: E402

APP = QApplication.instance() or QApplication(sys.argv)

from desktop import data_location_pick as pick  # noqa: E402
from desktop import data_move as dm  # noqa: E402
from desktop import data_move_window as mw  # noqa: E402
from shared import data_location as dl  # noqa: E402

GB = 1024 ** 3
LRI, PDI = "⁦", "⁩"
FROM = os.path.join("C:", "Users", "u", "AppData", "Local", dl.APP_FOLDER)
TO = os.path.join("D:", dl.APP_FOLDER)


@pytest.fixture(autouse=True)
def english(monkeypatch):
    monkeypatch.setattr(mw.genizah_core, "CURRENT_LANG", "en")


def journal(delete_source=True, found=False, step=dm.ASKED):
    return dm.Journal(move_id=dl.new_id(), dataset_id=dl.new_id(), from_root=FROM, from_copy_id=dl.new_id(),
                      new_copy_id=dl.new_id(), to=TO, to_serial=7,
                      entries=[dm.JournalEntry("Index", os.path.join(FROM, "Index"), os.path.join(TO, "Index"), 3)],
                      delete_source=delete_source, found_copy_id=dl.new_id() if found else None, step=step)


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


class StandIn:
    """The engine's public face: ``progress`` and ``cancelled`` set by the window, ``run`` and
    ``cancel`` called on its worker thread."""

    def __init__(self, j=None, side="old", script=None, outcome=None):
        self.journal = j or journal()
        self._side = side
        self.script = script or (lambda m: None)
        self.outcome = outcome or dm.Outcome(dm.MOVED)
        self.progress = None
        self.cancelled = None
        self.calls = []
        self.thread = None

    def side(self):
        return self._side

    def can_cancel(self):
        return self._side == "old"

    def run(self):
        self.calls.append("run")
        self.thread = threading.current_thread()
        self.script(self)
        return self.outcome

    def cancel(self):
        self.calls.append("cancel")
        self.thread = threading.current_thread()
        return dm.Outcome(dm.CANCELLED)


# --------------------------------------------------------------------------- what it shows

def test_it_names_the_folder_the_data_is_moving_to_and_what_cancel_does():
    window = mw.MoveWindow(journal())
    assert TO in window.heading.text()
    assert FROM in window.note.text() and "Cancel" in window.note.text()
    assert window.cancel_button.isEnabled()
    assert [label.text() for label in window.steps] == [
        "Copy the data", "Check the copy", "Delete the old copy"]


def test_its_steps_follow_the_move():
    kept = mw.MoveWindow(journal(delete_source=False))
    assert [s.text() for s in kept.steps] == ["Copy the data", "Check the copy"]
    older = mw.MoveWindow(journal(found=True))
    assert [s.text() for s in older.steps] == [
        "Delete the older copy there", "Copy the data", "Check the copy", "Delete the old copy"]


def test_progress_shows_how_far_and_marks_the_steps():
    clock = Clock()
    window = mw.MoveWindow(journal(), clock=clock)
    window.show_progress(dm.COPYING, 0, 10 * GB)
    clock.now += 60
    window.show_progress(dm.COPYING, 3 * GB, 10 * GB)
    assert window.amount.text().startswith("3.0 GB of 10.0 GB")
    # A minute for 3 GB copied; 7 GB to copy and 10 GB to check remain: about 6 minutes.
    assert window.amount.text().endswith("about 6 minutes left")
    assert window.bar.value() == 150                    # copying is the first half of the work
    assert window.steps[0].font().bold() and not window.steps[1].font().bold()
    clock.now += 60
    window.show_progress(dm.CHECKING, 2 * GB, 10 * GB)
    assert window.bar.value() == 600
    assert window.steps[0].text().startswith("✓") and window.steps[1].font().bold()


def test_the_time_left_waits_for_a_few_seconds_of_progress():
    clock = Clock()
    window = mw.MoveWindow(journal(), clock=clock)
    window.show_progress(dm.COPYING, 0, 10 * GB)
    clock.now += 2
    window.show_progress(dm.COPYING, 1 * GB, 10 * GB)
    assert window.amount.text() == "1.0 GB of 10.0 GB"
    clock.now += 400
    window.show_progress(dm.CHECKING, 99 * GB // 10, 10 * GB)
    assert window.amount.text().endswith("less than a minute left")


def test_deleting_has_no_cancel_and_says_the_data_was_moved():
    window = mw.MoveWindow(journal())
    window.show_progress(dm.DELETING, 1 * GB, 4 * GB)
    assert not window.cancel_button.isEnabled()
    assert TO in window.note.text() and "Cancel" not in window.note.text()
    assert window.steps[2].font().bold()


def test_cancel_asks_the_move_to_stop_once():
    window = mw.MoveWindow(journal())
    assert window.cancel_requested() is False
    window.cancel_button.click()
    assert window.cancel_requested() is True
    assert not window.cancel_button.isEnabled()
    assert "Cancelling" in window.cancel_button.text()


def test_closing_the_window_before_the_switch_is_a_cancel_and_it_stays_open():
    window = mw.MoveWindow(journal())
    event = QCloseEvent()
    window.closeEvent(event)
    assert not event.isAccepted() and window.cancel_requested() is True


def test_closing_the_window_after_the_switch_does_nothing():
    window = mw.MoveWindow(journal())
    window.show_progress(dm.DELETING, 0, 1)
    event = QCloseEvent()
    window.closeEvent(event)
    assert not event.isAccepted() and window.cancel_requested() is False


def test_the_cancel_window_and_the_old_copy_s_window():
    cancelling = mw.MoveWindow(journal(), cancel=True)
    assert "Cancelling" in cancelling.heading.text() and FROM in cancelling.note.text()
    assert cancelling.cancel_button.isHidden()
    after = mw.MoveWindow(journal(step=dm.DELETING), after_switch=True)
    assert FROM in after.heading.text() and after.cancel_button.isHidden()
    assert [s.text() for s in after.steps] == ["Delete the old copy"]


def test_in_hebrew_it_reads_right_to_left_with_paths_and_sizes_isolated(monkeypatch):
    monkeypatch.setattr(mw.genizah_core, "CURRENT_LANG", "he")
    window = mw.MoveWindow(journal(), clock=Clock())
    window.show_progress(dm.COPYING, 1 * GB, 4 * GB)
    assert window.layoutDirection().name == "RightToLeft"
    assert LRI + TO + PDI in window.heading.text()
    assert LRI + "1.0 GB" + PDI in window.amount.text()
    assert not any(c.isascii() and c.isalpha() for c in window.steps[0].text())


# --------------------------------------------------------------------------- running it

def test_run_moves_on_a_worker_thread_and_returns_the_outcome():
    def script(m):
        m.progress(dm.COPYING, 1, 2)
        assert m.cancelled() is False
    mover = StandIn(script=script, outcome=dm.Outcome(dm.MOVED, kept=["x"]))
    outcome = mw.run(mover)
    assert outcome.result == dm.MOVED and outcome.kept == ["x"]
    assert mover.calls == ["run"] and mover.thread is not threading.main_thread()


def test_run_with_cancel_cancels():
    mover = StandIn()
    assert mw.run(mover, cancel=True).result == dm.CANCELLED
    assert mover.calls == ["cancel"]


def test_cancel_in_the_window_reaches_the_move():
    started, seen = threading.Event(), []

    def script(m):
        started.set()
        while not m.cancelled():
            threading.Event().wait(0.01)
        seen.append("cancelled")

    mover = StandIn(script=script, outcome=dm.Outcome(dm.CANCELLED))
    windows = []
    real = mw.MoveWindow

    def remember(*a, **k):
        windows.append(real(*a, **k))
        return windows[-1]

    mw.MoveWindow, saved = remember, mw.MoveWindow
    try:
        QTimer.singleShot(50, lambda: started.wait(5) and windows[0].cancel_button.click())
        assert mw.run(mover).result == dm.CANCELLED
    finally:
        mw.MoveWindow = saved
    assert seen == ["cancelled"]


def test_a_move_that_raises_ends_as_failed_rather_than_hanging():
    def script(m):
        raise RuntimeError("a bug")
    outcome = mw.run(StandIn(script=script))
    assert outcome.result == dm.FAILED and outcome.problem.code == "failed"


@pytest.mark.parametrize("quiet", [False, True])
def test_a_quiet_move_that_ends_at_once_shows_no_window(monkeypatch, quiet):
    """A folder chosen at the first run (``Journal.quiet``): the window shows only once the move
    has run for a while, as after the switch; any other move shows it at once."""
    shown = []
    monkeypatch.setattr(mw.MoveWindow, "show", lambda self: shown.append(self))
    j = journal()
    j.quiet = quiet
    assert mw.run(StandIn(j)).result == dm.MOVED
    loop = QEventLoop()
    QTimer.singleShot(mw.AFTER_SWITCH_DELAY_MS + 100, loop.quit)
    loop.exec()
    assert len(shown) == (0 if quiet else 1)


def test_the_window_is_gone_when_run_returns():
    mw.run(StandIn())
    loop = QEventLoop()
    QTimer.singleShot(0, loop.quit)
    loop.exec()
    assert not any(isinstance(w, mw.MoveWindow) and w.isVisible() for w in APP.topLevelWidgets())


# --------------------------------------------------------------------------- what it says at the end

def test_moved_says_where_the_data_is_and_what_became_of_the_old_copy():
    text = mw.outcome_text(journal(), dm.Outcome(dm.MOVED))
    assert TO in text and FROM in text and "deleted" in text
    kept = mw.outcome_text(journal(delete_source=False), dm.Outcome(dm.MOVED))
    assert "older copy" in kept and FROM in kept


def test_kept_files_and_folders_are_named_at_most_five():
    files = [os.path.join(FROM, "data", f"f{i}.db") for i in range(7)]
    text = mw.outcome_text(journal(), dm.Outcome(dm.MOVED, kept=files))
    assert files[0] in text and files[4] in text and files[5] not in text and "2 more" in text
    folders = mw.outcome_text(journal(), dm.Outcome(dm.CANCELLED, kept_folders=[os.path.join(TO, "Index")]))
    assert os.path.join(TO, "Index") in folders and FROM in folders


def test_unfinished_says_the_program_tries_again():
    text = mw.outcome_text(journal(), dm.Outcome(dm.UNFINISHED, left=["x"]))
    assert TO in text and "tries again" in text


@pytest.mark.parametrize("result", [dm.CANCELLED, dm.FAILED, dm.STOPPED])
def test_a_move_that_did_not_happen_says_why_and_where_the_data_is(result):
    problem = pick.Problem("room", "There is not enough room.")
    text = mw.outcome_text(journal(), dm.Outcome(result, problem))
    assert text.startswith("There is not enough room.")
    if result != dm.STOPPED:
        assert FROM in text
    assert mw.outcome_text(journal(), dm.Outcome(result))           # no problem: still a sentence


def test_each_outcome_has_a_title():
    titles = {r: mw.outcome_title(dm.Outcome(r)) for r in
              (dm.MOVED, dm.UNFINISHED, dm.CANCELLED, dm.FAILED, dm.STOPPED)}
    assert all(titles.values()) and titles[dm.MOVED] == titles[dm.UNFINISHED]
