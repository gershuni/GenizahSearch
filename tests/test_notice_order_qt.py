# -*- coding: utf-8 -*-
"""One notice bar at a time over the tabs, and the bars of a start (desktop/notice_order.py).

GUI lane: run with `python scripts/run_gui_tests.py` (one file per process).
"""
from __future__ import annotations

import os

os.environ.setdefault("QT_QPA_PLATFORM", "offscreen")

import pytest  # noqa: E402
from PyQt6.QtCore import QElapsedTimer  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QLabel, QVBoxLayout, QWidget  # noqa: E402

from desktop import notice_order, telemetry  # noqa: E402
from desktop.notice_order import OneAtATime  # noqa: E402
from genizah_app import GenizahGUI  # noqa: E402

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
_APP.setDoubleClickInterval(30)
NAMES = ('tour', 'update', 'news', 'question', 'tip')


def _until(true, ms=5000):
    """Wait for *true*, however busy the computer is; whether it came."""
    clock = QElapsedTimer()
    clock.start()
    while not true() and clock.elapsed() < ms:
        QTest.qWait(10)
    return true()


@pytest.fixture
def host():
    made = QWidget()
    column = QVBoxLayout(made)
    for name in NAMES:
        bar = QLabel(name)
        bar.hide()
        column.addWidget(bar)
        setattr(made, name, bar)
    made.notices = OneAtATime(made, *(getattr(made, name) for name in NAMES))
    made.show()
    yield made
    made.close()
    made.deleteLater()


def _up(host):
    return [name for name in NAMES if not getattr(host, name).isHidden()]


def test_the_first_in_the_order_is_up_and_the_others_wait(host):
    for name in reversed(NAMES):
        getattr(host, name).show()
        assert _up(host) == [name]
    for name in NAMES:
        assert _up(host) == [name]
        getattr(host, name).hide()
    assert _up(host) == [] and not host.notices.any()


def test_a_later_bar_waits_from_the_start(host):
    host.tour.show()
    host.update.show()                          # a check for a new version answers during the tour
    assert _up(host) == ['tour']
    host.tour.hide()
    assert _up(host) == ['update']


def test_a_bar_the_user_asks_for_is_up_at_once_and_the_others_come_after_it(host):
    host.news.show()
    host.update.show()
    host.tip.show()
    assert _up(host) == ['update']
    host.notices.put_first(host.tip)
    assert _up(host) == ['tip']
    host.tip.show()                             # its text changes: still there
    assert _up(host) == ['tip']
    host.tip.hide()
    assert _up(host) == ['update']
    host.update.hide()
    host.tip.show()                             # asked for by the program: in its place again
    assert _up(host) == ['news']
    host.notices.put_first(host.tip)
    host.tour.show()                            # begun since: it comes first, as always
    assert _up(host) == ['tour']
    host.notices.drop(host.tour)
    assert _up(host) == ['news']
    host.notices.put_first(host.question)       # one that is not asked for changes nothing
    assert _up(host) == ['news']


def _under_the_mouse(host, bar):
    host.layout().activate()
    return host.childAt(bar.geometry().center())


def test_a_bar_in_anothers_place_ignores_the_second_click_of_a_double_click(host):
    host.update.show()
    assert _under_the_mouse(host, host.update) is host.update
    host.tip.show()
    host.update.hide()
    assert _up(host) == ['tip'] and _under_the_mouse(host, host.tip) is None
    host.tour.show()                            # one that comes first, in that moment
    assert _up(host) == ['tour'] and _under_the_mouse(host, host.tour) is None
    assert _until(lambda: _under_the_mouse(host, host.tour) is host.tour)


def test_a_bar_that_waits_can_be_dropped(host):
    host.tour.show()
    host.news.show()
    host.notices.drop(host.news)
    host.tour.hide()
    assert _up(host) == []


# -- a start --------------------------------------------------------------------------------------

class _Check:
    running = True

    def isRunning(self):  # noqa: N802 - Qt API
        return self.running


@pytest.mark.parametrize('name', ['update_thread', '_shelf_tree_opener', '_passage_load_in_flight'])
def test_the_news_waits_for_what_is_still_opening(start, name):
    busy = _Check()
    setattr(start, name, True if name == '_passage_load_in_flight' else busy)
    notice_order.begin(start)
    QTest.qWait(30)
    assert start.asked == []
    busy.running = False
    if name == '_passage_load_in_flight':
        start._passage_load_in_flight = False
    QTest.qWait(40)
    assert start.asked == ['news', 'question', 'tip']


@pytest.fixture
def start(host, monkeypatch):
    monkeypatch.setattr(notice_order, 'SETTLED_MS', 1)
    monkeypatch.setattr(notice_order, 'LOOK_MS', 10)
    monkeypatch.setattr(notice_order, 'CHECK_MS', 60)
    host.asked = []
    host.whats_new = type('N', (), {'offer': lambda self: host.asked.append('news')})()
    host._maybe_show_telemetry_reask = lambda: host.asked.append('question')
    host._maybe_show_startup_tip = lambda: host.asked.append('tip')
    return host


def test_the_bars_are_asked_for_once_the_check_has_answered(start):
    start.update_thread = _Check()
    notice_order.begin(start)
    QTest.qWait(30)
    assert start.asked == []
    start.update_thread.running = False
    QTest.qWait(40)
    assert start.asked == ['news', 'question', 'tip']


def test_a_check_that_does_not_answer_is_not_waited_for(start):
    start.update_thread = _Check()
    notice_order.begin(start)
    QTest.qWait(250)
    assert start.asked == ['news', 'question', 'tip']


def test_news_that_fails_does_not_cost_the_others(start):
    start.whats_new = None
    notice_order.begin(start)
    QTest.qWait(40)
    assert start.asked == ['question', 'tip']


@pytest.mark.parametrize('up', [None, 'update', 'news'])
def test_the_question_is_not_spent_under_another_bar(host, monkeypatch, up):
    """It may be asked a few times only: it is recorded as asked when it is, not before."""
    recorded = []
    monkeypatch.setattr(telemetry, 'should_reask_consent', lambda _version: True)
    monkeypatch.setattr(telemetry, 'record_consent_ask', recorded.append)
    host.question.show_reask = host.question.show
    host.telemetry_consent_bar = host.question
    if up:
        getattr(host, up).show()
    GenizahGUI._maybe_show_telemetry_reask(host)
    assert _up(host) == [up or 'question']
    assert len(recorded) == (0 if up else 1)
