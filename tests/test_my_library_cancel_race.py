# -*- coding: utf-8 -*-
"""My Library's Cancel question while the scan ends underneath it.

``_on_cancel_clicked`` asks Discard / Keep partial / Resume in a modal box, which pumps
events: the scan can finish meanwhile, and ``_on_worker_finished`` (or the error path)
sets ``self._worker = None``. The code after the box then called ``self._worker.cancel()``
on None; the AttributeError lost the user's choice. Now the choice is applied at once
when the scan has ended, or when its still-queued end arrives, never while a scan
thread could be writing.

The real MyLibraryTab methods run on a small host; the worker is a fake with the scan
worker's two end signals.
"""
from __future__ import annotations

import sys

import pytest
from PyQt6.QtCore import QCoreApplication, QObject, Qt, pyqtSignal
from PyQt6.QtWidgets import QApplication, QMessageBox, QProgressBar, QPushButton, QWidget

import desktop.my_library_tab as mlt

pytestmark = pytest.mark.gui

APP = QApplication.instance() or QApplication(sys.argv)


class FakeWorker(QObject):
    finished_signal = pyqtSignal(dict)
    error_signal = pyqtSignal(str)

    def __init__(self, running=True):
        super().__init__()
        self.running = running
        self.cancelled = False

    def isRunning(self):
        return self.running

    def cancel(self):
        self.cancelled = True


class FakeIndexer:
    _current_scan_run_id = 'run-7'

    def __init__(self):
        self.calls = []

    def discard_run(self, run_id):
        self.calls.append(('discard', run_id))

    def keep_run(self, run_id):
        self.calls.append(('keep', run_id))


class Host(QWidget):
    _on_cancel_clicked = mlt.MyLibraryTab._on_cancel_clicked
    _apply_cancel_choice_after_scan = mlt.MyLibraryTab._apply_cancel_choice_after_scan
    _apply_cancel_choice_at_scan_end = mlt.MyLibraryTab._apply_cancel_choice_at_scan_end
    _on_cancel_finished_drain = mlt.MyLibraryTab._on_cancel_finished_drain
    _on_cancel_finished_drain_error = mlt.MyLibraryTab._on_cancel_finished_drain_error
    _close_stopping_dialog = mlt.MyLibraryTab._close_stopping_dialog

    def __init__(self, worker):
        super().__init__()
        self._worker = worker
        self._indexer = FakeIndexer()
        self._unified_tree = QObject()
        self._btn_cancel = QPushButton(self)
        self._btn_cancel.setEnabled(True)
        self._progress_bar = QProgressBar(self)
        self._stopping_dialog = None
        self._pending_cancel_action = None
        self.refreshed = 0

    def _invalidate_prior_status_cache(self):
        pass

    def _refresh_folder_list_ui(self):
        self.refreshed += 1

    def _update_reset_button_state(self):
        pass

    def scan_ended(self):
        """What _on_worker_finished / _on_worker_error do to the worker reference."""
        self._worker = None

    def connect_scan(self, worker):
        """The tab's own completion slots, connected when the scan starts. Queued, as from
        the scan's thread: an end emitted while the question is open waits in the queue."""
        worker.finished_signal.connect(self._scan_finished, Qt.ConnectionType.QueuedConnection)
        worker.error_signal.connect(self._scan_finished, Qt.ConnectionType.QueuedConnection)

    def _scan_finished(self, *_):
        """_on_worker_finished / _on_worker_error, as far as the Cancel choice goes: the
        worker reference cleared, then the hook both call before any queued action."""
        self._worker = None
        hook = getattr(self, '_apply_cancel_choice_at_scan_end', None)
        if hook is not None:
            hook()


@pytest.fixture(autouse=True)
def _english(monkeypatch):
    monkeypatch.setattr(mlt, 'CURRENT_LANG', 'en')


@pytest.fixture(autouse=True)
def _slot_errors_fail(monkeypatch):
    errors = []
    monkeypatch.setattr(sys, 'excepthook', lambda *a: errors.append(a))
    yield
    assert not errors, errors


def answer(monkeypatch, label, during=lambda: None):
    """The Cancel question: ``during`` runs while it is open, then ``label`` is clicked."""
    chosen = {}

    def exec_(box):
        during()
        chosen['button'] = next(b for b in box.buttons() if b.text() == label)
        return 0
    monkeypatch.setattr(mlt.QMessageBox, 'exec', exec_)
    monkeypatch.setattr(mlt.QMessageBox, 'clickedButton', lambda box: chosen.get('button'))


@pytest.mark.parametrize('label, action', [('Discard', 'discard'), ('Keep partial', 'keep')])
def test_the_scan_ending_during_the_question_keeps_the_choice(monkeypatch, label, action):
    worker = FakeWorker()
    host = Host(worker)

    def scan_finishes():
        worker.running = False
        host.scan_ended()
    answer(monkeypatch, label, during=scan_finishes)
    host._on_cancel_clicked()
    assert host._indexer.calls == [(action, 'run-7')]
    assert not worker.cancelled and host._stopping_dialog is None
    assert host._pending_cancel_action is None and host.refreshed == 1
    assert not host._btn_cancel.isEnabled()


@pytest.mark.parametrize('end', ['finished', 'error'])
def test_a_scan_end_already_queued_when_the_question_returns_still_applies_the_choice(monkeypatch, end):
    """The scan emitted its end and exited while the question was open,
    and the UI had not handled that queued end yet. A slot connected now would never see
    that emission; the completion handler that is already connected applies the choice."""
    worker = FakeWorker()
    host = Host(worker)
    host.connect_scan(worker)

    def scan_ends_unhandled():
        worker.running = False
        if end == 'finished':
            worker.finished_signal.emit({})       # queued: not delivered while the box is open
        else:
            worker.error_signal.emit("boom")
    answer(monkeypatch, 'Discard', during=scan_ends_unhandled)
    host._on_cancel_clicked()
    assert host._indexer.calls == [] and not worker.cancelled   # its end is not handled yet
    QCoreApplication.processEvents()                            # now it is
    assert host._indexer.calls == [('discard', 'run-7')]
    assert host._pending_cancel_action is None
    QCoreApplication.processEvents()
    assert host._indexer.calls == [('discard', 'run-7')], "applied twice"


def test_a_scan_started_during_the_question_is_not_cancelled_and_the_choice_waits_for_it(monkeypatch):
    first, second = FakeWorker(), FakeWorker()
    host = Host(first)

    def first_ends_second_starts():
        first.running = False
        host._worker = second
        host.connect_scan(second)
    answer(monkeypatch, 'Keep partial', during=first_ends_second_starts)
    host._on_cancel_clicked()
    assert not second.cancelled and host._indexer.calls == []
    second.error_signal.emit("boom")
    QCoreApplication.processEvents()
    assert host._indexer.calls == [('keep', 'run-7')]


def test_both_completion_handlers_apply_a_waiting_choice_before_any_queued_action():
    """The real _on_worker_finished and _on_worker_error call the hook, and before they run
    a queued action (a new scan), so the choice never races a scan thread's writer."""
    import ast
    from pathlib import Path
    tree = ast.parse(Path(mlt.__file__).read_text(encoding='utf-8'))
    for name in ('_on_worker_finished', '_on_worker_error'):
        fn = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == name)
        lines = {}
        for node in ast.walk(fn):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                lines.setdefault(node.func.attr, node.lineno)
            if isinstance(node, ast.Attribute) and node.attr == '_queued_action' and isinstance(node.ctx, ast.Load):
                lines.setdefault('queued', node.lineno)
        assert '_apply_cancel_choice_at_scan_end' in lines, name
        assert lines['_apply_cancel_choice_at_scan_end'] < lines['queued'], name


def test_resume_leaves_a_scan_that_ended_alone(monkeypatch):
    worker = FakeWorker()
    host = Host(worker)
    answer(monkeypatch, 'Resume indexing', during=host.scan_ended)
    host._on_cancel_clicked()
    assert host._indexer.calls == [] and host._pending_cancel_action is None


def test_a_running_scan_is_cancelled_and_the_choice_applied_at_its_end(monkeypatch):
    worker = FakeWorker()
    host = Host(worker)
    host.connect_scan(worker)
    answer(monkeypatch, 'Discard')
    host._on_cancel_clicked()
    assert worker.cancelled and host._indexer.calls == []
    assert host._stopping_dialog is not None
    worker.running = False
    worker.finished_signal.emit({})
    QCoreApplication.processEvents()
    assert host._indexer.calls == [('discard', 'run-7')]
    assert host._stopping_dialog is None


def test_the_question_box_is_still_a_real_qmessagebox():
    assert mlt.QMessageBox is QMessageBox
