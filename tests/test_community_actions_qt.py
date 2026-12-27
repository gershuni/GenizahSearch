# -*- coding: utf-8 -*-
"""Doing something off the UI thread and coming back to it (desktop/community_actions.py)."""
import sys
import threading

import pytest
from PyQt6.QtWidgets import QPushButton, QWidget

from desktop import community_actions as actions
from desktop import corrections_ui
from tests.community_fakes import ME, Db, refuse_real_clients
from tests.community_window import APP, UI, jobs, make_client, pump, settle

pytestmark = pytest.mark.gui


@pytest.fixture(autouse=True)
def no_exception_in_a_qt_callback(monkeypatch):
    raised = []
    monkeypatch.setattr(sys, 'excepthook', lambda *exc: raised.append(exc))
    refuse_real_clients(monkeypatch)
    yield
    assert raised == [], [str(e[1]) for e in raised]


@pytest.fixture
def said(monkeypatch):
    said = []
    monkeypatch.setattr(actions, 'say', lambda _asker, text: said.append(text))
    return said


@pytest.fixture
def asker():
    asker = QWidget()
    yield asker
    pump(lambda: not jobs())


@pytest.fixture
def client(tmp_path, monkeypatch):
    return make_client(tmp_path, monkeypatch, Db())


def test_the_work_is_done_on_a_thread_and_its_answer_comes_back_here(asker):
    where, button = [], QPushButton(asker)
    gate = threading.Event()

    def work():
        gate.wait(3)
        where.append(threading.current_thread())
        return 5
    actions.run(asker, work, lambda answer: where.append((answer, threading.current_thread())), button)
    assert not button.isEnabled() and where == []
    gate.set()
    settle()
    assert where[0] is not UI and where[1] == (5, UI) and button.isEnabled()


def test_what_it_raised_is_the_answer(asker):
    came = []

    def work():
        raise ValueError('no')
    actions.run(asker, work, came.append)
    settle()
    assert isinstance(came[0], ValueError)


@pytest.mark.parametrize('gone', ['asker', 'button'])
def test_nothing_is_called_on_what_is_gone(gone):
    asker, came, gate = QWidget(), [], threading.Event()
    button = QPushButton(asker)
    actions.run(asker, lambda: gate.wait(3), came.append, button)
    from PyQt6 import sip
    sip.delete(asker if gone == 'asker' else button)
    gate.set()
    settle()
    APP.processEvents()
    assert came == ([] if gone == 'asker' else [True])


def _write(asker, client, result, said=None, **more):
    done, asked = [], []

    def work(client_of, user):
        asked.append((client_of(), user, threading.current_thread() is UI))
        if isinstance(result, Exception):
            raise result
        return result
    actions.write(asker, client, 'Please login first', work, done.append, **more)
    settle()
    return done, asked


def test_a_write_has_the_readers_own_client_and_id(asker, client, said):
    done, asked = _write(asker, client, {'success': True, 'row': {}})
    assert done == [{'success': True, 'row': {}}] and asked == [(client._client, ME, False)] and said == []


@pytest.mark.parametrize('result,words', [
    ({'error': 'x', 'no_rows': True}, 'Nothing was changed. You may not have permission.'),
    ({'error': 'x'}, 'It could not be saved. Try again later.'), (ValueError('x'), 'It could not be saved. Try again later.')])
def test_one_that_was_not_saved_is_said_and_is_never_a_success(asker, client, said, result, words):
    done, _asked = _write(asker, client, result)
    assert done == [] and said == [words]


def test_it_can_have_its_own_words(asker, client, said):
    _write(asker, client, {'error': 'x'}, failed='The answer was not sent')
    assert said == ['The answer was not sent']


def test_a_sign_in_that_ended_meanwhile_is_said_and_nothing_is_written(asker, client, said, monkeypatch):
    monkeypatch.setattr(client, 'is_logged_in', lambda: False)
    done, asked = _write(asker, client, {'success': True})
    assert (done, asked, said) == ([], [], ['Please login first'])


@pytest.mark.parametrize('signs_in', [True, False])
def test_signed_out_it_offers_the_way_in_and_goes_on_only_after_it(asker, client, said, monkeypatch, signs_in):
    user, client.current_user = client.current_user, None
    offered = []

    def offer(_window, client_, text):
        offered.append(text)
        client_.current_user = user if signs_in else None
        return signs_in
    monkeypatch.setattr(corrections_ui, 'signed_in', offer)
    done, asked = _write(asker, client, {'success': True})
    assert offered == ['Please login first'] and len(done) == len(asked) == int(signs_in)
