# -*- coding: utf-8 -*-
"""Switching to the Community tab returns while the server has not answered (GS-78), and a read that failed is
never shown as "there is nothing" (GS-79).

The tab's first showing asked the server on the UI thread: on 2026-12-09 that froze the whole window for about a
minute. Now desktop/community_refresh.py's worker makes every request, and what this computer kept is shown first.

Every test drives the program's own window class -- the tab switch (QTabWidget.currentChanged into _on_tab_changed,
as the window connects it), the sign-out (_refresh_community_panels) and the worker's answers -- on a GenizahGUI
with only its QMainWindow half built. The corrections client is the real one, its cache under tmp_path; its database
is tests/community_fakes.py's, which records the thread of each request and holds it until the test lets it answer.
"""
import json
import sys
import threading
import time

import pytest
from PyQt6 import sip
from PyQt6.QtCore import QEvent
from PyQt6.QtWidgets import QMainWindow, QPushButton, QTabWidget, QWidget

import genizah_app
from desktop.community_refresh import PRIVATE, PUBLIC, Loader
from tests.community_fakes import ME, MS_A, MS_B, OTHER, Db, answer, correction, join, note, post, puzzle, refuse_real_clients
from tests.community_window import APP, UI, make_client, pump, settle, without_pictures

pytestmark = pytest.mark.gui


@pytest.fixture(autouse=True)
def no_exception_in_a_qt_callback(monkeypatch):
    """An exception inside a Qt callback reaches sys.excepthook, not the test."""
    raised = []
    monkeypatch.setattr(sys, 'excepthook', lambda *exc: raised.append(exc))
    yield
    assert raised == [], [str(e[1]) for e in raised]


@pytest.fixture
def db(monkeypatch):
    refuse_real_clients(monkeypatch)
    without_pictures(monkeypatch, {})
    db = Db(discoveries=[post(1, title='Fresh find'), post(2, title='A secret', is_anonymous=True, user_id=OTHER),
                         post(3, title='My own', user_id=ME, is_anonymous=True)],
            corrections=[correction(4), correction(5, MS_B, author_id=ME, status='pending')],
            comments=[note(6, content='a fresh note'), note(7, author_id=ME, content='for my eyes', is_public=False)],
            fragment_joins=[join(8, MS_A, MS_B)], published_joins=[puzzle('p1')],
            discovery_responses=[answer(9, 1)])
    yield db
    db.release()


@pytest.fixture
def client(tmp_path, monkeypatch, db):
    return make_client(tmp_path, monkeypatch, db)


class Host(genizah_app.GenizahGUI):
    def __init__(self):  # the real window without its UI: only QMainWindow's own
        QMainWindow.__init__(self)


@pytest.fixture
def window(client, db):
    host = Host()
    host.corrections_client = client
    host.meta_mgr = None
    host.community_tab = host.create_community_tab()
    host.tabs = QTabWidget()
    host.tabs.addTab(QWidget(), 'Search')
    host.tabs.addTab(host.community_tab, 'Community')
    host.tabs.currentChanged.connect(host._on_tab_changed)   # as the window connects it
    yield host
    db.release()
    if not sip.isdeleted(host):
        host.community_tab.loader.stop()
    settle(10)
    if not sip.isdeleted(host):
        host.tabs.deleteLater()
        host.deleteLater()


def titles(window):
    return [row.title for row in window.community_tab.list.rows()]


def answered(window):
    return pump(lambda: not window.community_tab.loader.busy(), 10)


def kept(client, db, **more):
    """What an earlier session left in the client's file, as the tab leaves it."""
    rows = {'discoveries': [post(20, title='Kept find')], 'corrections': [], 'comments': [note(21, content='a kept note')],
            'fragment_joins': [], 'published_joins': [], 'discovery_responses': []}
    client.set_cached_data(PUBLIC, {'rows': {**rows, **more}, 'people': {p['id']: p for p in db.rows['profiles']},
                                    'replies': {'20': 2}, 'failed': []})


# ---------------------------------------------------------------------------


def test_switching_to_the_tab_returns_while_the_server_is_held_and_shows_what_was_kept(window, client, db):
    kept(client, db)
    db.hold()
    t0 = time.monotonic()
    window.tabs.setCurrentIndex(1)
    took = time.monotonic() - t0
    assert took < 1.0, f'switching to the Community tab held the UI thread for {took:.1f}s'
    assert pump(lambda: 'Kept find' in titles(window), 5), 'what this computer kept is not shown while it waits'
    assert not window.community_tab.notice_line.isVisibleTo(window.community_tab)      # nothing failed: it is on its way
    assert db.on(UI) == []

    db.release()
    assert answered(window), "the server's answer never reached the tab"
    settle()
    shown = titles(window)
    assert 'Fresh find' in shown and 'Kept find' not in shown
    assert db.on(UI) == [], 'the tab asked the server on the UI thread'
    assert {what for what, _thread in db.calls} >= {
        'is the server there', 'is the account signed in', 'select discoveries', 'select corrections', 'select comments',
        'select fragment_joins', 'select published_joins', 'select profiles'}


def test_a_second_visit_asks_nothing_until_it_is_refreshed(window, db):
    window.tabs.setCurrentIndex(1)
    assert answered(window)
    settle()
    asked = len(db.calls)
    window.tabs.setCurrentIndex(0)
    window.tabs.setCurrentIndex(1)
    settle()
    assert len(db.calls) == asked
    window.community_tab.again.click()
    assert answered(window)
    assert len(db.calls) > asked


def test_the_answer_is_kept_without_the_name_behind_an_anonymous_post(window, client, db):
    window.tabs.setCurrentIndex(1)
    assert answered(window)
    whose = {row['title']: row['user_id'] for row in client.get_cached_data(PUBLIC)['rows']['discoveries']}
    assert whose == {'Fresh find': OTHER, 'A secret': None, 'My own': ME}      # the holder's own stays theirs
    private = client.get_cached_data(PRIVATE)
    assert private['user'] == ME
    assert [row['content'] for row in private['rows']['comments']] == ['for my eyes']
    assert [row['id'] for row in private['rows']['corrections']] == [5]


def test_a_sign_out_forgets_whose_an_anonymous_post_was(window, client, db):
    """The file is there for whoever uses the computer next."""
    window.tabs.setCurrentIndex(1)
    assert answered(window)
    assert ME in client.cache_file.read_text(encoding='utf-8')
    client.current_user = None
    window._refresh_community_panels(cached_only=True)
    assert answered(window)
    posts = json.loads(client.cache_file.read_text(encoding='utf-8'))[PUBLIC]['rows']['discoveries']
    assert {row['title']: row['user_id'] for row in posts} == {'Fresh find': OTHER, 'A secret': None, 'My own': None}


def test_what_was_kept_by_the_earlier_tab_is_forgotten(window, client, db):
    client.set_cached_data('discoveries', [{'id': 1, 'author_username': 'someone@example.org'}])
    window.tabs.setCurrentIndex(1)
    assert answered(window)
    assert client.get_cached_data('discoveries') is None and client.get_cached_data(PUBLIC)


def test_a_refresh_asked_for_while_one_runs_replaces_it(window, db):
    db.hold()
    window.tabs.setCurrentIndex(1)
    first = window.community_tab.loader.worker
    window.community_tab.again.click()
    second = window.community_tab.loader.worker
    assert second is not first
    shown = []
    window.community_tab.loader._on_shown = lambda what, show=window.community_tab.show_community: (shown.append(what), show(what))
    db.release()
    assert answered(window)
    assert first.wait(5000) and second.wait(5000)
    settle()
    assert len([what for what in shown if what.community]) == 1, 'the answer of the replaced fetch was shown too'
    assert len(db.asked('select fragment_joins')) == 1, 'the replaced fetch went on reading'


def test_a_sign_out_drops_the_answer_of_the_account_that_left_and_its_private_rows(window, client, db):
    kept(client, db)
    client.set_cached_data(PRIVATE, {'user': ME, 'rows': {'corrections': [], 'comments': [
        note(7, author_id=ME, content='for my eyes', is_public=False)]}})
    db.hold()
    window.tabs.setCurrentIndex(1)
    worker = window.community_tab.loader.worker
    assert pump(lambda: 'Kept find' in titles(window), 5)
    window.community_tab.show_view('mine')
    assert any('for my eyes' in row.lead for row in window.community_tab.list.rows())

    client.current_user = None                         # signed out meanwhile
    asked = len(db.calls)
    window._refresh_community_panels(cached_only=True)
    db.release()
    assert worker.wait(5000)
    settle()
    assert len(db.calls) == asked, 'the sign-out asked the server'
    tab = window.community_tab
    assert tab.view == 'all' and not tab.kinds['mine'].isVisibleTo(tab)
    assert 'Kept find' in titles(window) and 'Fresh find' not in titles(window)
    assert not tab.notice_line.isVisibleTo(tab), 'a sign-out is not a server that does not answer'
    assert not any('for my eyes' in row.lead for row in tab.list.rows())
    assert client.get_cached_data(PRIVATE) is None


def test_offline_what_was_kept_stays_and_is_said_to_be_kept(window, client, db):
    kept(client, db)
    db.online = False
    window.tabs.setCurrentIndex(1)
    assert answered(window)
    tab = window.community_tab
    assert 'Kept find' in titles(window)
    assert tab.notice.full_text == genizah_app.tr('No answer from the server. This is what was saved on this computer.')
    assert tab.notice_line.isVisibleTo(tab) and tab.notice_again.isVisibleTo(tab)
    assert db.asked('select discoveries') == []
    db.online = True
    tab.notice_again.click()
    assert answered(window)
    assert 'Fresh find' in titles(window) and not tab.notice_line.isVisibleTo(tab)


@pytest.mark.parametrize('how', ['no connection', 'no table answers'])
def test_with_nothing_kept_it_says_that_it_could_not_be_loaded(window, db, how):
    db.online = how != 'no connection'
    db.broken = set(db.rows) if db.online else set()
    window.tabs.setCurrentIndex(1)
    assert answered(window)
    tab = window.community_tab
    words = [label.text() for label in tab.message.findChildren(genizah_app.QLabel)]
    assert genizah_app.tr('The Community page could not be loaded') in words
    assert genizah_app.tr('Nothing here yet.') not in words
    assert tab.stack.currentWidget() is tab.message


def test_a_sign_out_with_nothing_kept_does_not_say_the_computer_is_offline(window, client, db):
    """GS-79: the panels said "Offline" after every sign-out that found nothing kept."""
    window.tabs.setCurrentIndex(1)
    assert answered(window)
    client.clear_cache()
    client.current_user = None
    window._refresh_community_panels(cached_only=True)
    assert answered(window)
    tab = window.community_tab
    assert 'Fresh find' in titles(window), 'what was read before the sign-out is still public'
    assert tab.stack.currentWidget() is not tab.message and not tab.notice_line.isVisibleTo(tab)


def test_one_table_that_fails_keeps_its_kept_rows_and_the_others_are_new(window, client, db):
    kept(client, db)
    db.broken = {'comments'}
    window.tabs.setCurrentIndex(1)
    assert answered(window)
    tab = window.community_tab
    assert tab.shown.stale == frozenset({'notes'})
    assert tab.notice.full_text == genizah_app.tr('Some of this could not be loaded now.')
    assert 'Fresh find' in titles(window)
    assert any('a kept note' in row.lead for row in tab.list.rows())


@pytest.mark.parametrize('was_kept', [True, False])
def test_answers_that_cannot_be_counted_do_not_lose_what_was_read(window, client, db, was_kept):
    """The count raised through the whole refresh: nothing of it was shown or kept."""
    if was_kept:
        kept(client, db)
    client.current_user = None
    db.broken = {'discovery_responses'}
    window.tabs.setCurrentIndex(1)
    assert answered(window)
    tab = window.community_tab
    assert not tab.shown.saved and 'Fresh find' in titles(window)
    assert tab.notice.full_text == genizah_app.tr('Some of this could not be loaded now.')
    assert client.get_cached_data(PUBLIC)['rows']['discoveries']
    # A post is not said to have no answers when their number is not known
    assert tab.list.choose(next(row.key for row in tab.list.rows() if row.title == 'Fresh find'))
    settle()
    said = [label.text() for label in tab.reader.findChildren(genizah_app.QLabel)]
    assert genizah_app.tr('The answers could not be loaded.') in said


def test_a_part_that_fails_with_nothing_kept_is_said_and_is_not_empty(window, db):
    db.broken = {'corrections'}
    window.tabs.setCurrentIndex(1)
    assert answered(window)
    tab = window.community_tab
    tab.kinds['corrections'].click()
    words = [label.text() for label in tab.message.findChildren(genizah_app.QLabel)]
    assert genizah_app.tr('This part could not be loaded') in words and genizah_app.tr('Nothing here yet.') not in words


def _said(window, *texts):
    tab = window.community_tab
    assert tab.stack.currentWidget() is tab.message
    words = [label.text() for label in tab.message.findChildren(genizah_app.QLabel) if label.isVisibleTo(tab.message)]
    return [genizah_app.tr(text) in words for text in texts]


def _again(window):
    message = window.community_tab.message
    return genizah_app.tr('Load again') in [b.text() for b in message.findChildren(QPushButton) if b.isVisibleTo(message)]


SOME, NOTHING = 'Some of this could not be loaded now.', 'Nothing here yet.'


@pytest.mark.parametrize('view', ['all', 'mine'])
def test_everything_and_mine_are_not_empty_when_a_part_of_them_failed(window, db, view):
    """Neither is one part, so what failed was never looked at: "Nothing here yet.", with no way to load it again."""
    for table in ('discoveries', 'corrections', 'comments', 'fragment_joins', 'published_joins'):
        db.rows[table] = []
    db.broken = {'corrections'}
    window.tabs.setCurrentIndex(1)
    assert answered(window)
    window.community_tab.kinds[view].click()
    assert _said(window, SOME, NOTHING) == [True, False] and _again(window)
    db.broken = set()
    window.community_tab.refresh()
    assert answered(window)
    assert _said(window, SOME, NOTHING) == [False, True] and not _again(window), 'read, and there is nothing'


def test_ones_own_rows_that_could_not_be_read_are_said_in_mine_alone(window, db, monkeypatch):
    def fail(*_a):
        raise TimeoutError('no answer')
    monkeypatch.setattr('shared.community.read_own', fail)
    db.rows['discoveries'] = [post(1, title='Fresh find')]
    window.tabs.setCurrentIndex(1)
    assert answered(window)
    tab = window.community_tab
    assert not tab.notice_line.isVisibleTo(tab)
    tab.kinds['mine'].click()
    assert _said(window, SOME, NOTHING) == [True, False] and _again(window)


def test_an_empty_view_of_kept_rows_says_that_the_server_did_not_answer(window, client, db):
    kept(client, db)
    db.online = False
    window.tabs.setCurrentIndex(1)
    assert answered(window)
    window.community_tab.kinds['joins'].click()
    assert _said(window, NOTHING, 'No answer from the server. This is what was saved on this computer.') == [True, True]
    assert _again(window)


def test_an_empty_view_is_not_called_empty_before_the_server_answered(window, client, db):
    kept(client, db)
    db.hold()
    window.tabs.setCurrentIndex(1)
    assert pump(lambda: 'Kept find' in titles(window), 5)
    window.community_tab.kinds['joins'].click()
    assert _said(window, 'Loading...', NOTHING) == [True, False]
    db.release()
    assert answered(window)
    assert len(titles(window)) == 2


def test_signed_out_no_row_of_ones_own_is_asked_for(window, client, db):
    client.current_user = None
    window.tabs.setCurrentIndex(1)
    assert answered(window)
    settle()
    assert len(db.asked('select corrections')) == 1 and len(db.asked('select comments')) == 1
    assert db.asked('is the account signed in') == [] and db.asked('rpc my_discovery_response_ids') == []
    assert not window.community_tab.kinds['mine'].isVisibleTo(window.community_tab)


def test_an_answer_after_the_window_is_gone_reaches_nothing(window, client, db, monkeypatch):
    came = []
    answers = Loader._answered
    monkeypatch.setattr(Loader, '_answered', lambda self, *what: (came.append(what), answers(self, *what)))
    db.hold()
    window.tabs.setCurrentIndex(1)
    worker = window.community_tab.loader.worker
    window.tabs.deleteLater()
    window.deleteLater()
    APP.sendPostedEvents(None, QEvent.Type.DeferredDelete.value)
    assert sip.isdeleted(window)
    db.release()
    assert worker.wait(5000)
    pump(seconds=0.3)
    assert came == []


def test_every_request_of_the_first_visit_is_off_the_ui_thread_for_a_reviewer_too(client, db, window):
    client.current_user.role = 'admin'
    window.tabs.setCurrentIndex(1)
    assert answered(window)
    settle()
    assert window.community_tab.shown.news.to_review == 0       # the only one that waits is the reviewer's own
    assert threading.current_thread() is UI and db.on(UI) == []
