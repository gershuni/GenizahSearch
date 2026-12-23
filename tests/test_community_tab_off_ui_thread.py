# -*- coding: utf-8 -*-
"""Switching to the Community tab returns while the server has not answered (GS-78).

The tab's first showing asked the server on the UI thread: is_server_available(),
is_logged_in() and up to nine reads. On 2026-12-09 that froze the whole window for about a
minute. Now the panels show the cache at once and desktop/community_refresh.py's worker makes
every request.

Every test drives the real window -- the tab switch (QTabWidget.currentChanged into
_on_tab_changed, as the window connects it), the panels' refreshes and the worker's answer
(_on_community_fetched) -- on a GenizahGUI with only its QMainWindow half built and the real
Community tab (create_community_tab). The corrections client is the real
SupabaseCorrectionsClient, its cache under tmp_path, with every request it makes replaced by
one that records its thread and waits until the test lets the server answer. A request held
longer than HANG_S gives up and lets every later one answer at once, so the old code (which
asked on the UI thread) fails the timing in seconds rather than hanging.

GUI-marked: starts real QThreads and pumps the event loop.
"""
import sys
import threading
import time
import types

import pytest
from PyQt6.QtCore import QEvent
from PyQt6 import sip
from PyQt6.QtWidgets import QApplication, QMainWindow, QTabWidget, QWidget

import genizah_app
from desktop import community_refresh
from desktop import supabase_corrections_client as scc

pytestmark = pytest.mark.gui

APP = QApplication.instance() or QApplication([])
HANG_S = 3
USER = "u-reader"


@pytest.fixture(autouse=True)
def no_exception_in_a_qt_callback(monkeypatch):
    """An exception inside a Qt callback reaches sys.excepthook, not the test."""
    raised = []
    monkeypatch.setattr(sys, "excepthook", lambda *exc: raised.append(exc))
    yield
    assert raised == [], [str(e[1]) for e in raised]


def _discovery(id_, title, **kw):
    return scc.Discovery(id=id_, title=title, content="", author_username="named",
                         is_anonymous=False, **kw)


def _correction(id_, text):
    return types.SimpleNamespace(id=id_, shelfmark=f"T-S {id_}", system_id=f"99{id_}",
                                 status="pending", corrected_text=text, page_number=1,
                                 author_username="named")


def _comment(id_, text):
    return types.SimpleNamespace(id=id_, document_id=f"99{id_}", content=text,
                                 author_username="named", page_number=1)


def _join(id_, a, b):
    return types.SimpleNamespace(id=id_, fragment_a=a, fragment_b=b, document_id_a="991",
                                 document_id_b="992", relationship_type="physical_join",
                                 notes="", created_by_username="named")


class Server:
    """Every request the Community tab makes, held until release()."""

    def __init__(self):
        self.gate = threading.Event()
        self.calls = []
        self.online = True
        self.signed_in = True
        self.fail = {}
        self.titles = iter(())

    def release(self):
        self.gate.set()

    def answer(self, name, value):
        self.calls.append((name, threading.current_thread()))
        if not self.gate.wait(HANG_S):
            self.gate.set()   # gave up: every later request answers at once
        if name in self.fail:
            raise self.fail[name]
        return value

    def names(self, name):
        return [c for c in self.calls if c[0] == name]


@pytest.fixture
def server():
    s = Server()
    yield s
    s.release()


@pytest.fixture
def client(tmp_path, monkeypatch, server):
    """The real client (its cache under tmp_path), signed in, every request held."""
    c = scc.SupabaseCorrectionsClient(config_path=tmp_path / "corrections")
    c.current_user = scc.User(id=1, email="r@example.org", username="reader", _uuid=USER)
    answers = {
        "is_server_available": lambda *a, **k: server.answer("is_server_available", server.online),
        "is_logged_in": lambda *a, **k: server.answer("is_logged_in", server.signed_in),
        "get_discoveries": lambda *a, **k: server.answer(
            "get_discoveries", ([_discovery(7, next(server.titles, "Fresh find"))], 1)),
        "get_my_corrections": lambda *a, **k: server.answer(
            "get_my_corrections", ([_correction(3, "my fix")], 1)),
        "get_all_corrections": lambda *a, **k: server.answer(
            "get_all_corrections", ([_correction(4, "a fix")], 1)),
        "get_my_comments": lambda *a, **k: server.answer(
            "get_my_comments", ([_comment(5, "my fresh comment")], 1)),
        "get_all_comments": lambda *a, **k: server.answer(
            "get_all_comments", ([_comment(6, "a fresh comment")], 1)),
        "get_my_joins": lambda *a, **k: server.answer(
            "get_my_joins", ([_join(8, "T-S 1", "T-S 2")], 1)),
        "search_joins": lambda *a, **k: server.answer(
            "search_joins", ([_join(9, "T-S 3", "T-S 4")], 1)),
        "get_published_puzzle_joins": lambda *a, **k: server.answer(
            "get_published_puzzle_joins",
            [{"title": "My puzzle", "shelfmarks": ["T-S 1"], "user_id": USER},
             {"title": "Their puzzle", "shelfmarks": ["T-S 5"], "user_id": "someone"}]),
    }
    for name, fake in answers.items():
        monkeypatch.setattr(c, name, fake)
    return c


class Host(genizah_app.GenizahGUI):
    def __init__(self):  # the real window without its UI: only QMainWindow's own
        QMainWindow.__init__(self)


@pytest.fixture
def window(client, server):
    host = Host()
    host.corrections_client = client
    host.meta_mgr = None
    host.community_tab = host.create_community_tab()
    host.tabs = QTabWidget()
    host.tabs.addTab(QWidget(), "Search")
    host.tabs.addTab(host.community_tab, "Community")
    host.tabs.currentChanged.connect(host._on_tab_changed)   # as the window connects it
    yield host
    server.release()
    worker = getattr(host, "_community_worker", None)
    if worker is not None:
        worker.wait(10_000)
    pump_until(lambda: not any(isinstance(w, community_refresh.CommunityRefreshWorker)
                               for w in _kept()), 5)
    host.tabs.deleteLater()
    if not sip.isdeleted(host):
        host.deleteLater()


def _kept():
    from desktop.gui_threads import _ORPHANED_WORKERS
    return list(_ORPHANED_WORKERS)


def pump_until(done, seconds):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        APP.processEvents()
        if done():
            return True
        time.sleep(0.01)
    return done()


def texts(list_widget):
    return [list_widget.item(i).text() for i in range(list_widget.count())]


def answered(window):
    """Wait until the window has shown the worker's answer (on_community_fetched clears it)."""
    return pump_until(lambda: getattr(window, "_community_worker", None) is None, 10)


def switch_to_community(window):
    t0 = time.monotonic()
    window.tabs.setCurrentIndex(1)
    return time.monotonic() - t0


# ---------------------------------------------------------------------------


def test_switching_to_the_community_tab_returns_while_the_server_is_held(window, client, server):
    client.set_cached_data("discoveries", [{"id": 1, "title": "Cached find", "is_anonymous": False,
                                            "author_username": "named", "discovery_type": "discovery"}])
    took = switch_to_community(window)
    assert took < 1.0, f"switching to the Community tab held the UI thread for {took:.1f}s"
    # What this computer has is shown at once: the cache, and the account it holds.
    assert any("Cached find" in t for t in texts(window.discoveries_list))
    assert "reader" in window.community_user_label.text()
    main = threading.current_thread()
    assert [n for n, t in server.calls if t is main] == []

    server.release()
    assert answered(window), "the worker's answer never reached the window"
    assert any("Fresh find" in t for t in texts(window.discoveries_list))
    assert any("my fix" in t for t in texts(window.my_corrections_list))
    assert any("a fresh comment" in t for t in texts(window.all_comments_list))
    assert any("my fresh comment" in t for t in texts(window.my_comments_list))
    assert any("T-S 3" in t for t in texts(window.all_joins_list))
    assert [t.split("\n")[0] for t in texts(window.my_puzzles_list)] == ["My puzzle"]
    assert window.my_puzzles_list.item(0).icon().name() == "tool:puzzle"     # drawn, not an emoji
    # The answer is cached (on the UI thread), and every request was made off it.
    assert client.get_cached_data("discoveries")[0]["title"] == "Fresh find"
    assert client.get_cached_data("my_comments")[0]["content"] == "my fresh comment"
    assert {n for n, _ in server.calls} >= {"is_server_available", "is_logged_in", "get_discoveries",
                                             "get_all_corrections", "get_all_comments", "search_joins"}
    assert [n for n, t in server.calls if t is main] == []


def test_a_refresh_asked_for_while_one_runs_replaces_it_and_keeps_its_panels(window, server):
    switch_to_community(window)
    first = window._community_worker
    window._refresh_discoveries_panel(False)          # as the Refresh button calls it
    second = window._community_worker
    assert second is not first
    assert window._community_pending == community_refresh.PANELS

    server.titles = iter(["Second answer"])
    server.release()
    assert answered(window)
    assert first.wait(5000) and second.wait(5000)
    # One fetch read the discoveries: the replaced one made no read after it was replaced.
    assert len(server.names("get_discoveries")) == 1
    assert any("Second answer" in t for t in texts(window.discoveries_list))
    assert any("a fresh comment" in t for t in texts(window.all_comments_list))


def test_a_sign_out_drops_the_answer_of_the_account_that_left(window, client, server):
    switch_to_community(window)
    worker = window._community_worker
    client.current_user = None                         # signed out meanwhile
    window._refresh_community_panels(cached_only=True)
    server.release()
    assert worker.wait(5000)
    pump_until(lambda: False, 0.3)
    assert texts(window.my_comments_list) == [genizah_app.tr('Login to see your comments')]
    assert not any("my fresh comment" in t for t in texts(window.my_comments_list))
    assert client.get_cached_data("my_comments") is None


def test_offline_a_list_keeps_its_cache_or_says_it_has_none(window, client, server):
    server.online = False
    client.set_cached_data("all_comments", [{"id": 1, "document_id": "991", "content": "cached comment",
                                             "author_username": "named", "page_number": 1}])
    switch_to_community(window)
    server.release()
    assert answered(window)
    assert any("cached comment" in t for t in texts(window.all_comments_list))
    offline = genizah_app.tr('Offline - no cached data available')
    assert texts(window.discoveries_list) == [offline]
    assert texts(window.all_corrections_list) == [offline]
    assert server.names("get_discoveries") == []


def test_a_failed_read_keeps_the_cache_or_says_why(window, client, server):
    server.fail["get_discoveries"] = RuntimeError("the server said no")
    server.fail["get_all_comments"] = RuntimeError("the server said no")
    client.set_cached_data("all_comments", [{"id": 1, "document_id": "991", "content": "cached comment",
                                             "author_username": "named", "page_number": 1}])
    switch_to_community(window)
    server.release()
    assert answered(window)
    [error] = texts(window.discoveries_list)
    assert error.startswith(f"{genizah_app.tr('Error loading discoveries')}: the server said no")
    assert not window.discoveries_list.item(0).icon().isNull()                 # the warning's
    assert any("cached comment" in t for t in texts(window.all_comments_list))
    assert any("T-S 4" in t for t in texts(window.all_corrections_list))   # the other reads were made


def test_signed_out_no_reader_list_is_asked_for(window, client, server):
    client.current_user = None
    server.signed_in = False
    switch_to_community(window)
    server.release()
    assert answered(window)
    asked = {n for n, _ in server.calls}
    assert not asked & {"get_my_corrections", "get_my_comments", "get_my_joins"}
    assert texts(window.my_joins_list) == [genizah_app.tr('Login to see your joins')]
    assert [t.split("\n")[0] for t in texts(window.my_puzzles_list)] == [
        genizah_app.tr('Login to see your puzzles')]


def test_an_answer_after_the_window_is_gone_reaches_nothing(window, server):
    switch_to_community(window)
    worker = window._community_worker
    window.deleteLater()
    APP.sendPostedEvents(None, QEvent.Type.DeferredDelete.value)
    assert sip.isdeleted(window)
    server.release()
    assert worker.wait(5000)
    pump_until(lambda: False, 0.3)
    # Nothing was delivered: on_community_fetched would have cleared the pending worker.
    assert window._community_worker is worker
