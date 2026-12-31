# -*- coding: utf-8 -*-
"""A shelfmark typed in a box is looked up in a thread (desktop/shelfmark_lookup.py): the window goes on
meanwhile, what was typed opens once the answer is in, and only if it is still what the box says."""
import threading
import time
from types import MethodType, SimpleNamespace

import pytest

pytest.importorskip("PyQt6.QtWidgets")

from PyQt6.QtTest import QTest
from PyQt6.QtWidgets import QApplication, QLineEdit

from desktop import shelfmark_lookup

pytestmark = pytest.mark.gui

_APP = QApplication.instance() or QApplication([])
FOUND = {"sys_id": "990000000000000001", "options": [], "selected_shelfmark": "T-S 12.123"}


class _Meta:
    """A catalogue that answers when it is let to."""

    def __init__(self, answer=FOUND, slow=True):
        self.answer, self.asked, self.threads, self.ready = answer, [], [], threading.Event()
        if not slow:
            self.ready.set()

    def resolve_system_by_shelfmark(self, text, limit=100):
        self.asked.append(text)
        self.threads.append(threading.current_thread())
        assert self.ready.wait(20)
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer

    def parse_part_identifier(self, text):
        return text, text == "MS. Heb. d. 29/2"


@pytest.fixture
def made():
    """A window's box, and what acts on it as the real ones do: ask, then open the answer."""
    kept = []

    def make(meta):
        box, said, opened = QLineEdit(), [], []
        win = SimpleNamespace(meta_mgr=meta, statusBar=lambda: SimpleNamespace(showMessage=lambda text, _ms: said.append(text)))

        def go():
            if not shelfmark_lookup.ask(win, box, go):
                opened.append(shelfmark_lookup.answer(win, box.text().strip()))
        box.returnPressed.connect(go)
        box.show()
        kept.append((box, meta))
        return SimpleNamespace(win=win, box=box, go=go, opened=opened, said=said, meta=meta)
    yield make
    for box, meta in kept:
        meta.ready.set()
        box.close()
        box.deleteLater()
    QTest.qWait(20)


def _until(done, most=10.0):
    end = time.monotonic() + most
    while not done() and time.monotonic() < end:
        QTest.qWait(10)
    assert done()


def test_the_window_goes_on_while_a_shelfmark_is_looked_up(made):
    it = made(_Meta())
    it.box.setText(" Tischendorf Ms. 17 ")
    start = time.monotonic()
    it.go()
    assert time.monotonic() - start < 5 and it.opened == []        # the catalogue has not answered
    it.go()                                                        # Enter again asks nothing more
    _until(lambda: it.said)
    assert "Tischendorf Ms. 17" in it.said[0]
    it.meta.ready.set()
    _until(lambda: it.opened)
    assert it.opened == [FOUND] and it.meta.asked == ["Tischendorf Ms. 17"]
    assert it.meta.threads[0] is not threading.main_thread()
    it.go()                                                        # the answer was given once
    _until(lambda: len(it.opened) == 2)
    assert len(it.meta.asked) == 2


def test_an_answer_that_is_there_at_once_is_acted_on_at_once(made):
    it = made(_Meta(slow=False))
    it.box.setText("T-S 12.123")
    it.go()
    assert it.opened == [FOUND] and len(it.meta.asked) == 1
    QTest.qWait(50)
    assert it.opened == [FOUND] and it.said == []                  # its signal comes to nothing after that


@pytest.mark.parametrize("change", ["another", "gone"])
def test_what_is_no_longer_asked_opens_nothing(made, change):
    it = made(_Meta())
    it.box.setText("T-S 12.123")
    it.go()
    if change == "another":
        it.box.setText("T-S 12.12")
    else:
        it.box.hide()
    it.meta.ready.set()
    _until(lambda: it.win._shelf_lookup is None)
    assert it.opened == []


def test_a_second_shelfmark_takes_the_place_of_the_first(made):
    it = made(_Meta())
    for typed in ("T-S 1.1", "T-S 2.2"):
        it.box.setText(typed)
        it.go()
    it.meta.ready.set()
    _until(lambda: it.opened)
    QTest.qWait(50)
    assert it.opened == [FOUND] and it.meta.asked == ["T-S 1.1", "T-S 2.2"]


@pytest.mark.parametrize("slow", [True, False])
def test_a_lookup_that_fails_found_nothing(made, slow):
    it = made(_Meta(RuntimeError("no catalogue"), slow))
    it.box.setText("T-S 12.123")
    it.go()
    it.meta.ready.set()
    _until(lambda: it.opened)
    assert it.opened == [{}] and len(it.meta.asked) == 1


def test_an_oxford_part_is_not_looked_up(made):
    it = made(_Meta())
    it.box.setText("MS. Heb. d. 29/2")
    assert shelfmark_lookup.ask(it.win, it.box, it.go) is False and it.meta.asked == []


def test_the_startup_work_gives_way_to_it(made):
    from shared import background_work
    it = made(_Meta())
    it.box.setText("T-S 12.123")
    it.go()
    _until(lambda: it.meta.asked)
    assert it.meta.threads[0].ident in background_work._user_threads
    it.meta.ready.set()
    _until(lambda: it.opened)
    _until(lambda: it.meta.threads[0].ident not in background_work._user_threads)


# -- the boxes a shelfmark is typed in ---------------------------------------------------------------

def _joins_lab(meta):
    from desktop.join_workbench import JoinWorkbenchWindow
    lab = SimpleNamespace(meta_mgr=meta, coldstart_input=QLineEdit(), opened=[])
    lab._open_sid = lambda sid, _otherwise="": lab.opened.append(sid)
    lab._cold_start_open = MethodType(JoinWorkbenchWindow._cold_start_open, lab)
    return lab, lab.coldstart_input, lab._cold_start_open


def _reading_desk(meta):
    from genizah_app import GenizahGUI
    win = SimpleNamespace(meta_mgr=meta, browse_rd_shelf_input=QLineEdit(), opened=[])
    win._browse_rd_add_resolved = lambda sid, _text: win.opened.append(sid)
    for name in ("_browse_rd_add_by_shelfmark", "_browse_rd_resolve_shelfmark"):
        setattr(win, name, MethodType(getattr(GenizahGUI, name), win))
    return win, win.browse_rd_shelf_input, win._browse_rd_add_by_shelfmark


def _browse(meta):
    from desktop import browse_bars
    return _with_browse(meta, "browse_go_box", lambda win: browse_bars.go(win))


def _top(meta):
    from desktop.top_go_to import TopGoTo

    def go(win):
        TopGoTo.go(SimpleNamespace(_win=win, field=win.browse_go_box, _wait=lambda _typed: False, go=lambda: go(win)))
    return _with_browse(meta, "browse_go_box", go)


def _with_browse(meta, name, go):
    """Browse as far as the manuscript a shelfmark names: the real way there, with nothing drawn."""
    from genizah_app import GenizahGUI
    from tests.test_scroll_to_first_match_qt import _browse_load_host
    win = _browse_load_host()
    win.meta_mgr, win.opened, win.searcher = meta, [], object()
    win.browse_sys_input, win.browse_shelf_input, win.browse_fl_input = QLineEdit(), QLineEdit(), QLineEdit()
    win.browse_tab, win.current_browse_sid, win.browse_reading_desk_active = None, None, False
    win.last_browse_field = "shelf"
    win.browse_text, win.browse_viewer = QLineEdit(), SimpleNamespace(load_images=lambda _images: None)
    meta.get_part_for_folio = lambda sid: win.opened.append(sid) or "a part"
    win._browse_load_part = lambda _part, target_folio=None: setattr(win, "current_browse_sid", target_folio)
    for quiet in ("_set_active_tab", "_set_last_browse_field", "_sync_browse_cite_button", "_browse_message"):
        setattr(win, quiet, lambda *_a, **_k: None)
    win._catalogue_has_shelfmark = lambda _text: False
    for real in ("_browse_open_field", "go_to"):
        setattr(win, real, MethodType(getattr(GenizahGUI, real), win))
    box = QLineEdit()
    setattr(win, name, box)
    return win, box, lambda: go(win)


@pytest.mark.parametrize("where", [_browse, _top, _reading_desk, _joins_lab])
def test_every_box_looks_a_shelfmark_up_in_a_thread_and_once(where, monkeypatch):
    from desktop import edit_mode
    monkeypatch.setattr(edit_mode, "leave_browse", lambda _win: True)
    meta = _Meta()
    win, box, go = where(meta)
    box.show()
    try:
        box.setText("T-S 12.123")
        go()                                    # on the window's own thread this would wait for the answer
        assert win.opened == [] and threading.main_thread() not in meta.threads
        meta.ready.set()
        _until(lambda: win.opened)
        assert win.opened == [FOUND["sys_id"]] and meta.asked == ["T-S 12.123"]
        assert threading.main_thread() not in meta.threads
    finally:
        meta.ready.set()
        box.close()
