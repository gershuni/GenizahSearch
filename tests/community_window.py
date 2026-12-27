# -*- coding: utf-8 -*-
"""The program's window as the Community tab and its windows need it, for their tests.

``client``: the real ``SupabaseCorrectionsClient``, signed in, its cache in the test's own folder and its
database a ``community_fakes.Db``. ``window``: a real ``CommunityTab`` in a plain main window that writes down
what it is asked to open. No picture is fetched: ``Pictures.get`` answers from ``window.images``.
"""
from __future__ import annotations

import os
import threading
import time
from types import SimpleNamespace

# Its own fonts and its own drawing, as most of the desktop's tests: no window opens on the screen.
os.environ.setdefault('QT_QPA_PLATFORM', 'offscreen')

from PyQt6 import sip
from PyQt6.QtGui import QPixmap
from PyQt6.QtWidgets import QApplication, QMainWindow, QTabWidget, QWidget

import desktop.widgets.shelfmark_tree_picker as shelf_picker
from desktop import community_tab
from desktop import supabase_corrections_client as scc
from desktop.community_pictures import Picture, Pictures
from desktop.gui_threads import _ORPHANED_WORKERS
from tests.community_fakes import ME, NAMES

APP = QApplication.instance() or QApplication([])
UI = threading.main_thread()


def pump(done=lambda: False, seconds: float = 5.0) -> bool:
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        APP.processEvents()
        if done():
            return True
        time.sleep(0.005)
    return done()


def jobs() -> list:
    """The threads of the tab and its windows that still run."""
    return [job for job in APP.findChildren(shelf_picker._Job) if job.isRunning()] + list(_ORPHANED_WORKERS)


def settle(seconds: float = 5.0) -> None:
    """Until nothing runs and every answer has come."""
    assert pump(lambda: not jobs(), seconds), 'a thread still runs'
    APP.processEvents()
    APP.processEvents()


def make_client(tmp_path, monkeypatch, db, role: str = 'contributor', signed_in: bool = True):
    client = scc.SupabaseCorrectionsClient(config_path=tmp_path / 'corrections')
    client._client = db
    client.current_user = scc.User(id=1, email='r@example.org', username='ruth', full_name='Ruth Example', role=role,
                                   _uuid=ME) if signed_in else None
    db.online = True
    monkeypatch.setattr(client, 'is_server_available', lambda **_k: (db.answer('is the server there'), db.online)[1])
    monkeypatch.setattr(client, 'is_logged_in',
                        lambda: client.current_user is not None and (db.answer('is the account signed in'), True)[1])
    return client


class Catalogue:
    """The names of the four manuscripts, and what a typed shelfmark finds."""
    found: dict = {}

    def get_meta_for_id(self, sys_id):
        return NAMES.get(sys_id, 'Unknown'), ''

    def resolve_system_by_shelfmark(self, typed):
        answer = self.found.get(typed, {})
        if isinstance(answer, Exception):
            raise answer
        return answer


class Pages:
    """The index's pages: three images in every manuscript, or those whose numbers are in ``numbers``."""
    def __init__(self):
        self.asked, self.numbers = [], {}

    def get_browse_page(self, sys_id, p_num=1, volume_ie=None, absolute_index=None):
        numbers = self.numbers.get(sys_id, (1, 2, 3))
        if not numbers:                 # no transcription
            self.asked.append((sys_id, p_num, volume_ie, threading.current_thread() is UI))
            return {'p_num': p_num, 'total_pages': 0, 'full_header': ''}
        if absolute_index is not None:
            p_num = numbers[absolute_index]
        self.asked.append((sys_id, p_num, volume_ie, threading.current_thread() is UI))
        p_num = max((n for n in numbers if n <= p_num), default=numbers[0])         # the one before a missing one
        return {'p_num': p_num, 'total_pages': len(numbers), 'full_header': f'{sys_id}_{volume_ie or "IE1"}_P{p_num}_FL{p_num}'}


class Window(QMainWindow):
    """The parts of the program's window that the tab uses, each call written down in ``did``."""

    def __init__(self, client):
        super().__init__()
        self.corrections_client = client
        self.meta_mgr, self.searcher = Catalogue(), Pages()
        self.did, self.images = [], {}
        self.browse_tab, self.browse_reading_desk_active = QWidget(), False
        self.community_tab = self.create_community_tab()
        self.tabs = QTabWidget()
        self.tabs.addTab(QWidget(), 'Search')
        self.tabs.addTab(self.community_tab, 'Community')
        self.setCentralWidget(self.tabs)
        self._puzzle_window = SimpleNamespace(_load_document=lambda document: self.did.append(('puzzle', document)))

    def create_community_tab(self):
        return community_tab.build(self)

    def __getattr__(self, name):
        if name in ('_set_active_tab', 'open_result_in_browse', '_browse_document_by_shelfmark', '_open_puzzle_window',
                    '_open_document_result_dialog', '_browse_enter_reading_desk', '_browse_rd_take_from_shelf',
                    'open_join_workbench'):
            return lambda *what: self.did.append((name, *what))
        raise AttributeError(name)

    def said(self) -> str:
        return self.statusBar().currentMessage()


def without_pictures(monkeypatch, images: dict) -> None:
    """No picture is fetched; *images*: the ones there are, by ``(sys_id, page)`` or by address."""
    def get(_self, what, width=0):
        key = (what.sys_id, what.page) if hasattr(what, 'sys_id') else what
        if key not in images:
            return Picture()
        number, total = images[key]
        pixmap = QPixmap(60, 80)
        pixmap.fill()
        return Picture(pixmap, number, total)
    monkeypatch.setattr(Pictures, 'get', get)


def read(window, view: str = '') -> None:
    """Show the tab and wait for the server's answer."""
    window.community_tab.entered()
    answered(window)
    if view:
        window.community_tab.show_view(view)
        settle()


def answered(window) -> None:
    assert pump(lambda: not window.community_tab.loader.busy(), 10), 'the answer never reached the tab'
    settle()


def close(window) -> None:
    if not sip.isdeleted(window):
        window.community_tab.loader.stop()
        pump(lambda: not jobs(), 10)
        window.close()
        window.deleteLater()
        APP.processEvents()
