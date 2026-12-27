# -*- coding: utf-8 -*-
"""The Community tab's data, read without waiting on the network (GS-78).

``Loader.start`` returns at once. What this computer kept from the last time is shown first, built on the
worker's thread too, and then what the server answers: one worker makes every request (is the server there,
is the account still signed in, the tables, the account's own rows, its notices). Everything the tab shows is
one ``Shown``; it is put together by shared/community.py, as the website's page is.

A read that failed is never shown as "there is nothing" (GS-79):

* no answer at all: the kept rows stay, marked ``saved``; with none kept, ``Shown.community`` is None;
* one table failed: its kept rows are shown and the part is in ``Shown.stale``; with none kept it is in
  ``community.failed``.

What is kept is written on the UI thread alone, in the client's cache file: the public rows (``PUBLIC``), an
anonymous post without its author's id unless it is the holder's own, and the account's private rows
(``PRIVATE``) with its id. A sign-out (``cached_only``) drops a fetch still running, as its answers belong to
the account that left, and forgets the private rows and whose the holder's own anonymous posts are.

One fetch runs at a time: a new one replaces it, and the answer of the one replaced reaches nothing.
Tests: tests/test_community_tab_off_ui_thread.py.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from typing import Any, Callable, Optional

from PyQt6.QtCore import QObject, QThread, pyqtSignal

from genizah_core import get_logger
from desktop.gui_threads import _keep_until_finished, _retire_worker
from shared import community as model
from shared import community_notices as notices
from shared.community_store import count_answers

logger = get_logger(__name__)

#: The client's cache: the public rows, and the signed-in account's private ones with its id.
PUBLIC, PRIVATE = 'community', 'community_own'
#: Among the parts of ``mine`` that failed: the account's updates (``Shown.news``).
NEWS = 'news'
#: What the tab kept before it was built on shared/community.py: forgotten when it is found.
_OLD_KEYS = ('discoveries', 'all_corrections', 'my_corrections', 'all_comments', 'my_comments', 'all_joins', 'my_joins')
REVIEWERS = ('reviewer', 'editor', 'admin')


@dataclass(frozen=True)
class Account:
    """Who is signed in on this computer, as the client holds it."""
    id: str = ''
    role: str = ''
    name: str = ''

    @property
    def admin(self) -> bool:
        return self.role == 'admin'


@dataclass(frozen=True)
class Shown:
    """What the tab shows. ``community`` is None when there is nothing to show: never an empty one instead."""
    community: Optional[model.Community] = None
    mine: model.Community = model.Community()
    news: notices.News = notices.News()
    account: Account = Account()
    #: The server did not answer: the rows, if there are any, are the ones kept on this computer.
    saved: bool = False
    #: The parts whose rows are the kept ones, because their own read failed.
    stale: frozenset = frozenset()
    #: Nothing more is coming from this fetch.
    final: bool = True


def account_of(client: Any) -> Account:
    """The account this computer holds: no request (``is_logged_in`` makes one)."""
    user = getattr(client, 'current_user', None)
    held = getattr(user, '_uuid', None)
    if not held:
        return Account()
    return Account(held, getattr(user, 'role', '') or '', getattr(user, 'full_name', '') or getattr(user, 'username', '') or '')


def _names_of(window: Any) -> dict:
    """How the rows' manuscripts and pictures are named, for ``from_rows``; no request."""
    def shelfmark_of(sys_id: str) -> str:
        manager = getattr(window, 'meta_mgr', None)
        try:
            name = manager.get_meta_for_id(sys_id)[0] if manager is not None else ''
        except Exception:
            name = ''
        return '' if name == 'Unknown' else name or ''

    def thumbnail_of(path: str) -> str:
        from shared.puzzle_publish_service import STORAGE_BUCKET
        from shared.supabase_provider import get_url
        return f'{get_url()}/storage/v1/object/public/{STORAGE_BUCKET}/{path}'
    return {'shelfmark_of': shelfmark_of, 'thumbnail_of': thumbnail_of}


# ---------------------------------------------------------------------------
# What is kept on this computer
# ---------------------------------------------------------------------------

def _kept_rows(client: Any, account: Account) -> tuple:
    """``(public rows, private rows)`` as they were kept, each None when there are none that can be used."""
    public, private = client.get_cached_data(PUBLIC), client.get_cached_data(PRIVATE)
    if not (isinstance(public, dict) and isinstance(public.get('rows'), dict)):
        public = None
    if not (isinstance(private, dict) and account.id and private.get('user') == account.id):
        private = None
    return public, private and private.get('rows')


def to_keep(read: dict, account: Account) -> dict:
    """*read* as it is kept: whose an anonymous post is stays on the server, but for the holder's own."""
    posts = [row if not row.get('is_anonymous') or row.get('user_id') == account.id else {**row, 'user_id': None}
             for row in read['rows'].get('discoveries', ())]
    return {**read, 'rows': {**read['rows'], **({'discoveries': posts} if 'discoveries' in read['rows'] else {})}}


def _keep(client: Any, answer: dict) -> None:
    if any(client.get_cached_data(key) is not None for key in _OLD_KEYS):
        client.clear_cache()
    client.set_cached_data(PUBLIC, answer['public'])
    client.set_cached_data(PRIVATE, answer['private'])


# ---------------------------------------------------------------------------
# On the worker's thread
# ---------------------------------------------------------------------------

def _put_together(read: dict, private: Optional[dict], account: Account, names: dict, own_lost: bool = False,
                  **more: Any) -> Shown:
    """*own_lost*: the account's own rows could not be read now, and *private* is what was kept of them, if anything."""
    community = model.compare_all(model.from_rows(read, **names))
    mine = community.of(account.id)
    if private:
        mine = model.compare_all(model.with_own(mine, private, shelfmark_of=names['shelfmark_of']))
    lost = {*read.get('own_failed', ()), *((model.CORRECTIONS, model.NOTES) if own_lost else ())}
    if lost:
        mine = replace(mine, failed=mine.failed | lost)
    return Shown(community, mine, account=account, **more)


def fetch(client: Any, kept: tuple, account: Account, names: dict, show: Callable[[Shown, Optional[dict]], None],
          ask: bool = True, stopped: Callable[[], bool] = lambda: False) -> None:
    """Show what was kept, then (*ask*) what the server answers: ``show(shown, what to keep)``."""
    public, private = kept
    first = None
    if public:
        try:
            first = _put_together(public, private, account, names, final=not ask)
        except Exception as e:          # rows of another version, or a damaged file
            logger.warning('Community: the kept rows could not be used: %s', e)
            public = None
    if first or not ask:
        show(first or Shown(account=account), None)
    if not ask or stopped():
        return
    if not client.is_server_available(force_check=True):
        show(replace(first or Shown(account=account), saved=True, final=True), None)
        return
    if account.id and not client.is_logged_in():
        account = Account()
    db = client._get_client()
    if stopped():
        return
    read = model.read_rows(db, count_replies=lambda ids: count_answers(db, ids), reader=account.id)
    if stopped():
        return
    if model.nothing_read(read):
        show(replace(first or Shown(account=account), saved=True, final=True), None)
        return
    read, stale = model.with_kept(read, public)
    news, own, own_lost = notices.News(), None, False
    if account.id:
        try:
            own = model.read_own(db, account.id)
        except Exception as e:
            logger.warning("Community: the account's own rows could not be read: %s", e)
            own, own_lost = private, True
    shown = _put_together(read, own, account, names, own_lost, stale=stale)
    if account.id and not stopped():
        try:
            news = notices.build(shown.community, notices.read_own(
                account.id, db, shown.community, account.role in REVIEWERS), account.id)
        except Exception as e:
            logger.warning('Community: the notices could not be read: %s', e)
            shown = replace(shown, mine=replace(shown.mine, failed=shown.mine.failed | {NEWS}))
    show(replace(shown, news=news), {
        'public': to_keep(read, account), 'private': {'user': account.id, 'rows': own} if own is not None else None})


class CommunityRefreshWorker(QThread):
    """``fetch`` on its own thread. ``done(token, Shown, what to keep)``: the kept rows, then the server's. A
    cancelled worker emits nothing. (Not named ``finished``: that is QThread's own signal.)"""
    done = pyqtSignal(int, object, object)

    def __init__(self, token: int, *what: Any, ask: bool = True):
        super().__init__()
        self._token, self._what, self._ask = token, what, ask
        self._cancelled = False

    def cancel(self):
        self._cancelled = True

    def _show(self, shown: Shown, keep: Optional[dict]) -> None:
        if not self._cancelled:
            self.done.emit(self._token, shown, keep)

    def run(self):
        try:
            fetch(*self._what, self._show, ask=self._ask, stopped=lambda: self._cancelled)
        except Exception:
            logger.exception('Community refresh failed')
            self._show(Shown(account=self._what[2], saved=True), None)


# ---------------------------------------------------------------------------
# On the UI thread
# ---------------------------------------------------------------------------

class Loader(QObject):
    """Runs the fetches of one tab, one at a time; ``on_shown(Shown)`` gets each answer on the UI thread."""

    def __init__(self, window: Any, on_shown: Callable[[Shown], None], parent: Optional[QObject] = None):
        super().__init__(parent)
        self._window, self._on_shown = window, on_shown
        self._token = 0
        self.worker: Optional[CommunityRefreshWorker] = None

    def busy(self) -> bool:
        return self.worker is not None

    def start(self, cached_only: bool = False) -> None:
        """Read again. *cached_only*: a sign-out, with no request and the private rows forgotten."""
        self.stop()
        client = self._window.corrections_client
        account = account_of(client)
        kept = _kept_rows(client, account)
        if cached_only:
            if client.get_cached_data(PRIVATE) is not None:
                client.set_cached_data(PRIVATE, None)
            if kept[0]:
                client.set_cached_data(PUBLIC, to_keep(kept[0], account))
        worker = CommunityRefreshWorker(self._token, client, kept, account,
                                        _names_of(self._window), ask=not cached_only)
        worker.done.connect(self._answered)
        self.worker = worker
        worker.start()
        _keep_until_finished(worker)        # after start(): it lets go of a worker not running

    def stop(self) -> None:
        """Drop the fetch that runs: its answer reaches nothing."""
        self._token += 1
        if self.worker is not None:
            _retire_worker(self.worker, 'done')
            self.worker = None

    def _answered(self, token: int, shown: Shown, keep: Optional[dict]) -> None:
        if token != self._token:
            return                          # replaced or dropped since
        if shown.final:
            self.worker = None
        if keep is not None:
            _keep(self._window.corrections_client, keep)
        self._on_shown(shown)


__all__ = ['Account', 'CommunityRefreshWorker', 'Loader', 'PRIVATE', 'PUBLIC', 'Shown', 'account_of', 'fetch', 'to_keep']
