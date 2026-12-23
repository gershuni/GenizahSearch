# -*- coding: utf-8 -*-
"""The Community tab's panels, filled without waiting on the network (GS-78).

Opening the Community tab, signing in and each panel's Refresh used to ask the server on the
UI thread: ``is_server_available()`` (a host lookup that its 0.5 s timeout does not cover),
``is_logged_in()`` (a request to the auth server) and up to nine reads. A slow or stuck answer
froze the whole window; on 2026-12-09 the first click on the tab froze it for about a minute.

Now a refresh shows at once only what this computer has -- the cached rows, the account it
holds (``current_user``), "Offline - no cached data available" when no request will be made --
and CommunityRefreshWorker makes every request on its own thread. The window fills the panels
from its result (on_community_fetched) on the UI thread, which is also where the cache is
written: the cache file is never written from two threads. One fetch runs at a time: a
refresh asked for while one runs replaces it with one fetch of both panel sets, and a sign-out
(``cached_only``) drops it, as its answers belong to the account that left.

GenizahGUI keeps only the wiring: its methods of these names ARE these functions
(``_refresh_community_panels = community_refresh.refresh_community_panels``), so each takes
the window first. Moved out of genizah_app.py, which may not grow (tests/test_size_ratchet.py).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Optional

from PyQt6.QtCore import QThread, pyqtSignal

from genizah_core import get_logger, tr
from desktop import theme
from desktop.gui_threads import _keep_until_finished, _retire_worker
from desktop.widgets.icons import list_item

logger = get_logger(__name__)

#: Every panel of the tab, in the order a full refresh fetches them.
PANELS = ('discoveries', 'corrections', 'comments', 'joins')


# ---------------------------------------------------------------------------
# The rows as the cache keeps them
# ---------------------------------------------------------------------------

def discovery_rows(discoveries):
    """get_discoveries' rows as they are cached. An anonymous discovery's username is never
    kept: the client fills it from ``profiles`` either way, and a new account's username is
    its email address."""
    return [{'id': d.id, 'title': d.title,
             'author_username': None if d.is_anonymous else d.author_username,
             'is_anonymous': d.is_anonymous, 'discovery_type': d.discovery_type,
             'shelfmark': d.shelfmark, 'document_id': d.document_id,
             'is_pinned': d.is_pinned, 'is_hidden': d.is_hidden} for d in discoveries]


def my_correction_rows(corrections):
    return [{'id': c.id, 'shelfmark': c.shelfmark, 'system_id': c.system_id, 'status': c.status,
             'corrected_text': c.corrected_text, 'page_number': c.page_number}
            for c in corrections]


def all_correction_rows(corrections):
    return [{'id': c.id, 'shelfmark': c.shelfmark, 'system_id': c.system_id,
             'author_username': c.author_username, 'status': c.status,
             'page_number': c.page_number} for c in corrections]


def comment_rows(comments):
    return [{'id': c.id, 'document_id': c.document_id, 'content': c.content,
             'author_username': c.author_username, 'page_number': c.page_number}
            for c in comments]


def join_rows(joins):
    return [{'id': j.id, 'fragment_a': j.fragment_a, 'fragment_b': j.fragment_b,
             'document_id_a': j.document_id_a, 'document_id_b': j.document_id_b,
             'relationship_type': j.relationship_type, 'notes': j.notes,
             'created_by_username': j.created_by_username} for j in joins]


# ---------------------------------------------------------------------------
# The requests, on the worker's thread
# ---------------------------------------------------------------------------

def _requests(client, panels, signed_in, is_admin):
    """(key, request) for every read a refresh of ``panels`` makes. Each request returns the
    rows as they are cached ('puzzles', which are not cached, as the client gives them)."""
    if 'discoveries' in panels:
        # Admins see the hidden discoveries too.
        yield 'discoveries', lambda: discovery_rows(
            client.get_discoveries(page_size=20, include_hidden=is_admin)[0])
    if 'corrections' in panels:
        if signed_in:
            yield 'my_corrections', lambda: my_correction_rows(client.get_my_corrections(page_size=20)[0])
        yield 'all_corrections', lambda: all_correction_rows(client.get_all_corrections(page_size=20)[0])
    if 'comments' in panels:
        if signed_in:
            yield 'my_comments', lambda: comment_rows(client.get_my_comments(page_size=20)[0])
        yield 'all_comments', lambda: comment_rows(client.get_all_comments(page_size=20)[0])
    if 'joins' in panels:
        if signed_in:
            yield 'my_joins', lambda: join_rows(client.get_my_joins(limit=20)[0])
        yield 'all_joins', lambda: join_rows(client.search_joins(source='user', limit=20)[0])
        yield 'puzzles', lambda: list(client.get_published_puzzle_joins(limit=50) or [])


def _no_answer(panels, online=False):
    return {'panels': tuple(panels), 'online': online, 'signed_in': False, 'is_admin': False,
            'my_uuid': None, 'rows': {}, 'errors': {}}


def fetch_community(client, panels, stopped: Callable[[], bool] = lambda: False):
    """Every request a refresh of ``panels`` makes, on the calling thread (the worker's).

    Returns ``{'panels', 'online', 'signed_in', 'is_admin', 'my_uuid', 'rows': {key: rows},
    'errors': {key: message}}``. When the server cannot be reached nothing else is asked
    (``online`` False). A read that fails is in ``errors``; the others are still made.
    ``stopped`` is asked before each read: a replaced fetch makes no more of them.
    """
    result = _no_answer(panels)
    if not client.is_server_available():
        return result
    result['online'] = True
    signed_in = bool(client.is_logged_in())
    user = getattr(client, 'current_user', None) if signed_in else None
    result['signed_in'] = signed_in
    result['is_admin'] = bool(user is not None and getattr(user, 'role', None) == 'admin')
    result['my_uuid'] = getattr(user, '_uuid', None)
    for key, request in _requests(client, result['panels'], signed_in, result['is_admin']):
        if stopped():
            break
        try:
            result['rows'][key] = request()
        except Exception as e:
            logger.debug("Community refresh: reading %s failed: %s", key, e)
            result['errors'][key] = str(e)
    return result


class CommunityRefreshWorker(QThread):
    """fetch_community on its own thread. ``done`` carries its result, with the window's
    ``token`` for this fetch; a cancelled worker emits nothing. (Not named ``finished``: that
    is QThread's own signal.)"""
    done = pyqtSignal(object)

    def __init__(self, client, panels, token):
        super().__init__()
        self._client = client
        self._panels = tuple(panels)
        self._token = token
        self._cancelled = False

    def cancel(self):
        self._cancelled = True

    def run(self):
        try:
            result = fetch_community(self._client, self._panels, lambda: self._cancelled)
        except Exception as e:
            logger.exception("Community refresh failed")
            result = _no_answer(self._panels, online=True)
            result['errors'] = {spec.key: str(e) for spec in _lists(self._panels)}
        result['token'] = self._token
        if not self._cancelled:
            self.done.emit(result)


# ---------------------------------------------------------------------------
# The window's side, on the UI thread
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class _List:
    """One list of the tab: which panel it belongs to, its cache key (and its key in a
    fetch's rows and errors), the window's QListWidget, and how its rows are shown."""
    panel: str
    key: str
    widget: str
    show: Callable
    signed_in_only: bool = False
    signed_out: Optional[Callable[[], str]] = None   # what it says to a reader not signed in
    error: Callable[[], str] = lambda: tr('Error')


def _show_discoveries(window, rows):
    window._discoveries_cache_data = rows
    window._filter_discoveries()   # the type chosen, hidden ones for admins only, pinned first


_LISTS = (
    _List('discoveries', 'discoveries', 'discoveries_list', _show_discoveries,
          error=lambda: tr('Error loading discoveries')),
    _List('corrections', 'my_corrections', 'my_corrections_list',
          lambda w, rows: w._populate_my_corrections_list(rows), signed_in_only=True),
    _List('corrections', 'all_corrections', 'all_corrections_list',
          lambda w, rows: w._populate_all_corrections_list(rows)),
    _List('comments', 'my_comments', 'my_comments_list',
          lambda w, rows: w._populate_comments_list(rows, w.my_comments_list),
          signed_in_only=True, signed_out=lambda: tr('Login to see your comments')),
    _List('comments', 'all_comments', 'all_comments_list',
          lambda w, rows: w._populate_comments_list(rows, w.all_comments_list, show_author=True)),
    _List('joins', 'my_joins', 'my_joins_list',
          lambda w, rows: w._populate_joins_list(rows, w.my_joins_list),
          signed_in_only=True, signed_out=lambda: tr('Login to see your joins')),
    _List('joins', 'all_joins', 'all_joins_list',
          lambda w, rows: w._populate_joins_list(rows, w.all_joins_list, show_author=True)),
)


def _lists(panels):
    return [spec for spec in _LISTS if spec.panel in panels]


def _say(widget, text, icon="info", colour=None):
    """One row in *widget*: *text* beside its icon (a fault passes the warning's)."""
    widget.clear()
    widget.addItem(list_item(text, icon, colour=colour))


def _offline_text():
    return tr('Offline - no cached data available')


def _holds_account(client):
    """Whether this computer holds a signed-in account: no request (is_logged_in makes one)."""
    return getattr(client, 'current_user', None) is not None


def _cache_shown(window):
    """{cache key: whether the list shows its cached rows}, kept on the window: a list that
    shows them keeps them when the read fails."""
    shown = getattr(window, '_community_cache_shown', None)
    if shown is None:
        shown = window._community_cache_shown = {}
    return shown


def _show_cached(window, client, spec, use_cache_first, offline, signed_in):
    """What a list shows before any answer; True when that is its cached rows."""
    widget = getattr(window, spec.widget)
    if spec.signed_in_only and not signed_in:
        widget.clear()
        if spec.signed_out:
            widget.addItem(list_item(spec.signed_out(), "info"))
        return False
    cached = client.get_cached_data(spec.key) if use_cache_first else None
    if cached:
        widget.clear()
        spec.show(window, cached)
        return True
    if offline:
        _say(widget, _offline_text())
    elif use_cache_first:
        widget.clear()   # nothing cached: empty until the answer comes
    # A Refresh (use_cache_first False) leaves what is shown until the answer comes.
    return False


def _show_fetched(window, client, spec, result, signed_in, cache_shown):
    widget = getattr(window, spec.widget)
    if spec.signed_in_only and not signed_in:
        widget.clear()
        if spec.signed_out:
            widget.addItem(list_item(spec.signed_out(), "info"))
        return
    rows = result['rows'].get(spec.key)
    if rows is not None:
        client.set_cached_data(spec.key, rows)
        widget.clear()
        spec.show(window, rows)
        return
    if cache_shown:
        return   # the cached rows stay
    if not result['online']:
        _say(widget, _offline_text())
    elif spec.key in result['errors']:
        _say(widget, f"{spec.error()}: {result['errors'][spec.key][:30]}", "warning", theme.ICON_AMBER)


def _show_puzzles(window, result, signed_in):
    """The published puzzles: not cached, so shown only from an answer."""
    window.all_puzzles_list.clear()
    window.my_puzzles_list.clear()
    puzzles = result['rows'].get('puzzles')
    if puzzles is None:
        return   # offline, or the read failed
    window._populate_puzzles_list(puzzles, window.all_puzzles_list)
    my_uuid = result.get('my_uuid') if signed_in else None
    if my_uuid:
        window._populate_puzzles_list([p for p in puzzles if p.get('user_id') == my_uuid],
                                      window.my_puzzles_list)
    else:
        window.my_puzzles_list.addItem(list_item(tr('Login to see your puzzles'), "info"))


def _start_fetch(window, panels):
    """A CommunityRefreshWorker for ``panels``. A fetch whose answer has not been shown yet is
    replaced, and the new one takes over its panels too, so none is left waiting."""
    running = getattr(window, '_community_worker', None)
    if running is not None:
        pending = getattr(window, '_community_pending', ())
        panels = tuple(p for p in PANELS if p in pending or p in panels)
        _retire_worker(running, 'done')
    window._community_token = getattr(window, '_community_token', 0) + 1
    worker = CommunityRefreshWorker(window.corrections_client, panels, window._community_token)
    worker.done.connect(window._on_community_fetched)
    window._community_worker = worker
    window._community_pending = panels
    worker.start()
    _keep_until_finished(worker)   # after start(): it lets go of a worker not running
    return worker


def _drop_fetch(window):
    running = getattr(window, '_community_worker', None)
    if running is not None:
        _retire_worker(running, 'done')
    window._community_worker = None
    window._community_pending = ()
    window._community_token = getattr(window, '_community_token', 0) + 1


def _refresh(window, panels, use_cache_first, offline):
    client = window.corrections_client
    try:
        window._update_community_header()
    except Exception:
        logger.exception("Community refresh: updating the header failed")
    signed_in = _holds_account(client)
    shown = _cache_shown(window)
    for spec in _lists(panels):
        try:
            shown[spec.key] = _show_cached(window, client, spec, use_cache_first, offline, signed_in)
        except Exception:
            shown[spec.key] = False
            logger.exception("Community refresh: showing the cached %s failed", spec.key)
    if offline:
        if 'joins' in panels:
            window.all_puzzles_list.clear()
            window.my_puzzles_list.clear()
        return None
    return _start_fetch(window, panels)


def refresh_community_panels(window, use_cache_first=True, cached_only=False):
    """Every panel of the Community tab, and its header. Returns at once: the cache now, the
    server's answer when the worker has it.

    use_cache_first: show the cached rows until the answer comes (False, as a Refresh button
    passes: leave what is shown until then). cached_only: make no request, and drop a fetch
    still running (a sign-out: its answers belong to the account that left); fresh data comes
    with the next ordinary refresh.
    """
    if cached_only:
        _drop_fetch(window)
    return _refresh(window, PANELS, use_cache_first, offline=cached_only)


def refresh_discoveries_panel(window, use_cache_first=True, skip_api_calls=False):
    return _refresh(window, ('discoveries',), use_cache_first, offline=skip_api_calls)


def refresh_corrections_panel(window, use_cache_first=True, skip_api_calls=False):
    return _refresh(window, ('corrections',), use_cache_first, offline=skip_api_calls)


def refresh_comments_panel(window, use_cache_first=True, skip_api_calls=False):
    return _refresh(window, ('comments',), use_cache_first, offline=skip_api_calls)


def refresh_joins_panel(window, use_cache_first=True, skip_api_calls=False):
    return _refresh(window, ('joins',), use_cache_first, offline=skip_api_calls)


def on_community_fetched(window, result):
    """A worker's answer, on the UI thread: each list shows the rows read (and caches them),
    or keeps its cached rows, or says why it has none."""
    if result.get('token') != getattr(window, '_community_token', None):
        return   # replaced or dropped since
    window._community_worker = None
    window._community_pending = ()
    client = window.corrections_client
    signed_in = result['signed_in'] if result['online'] else _holds_account(client)
    try:
        window._update_community_header(signed_in)
    except Exception:
        logger.exception("Community refresh: updating the header failed")
    shown = _cache_shown(window)
    for spec in _lists(result['panels']):
        try:
            _show_fetched(window, client, spec, result, signed_in, shown.get(spec.key, False))
        except Exception:
            logger.exception("Community refresh: showing %s failed", spec.key)
    if 'joins' in result['panels']:
        try:
            _show_puzzles(window, result, signed_in)
        except Exception:
            logger.exception("Community refresh: showing the published puzzles failed")
