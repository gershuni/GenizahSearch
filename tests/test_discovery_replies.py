# -*- coding: utf-8 -*-
"""Replies to community discoveries on the website.

Three faults stopped replies working:
- no tracked file created ``discovery_responses``, and production has no such table;
- the reply box sat inside the ``except`` of the replies renderer, so it appeared only
  when rendering the replies had failed;
- a failed post showed the database's raw error text.

The table now comes from ``migrations/create_discovery_responses_table.sql``. Until it
answers, the card shows no replies section at all; once it answers, the card shows the
replies and, for a signed-in visitor, the reply box. Reads ask for ``public_user_id``
(NULL for an anonymous reply), never ``user_id``, which the API does not expose.

The render tests build the real feed card (``create_feed_item``) and open it the way
the page does, through the expansion's change handler.
"""
from __future__ import annotations

import asyncio
import functools
import itertools
from types import SimpleNamespace

import pytest
from nicegui import ui
from nicegui.client import Client
from nicegui.testing.general import prepare_simulation
from postgrest.exceptions import APIError

import web.supabase_client as supabase_client

_paths = itertools.count()


def _sync(test):
    """Runs an async test on its own event loop (the suite has no asyncio plugin)."""
    @functools.wraps(test)
    def run(*args, **kwargs):
        return asyncio.run(test(*args, **kwargs))
    return run

_MISSING_TABLE = {'code': 'PGRST205', 'message': "Could not find the table 'public.discovery_responses' in the schema cache"}


class _Query:
    def __init__(self, db, table):
        self.db, self.table, self.calls = db, table, []

    def __getattr__(self, name):
        def step(*args, **kwargs):
            self.calls.append((name, args, kwargs))
            return self
        return step

    def execute(self):
        self.db.executed.append((self.table, self.calls))
        error = self.db.errors.get(self.table)
        if error is not None:
            raise error
        if self.table == 'profiles':
            return SimpleNamespace(data=list(self.db.profiles))
        if any(name == 'insert' for name, _a, _k in self.calls):
            return SimpleNamespace(data=[])   # returning=minimal: no row comes back
        if self.table == 'discoveries':
            return SimpleNamespace(data=[dict(r) for r in self.db.discoveries])
        rows = [dict(r) for r in self.db.replies]
        for name, args, _k in self.calls:
            if name == 'in_':
                rows = [r for r in rows if r.get(args[0]) in args[1]]
        total = len(rows)
        for name, args, _k in self.calls:
            if name == 'range':
                rows = rows[args[0]:args[1] + 1]
        if self.db.row_cap is not None:   # the server's own cap on rows per request
            rows = rows[:self.db.row_cap]
        counted = any(name == 'select' and k.get('count') for name, _a, k in self.calls)
        return SimpleNamespace(data=rows, count=total if counted else None)


class _FakeSupabase:
    def __init__(self, replies=(), profiles=(), errors=None, discoveries=(), row_cap=None):
        self.replies, self.profiles = list(replies), list(profiles)
        self.discoveries, self.row_cap = list(discoveries), row_cap
        self.errors = dict(errors or {})
        self.executed = []

    def table(self, name):
        return _Query(self, name)

    def calls_on(self, table):
        return [calls for t, calls in self.executed if t == table]


@pytest.fixture(autouse=True)
def _fresh_state(monkeypatch):
    monkeypatch.setattr(supabase_client, '_discovery_responses_ready', None)


# ---------------------------------------------------------------------------
# The client functions
# ---------------------------------------------------------------------------

def test_a_read_asks_for_public_user_id_and_never_user_id():
    db = _FakeSupabase(
        replies=[{'id': 1, 'discovery_id': 7, 'public_user_id': 'u1', 'content': 'signed',
                  'is_anonymous': False, 'created_at': '2026-12-01T10:00:00Z'},
                 {'id': 2, 'discovery_id': 7, 'public_user_id': None, 'content': 'anon',
                  'is_anonymous': True, 'created_at': '2026-12-01T11:00:00Z'}],
        profiles=[{'id': 'u1', 'full_name': 'Named Person', 'username': 'named'}],
    )
    rows = supabase_client.get_discovery_responses(7, client=db)

    [calls] = db.calls_on('discovery_responses')
    [select] = [args for name, args, _k in calls if name == 'select']
    columns = [c.strip() for c in select[0].split(',')]
    assert 'user_id' not in columns and '*' not in columns, columns
    assert 'public_user_id' in columns
    assert ('eq', ('discovery_id', 7), {}) in calls

    signed, anonymous = rows
    assert signed['profiles']['full_name'] == 'Named Person'
    assert anonymous['profiles'] == {}
    assert supabase_client.discovery_responses_ready() is True


@pytest.mark.parametrize('code', ['PGRST205', '42P01', 'PGRST204', '42703', '42501'])
def test_a_schema_error_returns_nothing_and_marks_the_table_not_ready(code):
    db = _FakeSupabase(errors={'discovery_responses': APIError({'code': code, 'message': 'x'})})
    assert supabase_client.get_discovery_responses(7, client=db) == []
    assert supabase_client.discovery_responses_ready() is False


def test_the_first_read_after_the_migration_makes_it_ready():
    missing = _FakeSupabase(errors={'discovery_responses': APIError(_MISSING_TABLE)})
    supabase_client.get_discovery_responses(7, client=missing)
    assert supabase_client.discovery_responses_ready() is False
    supabase_client.get_discovery_responses(7, client=_FakeSupabase())
    assert supabase_client.discovery_responses_ready() is True


def test_a_passing_error_is_raised_and_does_not_change_what_is_known_about_the_table():
    # Returning [] would draw "No responses yet" over replies that exist.
    supabase_client.get_discovery_responses(7, client=_FakeSupabase())
    timeout = _FakeSupabase(errors={'discovery_responses': TimeoutError('read timed out')})
    with pytest.raises(TimeoutError):
        supabase_client.get_discovery_responses(7, client=timeout)
    assert supabase_client.discovery_responses_ready() is True


def test_nothing_is_ready_before_any_read():
    assert supabase_client.discovery_responses_ready() is False


def test_a_post_inserts_with_returning_minimal_and_succeeds_without_a_row(monkeypatch):
    from postgrest import ReturnMethod

    db = _FakeSupabase()
    monkeypatch.setattr(supabase_client, 'get_user_client', lambda: db)
    result = supabase_client.create_discovery_response(7, 'u1', 'a reply', is_anonymous=True)

    assert result == {'success': True}
    [calls] = db.calls_on('discovery_responses')
    [(args, kwargs)] = [(a, k) for name, a, k in calls if name == 'insert']
    assert args[0] == {'discovery_id': 7, 'user_id': 'u1', 'content': 'a reply', 'is_anonymous': True}
    assert kwargs.get('returning') == ReturnMethod.minimal


# ---------------------------------------------------------------------------
# The reply count on a collapsed card (no column on discoveries keeps it)
# ---------------------------------------------------------------------------

def test_the_feed_count_reads_only_discovery_id_for_every_card_at_once():
    db = _FakeSupabase(replies=[{'discovery_id': 7}, {'discovery_id': 7},
                                {'discovery_id': 9}, {'discovery_id': 11}])
    assert supabase_client.count_discovery_responses([7, 9, None, 7], client=db) == {7: 2, 9: 1}

    [calls] = db.calls_on('discovery_responses')
    [select] = [args for name, args, _k in calls if name == 'select']
    assert select == ('discovery_id',)
    assert ('in_', ('discovery_id', [7, 9]), {}) in calls
    assert supabase_client.discovery_responses_ready() is True


def test_the_feed_count_follows_the_servers_total_past_a_row_cap():
    db = _FakeSupabase(replies=[{'discovery_id': 7}] * 5 + [{'discovery_id': 9}] * 2, row_cap=3)
    assert supabase_client.count_discovery_responses([7, 9], client=db) == {7: 5, 9: 2}
    assert len(db.calls_on('discovery_responses')) == 3


def test_without_the_table_the_feed_count_is_empty_and_not_ready():
    db = _FakeSupabase(errors={'discovery_responses': APIError(_MISSING_TABLE)})
    assert supabase_client.count_discovery_responses([7], client=db) == {}
    assert supabase_client.discovery_responses_ready() is False


def test_the_feed_gives_each_discovery_its_reply_count(monkeypatch):
    db = _FakeSupabase(
        discoveries=[{'id': 7, 'type': 'discovery', 'title': 'a', 'created_at': '2026-12-01T09:00:00Z'},
                     {'id': 9, 'type': 'discovery', 'title': 'b', 'created_at': '2026-12-01T08:00:00Z'}],
        replies=[{'discovery_id': 7}, {'discovery_id': 7}])
    monkeypatch.setattr(supabase_client, 'get_client', lambda: db)
    feed = supabase_client.get_feed_items(item_type='discovery')
    assert {i['id']: i['response_count'] for i in feed['items']} == {'discovery_7': 2, 'discovery_9': 0}


# ---------------------------------------------------------------------------
# The feed card
# ---------------------------------------------------------------------------

@pytest.fixture
def card(monkeypatch):
    """Builds a discovery card on a fake Supabase and opens it; returns the client."""
    import web.auth_state as auth_state
    import web.pages.discoveries as discoveries

    harness = SimpleNamespace(db=_FakeSupabase(), signed_in=True, notes=[])

    async def run_now(_semaphore, fn, *args, **kwargs):
        return fn(*args, **kwargs)

    monkeypatch.setattr(discoveries, 'bounded_io_bound', run_now)
    monkeypatch.setattr(discoveries, 'get_user_client', lambda: harness.db)
    monkeypatch.setattr(supabase_client, 'get_user_client', lambda: harness.db)
    monkeypatch.setattr(auth_state.GlobalAuthState, 'is_logged_in',
                        staticmethod(lambda: harness.signed_in))
    monkeypatch.setattr(auth_state.GlobalAuthState, 'get_user_id', staticmethod(lambda: 'u1'))
    monkeypatch.setattr(discoveries.ui, 'notify',
                        lambda message, **kw: harness.notes.append((message, kw.get('type'))))
    monkeypatch.setenv('GENIZAH_STORAGE_SECRET', 'x' * 40)
    prepare_simulation()

    async def open_card():
        item = {'id': 'discovery_7', 'item_type': 'discovery', 'title': 'A find',
                'content_preview': 'Some text', 'created_at': '2026-12-01T09:00:00Z',
                'author': {'id': 'u2', 'is_anonymous': False}, 'upvotes': 0, 'downvotes': 0}
        with Client(ui.page(f'/_discovery_replies_probe_{next(_paths)}')) as client:
            discoveries.create_feed_item(item)
        [expansion] = [e for e in client.elements.values()
                       if isinstance(e, ui.expansion) and e._change_handlers]
        with client:
            for handler in expansion._change_handlers:
                await handler(SimpleNamespace(value=True))
        return client

    harness.open_card = open_card
    return harness


def _reply_boxes(client):
    return [e for e in client.elements.values() if isinstance(e, ui.textarea)]


def _texts(client):
    return [getattr(e, 'text', '') for e in client.elements.values()]


def _submit_handler(client):
    """The reply button's own callback (``on_click`` wraps it in a lambda)."""
    for e in client.elements.values():
        if isinstance(e, ui.button):
            for listener in e._event_listeners.values():
                for cell in getattr(listener.handler, '__closure__', None) or ():
                    fn = cell.cell_contents
                    if getattr(fn, '__name__', '') == 'do_submit_reply':
                        return fn
    return None


@_sync
async def test_without_the_table_the_card_shows_no_replies_and_no_reply_box(card):
    card.db.errors['discovery_responses'] = APIError(_MISSING_TABLE)
    client = await card.open_card()
    assert _reply_boxes(client) == []
    assert _submit_handler(client) is None
    with client:
        from web.translations import tr
        assert tr('No responses yet') not in _texts(client)


@_sync
async def test_with_the_table_a_signed_in_visitor_gets_the_reply_box(card):
    card.db.replies = [{'id': 1, 'discovery_id': 7, 'public_user_id': None, 'content': 'anon reply',
                        'is_anonymous': True, 'created_at': '2026-12-01T10:00:00Z'}]
    client = await card.open_card()
    assert len(_reply_boxes(client)) == 1
    assert _submit_handler(client) is not None
    with client:
        from web.translations import tr
        assert tr('Anonymous') in _texts(client)


@_sync
async def test_with_the_table_a_visitor_who_is_not_signed_in_is_asked_to_sign_in(card):
    card.signed_in = False
    client = await card.open_card()
    assert _reply_boxes(client) == []
    with client:
        from web.translations import tr
        assert tr('Login to reply') in _texts(client)
        assert tr('No responses yet') in _texts(client)


@_sync
async def test_posting_a_reply_inserts_it_and_redraws_the_list(card):
    client = await card.open_card()
    [box] = _reply_boxes(client)
    box.value = '  a reply  '
    card.db.replies = [{'id': 1, 'discovery_id': 7, 'public_user_id': 'u1', 'content': 'a reply',
                        'is_anonymous': False, 'created_at': '2026-12-01T10:00:00Z'}]
    with client:
        _submit_handler(client)()
        from web.translations import tr
        assert (tr('Reply posted'), 'positive') in card.notes
    inserts = [args for calls in card.db.calls_on('discovery_responses')
               for name, args, _k in calls if name == 'insert']
    assert inserts and inserts[-1][0]['content'] == 'a reply'
    assert len(_reply_boxes(client)) >= 1


_LOAD_ERROR = 'Could not load this section. Please refresh the page.'


@_sync
async def test_a_failed_read_shows_a_failed_load_not_an_empty_list(card, monkeypatch):
    monkeypatch.setattr(supabase_client, '_discovery_responses_ready', True)   # the table answered before
    card.db.errors['discovery_responses'] = TimeoutError('read timed out')
    client = await card.open_card()
    assert _reply_boxes(client) == []
    with client:
        from web.translations import tr
        assert tr('No responses yet') not in _texts(client)
        assert tr(_LOAD_ERROR) in _texts(client)


@_sync
async def test_a_failed_read_after_a_post_shows_a_failed_load(card, monkeypatch):
    import web.pages.discoveries as discoveries

    client = await card.open_card()
    [box] = _reply_boxes(client)
    box.value = 'a reply'

    def read_times_out(*_a, **_k):
        raise TimeoutError('read timed out')

    monkeypatch.setattr(discoveries, 'get_discovery_responses', read_times_out)
    with client:
        _submit_handler(client)()
        from web.translations import tr
        assert (tr('Reply posted'), 'positive') in card.notes
        assert tr(_LOAD_ERROR) in _texts(client)
        assert tr('No responses yet') not in _texts(client)


@_sync
async def test_a_failed_post_shows_the_sites_message_not_the_databases(card):
    client = await card.open_card()
    [box] = _reply_boxes(client)
    box.value = 'a reply'
    card.db.errors['discovery_responses'] = APIError(
        {'code': '23514', 'message': 'new row violates check constraint "discovery_responses_content_check"'})
    with client:
        _submit_handler(client)()
        from web.translations import tr
        assert card.notes == [(tr('Could not post the reply. Try again later.'), 'negative')]
    assert not any('violates' in str(message) for message, _t in card.notes)
