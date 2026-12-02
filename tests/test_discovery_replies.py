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


class _Rpc:
    """The two functions the migration defines; `db.mine` holds the caller's reply ids."""

    def __init__(self, db, name, params):
        self.db, self.name, self.params = db, name, params

    def execute(self):
        self.db.rpc_calls.append((self.name, dict(self.params)))
        error = self.db.errors.get(self.name)
        if error is not None:
            raise error
        if self.name == 'my_discovery_response_ids':
            return SimpleNamespace(data=[{'id': i} for i in sorted(self.db.mine)])
        if self.name == 'delete_my_discovery_response':
            rid = self.params['p_response_id']
            if rid not in self.db.mine:
                return SimpleNamespace(data=False)
            self.db.mine.discard(rid)
            self.db.replies = [r for r in self.db.replies if r.get('id') != rid]
            return SimpleNamespace(data=True)
        raise AssertionError(f'unexpected function {self.name}')


class _FakeSupabase:
    def __init__(self, replies=(), profiles=(), errors=None, discoveries=(), row_cap=None, mine=()):
        self.replies, self.profiles = list(replies), list(profiles)
        self.discoveries, self.row_cap = list(discoveries), row_cap
        self.errors = dict(errors or {})
        self.mine = set(mine)
        self.executed, self.rpc_calls = [], []

    def table(self, name):
        return _Query(self, name)

    def rpc(self, name, params):
        return _Rpc(self, name, params)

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
# An author's own replies: which they are, and deleting one
# ---------------------------------------------------------------------------

def test_the_visitors_own_replies_come_from_the_database_function():
    db = _FakeSupabase(mine={4, 2})
    assert supabase_client.get_my_discovery_response_ids(7, client=db) == {2, 4}
    assert db.rpc_calls == [('my_discovery_response_ids', {'p_discovery_id': 7})]


@pytest.mark.parametrize('error', [
    APIError({'code': 'PGRST202', 'message': 'Could not find the function public.my_discovery_response_ids'}),
    TimeoutError('read timed out'),
])
def test_without_the_function_no_reply_is_the_visitors(error):
    # Before the migration that adds it is run, or on a failed read: no delete buttons.
    db = _FakeSupabase(mine={1}, errors={'my_discovery_response_ids': error})
    assert supabase_client.get_my_discovery_response_ids(7, client=db) == set()


@pytest.mark.parametrize('mine,expected', [
    ({5}, {'success': True}),
    (set(), {'error': 'Nothing was deleted', 'no_rows': True}),   # not theirs, or already gone
])
def test_a_delete_goes_through_the_database_function(monkeypatch, mine, expected):
    db = _FakeSupabase(mine=mine)
    monkeypatch.setattr(supabase_client, 'get_user_client', lambda: db)
    assert supabase_client.delete_discovery_response(5) == expected
    assert db.rpc_calls == [('delete_my_discovery_response', {'p_response_id': 5})]
    assert db.executed == [], 'the table itself has no DELETE grant'


def test_a_failed_delete_is_an_error_for_the_log(monkeypatch):
    db = _FakeSupabase(errors={'delete_my_discovery_response': APIError({'code': '42501', 'message': 'sign in'})})
    monkeypatch.setattr(supabase_client, 'get_user_client', lambda: db)
    result = supabase_client.delete_discovery_response(5)
    assert 'error' in result and 'no_rows' not in result and 'success' not in result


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


def _handlers(client, name):
    """The callbacks named `name` behind the page's buttons (``on_click`` wraps each in a lambda)."""
    found = []
    for e in client.elements.values():
        if isinstance(e, ui.button):
            for listener in e._event_listeners.values():
                for cell in getattr(listener.handler, '__closure__', None) or ():
                    fn = cell.cell_contents
                    if getattr(fn, '__name__', '') == name:
                        found.append(fn)
    return found


def _submit_handler(client):
    """The reply button's own callback."""
    found = _handlers(client, 'do_submit_reply')
    return found[0] if found else None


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


# ---------------------------------------------------------------------------
# Deleting one's own reply on the card
# ---------------------------------------------------------------------------

_THREE_REPLIES = [
    {'id': 1, 'discovery_id': 7, 'public_user_id': 'u1', 'content': 'my signed reply',
     'is_anonymous': False, 'created_at': '2026-12-01T10:00:00Z'},
    {'id': 2, 'discovery_id': 7, 'public_user_id': None, 'content': 'my anonymous reply',
     'is_anonymous': True, 'created_at': '2026-12-01T11:00:00Z'},
    {'id': 3, 'discovery_id': 7, 'public_user_id': 'u2', 'content': 'someone else',
     'is_anonymous': False, 'created_at': '2026-12-01T12:00:00Z'},
]


def _reply_id(handler):
    """The reply id a delete button's callback was made for."""
    cells = dict(zip(handler.__code__.co_freevars, (c.cell_contents for c in handler.__closure__)))
    return cells['rid']


def _delete_buttons(client):
    return sorted(_reply_id(fn) for fn in _handlers(client, 'do_delete_reply'))


def _confirm_delete(client, reply_id):
    [open_dialog] = [fn for fn in _handlers(client, 'do_delete_reply') if _reply_id(fn) == reply_id]
    with client:
        open_dialog()
        [confirm] = _handlers(client, 'do_confirm_delete_reply')
        confirm()


@_sync
async def test_the_visitors_own_replies_signed_and_anonymous_get_a_delete_button(card):
    card.db.replies, card.db.mine = list(_THREE_REPLIES), {1, 2}
    client = await card.open_card()
    assert _delete_buttons(client) == [1, 2]
    assert ('my_discovery_response_ids', {'p_discovery_id': 7}) in card.db.rpc_calls


@_sync
async def test_a_visitor_who_is_not_signed_in_gets_no_delete_button_and_no_lookup(card):
    card.signed_in = False
    card.db.replies, card.db.mine = list(_THREE_REPLIES), {1, 2}
    client = await card.open_card()
    assert _delete_buttons(client) == []
    assert card.db.rpc_calls == []


@_sync
async def test_before_the_function_exists_the_replies_show_without_delete_buttons(card):
    card.db.replies, card.db.mine = list(_THREE_REPLIES), {1, 2}
    card.db.errors['my_discovery_response_ids'] = APIError(
        {'code': 'PGRST202', 'message': 'Could not find the function public.my_discovery_response_ids'})
    client = await card.open_card()
    assert _delete_buttons(client) == []
    with client:
        from web.translations import tr
        assert f"{tr('Responses')} (3)" in _texts(client)
    assert len(_reply_boxes(client)) == 1


@_sync
async def test_deleting_ones_own_reply_removes_it_and_redraws_the_list(card):
    card.db.replies, card.db.mine = list(_THREE_REPLIES), {1, 2}
    client = await card.open_card()
    _confirm_delete(client, 2)
    with client:
        from web.translations import tr
        assert (tr('Reply deleted'), 'positive') in card.notes
        assert f"{tr('Responses')} (2)" in _texts(client)
    assert ('delete_my_discovery_response', {'p_response_id': 2}) in card.db.rpc_calls
    assert [r['id'] for r in card.db.replies] == [1, 3]
    assert _delete_buttons(client) == [1]


@_sync
async def test_a_delete_that_changes_nothing_says_so(card):
    card.db.replies, card.db.mine = list(_THREE_REPLIES), {1, 2}
    client = await card.open_card()
    card.db.mine = set()   # gone meanwhile, e.g. deleted in another tab
    _confirm_delete(client, 1)
    with client:
        from web.translations import tr
        assert card.notes == [(tr('Nothing was changed. You may not have permission.'), 'negative')]


@_sync
async def test_a_failed_delete_shows_the_sites_message_not_the_databases(card):
    card.db.replies, card.db.mine = list(_THREE_REPLIES), {1, 2}
    client = await card.open_card()
    card.db.errors['delete_my_discovery_response'] = APIError({'code': 'XX000', 'message': 'internal detail'})
    _confirm_delete(client, 1)
    with client:
        from web.translations import tr
        assert card.notes == [(tr('Could not delete the reply. Try again later.'), 'negative')]
    assert _delete_buttons(client) == [1, 2]


def _footer_count(client):
    """The collapsed card's reply count: (its text, whether it shows)."""
    [icon] = [e for e in client.elements.values()
              if isinstance(e, ui.icon) and e._props.get('name') == 'chat_bubble_outline']
    row = icon.parent_slot.parent
    [label] = [c for c in row.default_slot.children if isinstance(c, ui.label)]
    return label.text, row.visible


@_sync
async def test_the_footer_count_follows_a_delete(card):
    card.db.replies, card.db.mine = list(_THREE_REPLIES), {1, 2}
    client = await card.open_card()
    _confirm_delete(client, 2)
    assert _footer_count(client) == ('2', True)


@_sync
async def test_deleting_the_last_reply_hides_the_footer_count(card):
    card.db.replies, card.db.mine = [dict(_THREE_REPLIES[0])], {1}
    client = await card.open_card()
    _confirm_delete(client, 1)
    assert _footer_count(client) == ('0', False)


@_sync
async def test_the_footer_count_follows_a_post(card):
    client = await card.open_card()
    assert _footer_count(client) == ('0', False)
    [box] = _reply_boxes(client)
    box.value = 'a reply'
    card.db.replies = [dict(_THREE_REPLIES[0])]
    with client:
        _submit_handler(client)()
    assert _footer_count(client) == ('1', True)


@_sync
async def test_the_footer_count_stays_exact_past_the_servers_row_cap(card):
    # The list stops at the server's row cap (GS-326); the count after a delete must not.
    card.db.replies = [dict(_THREE_REPLIES[2], id=i) for i in range(1, 6)]
    card.db.mine, card.db.row_cap = {1}, 2
    client = await card.open_card()
    _confirm_delete(client, 1)
    assert _footer_count(client) == ('4', True)


@_sync
async def test_when_the_recount_fails_the_footer_counts_the_list(card, monkeypatch):
    import web.pages.discoveries as discoveries

    card.db.replies, card.db.mine = list(_THREE_REPLIES), {1, 2}
    client = await card.open_card()
    monkeypatch.setattr(discoveries, 'count_discovery_responses', lambda *_a, **_k: {})
    _confirm_delete(client, 2)
    assert _footer_count(client) == ('2', True)
