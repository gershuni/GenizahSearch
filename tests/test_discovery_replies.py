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

What the post page does with them: tests/test_community_post.py.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest
from postgrest.exceptions import APIError

import web.supabase_client as supabase_client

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


def test_every_reply_is_read_past_the_servers_row_cap():
    # The list stopped at the server's cap on rows per request, and the newest replies were the ones left out.
    db = _FakeSupabase(replies=[{'id': i, 'discovery_id': 7, 'public_user_id': None, 'content': 'x',
                                 'is_anonymous': True, 'created_at': f'2026-12-01T10:00:0{i}Z'} for i in range(7)],
                       row_cap=3)
    assert [r['id'] for r in supabase_client.get_discovery_responses(7, client=db)] == list(range(7))
