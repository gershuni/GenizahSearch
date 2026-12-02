# -*- coding: utf-8 -*-
"""Votes on community discoveries.

The thumbs up / down on the community page did nothing:
- the website wrote a column ``vote_type`` that ``discovery_votes`` does not have (it has
  ``vote``, 1 or -1), so every vote failed, and the button showed nothing when it did;
- nothing kept ``discoveries.upvotes`` / ``downvotes``. The desktop app wrote them
  itself, which the database allows only a discovery's author or an admin.

``migrations/add_discovery_vote_counts.sql`` makes a trigger keep the counts, and both
apps vote through its function ``cast_discovery_vote``, which reads and changes the
caller's vote in one transaction. The fake database here behaves as that function does.
"""
from __future__ import annotations

import asyncio
import functools
import itertools
import re
from pathlib import Path
from types import SimpleNamespace

import pytest
from nicegui import ui
from nicegui.client import Client
from nicegui.testing.general import prepare_simulation
from postgrest.exceptions import APIError

import web.supabase_client as supabase_client

ROOT = Path(__file__).resolve().parent.parent
MIGRATION = ROOT / "migrations" / "add_discovery_vote_counts.sql"
SETUP = ROOT / "supabase_setup.sql"

_paths = itertools.count()


def _sync(test):
    """Runs an async test on its own event loop (the suite has no asyncio plugin)."""
    @functools.wraps(test)
    def run(*args, **kwargs):
        return asyncio.run(test(*args, **kwargs))
    return run


# ---------------------------------------------------------------------------
# A fake Supabase: discovery_votes, the discoveries' counts, cast_discovery_vote
# ---------------------------------------------------------------------------

class _Query:
    def __init__(self, db, table):
        self.db, self.table, self.calls = db, table, []

    def __getattr__(self, name):
        def step(*args, **kwargs):
            self.calls.append((name, args, kwargs))
            return self
        return step

    def _matches(self, row):
        return all(row.get(args[0]) == args[1] for name, args, _k in self.calls if name == 'eq')

    def execute(self):
        db = self.db
        error = db.errors.get(self.table)
        if error is not None:
            raise error
        writes = [(n, a) for n, a, _k in self.calls if n in ('insert', 'update', 'delete', 'upsert')]
        if writes:
            # Both apps vote through cast_discovery_vote; nothing writes these tables directly.
            db.table_writes.append((self.table, writes))
            return SimpleNamespace(data=[])
        if self.table == 'discovery_votes':
            return SimpleNamespace(data=[dict(r) for r in db.votes if self._matches(r)])
        if self.table == 'discoveries':
            rows = [{'id': i, 'upvotes': up, 'downvotes': down} for i, (up, down) in db.counts().items()]
            return SimpleNamespace(data=[r for r in rows if self._matches(r)])
        return SimpleNamespace(data=[], count=0)


class _Rpc:
    def __init__(self, db, name, params):
        self.db, self.name, self.params = db, name, dict(params)

    def execute(self):
        """cast_discovery_vote as the migration defines it, for the signed-in `db.uid`."""
        db = self.db
        db.rpc_calls.append((self.name, self.params))
        error = db.errors.get(self.name)
        if error is not None:
            raise error
        if self.name != 'cast_discovery_vote':
            return SimpleNamespace(data=[])
        assert set(self.params) == {'p_discovery_id', 'p_vote', 'p_toggle'}, self.params
        did, vote, toggle = self.params['p_discovery_id'], self.params['p_vote'], self.params['p_toggle']
        if vote not in (-1, 0, 1):
            raise APIError({'code': '22023', 'message': 'a vote is 1, -1 or 0'})
        mine = [v for v in db.votes if v['discovery_id'] == did and v['user_id'] == db.uid]
        others = [v for v in db.votes if v not in mine]
        if vote == 0 or (toggle and mine and mine[0]['vote'] == vote):
            db.votes = others
        else:
            db.votes = others + [{'id': next(db.ids), 'discovery_id': did, 'user_id': db.uid, 'vote': vote}]
        if did not in db.discoveries:
            return SimpleNamespace(data=[])
        up, down = db.counts()[did]
        [my_vote] = [v['vote'] for v in db.votes if v['discovery_id'] == did and v['user_id'] == db.uid] or [None]
        return SimpleNamespace(data=[{'my_vote': my_vote, 'up_count': up, 'down_count': down}])


class _FakeSupabase:
    def __init__(self, votes=(), discoveries=(7,), uid='u1'):
        self.ids = itertools.count(100)
        self.votes = [dict(v) for v in votes]
        self.discoveries = list(discoveries)
        self.uid = uid
        self.errors = {}
        self.table_writes, self.rpc_calls = [], []

    def counts(self):
        """What the migration's trigger keeps on each discovery."""
        return {d: (sum(1 for v in self.votes if v['discovery_id'] == d and v['vote'] > 0),
                    sum(1 for v in self.votes if v['discovery_id'] == d and v['vote'] < 0))
                for d in self.discoveries}

    def table(self, name):
        return _Query(self, name)

    def rpc(self, name, params):
        return _Rpc(self, name, params)


@pytest.fixture
def db(monkeypatch):
    fake = _FakeSupabase()
    monkeypatch.setattr(supabase_client, 'get_user_client', lambda: fake)
    return fake


# ---------------------------------------------------------------------------
# The website's client function
# ---------------------------------------------------------------------------

def test_a_first_vote_stores_one_and_returns_the_new_counts(db):
    result = supabase_client.vote_discovery(7, 'up')
    assert result == {'success': True, 'action': 'recorded', 'vote': 1, 'upvotes': 1, 'downvotes': 0}
    assert db.rpc_calls == [('cast_discovery_vote', {'p_discovery_id': 7, 'p_vote': 1, 'p_toggle': True})]


def test_a_down_vote_stores_minus_one(db):
    result = supabase_client.vote_discovery(7, 'down')
    assert (result['vote'], result['upvotes'], result['downvotes']) == (-1, 0, 1)
    assert db.rpc_calls[0][1]['p_vote'] == -1


def test_the_same_vote_again_takes_it_back(db):
    db.votes = [{'id': 1, 'discovery_id': 7, 'user_id': 'u1', 'vote': 1}]
    result = supabase_client.vote_discovery(7, 'up')
    assert result == {'success': True, 'action': 'removed', 'vote': None, 'upvotes': 0, 'downvotes': 0}
    assert db.votes == []


def test_the_other_vote_replaces_it(db):
    db.votes = [{'id': 1, 'discovery_id': 7, 'user_id': 'u1', 'vote': 1},
                {'id': 2, 'discovery_id': 7, 'user_id': 'u2', 'vote': 1}]
    result = supabase_client.vote_discovery(7, 'down')
    assert (result['action'], result['vote'], result['upvotes'], result['downvotes']) == ('recorded', -1, 1, 1)


def test_the_vote_and_the_counts_come_from_one_call(db):
    # Reading the old vote and then changing it in separate requests let two tabs
    # collide; the database does both in one transaction (Codex review on #200).
    supabase_client.vote_discovery(7, 'up')
    supabase_client.vote_discovery(7, 'up')
    assert [name for name, _p in db.rpc_calls] == ['cast_discovery_vote'] * 2
    assert db.table_writes == []


def test_a_failed_vote_is_an_error(db):
    db.errors['cast_discovery_vote'] = APIError({'code': '42501', 'message': 'permission denied'})
    assert set(supabase_client.vote_discovery(7, 'up')) == {'error'}


def test_a_vote_on_a_discovery_the_caller_cannot_see_is_an_error(db):
    assert set(supabase_client.vote_discovery(99, 'up')) == {'error'}


def test_an_unknown_direction_is_refused_before_the_database(db):
    assert set(supabase_client.vote_discovery(7, 'sideways')) == {'error'}
    assert db.rpc_calls == []


# ---------------------------------------------------------------------------
# The feed card's buttons
# ---------------------------------------------------------------------------

@pytest.fixture
def card(monkeypatch):
    """Builds a discovery card on the fake database and opens it; returns the harness."""
    import web.auth_state as auth_state
    import web.pages.discoveries as discoveries

    harness = SimpleNamespace(db=_FakeSupabase(), signed_in=True, notes=[], logins=[])

    async def run_now(_semaphore, fn, *args, **kwargs):
        return fn(*args, **kwargs)

    monkeypatch.setattr(discoveries, 'bounded_io_bound', run_now)
    monkeypatch.setattr(discoveries, 'get_user_client', lambda: harness.db)
    monkeypatch.setattr(supabase_client, 'get_user_client', lambda: harness.db)
    monkeypatch.setattr(supabase_client, '_discovery_responses_ready', None)
    monkeypatch.setattr(auth_state.GlobalAuthState, 'is_logged_in',
                        staticmethod(lambda: harness.signed_in))
    monkeypatch.setattr(auth_state.GlobalAuthState, 'get_user_id', staticmethod(lambda: 'u1'))
    monkeypatch.setattr(discoveries, 'create_login_dialog',
                        lambda: SimpleNamespace(open=lambda: harness.logins.append(True)))
    monkeypatch.setattr(discoveries.ui, 'notify',
                        lambda message, **kw: harness.notes.append((message, kw.get('type'))))
    monkeypatch.setenv('GENIZAH_STORAGE_SECRET', 'x' * 40)
    prepare_simulation()

    async def open_card(upvotes=0, downvotes=0):
        item = {'id': 'discovery_7', 'item_type': 'discovery', 'title': 'A find',
                'content_preview': 'Some text', 'created_at': '2026-12-01T09:00:00Z',
                'author': {'id': 'u2', 'is_anonymous': False},
                'upvotes': upvotes, 'downvotes': downvotes}
        with Client(ui.page(f'/_discovery_votes_probe_{next(_paths)}')) as client:
            discoveries.create_feed_item(item)
        expansions = [e for e in client.elements.values()
                      if isinstance(e, ui.expansion) and e._change_handlers]
        with client:
            for expansion in expansions:
                for handler in expansion._change_handlers:
                    await handler(SimpleNamespace(value=True))
        return client

    harness.open_card = open_card
    return harness


def _button(client, icon):
    [button] = [e for e in client.elements.values()
                if isinstance(e, ui.button) and e.props.get('icon') == icon]
    return button


def _count_beside(client, icon):
    """The number shown right after the button with this icon."""
    button = _button(client, icon)
    siblings = list(button.parent_slot.children)
    [count] = [e for e in siblings[siblings.index(button) + 1:]
               if type(e) is ui.label]   # not the tooltip, which is a label too
    return count.text


def _handler(client, name):
    """The callback named `name` behind a button (``on_click`` wraps it in a lambda)."""
    for e in client.elements.values():
        if isinstance(e, ui.button):
            for listener in e._event_listeners.values():
                for cell in getattr(listener.handler, '__closure__', None) or ():
                    fn = cell.cell_contents
                    if getattr(fn, '__name__', '') == name:
                        return fn
    raise AssertionError(f'no button calls {name}')


@_sync
async def test_pressing_thumb_up_saves_the_vote_and_shows_the_new_count(card):
    from web.translations import tr
    client = await card.open_card(upvotes=0, downvotes=2)
    card.db.votes = [{'id': 1, 'discovery_id': 7, 'user_id': 'u2', 'vote': -1},
                     {'id': 2, 'discovery_id': 7, 'user_id': 'u3', 'vote': -1}]
    with client:
        _handler(client, 'do_vote_up')()
        assert (tr('Vote recorded'), 'positive') in card.notes
    assert (_count_beside(client, 'thumb_up'), _count_beside(client, 'thumb_down')) == ('1', '2')
    assert _button(client, 'thumb_up').props.get('color') == 'primary'


@_sync
async def test_pressing_it_again_takes_the_vote_back(card):
    from web.translations import tr
    client = await card.open_card()
    with client:
        _handler(client, 'do_vote_down')()
        assert _count_beside(client, 'thumb_down') == '1'
        assert _button(client, 'thumb_down').props.get('color') == 'negative'
        _handler(client, 'do_vote_down')()
        assert card.notes[-1] == (tr('Vote removed'), 'positive')
    assert _count_beside(client, 'thumb_down') == '0'
    assert 'color' not in _button(client, 'thumb_down').props
    assert card.db.votes == []


@_sync
async def test_before_any_vote_neither_thumb_is_coloured(card):
    # ui.button is 'primary' by default, the colour of the visitor's own up vote.
    card.signed_in = False
    client = await card.open_card()
    for icon in ('thumb_up', 'thumb_down'):
        assert 'color' not in _button(client, icon).props


@_sync
async def test_a_failed_vote_says_so_and_leaves_the_numbers(card):
    from web.translations import tr
    client = await card.open_card(upvotes=3)
    card.db.errors['cast_discovery_vote'] = APIError({'code': '42501', 'message': 'permission denied for table'})
    with client:
        _handler(client, 'do_vote_up')()
        assert card.notes == [(tr('Could not record your vote. Try again later.'), 'negative')]
    assert _count_beside(client, 'thumb_up') == '3'
    assert not any('permission denied' in str(message) for message, _t in card.notes)


@_sync
async def test_a_visitor_who_is_not_signed_in_is_asked_to_sign_in(card):
    card.signed_in = False
    client = await card.open_card()
    with client:
        _handler(client, 'do_vote_up')()
    assert card.logins == [True]
    assert card.db.rpc_calls == [] and card.notes == []


# The same thumb again takes a vote back, so a saved vote must show when the card
# opens: an uncoloured thumb over it would retract it unseen on the first press.

@_sync
async def test_opening_a_card_colours_the_visitors_saved_vote(card):
    card.db.votes = [{'id': 1, 'discovery_id': 7, 'user_id': 'u1', 'vote': 1},
                     {'id': 2, 'discovery_id': 7, 'user_id': 'u2', 'vote': -1}]
    client = await card.open_card(upvotes=1, downvotes=1)
    assert _button(client, 'thumb_up').props.get('color') == 'primary'
    assert 'color' not in _button(client, 'thumb_down').props
    assert _button(client, 'thumb_up').enabled and _button(client, 'thumb_down').enabled


@_sync
async def test_someone_elses_vote_colours_nothing(card):
    card.db.votes = [{'id': 2, 'discovery_id': 7, 'user_id': 'u2', 'vote': -1}]
    client = await card.open_card(downvotes=1)
    assert 'color' not in _button(client, 'thumb_up').props
    assert 'color' not in _button(client, 'thumb_down').props


@_sync
async def test_a_failed_read_of_the_saved_vote_leaves_the_thumbs_usable(card):
    card.db.errors['discovery_votes'] = APIError({'code': '57014', 'message': 'timeout'})
    client = await card.open_card()
    for icon in ('thumb_up', 'thumb_down'):
        assert 'color' not in _button(client, icon).props
        assert _button(client, icon).enabled


@_sync
async def test_no_vote_is_read_for_a_visitor_who_is_not_signed_in(card, monkeypatch):
    card.signed_in = False
    read = []
    monkeypatch.setattr(card.db, 'table', lambda name: read.append(name) or _Query(card.db, name))
    await card.open_card()
    assert 'discovery_votes' not in read


def test_the_saved_vote_is_the_visitors_own(db):
    db.votes = [{'id': 1, 'discovery_id': 7, 'user_id': 'u2', 'vote': 1},
                {'id': 2, 'discovery_id': 7, 'user_id': 'u1', 'vote': -1},
                {'id': 3, 'discovery_id': 8, 'user_id': 'u1', 'vote': 1}]
    assert supabase_client.get_my_discovery_vote(7, 'u1') == -1
    assert supabase_client.get_my_discovery_vote(9, 'u1') is None


# ---------------------------------------------------------------------------
# The desktop app
# ---------------------------------------------------------------------------

def _desktop_client(fake):
    from desktop.supabase_corrections_client import SupabaseCorrectionsClient
    client = SupabaseCorrectionsClient.__new__(SupabaseCorrectionsClient)
    client._get_client = lambda: fake
    client.current_user = SimpleNamespace(_uuid='u1')
    return client


@pytest.mark.parametrize('first, second, expected', [
    ('up', 'down', [-1]),
    ('down', 'down', [-1]),   # the desktop sets a vote; it does not toggle
    ('up', 'none', []),
])
def test_the_desktop_app_votes_through_the_function_and_never_writes_tables(first, second, expected):
    fake = _FakeSupabase()
    client = _desktop_client(fake)
    assert client.vote_discovery(7, first)[0] is True
    assert client.vote_discovery(7, second)[0] is True
    assert [v['vote'] for v in fake.votes] == expected
    assert fake.table_writes == []
    assert all(name == 'cast_discovery_vote' and params['p_toggle'] is False
               for name, params in fake.rpc_calls)


def test_the_desktop_app_reports_a_failed_vote():
    fake = _FakeSupabase()
    fake.errors['cast_discovery_vote'] = APIError({'code': '42501', 'message': 'sign in to vote'})
    ok, message = _desktop_client(fake).vote_discovery(7, 'up')
    assert ok is False and 'sign in to vote' in message


# ---------------------------------------------------------------------------
# The migration
# ---------------------------------------------------------------------------

def _statements(sql: str) -> list:
    """Top-level statements, comments stripped, lower case; a $$ ... $$ body stays whole."""
    body = re.sub(r"--[^\n]*", "", sql)
    parts, in_body, current = [], False, []
    for token in re.split(r"(\$\$|;)", body):
        if token == "$$":
            in_body = not in_body
            current.append(token)
        elif token == ";" and not in_body:
            text = "".join(current).strip()
            if text:
                parts.append(re.sub(r"\s+", " ", text).lower())
            current = []
        else:
            current.append(token)
    tail = "".join(current).strip()
    if tail:
        parts.append(re.sub(r"\s+", " ", tail).lower())
    return parts


STATEMENTS = _statements(MIGRATION.read_text(encoding="utf-8"))


def _function(name: str) -> str:
    [statement] = [s for s in STATEMENTS if s.startswith(f"create or replace function public.{name}(")]
    return statement


def test_everything_runs_in_one_transaction_after_the_column_check():
    assert STATEMENTS[0] == "begin"
    assert STATEMENTS.count("begin") == 1 and STATEMENTS.count("commit") == 1
    assert STATEMENTS[STATEMENTS.index("commit") + 1:] == ["notify pgrst, 'reload schema'"]
    check = STATEMENTS[1]
    assert check.startswith("do $$") and "raise exception" in check
    for column in ("('discovery_votes', 'vote')", "('discovery_votes', 'discovery_id')",
                   "('discovery_votes', 'user_id')", "('discoveries', 'upvotes')",
                   "('discoveries', 'downvotes')"):
        assert column in check, column


def _params(signature: str) -> list:
    """The parameter names of a `create or replace function public.x(...)` statement."""
    inside = signature.split("(", 1)[1].split(")", 1)[0]
    return [p.strip().split()[0] for p in inside.split(",")]


def test_the_apps_call_the_function_with_the_parameters_it_defines(db):
    body = _function('cast_discovery_vote')
    assert _params(body) == ['p_discovery_id', 'p_vote', 'p_toggle']
    supabase_client.vote_discovery(7, 'up')
    _desktop_client(db).vote_discovery(7, 'none')
    for name, params in db.rpc_calls:
        assert name == 'cast_discovery_vote' and list(params) == _params(body), params
    # The columns it returns are the ones the website reads.
    assert "returns table (my_vote integer, up_count integer, down_count integer)" in body


def test_the_function_writes_only_what_the_grants_allow():
    # It runs as the caller, so the table's grants and policies apply to it.
    body = _function('cast_discovery_vote')
    [insert] = [s for s in STATEMENTS if s.startswith("grant insert ") and "discovery_votes" in s]
    [update] = [s for s in STATEMENTS if s.startswith("grant update ") and "discovery_votes" in s]
    columns = lambda g: {c.strip() for c in re.search(r"\(([^)]*)\)", g).group(1).split(",")}
    assert columns(insert) == {'discovery_id', 'user_id', 'vote'}
    assert "insert into public.discovery_votes as v (discovery_id, user_id, vote)" in body
    assert columns(update) == {'vote'}
    assert "on conflict (discovery_id, user_id) do update set vote = excluded.vote" in body


def test_the_function_acts_only_for_the_caller_in_one_transaction():
    body = _function('cast_discovery_vote')
    assert " security invoker " in body and " security definer " not in body
    assert " set search_path = '' " in body
    assert "v_user uuid := auth.uid()" in body
    assert "if v_user is null then raise exception" in body and "errcode = '42501'" in body
    assert "p_vote not in (-1, 0, 1)" in body
    # every write names the caller's own row
    for write in re.findall(r"(?:delete from|insert into) public\.discovery_votes[^;]*", body):
        assert "v_user" in write, write
    assert "get diagnostics v_removed = row_count" in body
    revoke = STATEMENTS.index(
        "revoke all on function public.cast_discovery_vote(integer, integer, boolean) from public, anon, authenticated")
    grants = [s for s in STATEMENTS if s.startswith("grant execute on function public.cast_discovery_vote(")]
    assert grants == ["grant execute on function public.cast_discovery_vote(integer, integer, boolean) to authenticated"]
    assert STATEMENTS.index(_function('cast_discovery_vote')) < revoke < STATEMENTS.index(grants[0])


def test_a_vote_locks_the_discovery_before_the_vote():
    # Codex review on #200, twice. The discovery row, locked before the vote is read:
    # - parent before child, as an author's delete takes them (the row, then its votes
    #   by cascade); the recount trigger locking the discovery after the vote row
    #   could deadlock with that delete;
    # - votes on one discovery run in turn, so two toggles at once end with no vote,
    #   as two in a row do, instead of both finding none and both setting it.
    body = _function('cast_discovery_vote')
    lock = body.index("perform public.lock_discovery_for_vote(p_discovery_id)")
    first_write = min(body.index("delete from public.discovery_votes"),
                      body.index("insert into public.discovery_votes"))
    assert body.index("v_user uuid := auth.uid()") < lock < first_write
    helper = _function('lock_discovery_for_vote')
    # As its owner: RLS lets only the author lock the row. Returns nothing, so it does
    # not reveal whether a hidden discovery exists.
    assert " returns void " in helper and " security definer " in helper
    assert " set search_path = '' " in helper
    assert "perform 1 from public.discoveries d where d.id = p_discovery_id for update" in helper
    signature = "public.lock_discovery_for_vote(integer)"
    revoke = STATEMENTS.index(f"revoke all on function {signature} from public, anon, authenticated")
    grants = [s for s in STATEMENTS if s.startswith(f"grant execute on function {signature} ")]
    assert grants == [f"grant execute on function {signature} to authenticated"]
    assert STATEMENTS.index(helper) < revoke < STATEMENTS.index(grants[0]) < STATEMENTS.index(body)


def test_only_signed_in_users_reach_the_table_and_only_their_own_votes():
    revoke = STATEMENTS.index("revoke all on table public.discovery_votes from public, anon, authenticated")
    grants = [i for i, s in enumerate(STATEMENTS) if s.startswith("grant ") and "discovery_votes" in s]
    assert grants and min(grants) > revoke
    assert not [s for s in STATEMENTS if s.startswith("grant ") and re.search(r"\bto\b.*\b(anon|public)\b", s)]
    policies = [s for s in STATEMENTS if s.startswith("create policy")]
    assert len(policies) == 4
    for policy in policies:
        assert " on public.discovery_votes " in policy and " to authenticated " in policy
        assert "auth.uid() = user_id" in policy
    [insert_policy] = [p for p in policies if " for insert " in p]
    assert "from public.discoveries d" in insert_policy
    # Every policy already there is dropped, so a leftover cannot widen these.
    [drop_all] = [s for s in STATEMENTS if "drop policy %i on public.discovery_votes" in s]
    assert STATEMENTS.index(drop_all) < STATEMENTS.index(policies[0])


def test_one_vote_per_person_of_one_or_minus_one():
    assert ("alter table public.discovery_votes add constraint discovery_votes_vote_check "
            "check (vote in (-1, 1))") in STATEMENTS
    assert [s for s in STATEMENTS if "unique (discovery_id, user_id)" in s]


def test_every_vote_recounts_its_discovery_as_the_owner():
    body = _function('recount_discovery_votes')
    assert " security definer " in body and " set search_path = '' " in body
    assert "for update" in body
    assert "count(*) filter (where v.vote > 0)" in body and "count(*) filter (where v.vote < 0)" in body
    assert "new.discovery_id" in body and "old.discovery_id" in body
    assert ("create trigger recount_discovery_votes after insert or update or delete "
            "on public.discovery_votes for each row execute function public.recount_discovery_votes()") in STATEMENTS


def test_an_api_client_cannot_set_the_counts():
    body = _function('keep_discovery_vote_counts')
    assert " security definer " not in body   # it must see the caller's role
    assert "if current_user not in ('anon', 'authenticated') then return new" in body
    assert "new.upvotes := 0" in body and "new.upvotes := old.upvotes" in body
    assert "new.downvotes := 0" in body and "new.downvotes := old.downvotes" in body
    assert ("create trigger keep_discovery_vote_counts before insert or update on public.discoveries "
            "for each row execute function public.keep_discovery_vote_counts()") in STATEMENTS


def test_the_counts_are_recounted_once_after_the_triggers():
    [recount] = [i for i, s in enumerate(STATEMENTS) if s.startswith("update public.discoveries d set upvotes")]
    triggers = [i for i, s in enumerate(STATEMENTS) if s.startswith("create trigger")]
    assert max(triggers) < recount < STATEMENTS.index("commit")


def test_a_fresh_project_is_told_to_run_it():
    assert "migrations/add_discovery_vote_counts.sql" in SETUP.read_text(encoding="utf-8")
