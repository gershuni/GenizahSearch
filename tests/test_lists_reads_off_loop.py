# -*- coding: utf-8 -*-
"""/lists and the "Add from List" dialogs: a constant number of Supabase reads, none of
them on the event loop (GS-94; web/lists_reads.py).

Before: the sidebar asked ``_is_recent_list`` once per list, which fetched the lists
again (two reads per list), on top of ``lists_mgr.data``, the counts and the shown
list's items, all on the loop; the dialogs read each list's items one by one. Ten
lists were about 28 round trips during which no visitor was served.

These tests run the real ``web.supabase_client`` readers against a fake client that
records each query and the thread it ran on, so a count is the number of round trips
production would make.
"""
from __future__ import annotations

import asyncio
import threading
import types
from types import SimpleNamespace
from unittest.mock import MagicMock

import httpx
import pytest

import web.lists_reads as lists_reads
import web.pages.lists as lists_page
import web.user_lists as user_lists
from web.user_lists import UserListsManager

USER = 'user-1'


class _Query:
    def __init__(self, client, kind, name):
        self.client, self.kind, self.name = client, kind, name
        self.range_args = None

    @property
    def not_(self):
        return self

    def range(self, start, end):
        self.range_args = (start, end)
        return self

    def __getattr__(self, attr):  # select / eq / is_ / in_ / order / limit
        return lambda *a, **k: self

    def execute(self):
        self.client.calls.append((self.name, threading.get_ident()))
        if self.name in self.client.fail:
            raise httpx.ReadTimeout('timed out')
        return SimpleNamespace(data=self.client.rows(self))


class _Client:
    """N ordinary lists (ids 101..), the recent system list (id 9), two items per list."""

    def __init__(self, n_lists, fail=()):
        self.calls = []
        self.fail = set(fail)
        self.lists = [{'id': 100 + i, 'name': f'L{i}', 'name_en': f'L{i}', 'is_system': False,
                       'is_default': i == 1, 'project_id': None, 'created_at': 't'}
                      for i in range(1, n_lists + 1)]
        self.lists.append({'id': 9, 'name': 'Recently Viewed', 'name_en': 'Recently Viewed',
                           'is_system': True, 'is_default': False, 'project_id': None,
                           'created_at': 't'})
        self.items = [{'id': 1000 + 10 * lst['id'] + k, 'list_id': lst['id'], 'sys_id': f"99{lst['id']}{k}",
                       'shelfmark': f"T-S {lst['id']}.{k}", 'title': '', 'note': '', 'tags': []}
                      for lst in self.lists if not lst['is_system'] for k in range(2)]

    def table(self, name):
        return _Query(self, 'table', name)

    def rpc(self, name, params=None):
        return _Query(self, 'rpc', name)

    def rows(self, query):
        if query.name == 'user_lists':
            return list(self.lists)
        if query.name == 'projects':
            return []
        if query.name == 'get_list_item_counts_for_user':
            return [{'list_id': lst['id'], 'item_count': 2} for lst in self.lists if not lst['is_system']]
        if query.name == 'recent_items':
            return [{'sys_id': '990001', 'shelfmark': 'ENA 1', 'title': '', 'fl_id': ''}]
        if query.name == 'list_items':
            start, end = query.range_args or (0, 10 ** 6)
            return self.items[start:end + 1]
        raise AssertionError(query.name)


@pytest.fixture
def signed_in(monkeypatch):
    monkeypatch.setattr(user_lists.GlobalAuthState, 'is_logged_in', classmethod(lambda cls: True))
    monkeypatch.setattr(user_lists.GlobalAuthState, 'get_user_id', classmethod(lambda cls: USER))


def _mgr_over(monkeypatch, client):
    monkeypatch.setattr(user_lists, 'get_user_client', lambda: client)
    return UserListsManager(None, None)


# ---------------------------------------------------------------------------
# The number of round trips does not grow with the number of lists
# ---------------------------------------------------------------------------

def _legacy_sidebar_calls(monkeypatch, n):
    """What the old sidebar did per render: lists_mgr.data, then _is_recent_list (no lists in
    hand) for every list. Kept as the legacy path for callers outside this lane."""
    client = _Client(n)
    import web.supabase_client as sc
    monkeypatch.setattr(sc, 'get_user_client', lambda: client)
    mgr = _mgr_over(monkeypatch, client)
    data = mgr.data
    for list_id in data['lists']:
        mgr._is_recent_list(list_id)
    return len(client.calls)


def _snapshot_calls(monkeypatch, n, selected=None):
    client = _Client(n)
    mgr = _mgr_over(monkeypatch, client)
    snap = lists_reads.read_snapshot(mgr, USER, client, selected)
    assert not snap.failed
    return len(client.calls), snap


@pytest.mark.usefixtures('signed_in')
def test_the_old_sidebar_grew_with_the_number_of_lists(monkeypatch):
    few, many = _legacy_sidebar_calls(monkeypatch, 1), _legacy_sidebar_calls(monkeypatch, 10)
    assert many - few == 2 * 9, (few, many)


@pytest.mark.usefixtures('signed_in')
@pytest.mark.parametrize('selected', [None, '101', '9'], ids=['none', 'ordinary', 'recent'])
def test_one_page_render_makes_the_same_reads_for_one_list_or_forty(monkeypatch, selected):
    counts = {n: _snapshot_calls(monkeypatch, n, selected)[0] for n in (1, 10, 40)}
    assert len(set(counts.values())) == 1, counts
    assert counts[1] <= 5, counts   # lists, projects, counts, recent items, the shown list's items


@pytest.mark.usefixtures('signed_in')
def test_the_snapshot_holds_what_the_page_shows(monkeypatch):
    _calls, snap = _snapshot_calls(monkeypatch, 3, '102')
    assert set(snap.data['lists']) == {'101', '102', '103', '9'}
    assert snap.counts == {101: 2, 102: 2, 103: 2, 9: 1}, 'the recent list counts its recent_items'
    assert [i['sys_id'] for i in snap.items] == ['991020', '991021']
    _calls, recent = _snapshot_calls(monkeypatch, 3, '9')
    assert [i['sys_id'] for i in recent.items] == ['990001']


@pytest.mark.usefixtures('signed_in')
def test_the_dialogs_read_all_lists_items_in_one_paged_read(monkeypatch):
    seen = {}
    for n in (1, 10, 40):
        client = _Client(n)
        mgr = _mgr_over(monkeypatch, client)
        result = lists_reads.read_lists_with_items(mgr, USER, client)
        assert [lst['id'] for lst, _items in result] == [str(100 + i) for i in range(1, n + 1)]
        assert all(len(items) == 2 for _lst, items in result)
        seen[n] = [name for name, _t in client.calls]
    assert seen[1] == seen[10] == seen[40] == ['user_lists', 'projects', 'list_items'], seen


def test_the_batched_items_read_pages_by_rows_not_lists():
    client = _Client(5)
    from web.supabase_client import get_items_for_lists
    got = get_items_for_lists([101, 102, 103, 104, 105, 999], client=client, page_size=4)
    assert len(client.calls) == 3          # 10 rows: pages of 4, 4, 2
    assert sorted(got) == [101, 102, 103, 104, 105, 999]
    assert got[999] == [] and all(len(got[i]) == 2 for i in range(101, 106))


# ---------------------------------------------------------------------------
# A failed read is reported as failed, never as "no lists"
# ---------------------------------------------------------------------------

@pytest.mark.usefixtures('signed_in')
def test_a_timed_out_lists_read_is_a_failed_snapshot(monkeypatch):
    client = _Client(3, fail={'user_lists'})
    mgr = _mgr_over(monkeypatch, client)
    snap = lists_reads.read_snapshot(mgr, USER, client, None)
    assert snap.failed


@pytest.mark.usefixtures('signed_in')
def test_a_timed_out_items_read_fails_the_items_only(monkeypatch):
    client = _Client(3, fail={'list_items'})
    mgr = _mgr_over(monkeypatch, client)
    snap = lists_reads.read_snapshot(mgr, USER, client, '101')
    assert not snap.failed and snap.items is None and snap.items_failed


@pytest.mark.usefixtures('signed_in')
def test_the_dialogs_loader_answers_none_for_a_failed_read(monkeypatch):
    client = _Client(3, fail={'list_items'})
    mgr = _mgr_over(monkeypatch, client)
    assert asyncio.run(lists_reads.load_lists_with_items(mgr)) is None
    client = _Client(0)
    mgr = _mgr_over(monkeypatch, client)
    assert asyncio.run(lists_reads.load_lists_with_items(mgr)) == []


# ---------------------------------------------------------------------------
# The page: every read off the loop, a constant count, failures shown as failures
# ---------------------------------------------------------------------------

def _build_page(monkeypatch, client):
    import web.translations as web_translations
    monkeypatch.setattr(web_translations, '_current_lang', 'en')
    fake_ui = MagicMock(name='ui')
    monkeypatch.setattr(lists_page, 'ui', fake_ui)
    monkeypatch.setattr(lists_page, 'help_link', MagicMock(name='help_link'))   # it draws with its own ui
    monkeypatch.setattr(lists_page, 'h1', MagicMock(name='h1'))
    monkeypatch.setattr(lists_page, 'h3', MagicMock(name='h3'))
    trees = []
    monkeypatch.setattr(lists_page, 'create_project_tree', lambda **kw: trees.append(kw))
    monkeypatch.setattr(lists_page, 'client_gone', lambda element: False)  # MagicMock containers
    mgr = _mgr_over(monkeypatch, client)
    monkeypatch.setattr(lists_page, 'state', types.SimpleNamespace(lists_mgr=mgr, meta_mgr=None))
    loop_thread = {}

    async def _go():
        loop_thread['id'] = threading.get_ident()
        lists_page.create_lists_page()
        pending = asyncio.all_tasks() - {asyncio.current_task()}
        while pending:
            await asyncio.gather(*pending)
            pending = asyncio.all_tasks() - {asyncio.current_task()}
        if trees:
            await trees[-1]['on_select']('101')

    asyncio.run(_go())
    return SimpleNamespace(ui=fake_ui, trees=trees, loop=loop_thread['id'])


def _labels(fake_ui):
    return [c.args[0] for c in fake_ui.label.call_args_list if c.args]


@pytest.mark.usefixtures('signed_in')
@pytest.mark.parametrize('n', [1, 10])
def test_building_the_page_and_choosing_a_list_reads_nothing_on_the_loop(monkeypatch, n):
    client = _Client(n)
    page = _build_page(monkeypatch, client)
    assert page.trees, 'the sidebar was not drawn'
    on_loop = [name for name, thread in client.calls if thread == page.loop]
    assert on_loop == [], f'Supabase reads on the event loop: {on_loop}'
    # Four for the page (lists, projects, counts, recent items) and one for the click (the
    # chosen list's items), whatever the number of lists.
    assert [name for name, _t in client.calls] == [
        'user_lists', 'projects', 'get_list_item_counts_for_user', 'recent_items', 'list_items']
    assert page.trees[-1]['counts'][101] == 2
    shown = [c.args[0] for c in lists_page.h3.call_args_list if c.args]
    assert 'T-S 101.0' in shown and 'T-S 101.1' in shown, shown


@pytest.mark.usefixtures('signed_in')
def test_a_failed_lists_read_says_so_instead_of_showing_no_lists(monkeypatch):
    client = _Client(3, fail={'user_lists'})
    page = _build_page(monkeypatch, client)
    assert page.trees == [], 'a failed read drew an (empty) list tree'
    assert 'Your lists could not be loaded. Check your connection and try again.' in _labels(page.ui)


def _function_source(path, name):
    import ast
    from pathlib import Path
    source = Path(path).read_text(encoding='utf-8')
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name == name:
            return ast.get_source_segment(source, node)
    raise AssertionError(f'{name} not found in {path}')


@pytest.mark.parametrize('path,name', [
    ('web/pages/search.py', '_show_exclusion_dialog'),
    ('web/pages/browse.py', 'show_add_from_list_dialog'),
])
def test_the_add_from_list_dialogs_read_through_one_off_loop_call(path, name):
    body = _function_source(path, name)
    assert 'await load_lists_with_items(' in body
    for per_list_read in ('get_items_in_list_sync', 'get_all_lists(', 'lists_mgr.data'):
        assert per_list_read not in body, f'{name} still reads {per_list_read} on the loop'


def test_the_lists_page_reads_nothing_on_the_loop_by_source():
    body = _function_source('web/pages/lists.py', 'create_lists_page')
    for loop_read in ('get_items_in_list_sync', '_is_recent_list(', 'lists_mgr.data',
                      'get_list_item_counts', 'get_deleted_lists'):
        assert loop_read not in body, f'create_lists_page still reads {loop_read} on the loop'
