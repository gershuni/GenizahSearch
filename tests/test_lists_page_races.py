# -*- coding: utf-8 -*-
"""/lists: a late read never overwrites a newer one, and nothing renders into a torn-down page.

Since the page reads off the loop (web/lists_reads.py), its renders happen after an
await, so two things can now go wrong that could not when every read blocked:

* Superseded results. Two refreshes overlap (Retry clicked twice, a write's refresh and
  the Refresh button): if the earlier one is slow and fails, its failure must not replace
  the later one's success. Two clicks on lists: the earlier list's late items must not
  replace the later click's. The page keeps a generation per pane and drops stale results.
* Teardown. The visitor leaves while a read is pending: the continuation must not touch
  the deleted page (``web.client_guard.client_gone``), and an exception in the
  unawaited first refresh is logged, not lost, and shown to nobody.

The page is driven with a MagicMock ``ui`` over a real UserListsManager; the reads are
gated with asyncio Events so the order of completion is the test's choice.
"""
from __future__ import annotations

import asyncio
import logging
import types
from unittest.mock import MagicMock

import pytest

import web.lists_reads as lists_reads
import web.pages.lists as lists_page
import web.translations as web_translations
import web.user_lists as user_lists
from web.lists_reads import ListsSnapshot

LISTS_FAILED = 'Your lists could not be loaded. Check your connection and try again.'
LIST_FAILED = 'This list could not be loaded. Check your connection and try again.'


def _data():
    data = user_lists.UserListsManager(None, None)._get_default_data()
    data['lists'] = {
        '101': {'name': 'A', 'name_en': 'A', 'is_system': False},
        '102': {'name': 'B', 'name_en': 'B', 'is_system': False},
    }
    return data


def _items(list_id):
    return [{'id': int(list_id) * 10 + k, 'list_id': int(list_id), 'sys_id': f'99{list_id}{k}',
             'shelfmark': f'T-S {list_id}.{k}', 'title': '', 'note': '', 'tags': []} for k in range(2)]


@pytest.fixture
def page(monkeypatch):
    monkeypatch.setattr(web_translations, '_current_lang', 'en')
    monkeypatch.setattr(user_lists.GlobalAuthState, 'is_logged_in', classmethod(lambda cls: True))
    monkeypatch.setattr(user_lists.GlobalAuthState, 'get_user_id', classmethod(lambda cls: 'user-1'))
    monkeypatch.setattr(user_lists, 'get_user_client', lambda: object())
    fake_ui = MagicMock(name='ui')
    monkeypatch.setattr(lists_page, 'ui', fake_ui)
    monkeypatch.setattr(lists_page, 'help_link', MagicMock(name='help_link'))   # it draws with its own ui
    monkeypatch.setattr(lists_page, 'h1', MagicMock(name='h1'))
    headings = []
    monkeypatch.setattr(lists_page, 'h3', lambda text, **kw: headings.append(text) or MagicMock())
    trees = []
    monkeypatch.setattr(lists_page, 'create_project_tree', lambda **kw: trees.append(kw))
    mgr = user_lists.UserListsManager(None, None)
    monkeypatch.setattr(lists_page, 'state', types.SimpleNamespace(lists_mgr=mgr, meta_mgr=None))
    gone = {'value': False}
    monkeypatch.setattr(lists_page, 'client_gone', lambda element: gone['value'])
    return types.SimpleNamespace(ui=fake_ui, trees=trees, headings=headings, gone=gone, mgr=mgr)


def _labels(fake_ui):
    return [c.args[0] for c in fake_ui.label.call_args_list if c.args]


def _refresh_button(fake_ui):
    (click,) = [c.kwargs['on_click'] for c in fake_ui.button.call_args_list
                if c.kwargs.get('icon') == lists_page.ICON_REFRESH and not c.args]
    return click


async def _settle():
    pending = asyncio.all_tasks() - {asyncio.current_task()}
    while pending:
        await asyncio.gather(*pending, return_exceptions=True)
        pending = asyncio.all_tasks() - {asyncio.current_task()}


class _Gated:
    """An async loader whose calls finish in the order the test releases them."""

    def __init__(self, answers):
        self.answers = list(answers)   # one (gate or None, value-or-callable) per call
        self.calls = []

    async def __call__(self, *args, **kwargs):
        gate, value = self.answers[len(self.calls)]
        self.calls.append(args)
        if gate is not None:
            await gate.wait()
        if isinstance(value, Exception):
            raise value
        return value(*args) if callable(value) else value


# ---------------------------------------------------------------------------
# Finding 1: superseded results
# ---------------------------------------------------------------------------

def test_a_slow_failed_refresh_does_not_replace_a_newer_success(page, monkeypatch):
    slow = asyncio.Event
    async def scenario():
        gate = slow()
        loader = _Gated([
            (gate, ListsSnapshot(data=_data(), failed=True)),                  # the first page read
            (None, lambda mgr, selected: ListsSnapshot(data=_data(), counts={},
                                                       selected_list_id=selected)),
        ])
        monkeypatch.setattr(lists_page, 'load_lists_snapshot', loader)
        lists_page.create_lists_page()
        await asyncio.sleep(0)                 # the first read is now pending
        await _refresh_button(page.ui)()       # a second, fast, successful read
        assert len(page.trees) == 1
        gate.set()                             # the first read fails late
        await _settle()
        assert len(loader.calls) == 2
    asyncio.run(scenario())
    assert LISTS_FAILED not in _labels(page.ui), 'a superseded failure replaced the newer lists'
    assert len(page.trees) == 1


def _page_with_lists(monkeypatch, page, item_loader):
    monkeypatch.setattr(lists_page, 'load_lists_snapshot', _Gated([
        (None, lambda mgr, selected: ListsSnapshot(data=_data(), counts={}, selected_list_id=selected)),
    ] * 5))
    monkeypatch.setattr(lists_page, 'load_list_items', item_loader)


def test_a_late_list_does_not_replace_the_list_clicked_after_it(page, monkeypatch):
    async def scenario():
        gate = asyncio.Event()
        loader = _Gated([(gate, lambda mgr, lid, lists: _items(lid)),
                         (None, lambda mgr, lid, lists: _items(lid))])
        _page_with_lists(monkeypatch, page, loader)
        lists_page.create_lists_page()
        await _settle()
        select = page.trees[-1]['on_select']
        first = asyncio.create_task(select('101'))      # slow
        await asyncio.sleep(0)
        await select('102')                             # fast, clicked after
        gate.set()
        await first
    asyncio.run(scenario())
    assert 'T-S 102.0' in page.headings
    assert 'T-S 101.0' not in page.headings, 'the earlier click rendered over the later one'


def test_a_late_failure_on_the_same_list_does_not_replace_its_items(page, monkeypatch):
    async def scenario():
        gate = asyncio.Event()
        loader = _Gated([(gate, None),                                # the first read: failed
                         (None, lambda mgr, lid, lists: _items(lid))])
        _page_with_lists(monkeypatch, page, loader)
        lists_page.create_lists_page()
        await _settle()
        select = page.trees[-1]['on_select']
        first = asyncio.create_task(select('101'))
        await asyncio.sleep(0)
        await select('101')
        gate.set()
        await first
    asyncio.run(scenario())
    assert 'T-S 101.0' in page.headings
    assert LIST_FAILED not in _labels(page.ui), 'a superseded failure replaced the list'


def test_a_click_during_a_refresh_keeps_the_clicked_list(page, monkeypatch):
    """The refresh read the old selection; the click's list stays on screen."""
    async def scenario():
        gate = asyncio.Event()
        monkeypatch.setattr(lists_page, 'load_list_items',
                            _Gated([(None, lambda mgr, lid, lists: _items(lid))] * 3))
        monkeypatch.setattr(lists_page, 'load_lists_snapshot', _Gated([
            (None, lambda mgr, sel: ListsSnapshot(data=_data(), counts={}, selected_list_id=sel)),
            (gate, lambda mgr, sel: ListsSnapshot(data=_data(), counts={}, selected_list_id=sel,
                                                  items=_items('101') if sel else None)),
        ]))
        lists_page.create_lists_page()
        await _settle()
        select = page.trees[-1]['on_select']
        await select('101')
        refresh = asyncio.create_task(_refresh_button(page.ui)())   # reads with 101 selected
        await asyncio.sleep(0)
        page.headings.clear()
        await select('102')
        gate.set()
        await refresh
    asyncio.run(scenario())
    assert 'T-S 102.0' in page.headings
    assert 'T-S 101.0' not in page.headings, 'the refresh drew the old list over the clicked one'


# ---------------------------------------------------------------------------
# Finding 2: teardown
# ---------------------------------------------------------------------------

def test_nothing_renders_after_the_page_is_gone(page, monkeypatch):
    async def scenario():
        gate = asyncio.Event()
        monkeypatch.setattr(lists_page, 'load_lists_snapshot', _Gated([
            (gate, lambda mgr, sel: ListsSnapshot(data=_data(), counts={}, selected_list_id=sel)),
        ]))
        lists_page.create_lists_page()
        await asyncio.sleep(0)
        page.gone['value'] = True       # the visitor left while the read was pending
        gate.set()
        await _settle()
    asyncio.run(scenario())
    assert page.trees == [], 'the late read rendered into a deleted page'


def test_a_list_read_that_returns_after_teardown_renders_nothing(page, monkeypatch):
    async def scenario():
        gate = asyncio.Event()
        _page_with_lists(monkeypatch, page, _Gated([(gate, lambda mgr, lid, lists: _items(lid))]))
        lists_page.create_lists_page()
        await _settle()
        select = asyncio.create_task(page.trees[-1]['on_select']('101'))
        await asyncio.sleep(0)
        page.gone['value'] = True
        gate.set()
        await select
    asyncio.run(scenario())
    assert 'T-S 101.0' not in page.headings


def test_a_failing_first_refresh_is_logged_and_shown_to_nobody(page, monkeypatch, caplog):
    monkeypatch.setattr(lists_page, 'load_lists_snapshot',
                        _Gated([(None, RuntimeError('worker blew up'))]))

    async def scenario():
        loop = asyncio.get_running_loop()
        unhandled = []
        loop.set_exception_handler(lambda _loop, ctx: unhandled.append(ctx))
        lists_page.create_lists_page()
        await _settle()
        return unhandled

    with caplog.at_level(logging.ERROR, logger=lists_page.logger.name):
        unhandled = asyncio.run(scenario())
    assert unhandled == []
    assert any('worker blew up' in (r.getMessage() + str(r.exc_info)) for r in caplog.records), \
        'the first refresh failed silently'
    assert not page.ui.notify.called, 'the failure was toasted'


def test_the_dialogs_stop_when_the_page_is_gone_after_their_read():
    from tests.test_lists_reads_off_loop import _function_source
    for path, name, host in (('web/pages/search.py', '_show_exclusion_dialog', 'client_gone(dlg)'),
                             ('web/pages/browse.py', 'show_add_from_list_dialog',
                              'client_gone(_page_client.layout)')):
        body = _function_source(path, name)
        after = body[body.index('await load_lists_with_items('):]
        assert host in after, f'{name} renders after its read without checking the page is there'


def test_the_loaders_are_not_given_a_page_to_render_into():
    """Only the page decides whether to render: the loaders return data."""
    import inspect
    assert 'ui.' not in inspect.getsource(lists_reads)


def _trash_button(fake_ui):
    (click,) = [c.kwargs['on_click'] for c in fake_ui.button.call_args_list
                if c.args and c.args[0] == 'Trash']
    return click


@pytest.mark.parametrize('answer', [[{'id': 5, 'name': 'Old', 'deleted_at': None}], None],
                         ids=['read', 'failed'])
def test_the_trash_opens_nothing_after_the_page_is_gone(page, monkeypatch, answer):
    """Trash reads the deleted lists off the loop; a visitor who leaves meanwhile gets
    no dialog and no toast drawn into the deleted page."""
    async def scenario():
        gate = asyncio.Event()
        monkeypatch.setattr(lists_page, 'load_lists_snapshot', _Gated([
            (None, lambda mgr, sel: ListsSnapshot(data=_data(), counts={}, selected_list_id=sel)),
        ]))
        monkeypatch.setattr(lists_page, 'load_deleted_lists', _Gated([(gate, answer)]))
        lists_page.create_lists_page()
        await _settle()
        dialogs_before = page.ui.dialog.call_count
        opening = asyncio.create_task(_trash_button(page.ui)())
        await asyncio.sleep(0)
        page.gone['value'] = True
        gate.set()
        await opening
        return dialogs_before
    dialogs_before = asyncio.run(scenario())
    assert page.ui.dialog.call_count == dialogs_before, 'the trash dialog was built in a deleted page'
    assert not page.ui.notify.called, 'a toast was drawn into a deleted page'


def test_the_trash_still_opens_on_a_live_page(page, monkeypatch):
    monkeypatch.setattr(lists_page, 'load_lists_snapshot', _Gated([
        (None, lambda mgr, sel: ListsSnapshot(data=_data(), counts={}, selected_list_id=sel)),
    ]))
    monkeypatch.setattr(lists_page, 'load_deleted_lists', _Gated([(None, [])]))

    async def scenario():
        lists_page.create_lists_page()
        await _settle()
        before = page.ui.dialog.call_count
        await _trash_button(page.ui)()
        return before
    before = asyncio.run(scenario())
    assert page.ui.dialog.call_count == before + 1
    assert 'Trash is empty.' in _labels(page.ui)
