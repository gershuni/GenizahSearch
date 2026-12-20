# -*- coding: utf-8 -*-
"""/lists after its rebuild (design review 2026-12): the first state, the preview, the create dialog.

* With no list open the list pane shows every list as a tile; a tile opens its list.
* A row of the open list opens its preview: the manuscript's shelfmark, a Browse button to its
  page, and its page's text. A choice made while an earlier one's text was still being read
  wins: the earlier text is not drawn. The preview steps to the next row.
* "Create List" offers a colour (the default one chosen) and the visitor's projects, and
  creates the list with them, then opens it.

Driven as tests/test_lists_page_item_page.py drives the page: a MagicMock ``ui`` over a real
UserListsManager and a faked Supabase.
"""
from __future__ import annotations

import asyncio
import types
from unittest.mock import AsyncMock

import pytest

import web.pages.lists as lists_page
from tests.test_lists_page_item_page import (  # noqa: F401  (fixtures)
    ORDINARY_LIST, ROW, SECOND_ROW, lang, page, signed_in,
)
import web.user_lists as user_lists


def _handlers(lists, kind):
    return [handler for k, handler in lists.clicks if k == kind]


def _labels(fake_ui):
    return [c.args[0] for c in fake_ui.label.call_args_list if c.args]


class _Service:
    is_ready = True

    def __init__(self):
        self.asked = []

    def get_browse_page(self, sys_id, p_num=None, **kw):
        self.asked.append((sys_id, p_num))
        return types.SimpleNamespace(text=f'text of {sys_id}')


@pytest.fixture
def service(monkeypatch):
    import web.services as services
    stand_in = _Service()
    monkeypatch.setattr(services, 'get_service', lambda: stand_in)
    return stand_in


@pytest.fixture
def two_rows(page, monkeypatch):  # noqa: F811
    monkeypatch.setattr(user_lists, 'get_list_items',
                        lambda list_id, *, client=None: [dict(ROW), dict(SECOND_ROW)])
    page.select(ORDINARY_LIST)
    return page


def test_the_first_state_shows_every_list_as_a_tile_and_a_tile_opens_it(page):  # noqa: F811
    tiles = _handlers(page, 'tile')
    assert len(tiles) == 2, 'one tile per list: Recently Viewed and Research'
    assert 'Research' in _labels(page.ui)
    assert not _handlers(page, 'item'), 'no list is open yet'
    asyncio.run(tiles[1]())       # the recent list's tile comes first
    assert 'T-S 12.123 - Page 3' in page.headings, 'the tile did not open its list'


def test_a_row_opens_its_preview_at_its_page(two_rows, service):
    rows = _handlers(two_rows, 'item')
    assert len(rows) == 2
    asyncio.run(rows[0]())
    assert service.asked == [('990001', 3)]
    assert 'text of 990001' in _labels(two_rows.ui)
    browse = [c.kwargs['on_click'] for c in two_rows.ui.button.call_args_list
              if c.args and c.args[0] == 'Browse the shelfmark']
    assert browse, 'the preview offers no Browse'
    browse[-1]()
    two_rows.ui.navigate.to.assert_called_with('/browse?sys_id=990001&page=3')


def test_a_later_choice_wins_over_an_earlier_one_still_reading(two_rows, service):
    rows = _handlers(two_rows, 'item')

    async def both():
        await asyncio.gather(rows[0](), rows[1]())     # the second chosen before the first's text
    asyncio.run(both())
    labels = _labels(two_rows.ui)
    assert 'text of 990002' in labels
    assert 'text of 990001' not in labels, "the earlier row's text was drawn over the later choice"


def test_the_preview_steps_to_the_next_row(two_rows, service):
    asyncio.run(_handlers(two_rows, 'item')[0]())
    (step,) = [c.kwargs['on_click'] for c in two_rows.ui.button.call_args_list
               if c.kwargs.get('icon') == 'o_navigate_next']
    asyncio.run(step())
    assert service.asked[-1] == ('990002', 1)


def test_create_list_offers_colour_and_project_and_opens_the_new_list(page, monkeypatch):  # noqa: F811
    mgr = lists_page.state.lists_mgr
    monkeypatch.setattr(mgr, 'create_list', AsyncMock(return_value='12'))
    (open_dialog,) = [c.kwargs['on_click'] for c in page.ui.button.call_args_list
                      if c.args and c.args[0] == 'Create List']
    open_dialog()
    swatches = [c for c in page.ui.button.call_args_list if not c.args and not c.kwargs]
    assert len(swatches) == len(lists_page.LIST_COLOURS), 'one swatch per colour'
    page.ui.input.return_value.classes.return_value.props.return_value.value = 'Piyyut'
    (create,) = [c.kwargs['on_click'] for c in page.ui.button.call_args_list
                 if c.args and c.args[0] == 'Create']
    asyncio.run(create())
    mgr.create_list.assert_awaited_once_with('Piyyut', color=lists_page.DEFAULT_LIST_COLOUR, project_id=None)
    assert 'positive' in [c.kwargs.get('type') for c in page.ui.notify.call_args_list]


# -- Several rows at once (owner's UAT, 2026-12-20) ----------------------------------------

def _tick_rows(lists):
    """Tick every row's checkbox, as a click on each would."""
    ticks = [c.kwargs['on_change'] for c in lists.ui.checkbox.call_args_list
             if c.kwargs.get('value') is False and 'on_change' in c.kwargs]
    for tick in ticks[-2:]:                    # the two rows (the bar's box comes first)
        tick(types.SimpleNamespace(value=True))


def _button(lists, label):
    return [c.kwargs['on_click'] for c in lists.ui.button.call_args_list
            if c.args and c.args[0] == label]


def test_every_row_ticked_exports_the_whole_list(two_rows):
    assert not _button(two_rows, 'Remove from the list'), 'the bar acts before anything is ticked'
    _tick_rows(two_rows)
    asyncio.run(_button(two_rows, 'Export')[-1]())
    two_rows.ui.download.assert_called_with(f'/api/export/list/{ORDINARY_LIST}/excel')


def test_some_rows_ticked_are_sent_in_the_body_not_the_address(two_rows, monkeypatch):
    """A long choice would take the address past the proxy's request-line limit (8 KB):
    the chosen rows go in a POST body."""
    sent = []

    async def run_js(element, code):
        sent.append(code)
        return 200
    monkeypatch.setattr(lists_page, '_run_page_js', run_js)
    ticks = [c.kwargs['on_change'] for c in two_rows.ui.checkbox.call_args_list
             if c.kwargs.get('value') is False and 'on_change' in c.kwargs]
    ticks[-1](types.SimpleNamespace(value=True))           # the second row only
    asyncio.run(_button(two_rows, 'Export')[-1]())
    (code,) = sent
    assert "method: 'POST'" in code
    assert f'"/api/export/list/{ORDINARY_LIST}/excel"' in code and '{"items": ["42"]}' in code
    assert '?items=' not in code
    assert not two_rows.ui.download.called


def test_removing_ticked_rows_asks_first_then_removes_each(two_rows, monkeypatch):
    mgr = lists_page.state.lists_mgr
    monkeypatch.setattr(mgr, 'remove_item_from_list', AsyncMock(return_value=True))
    _tick_rows(two_rows)
    _button(two_rows, 'Remove from the list')[-1]()
    assert mgr.remove_item_from_list.await_count == 0, 'removed before the visitor said yes'
    asyncio.run(_button(two_rows, 'Remove from the list')[-1]())   # the dialog's own button
    assert [c.args for c in mgr.remove_item_from_list.await_args_list] == [
        ('41', ORDINARY_LIST), ('42', ORDINARY_LIST)]


def test_ticked_rows_go_to_the_puzzle_together(two_rows, monkeypatch):
    import web.joins_lab_storage as storage
    staged = []
    monkeypatch.setattr(storage, 'stage_fragments_for_puzzle',
                        lambda ids, source=None: staged.append(list(ids)) or len(ids))
    monkeypatch.setattr(lists_page, 'limit_for',
                        lambda name: types.SimpleNamespace(take=lambda ids: list(ids)))
    _tick_rows(two_rows)
    _button(two_rows, 'Add to the Puzzle')[-1]()
    assert staged == [['990001', '990002']]
    two_rows.ui.navigate.to.assert_called_with('/puzzle')


def test_the_list_export_takes_only_the_rows_named(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    import web.api as api
    from web.auth_state import GlobalAuthState

    exported = []

    class _ExportSvc:
        def export_list_excel(self, list_id, name, items):
            exported.append([item['id'] for item in items])
            return b'xlsx-bytes', 'list.xlsx'

    rows = [{'id': 41, 'sys_id': '990001'}, {'id': 42, 'sys_id': '990002'}, {'id': 43, 'sys_id': '990003'}]
    mgr = types.SimpleNamespace(data={'lists': {'7': {'name': 'Research'}}},
                                get_items_in_list_sync=lambda list_id: [dict(r) for r in rows])
    monkeypatch.setattr(api, 'state', types.SimpleNamespace(lists_mgr=mgr, meta_mgr=None))
    monkeypatch.setattr(api, 'get_export_service', lambda meta: _ExportSvc())
    monkeypatch.setattr(GlobalAuthState, 'is_logged_in', classmethod(lambda cls: True))
    bare = FastAPI()
    api.init_api_routes(app_override=bare)
    client = TestClient(bare)

    assert client.post('/api/export/list/7/excel', json={'items': ['41', '43']}).status_code == 200
    assert client.get('/api/export/list/7/excel').status_code == 200
    assert exported == [[41, 43], [41, 42, 43]]
    assert client.post('/api/export/list/7/excel', json={'items': ['99']}).status_code == 400, \
        'none of the named rows'
    assert client.post('/api/export/list/7/excel', json={'items': []}).status_code == 400
    assert client.post('/api/export/list/7/excel', json={'items': '41'}).status_code == 400
    # 2,000 rows chosen: a body, so no address grows with them.
    many = [str(n) for n in range(10000, 12000)] + ['42']
    assert client.post('/api/export/list/7/excel', json={'items': many}).status_code == 200
    assert exported[-1] == [42]
