# -*- coding: utf-8 -*-
"""The web shelf picker's details pane: the arrows on the two sides of the shelfmark go to the list's
previous / next one, chosen as a click chooses it, and past the list's ends along the shelf (the set-up
of test_shelf_picker_quicklook_render_smoke.py, on test pages of its own).
"""
from __future__ import annotations

from nicegui import ui
from nicegui.testing.user_interaction import UserInteraction

from tests.render_smoke.test_search_url_open_dispatch import _app, _connect, _get_page, _run
from tests.render_smoke.test_shelf_picker_quicklook_render_smoke import (
    FIRST, SECOND, _els, _setup, _testid, _until,
)
from tests.shelfmark_tree_fixture import SYS

PICKED: list = []
CONFIRMED: list = []
SERVICE: dict = {}


@ui.page('/_test/shelf-steps-open')
def _open_page(start: str = ''):
    from web.components.shelfmark_tree_picker import open_shelf_picker
    open_shelf_picker(ui.column(), SERVICE['svc'], PICKED.append, start=start or None, pick_label='Open')


@ui.page('/_test/shelf-steps-switch')
def _switch_page(start: str = ''):
    from web.components.shelfmark_tree_picker import open_shelf_picker
    open_shelf_picker(ui.column(), SERVICE['svc'], PICKED.append, start=start or None, purpose='test_steps_sw',
                      on_confirm=lambda entries, _label: CONFIRMED.append(entries), confirm_label='Open them',
                      switch_label='Open more than one', pick_label='Open')


def _press(user, testid):
    [button] = _testid(user, testid)
    UserInteraction(user, {button}, None).click()


def _shown(user):
    found = _testid(user, 'shelf-details-shelfmark')
    return found[0].text if found else None


def _marked(user):
    return [e.props['data-sys-id'] for e in _els(user, 'data-leaf') if 'stp-on' in e.classes]


def _drive(tmp_path, monkeypatch, driver, page='open', start=FIRST):
    svc = SERVICE['svc'] = _setup(tmp_path, monkeypatch, [])
    PICKED.clear()
    CONFIRMED.clear()

    async def go():
        async with _app(object()) as user:
            await _get_page(user, f'/_test/shelf-steps-{page}?start={start}')
            await _connect(user)
            assert await _until(lambda: _shown(user))
            await driver(user, svc)
    try:
        _run(go)
    finally:
        svc.close()


def test_the_arrows_choose_the_list_s_next_and_previous(tmp_path, monkeypatch):
    async def driver(user, svc):
        [head_button] = _testid(user, 'shelf-leaf-next')
        for testid, sid in (('shelf-leaf-next', SECOND), ('shelf-leaf-next', SYS['as2'][2]), ('shelf-leaf-prev', SECOND)):
            _press(user, testid)
            name = svc.path_of(sid)[0].leaf.label
            assert await _until(lambda: _shown(user) == name and _marked(user) == [sid]), (_shown(user), _marked(user))
        assert _testid(user, 'shelf-leaf-next') == [head_button]       # the same button: it keeps its place
        _press(user, 'shelf-picker-confirm')
        assert await _until(lambda: PICKED)
        assert [p['sys_id'] for p in PICKED] == [SECOND]               # Open takes the one shown
    _drive(tmp_path, monkeypatch, driver)


def test_past_the_list_s_end_the_picker_goes_on_along_the_shelf_and_back(tmp_path, monkeypatch):
    async def driver(user, svc):
        leaf = svc.path_of(FIRST)[0].leaf
        while (after := svc.neighbours(leaf.id)[1]).node_id == leaf.node_id:
            leaf = after
            _press(user, 'shelf-leaf-next')
            assert await _until(lambda: _marked(user) == [leaf.sys_id])
        _press(user, 'shelf-leaf-next')
        assert await _until(lambda: _shown(user) == after.label and _marked(user) == [after.sys_id])
        assert _testid(user, 'shelf-leaf-next')[0].parent_slot.parent.visible
        _press(user, 'shelf-leaf-prev')
        assert await _until(lambda: _shown(user) == leaf.label and _marked(user) == [leaf.sys_id])
    _drive(tmp_path, monkeypatch, driver)


def test_at_the_library_s_end_it_stays_and_says_so(tmp_path, monkeypatch):
    async def driver(user, svc):
        before = svc.neighbours(svc.path_of(FIRST)[0].leaf.id)[0]
        while before is not None:                                      # to the library's first shelfmark
            _press(user, 'shelf-leaf-prev')
            assert await _until(lambda: _shown(user) == before.label and _marked(user) == [before.sys_id])
            first, before = before, svc.neighbours(before.id)[0]
        _press(user, 'shelf-leaf-prev')
        assert await _until(lambda: user.notify.messages)
        assert user.notify.messages == ['At the start of the shelf'] and _shown(user) == first.label
    _drive(tmp_path, monkeypatch, driver)


def test_several_at_once_a_step_shows_and_never_ticks(tmp_path, monkeypatch):
    async def driver(user, svc):
        [switch] = _testid(user, 'shelf-picker-switch')
        switch.value = True
        assert await _until(lambda: [e for e in _els(user, 'data-leaf') if e.props.get('role') == 'checkbox'])
        _press(user, 'shelf-leaf-next')
        name = svc.path_of(SECOND)[0].leaf.label
        assert await _until(lambda: _shown(user) == name and _marked(user) == [SECOND])
        assert not [e for e in _els(user, 'data-leaf') if e.props.get('aria-checked') == 'true']
        switch.value = False                                           # one at a time again: Open takes it
        assert await _until(lambda: [e for e in _els(user, 'data-leaf') if e.props.get('role') == 'option'])
        _press(user, 'shelf-picker-confirm')
        assert await _until(lambda: PICKED)
        assert [p['sys_id'] for p in PICKED] == [SECOND] and not CONFIRMED
    _drive(tmp_path, monkeypatch, driver, page='switch')
