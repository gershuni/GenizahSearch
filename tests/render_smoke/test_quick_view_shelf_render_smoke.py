# -*- coding: utf-8 -*-
"""Render-smoke: Quick View's arrows along the shelf (web/pages/quick_view_shelf.py), over the stubs of
test_quick_view_without_automatic_text_render_smoke.py and the shelf tree tests' small shelf.

The neighbour opens in place and in no list: the results, the place in them and the bar's arrows stay, the bar
says "Back to ..." instead of the result's number, and the way back (or an arrow back) opens the result at its
hit, which is on page 2.
"""
from __future__ import annotations

import asyncio
import copy
import threading
from types import SimpleNamespace
from unittest.mock import patch

from nicegui import ui

from tests.render_smoke.test_quick_view_without_automatic_text_render_smoke import (
    HTR_TEXT, PAGES, _button, _click, _elements, _html, _labels, _page, _page_shown, _result, _run, _wait_until,
)
from tests.render_smoke.test_shelf_picker_quicklook_render_smoke import _setup
from tests.shelfmark_tree_fixture import SYS
from web.pages import search_results
from web.translations import using_language

PAGE = '/_render_smoke/quick-view-shelf'
FIRST, SECOND, THIRD = SYS['as2'][:3]
FOURTH = SYS['two_places']        # stands after THIRD, and in another volume too
RESULT_NAME, LAST_NAME = 'T-S AS 2.2', 'T-S NS 5.1'
STATE: dict = {}


class _Host:
    """A list that goes on past what the window has, as Browse by Identification's (catalog_window.WindowHost)."""
    surface = 'catalog'

    def __init__(self, further):
        self.further, self.turns, self.go, self.turned = further, [], None, asyncio.Event()

    def draw_strip(self, *, go):
        self.go = go

    def more(self, direction):
        return direction > 0

    async def turn(self, direction):
        self.turns.append(direction)
        await self.turned.wait()
        return self.further

    def label(self, idx):
        return f'{idx + 1} here'

    def opens_on(self, _service, _sys_id):
        return {'p_num': 1}

    draw_head = shown = left = closed = lambda self, *_a, **_kw: None


@ui.page(PAGE)
def _page_with_quick_view(lang: str = 'en', placed: bool = True, hosted: bool = False):
    hit = _result(SECOND if placed else '990051614260205171', '2', snippet='שורה *שנייה* של הדף השני', full_text=HTR_TEXT)
    hit['display']['shelfmark'] = RESULT_NAME
    other = _result(SYS['ns5'][0], '1')
    other['display']['shelfmark'] = LAST_NAME
    STATE['rows'] = [hit, other]
    STATE['before'] = copy.deepcopy(STATE['rows'])
    search_state = SimpleNamespace(displayed_results=STATE['rows'], title_translations={}, printed_ids=set(),
                                   translation_data={})
    further = _result(SYS['as2'][3], '1')
    further['display']['shelfmark'] = 'T-S AS 2.4'
    STATE['host'] = _Host([further]) if hosted else None
    with using_language(lang):
        search_results.open_advanced_dialog(search_state, SimpleNamespace(), 0, hit, host=STATE['host'])


def _testid(user, testid):
    return [e for e in _elements(user) if e.props.get('data-testid') == testid]


def _name(user):
    """The shelfmark on the manuscript's row."""
    rows = [e for e in _elements(user) if 'qv-ms-name' in e.classes]
    return ' '.join(e.content for e in rows[0].descendants() if isinstance(e, ui.html)) if rows else ''


def _drive(tmp_path, monkeypatch, driver, address=PAGE):
    svc = _setup(tmp_path, monkeypatch, [])
    monkeypatch.setattr('web.shelfmark_tree_assets.shelf_tree_service', lambda: svc)
    pages = {sid: [_page(sid, 1, f'עמוד ראשון {sid}'), _page(sid, 2, HTR_TEXT)]
             for sid in (*SYS['as2'], FOURTH, SYS['ns5'][0])}

    async def go(user):
        with patch.dict(PAGES, pages):
            await user.open(address)
            await _wait_until(lambda: _page_shown(user))
            await driver(user, svc)
    try:
        _run(go)
    finally:
        svc.close()


async def _to(user, testid, sid):
    [button] = _testid(user, testid)
    _click(user, button)
    await _wait_until(lambda: sid in _html(user) and _page_shown(user) == 'Page 1/2')
    assert _page_shown(user) == 'Page 1/2' and sid in _html(user), 'the neighbour was never drawn'


def test_an_arrow_opens_the_neighbour_and_the_results_stay(tmp_path, monkeypatch):
    async def driver(user, svc):
        assert _page_shown(user) == 'Page 2/2' and RESULT_NAME in _name(user)
        [back] = _testid(user, 'qv-shelf-back')
        assert not back.visible
        for testid, sid in (('qv-shelf-next', THIRD), ('qv-shelf-next', FOURTH)):
            await _to(user, testid, sid)
        assert svc.path_of(FOURTH)[0].leaf.shelfmark in _name(user)
        assert back.visible and RESULT_NAME in back.text
        assert STATE['rows'] == STATE['before']                    # the list is the search's own
        [following] = _button(user, 'Next')
        _click(user, following)                                    # the bar's arrow: from the result's place
        await _wait_until(lambda: LAST_NAME in _name(user))
        assert LAST_NAME in _name(user) and not back.visible and 'Result 2 / 2' in _labels(user)
    _drive(tmp_path, monkeypatch, driver)


def test_the_way_back_and_an_arrow_back_open_the_result_at_its_hit(tmp_path, monkeypatch):
    async def driver(user, svc):
        for testid in ('qv-shelf-back', 'qv-shelf-prev'):
            await _to(user, 'qv-shelf-next', THIRD)
            [button] = _testid(user, testid)
            _click(user, button)
            await _wait_until(lambda: _page_shown(user) == 'Page 2/2')
            assert _page_shown(user) == 'Page 2/2' and RESULT_NAME in _name(user), testid
            assert not _testid(user, 'qv-shelf-back')[0].visible
    _drive(tmp_path, monkeypatch, driver)


def test_the_shelf_s_first_has_no_previous_and_each_arrow_names_where_it_goes(tmp_path, monkeypatch):
    async def driver(user, svc):
        def tip(button):
            return next(e.text for e in _elements(user) if isinstance(e, ui.tooltip)
                        and e.props.get('target') == f'#{button.html_id}')
        first = svc.neighbours(svc.path_of(SECOND)[0].leaf.id)[0]
        assert first.sys_id == FIRST and tip(_testid(user, 'qv-shelf-prev')[0]).endswith(first.shelfmark)
        await _to(user, 'qv-shelf-prev', FIRST)
        before = svc.neighbours(first.id)[0]
        assert _testid(user, 'qv-shelf-prev')[0].enabled == (before is not None)
    _drive(tmp_path, monkeypatch, driver)


def test_in_hebrew_next_points_left(tmp_path, monkeypatch):
    async def driver(user, svc):
        assert _testid(user, 'qv-shelf-next')[0].props['icon'] == 'skip_previous'
    _drive(tmp_path, monkeypatch, driver, f'{PAGE}?lang=he')


def test_a_manuscript_without_a_place_has_no_arrows(tmp_path, monkeypatch):
    async def driver(user, svc):
        assert not _testid(user, 'qv-shelf-next') and not _testid(user, 'qv-shelf-prev')
    _drive(tmp_path, monkeypatch, driver, f'{PAGE}?placed=false')


def _editor(user, sid=THIRD):
    return [e.value for e in _elements(user) if isinstance(e, ui.textarea) and sid in str(e.value)]


def _says(user, words):
    return next(b for b in _elements(user) if isinstance(b, ui.button) and b.text == words)


def test_while_a_neighbour_is_edited_the_way_back_waits(tmp_path, monkeypatch):
    """It loaded the result under the neighbour's edit: Save then filed that text as the result's."""
    monkeypatch.setattr('web.auth_state.GlobalAuthState.is_logged_in', lambda *_a: True)

    async def driver(user, svc):
        await _to(user, 'qv-shelf-next', THIRD)
        _click(user, _button(user, 'Edit')[0])
        await _wait_until(lambda: _editor(user))
        [back] = _testid(user, 'qv-shelf-back')
        assert _editor(user) and back.visible and not back.enabled
        _click(user, back)
        await asyncio.sleep(0.3)
        assert _editor(user) and RESULT_NAME not in _name(user)
        _click(user, _says(user, 'Cancel'))
        await _wait_until(lambda: not _editor(user))
        assert back.enabled
        _click(user, back)
        await _wait_until(lambda: _page_shown(user) == 'Page 2/2')
        assert RESULT_NAME in _name(user) and not back.visible
    _drive(tmp_path, monkeypatch, driver)


def _says_editing(user):
    return 'Edit Mode' in _labels(user)


def _signed_in(monkeypatch):
    """A signed-in reader; the corrections filed, in place of the server's."""
    filed = []
    monkeypatch.setattr('web.auth_state.GlobalAuthState.is_logged_in', lambda *_a: True)
    monkeypatch.setattr('web.auth_state.GlobalAuthState.get_user_id', lambda *_a: 'reader')
    monkeypatch.setattr('web.supabase_client.create_correction',
                        lambda **kw: filed.append(kw) or {'success': True, 'correction': {'id': 'draft'}})
    return filed


def test_while_a_page_is_edited_no_other_result_comes_and_save_files_it_where_it_belongs(tmp_path, monkeypatch):
    """Next Result loaded the other manuscript under the edit: Save filed the first one's text as the other's."""
    filed = _signed_in(monkeypatch)

    async def driver(user, svc):
        [following], [before] = _button(user, 'Next'), _button(user, 'Previous')
        assert following.enabled and not before.enabled
        _click(user, _button(user, 'Edit')[0])
        await _wait_until(lambda: _says_editing(user))
        assert not following.enabled and not before.enabled  # off: the arrow keys press them
        _click(user, following)                              # a press already on its way
        await asyncio.sleep(0.3)
        assert _says_editing(user) and RESULT_NAME in _name(user)
        _click(user, _says(user, 'Save'))
        assert [(kw['sys_id'], kw['page_number'], kw['corrected_text']) for kw in filed] == [(SECOND, 2, HTR_TEXT)]
        await _wait_until(lambda: _says_editing(user))       # drawn again, still edited
        assert not following.enabled
        _click(user, _says(user, 'Cancel'))
        await _wait_until(lambda: not _says_editing(user))
        assert following.enabled and not before.enabled
        _click(user, following)
        await _wait_until(lambda: LAST_NAME in _name(user))
        assert LAST_NAME in _name(user) and before.enabled and not following.enabled
    _drive(tmp_path, monkeypatch, driver)


def _held(monkeypatch):
    """The pages come only when told to: ``asked`` fills at once, ``come`` lets them through."""
    real, asked, come = search_results._quick_view_browse_page, [], threading.Event()

    def held(*args, **kwargs):
        asked.append(args)
        come.wait(10)
        return real(*args, **kwargs)
    monkeypatch.setattr(search_results, '_quick_view_browse_page', held)
    return asked, come


def test_no_edit_begins_of_a_manuscript_being_left(tmp_path, monkeypatch):
    """Its text and its Edit stay on screen for the moment the next one takes to come."""
    _signed_in(monkeypatch)
    monkeypatch.setattr(search_results, 'QUICK_VIEW_LOADING_SIGN_S', 30)

    async def driver(user, svc):
        asked, come = _held(monkeypatch)
        [edit] = _button(user, 'Edit')
        try:
            _click(user, _button(user, 'Next')[0])
            await _wait_until(lambda: asked)
            _click(user, edit)
            await asyncio.sleep(0.2)
            assert asked and not _says_editing(user)
        finally:
            come.set()
        await _wait_until(lambda: _page_shown(user) == 'Page 1/2')
        assert LAST_NAME in _name(user) and not _says_editing(user)
    _drive(tmp_path, monkeypatch, driver)


def test_a_page_that_comes_after_an_edit_began_leaves_the_edit_s_page(tmp_path, monkeypatch):
    filed = _signed_in(monkeypatch)

    async def driver(user, svc):
        asked, come = _held(monkeypatch)
        try:
            _click(user, _button(user, 'Previous Page')[0])
            await _wait_until(lambda: asked)
            _click(user, _button(user, 'Edit')[0])
            await _wait_until(lambda: _says_editing(user))
        finally:
            come.set()
        await asyncio.sleep(0.4)
        assert asked and _says_editing(user)
        _click(user, _says(user, 'Save'))
        assert [(kw['page_number'], kw['corrected_text']) for kw in filed] == [(2, HTR_TEXT)]
    _drive(tmp_path, monkeypatch, driver)


def test_the_list_beside_the_window_waits_for_the_edit_s_end_and_says_so(tmp_path, monkeypatch):
    _signed_in(monkeypatch)

    async def driver(user, svc):
        _click(user, _button(user, 'Edit')[0])
        await _wait_until(lambda: _says_editing(user))
        with user._client:
            STATE['host'].go(1)
        await asyncio.sleep(0.3)
        assert _says_editing(user) and RESULT_NAME in _name(user)
        assert user.notify.messages == ['Finish editing before you go to another manuscript']
        _click(user, _says(user, 'Cancel'))
        await _wait_until(lambda: not _says_editing(user))
        with user._client:
            STATE['host'].go(1)
        await _wait_until(lambda: LAST_NAME in _name(user))
        assert LAST_NAME in _name(user) and len(user.notify.messages) == 1
    _drive(tmp_path, monkeypatch, driver, f'{PAGE}?hosted=true')


def test_no_edit_begins_while_the_list_turns_to_its_next_page(tmp_path, monkeypatch):
    """The next page of the list takes a moment to come, and the window goes on to its first manuscript."""
    _signed_in(monkeypatch)

    async def driver(user, svc):
        host = STATE['host']
        with user._client:
            host.go(1)
        await _wait_until(lambda: LAST_NAME in _name(user) and _button(user, 'Edit'))
        _click(user, _button(user, 'Next')[0])
        await _wait_until(lambda: host.turns)
        _click(user, _button(user, 'Edit')[0])
        await asyncio.sleep(0.2)
        assert not _says_editing(user)
        host.turned.set()
        await _wait_until(lambda: 'T-S AS 2.4' in _name(user) and _button(user, 'Edit'))
        assert 'T-S AS 2.4' in _name(user) and not _says_editing(user)
        _click(user, _button(user, 'Edit')[0])               # there it does
        await _wait_until(lambda: _says_editing(user))
        assert _says_editing(user)
    _drive(tmp_path, monkeypatch, driver, f'{PAGE}?hosted=true')
