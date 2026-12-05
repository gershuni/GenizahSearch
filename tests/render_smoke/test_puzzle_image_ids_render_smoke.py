# -*- coding: utf-8 -*-
"""The web Puzzle draws a saved fragment by the id NLI has now for its image (GS-318).

Drives the real /puzzle page as tests/render_smoke/test_puzzle_autosave_render_smoke.py does
(that file's canvas stand-in and temporary joins.db). NLI's lists are the test's: two
manuscripts renumbered, one volume each, no image in the cache.

* Opening a saved draft asks the canvas for the image under its id now, and the draft is saved
  with that id once its images are in.
* A reload restores the tab's canvas under the ids now, and the tab keeps them.
* A join still being read, or whose canvas the browser is still clearing, gives way to a join opened
  after it and to New Puzzle; so does the tab's canvas a join from the address falls back to.
"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from nicegui import app
from shared.puzzle_model import PuzzleDocument, PuzzleFragment
from tests.render_smoke.test_puzzle_autosave_render_smoke import (  # noqa: F401 (fixtures)
    Canvas, _drawn, _fire, _open_with_draft, _stored, _until, canvas_scripts, offline,
)
from tests.render_smoke.test_puzzle_export_render_smoke import _run

S = '990000000000000101'
S2 = '990000000000000102'
OLD = '1000001'
NOW = ['2000010', '2000011', '2000012', '2000013']
KEY = f'{S},2r'


CANVASES = list(zip(NOW, ['Frag. 001r', 'Frag. 001v', 'Frag. 002r', 'Frag. 002v']))


@pytest.fixture
def nli_now(monkeypatch):
    """NLI's lists now. ``nli_now.hold(sys_id)`` makes NLI keep that manuscript's list until
    ``release(sys_id)``; ``asked`` holds the manuscripts asked for since."""
    import threading

    import shared.puzzle_image_ids as ids
    import web.pages.puzzle as puzzle_page
    state = SimpleNamespace(gates={}, asked=set(), cached=set())

    def _lists(sys_id, suffix):
        state.asked.add(sys_id)
        gate = state.gates.get(sys_id)
        if gate is not None:
            gate.wait(10)
        return list(CANVASES) if suffix == 1 else []  # no second volume

    def _hold(*sys_ids):
        for sys_id in sys_ids:
            state.gates[sys_id] = threading.Event()
            state.asked.discard(sys_id)

    state.hold = _hold
    state.release = lambda sys_id: state.gates[sys_id].set()
    monkeypatch.setattr(ids, '_nli_canvases_now', _lists)
    monkeypatch.setattr(ids, '_in_image_cache', lambda fl_id, *_a: fl_id in state.cached)
    monkeypatch.setattr(ids, '_volumes', lambda _s: [])
    monkeypatch.setattr(ids, '_searcher_getter', None)
    monkeypatch.setattr(puzzle_page.state, 'searcher', None, raising=False)
    yield state
    for gate in state.gates.values():
        gate.set()


def _click(user, wanted, what):
    """Click the first element ``wanted(element, listener)`` picks, as the browser would."""
    with user._client:
        for element in list(user._client.elements.values()):
            for listener in list(element._event_listeners.values()):
                if listener.type == 'click' and wanted(element, listener):
                    element._handle_event({'listener_id': listener.id, 'args': {}})
                    return
    raise AssertionError(f'nothing to click: {what}')


def _press_new_puzzle(user):
    _click(user, lambda element, _l: element._props.get('icon') == 'note_add', 'New Puzzle')


def _has_join_card(user, doc_id):
    with user._client:
        return any(getattr(listener.handler, '__defaults__', None) == (doc_id,)
                   for element in list(user._client.elements.values())
                   for listener in list(element._event_listeners.values()) if listener.type == 'click')


def _drawn_under(scripts, key):
    """The image address of every addFragment for ``key``."""
    out = []
    for js in scripts:
        marker = f'addFragment("{key}", "'
        if marker in js:
            out.append(js.split(marker, 1)[1].split('"', 1)[0])
    return out


def test_a_saved_draft_is_drawn_and_saved_under_the_ids_now(offline, canvas_scripts, nli_now):  # noqa: F811
    async def driver(user):
        canvas = Canvas(user)
        canvas.scripts = canvas_scripts
        fragment = PuzzleFragment(sys_id=S, folio_label='2r', fl_id=OLD, shelfmark='ENA 1',
                                  x=10, y=20)
        owner = await _open_with_draft(user, offline, [fragment])
        await _until(lambda: _drawn_under(canvas.scripts, KEY))
        assert all(f'fl_id={NOW[2]}&' in url for url in _drawn_under(canvas.scripts, KEY))

        canvas.state = _drawn(KEY, 10, 20)
        _fire(user, 'puzzle-add-result', {'key': KEY, 'success': True})
        await _until(lambda: _stored(offline, owner)[1][KEY].fl_id == NOW[2])
        assert _stored(offline, owner)[1][KEY].x == 10

    _run(driver)


def test_a_reload_restores_the_tabs_canvas_under_the_ids_now(offline, canvas_scripts, nli_now):  # noqa: F811
    async def driver(user):
        canvas = Canvas(user)
        canvas.scripts = canvas_scripts
        await user.open('/puzzle')
        with user._client:
            from web.saved_joins import owner_key
            app.storage.tab['puzzle_owner'] = owner_key()
            app.storage.tab['puzzle_fragments'] = {KEY: {
                'sys_id': S, 'shelfmark': 'ENA 1', 'folio_label': '2r', 'fl_id': OLD,
                'threshold': 30, 'processed': True, 'size': 800, 'image_url': '',
                'external_provider': '', 'page_index': -1}}

        canvas.scripts.clear()
        await user.open('/puzzle')                            # reload
        await _until(lambda: _drawn_under(canvas.scripts, KEY))
        assert all(f'fl_id={NOW[2]}&' in url for url in _drawn_under(canvas.scripts, KEY))
        await asyncio.sleep(0.2)
        with user._client:
            assert app.storage.tab['puzzle_fragments'][KEY]['fl_id'] == NOW[2]

    _run(driver)


def _tab_canvas():
    return {KEY: {'sys_id': S, 'shelfmark': 'ENA 1', 'folio_label': '2r', 'fl_id': OLD,
                  'threshold': 30, 'processed': True, 'size': 800, 'image_url': '',
                  'external_provider': '', 'page_index': -1}}


def test_a_restore_still_waiting_on_nli_gives_way_to_new_puzzle(offline, canvas_scripts, nli_now):  # noqa: F811
    async def driver(user):
        canvas = Canvas(user)
        canvas.scripts = canvas_scripts
        await user.open('/puzzle')
        with user._client:
            from web.saved_joins import owner_key
            app.storage.tab['puzzle_owner'] = owner_key()
            app.storage.tab['puzzle_fragments'] = _tab_canvas()
        await _until(lambda: _drawn_under(canvas.scripts, KEY))   # this page's own restore, done
        with user._client:
            app.storage.tab['puzzle_fragments'] = _tab_canvas()   # the old id again

        nli_now.hold(S)
        canvas.scripts.clear()
        await user.open('/puzzle')                            # reload: the restore waits on NLI
        await _until(lambda: S in nli_now.asked)
        _press_new_puzzle(user)
        await _until(lambda: any('clearAll' in js for js in canvas.scripts))
        nli_now.release(S)
        await asyncio.sleep(1.5)
        assert _drawn_under(canvas.scripts, KEY) == [], 'the old canvas was drawn over New Puzzle'
        with user._client:
            assert app.storage.tab['puzzle_fragments'] == {}

    _run(driver)


def test_a_draft_still_waiting_on_nli_gives_way_to_new_puzzle(offline, canvas_scripts, nli_now):  # noqa: F811
    async def driver(user):
        canvas = Canvas(user)
        canvas.scripts = canvas_scripts
        nli_now.hold(S)
        fragment = PuzzleFragment(sys_id=S, folio_label='2r', fl_id=OLD, shelfmark='ENA 1', x=10, y=20)
        owner = await _open_with_draft(user, offline, [fragment])
        await _until(lambda: S in nli_now.asked)             # the draft's reopening waits on NLI
        _press_new_puzzle(user)
        await _until(lambda: any('clearAll' in js for js in canvas.scripts))
        nli_now.release(S)
        await asyncio.sleep(1.5)
        assert _drawn_under(canvas.scripts, KEY) == [], 'the draft was drawn over New Puzzle'
        assert _stored(offline, owner)[1][KEY].fl_id == OLD   # nothing saved over it either

    _run(driver)


def test_a_linked_join_still_waiting_on_nli_gives_way_to_a_join_opened_from_the_list(offline, canvas_scripts, nli_now):  # noqa: F811
    key_b = f'{S2},1r'

    async def driver(user):
        canvas = Canvas(user)
        canvas.scripts = canvas_scripts
        await user.open('/puzzle')
        with user._client:
            from web.saved_joins import owner_key
            owner = owner_key()
        offline.save_document(PuzzleDocument(id='join-a', title='A', notes='', fragments=[
            PuzzleFragment(sys_id=S, folio_label='2r', fl_id=OLD, shelfmark='ENA 1', x=10, y=20)]),
            owner_key=owner)
        offline.save_document(PuzzleDocument(id='join-b', title='B', notes='', fragments=[
            PuzzleFragment(sys_id=S2, folio_label='1r', fl_id=NOW[0], shelfmark='ENA 2', x=30, y=40)]),
            owner_key=owner)
        nli_now.cached.add(NOW[0])                            # B's image is in: B asks NLI nothing
        nli_now.hold(S)
        canvas.scripts.clear()
        await user.open('/puzzle?doc=join-a')
        await _until(lambda: S in nli_now.asked, timeout=20)  # A's opening waits on NLI
        _click(user, lambda element, _l: element._props.get('icon') == 'folder_open', 'Saved Joins')
        await _until(lambda: _has_join_card(user, 'join-b'))
        _click(user, lambda _e, listener: getattr(listener.handler, '__defaults__', None) == ('join-b',),
               'join B')
        await _until(lambda: _drawn_under(canvas.scripts, key_b))
        nli_now.release(S)
        await asyncio.sleep(2.0)
        assert _drawn_under(canvas.scripts, KEY) == [], 'join A was drawn over join B'
        assert len(_drawn_under(canvas.scripts, key_b)) == 1, 'join B was drawn again'
        with user._client:
            assert set(app.storage.tab['puzzle_fragments']) == {key_b}
            assert app.storage.tab['puzzle_doc_id'] == 'join-b'

    _run(driver)


def test_of_two_joins_waiting_on_nli_the_one_opened_last_is_drawn(offline, canvas_scripts, nli_now):  # noqa: F811
    key_b = f'{S2},1r'

    async def driver(user):
        canvas = Canvas(user)
        canvas.scripts = canvas_scripts
        await user.open('/puzzle')
        with user._client:
            from web.saved_joins import owner_key
            owner = owner_key()
        for doc_id, sys_id, label in (('join-a', S, '2r'), ('join-b', S2, '1r')):
            offline.save_document(PuzzleDocument(id=doc_id, title=doc_id, notes='', fragments=[
                PuzzleFragment(sys_id=sys_id, folio_label=label, fl_id=OLD, shelfmark='ENA', x=10, y=20)]),
                owner_key=owner)
        nli_now.hold(S, S2)
        canvas.scripts.clear()
        await user.open('/puzzle?doc=join-a')
        await _until(lambda: S in nli_now.asked, timeout=20)  # A's opening waits on NLI
        _click(user, lambda element, _l: element._props.get('icon') == 'folder_open', 'Saved Joins')
        await _until(lambda: _has_join_card(user, 'join-b'))
        _click(user, lambda _e, listener: getattr(listener.handler, '__defaults__', None) == ('join-b',),
               'join B')
        await _until(lambda: S2 in nli_now.asked)            # ... and so does B's
        nli_now.release(S)                                    # A's lists come first
        await asyncio.sleep(1.0)
        nli_now.release(S2)
        await _until(lambda: _drawn_under(canvas.scripts, key_b))
        await asyncio.sleep(1.0)
        assert _drawn_under(canvas.scripts, KEY) == [], 'join A was drawn though B was opened after it'
        with user._client:
            assert app.storage.tab['puzzle_doc_id'] == 'join-b'

    _run(driver)


CLEAR = 'window.puzzleCanvas.clearAll()'


def _answer_the_next_clear_late(monkeypatch):
    """The browser clears the canvas at once, but its answer to the next clearAll arrives only
    on ``release()``; ``held`` is set once the page is waiting for it."""
    from nicegui import ui
    sent = ui.run_javascript                              # canvas_scripts' recorder
    state = SimpleNamespace(held=asyncio.Event(), gate=asyncio.Event(), armed=True)

    def _run_javascript(code, *args, **kwargs):
        response = sent(code, *args, **kwargs)
        if not (state.armed and code.strip() == CLEAR):
            return response
        state.armed = False

        async def _late():
            result = await response
            state.held.set()
            await state.gate.wait()
            return result
        return _late()

    monkeypatch.setattr(ui, 'run_javascript', _run_javascript)
    state.release = state.gate.set
    return state


@pytest.mark.parametrize('then', ['a join from the list', 'New Puzzle'])
def test_a_join_whose_canvas_is_still_being_cleared_gives_way(offline, canvas_scripts, nli_now,  # noqa: F811
                                                              monkeypatch, then):
    key_b = f'{S2},1r'

    async def driver(user):
        canvas = Canvas(user)
        canvas.scripts = canvas_scripts
        await user.open('/puzzle')
        with user._client:
            from web.saved_joins import owner_key
            owner = owner_key()
        offline.save_document(PuzzleDocument(id='join-a', title='A', notes='', fragments=[
            PuzzleFragment(sys_id=S, folio_label='2r', fl_id=OLD, shelfmark='ENA 1', x=10, y=20)]),
            owner_key=owner)
        offline.save_document(PuzzleDocument(id='join-b', title='B', notes='', fragments=[
            PuzzleFragment(sys_id=S2, folio_label='1r', fl_id=NOW[0], shelfmark='ENA 2', x=30, y=40)]),
            owner_key=owner)
        nli_now.cached.add(NOW[0])
        clearing = _answer_the_next_clear_late(monkeypatch)
        canvas.scripts.clear()
        await user.open('/puzzle?doc=join-a')
        await asyncio.wait_for(clearing.held.wait(), 20)     # A has its ids; the browser is clearing
        if then == 'New Puzzle':
            _press_new_puzzle(user)
            await _until(lambda: [js.strip() for js in canvas.scripts].count(CLEAR) == 2)
        else:
            _click(user, lambda element, _l: element._props.get('icon') == 'folder_open', 'Saved Joins')
            await _until(lambda: _has_join_card(user, 'join-b'))
            _click(user, lambda _e, listener: getattr(listener.handler, '__defaults__', None) == ('join-b',),
                   'join B')
            await _until(lambda: _drawn_under(canvas.scripts, key_b))
        clearing.release()
        await asyncio.sleep(1.5)
        assert _drawn_under(canvas.scripts, KEY) == [], f'join A was drawn over {then}'
        with user._client:
            if then == 'New Puzzle':
                assert app.storage.tab['puzzle_fragments'] == {}
            else:
                assert set(app.storage.tab['puzzle_fragments']) == {key_b}
                assert app.storage.tab['puzzle_doc_id'] == 'join-b'

    _run(driver)


def test_a_join_from_the_address_that_gave_way_to_new_puzzle_does_not_bring_the_tab_back(  # noqa: F811
        offline, canvas_scripts, nli_now):  # noqa: F811
    key_b = f'{S2},1r'

    async def driver(user):
        canvas = Canvas(user)
        canvas.scripts = canvas_scripts
        await user.open('/puzzle')
        with user._client:
            from web.saved_joins import owner_key
            owner = owner_key()
            app.storage.tab['puzzle_owner'] = owner
        offline.save_document(PuzzleDocument(id='join-a', title='A', notes='', fragments=[
            PuzzleFragment(sys_id=S, folio_label='2r', fl_id=OLD, shelfmark='ENA 1', x=10, y=20)]),
            owner_key=owner)
        nli_now.hold(S)
        canvas.scripts.clear()
        await user.open('/puzzle?doc=join-a')
        await _until(lambda: S in nli_now.asked, timeout=20)  # A's opening waits on NLI
        _press_new_puzzle(user)
        await _until(lambda: CLEAR in [js.strip() for js in canvas.scripts])
        with user._client:                                    # what the visitor put on the new canvas
            app.storage.tab['puzzle_fragments'] = {key_b: {
                'sys_id': S2, 'shelfmark': 'ENA 2', 'folio_label': '1r', 'fl_id': NOW[0],
                'threshold': 30, 'processed': True, 'size': 800, 'image_url': '',
                'external_provider': '', 'page_index': -1}}
        nli_now.cached.add(NOW[0])
        nli_now.release(S)
        await asyncio.sleep(1.5)
        assert _drawn_under(canvas.scripts, KEY) == [], 'join A was drawn over New Puzzle'
        assert _drawn_under(canvas.scripts, key_b) == [], "the tab's canvas was drawn again over New Puzzle"

    _run(driver)
