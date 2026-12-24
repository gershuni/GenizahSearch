# -*- coding: utf-8 -*-
"""The Joins Lab with no anchor offers torn fragments to try and the visitor's recent manuscripts.

It used to be a box alone: nothing to click for someone with no shelfmark in mind. Now two panels under
it (web/pages/joins_start.py), drawn as Browse's start page draws its own: four torn fragments, each with
a line on it, and Recently Viewed, a guest's from this browser. A link with a shelfmark that names nothing
used to leave the page empty; now it shows the same block, with the shelfmark in its box and the reason.
"""
from __future__ import annotations

import asyncio
import itertools
from types import SimpleNamespace

import pytest
from nicegui import core, ui
from nicegui.client import Client
from nicegui.testing.general import prepare_simulation

from tests.test_browse_image_first_draw import supabase_offline  # noqa: F401  (a fixture)
from tests.test_browse_start import SYS_A, SYS_B, _row_texts, _testid
from web.pages import browse_start as bs, joins_start as js
from web.translations import tr

DESCRIBED = {SYS_A: ('T-S 8J6.1', 'מעשה בית דין', 'CUL'), SYS_B: ('T-S 13J2.5', 'שובר', 'CUL')}
_paths = itertools.count()


async def _click(client, element):
    with client:
        for listener in list(element._event_listeners.values()):
            if listener.type == 'click':
                out = listener.handler(SimpleNamespace(args={}, sender=element, client=client))
                if asyncio.iscoroutine(out):
                    await out


@pytest.fixture
def known(monkeypatch):
    """What the panels read: a guest's browser, a reader's list, the metadata in memory."""
    async def guest(_client):
        return [SYS_B, SYS_A]

    async def own():
        return [{'sys_id': SYS_A, 'shelfmark': 'kept'}]
    monkeypatch.setattr(js, 'read_guest_recent', guest)
    monkeypatch.setattr(js, 'my_recent_items', own)
    monkeypatch.setattr(js, 'describe_manuscript', lambda sid: DESCRIBED.get(sid, ('', '', '')))


def _draw(act=lambda els: [], show=True):
    prepare_simulation()
    seen = {'loaded': [], 'pinned': []}

    async def _run():
        core.loop = asyncio.get_running_loop()
        with Client(ui.page(f'/_joins_start_{next(_paths)}')) as client:
            box = ui.input()

            async def load():
                seen['loaded'].append(box.value)

            async def pin(sys_id):
                seen['pinned'].append(sys_id)
            show_recent = js.render_joins_start(box, load, pin)
            if show:
                show_recent()
        await asyncio.sleep(0.2)
        seen['elements'] = list(client.elements.values())
        for element in act(seen['elements']):
            await _click(client, element)

    asyncio.run(_run())
    seen['texts'] = [getattr(e, 'text', '') for e in seen['elements']]
    return seen


def test_a_torn_fragment_goes_through_the_box(known):
    seen = _draw(act=lambda els: _testid(els, 'joins-start-example')[1:2])
    rows = [_row_texts(r) for r in _testid(seen['elements'], 'joins-start-example')]
    assert rows == [[s, tr(note)] for s, note in js.TORN_EXAMPLES]
    assert seen['loaded'] == [js.TORN_EXAMPLES[1][0]] and seen['pinned'] == []


def test_the_examples_are_not_browses_own():
    torn = {s for s, _ in js.TORN_EXAMPLES}
    assert len(torn) == len(js.TORN_EXAMPLES) == 4
    assert not torn & (set(bs.LEAD_SHELFMARKS) | {s for s, _ in bs.TITLED_EXAMPLES})


def test_a_guest_sees_what_this_browser_opened_and_a_click_pins_it(known):
    seen = _draw(act=lambda els: _testid(els, 'browse-start-recent')[1:2])
    recent = _testid(seen['elements'], 'browse-start-recent')
    assert [_row_texts(r)[0] for r in recent] == ['T-S 13J2.5', 'T-S 8J6.1']
    assert seen['pinned'] == [SYS_A] and seen['loaded'] == []


def test_a_signed_in_reader_sees_their_own_list(known, monkeypatch):
    monkeypatch.setattr(js.GlobalAuthState, 'is_logged_in', staticmethod(lambda: True))
    seen = _draw()
    assert [_row_texts(r)[0] for r in _testid(seen['elements'], 'browse-start-recent')] == ['T-S 8J6.1']


def test_nothing_opened_yet_says_where_the_list_comes_from(known, monkeypatch):
    async def none(_client):
        return []
    monkeypatch.setattr(js, 'read_guest_recent', none)
    assert tr(js.RECENT_NONE) in _draw()['texts']


def test_the_list_is_read_only_when_the_block_is_shown(known):
    assert not _testid(_draw(show=False)['elements'], 'browse-start-recent')


# --- the page ---------------------------------------------------------------------------------------


def _page(monkeypatch, act=None, **kwargs):
    import web.pages.joins_lab as lab
    asked = []

    class _Service:
        is_ready = True

        def search_by_shelfmark(self, query, limit=50):
            asked.append(query)
            return [], 0

        def __getattr__(self, _name):
            return lambda *a, **k: None
    monkeypatch.setattr(lab, 'get_service', lambda: _Service())
    monkeypatch.setattr(lab, 'read_anchor', lambda: None)
    monkeypatch.setenv('GENIZAH_STORAGE_SECRET', 'x' * 40)
    prepare_simulation()
    seen = {'asked': asked}

    async def _run():
        core.loop = asyncio.get_running_loop()
        with Client(ui.page(f'/_joins_start_page_{next(_paths)}')) as client:
            lab.create_joins_lab_page(**kwargs)
        await asyncio.sleep(0.8)
        els = list(client.elements.values())
        for element in (act(els) if act else []):
            await _click(client, element)
        seen['elements'] = list(client.elements.values())

    asyncio.run(_run())
    seen['block'] = next(e for e in seen['elements'] if 'joins-lab-empty' in e.classes)
    seen['texts'] = [getattr(e, 'text', '') for e in seen['block'].descendants()]
    return seen


@pytest.mark.usefixtures('supabase_offline')
def test_the_page_with_no_anchor_shows_the_recent_manuscripts(known, monkeypatch):
    seen = _page(monkeypatch)
    assert seen['block'].visible
    assert len(_testid(seen['elements'], 'browse-start-recent')) == 2
    assert seen['asked'] == []


@pytest.mark.usefixtures('supabase_offline')
def test_an_example_on_the_page_is_looked_up(known, monkeypatch):
    seen = _page(monkeypatch, act=lambda els: _testid(els, 'joins-start-example')[:1])
    assert seen['asked'] == [js.TORN_EXAMPLES[0][0]]


@pytest.mark.usefixtures('supabase_offline')
def test_a_link_whose_shelfmark_names_nothing_shows_the_start_block_and_why(known, monkeypatch):
    seen = _page(monkeypatch, initial_shelfmark='T-S zzz 999')
    assert seen['block'].visible
    assert tr('Fragment not found. Check the shelfmark and try again.') in seen['texts']
    box = next(e for e in seen['block'].descendants() if isinstance(e, ui.input))
    assert box.value == 'T-S zzz 999'
    assert len(_testid(seen['elements'], 'browse-start-recent')) == 2
