# -*- coding: utf-8 -*-
"""The Joins Lab's search while it runs (web/components/joins_live.py)."""
from __future__ import annotations

import asyncio

import pytest
from nicegui import ui

from web.components import joins_live
from web.components.joins_live import LiveSearch
from web.translations import tr


def _live():
    with ui.column():
        return LiveSearch(on_change=lambda: None, on_start_over=lambda: None)


def test_the_form_folds_into_what_was_asked():
    live = _live()
    assert not live.bar.visible and not live.progress_box.visible
    live.fold('<b>aa</b>')
    assert live.bar.visible and live.sentence.content == '<b>aa</b>'
    live.unfold()
    assert not live.bar.visible


def test_what_the_line_says():
    live = _live()
    live.start()
    assert live.describe() == tr('Searching...')
    live.progress(-2, 0)
    assert '2' in live.describe()
    live.progress(1200, 4000)
    assert '1,200' in live.describe() and '4,000' in live.describe()


def _follow(live, monkeypatch, script):
    """Run ``follow`` beside *script*, a coroutine; returns the lists it drew."""
    monkeypatch.setattr(joins_live, 'TICK', 0.005)
    monkeypatch.setattr(joins_live, 'REDRAW', 0.0)
    drawn = []

    async def _draw(rows):
        drawn.append([r['uid'] for r in rows])

    async def _both():
        await asyncio.wait_for(asyncio.gather(live.follow(live.start(), _draw), script()), 5)
    asyncio.run(_both())
    return drawn


def test_the_first_results_are_drawn_when_they_change(monkeypatch):
    live = _live()

    async def _search():
        for rows in (['a'], ['a'], ['b', 'a']):
            live.found([{'uid': u} for u in rows])
            live.progress(1, 2)
            await asyncio.sleep(0.05)
        assert live.meter.value == 0.5
        live.stop()
    brought = []
    monkeypatch.setattr(live.bar.client, 'run_javascript', brought.append)
    assert _follow(live, monkeypatch, _search) == [['a'], ['b', 'a']]
    assert len(brought) == 1        # into view once, with the first of them
    assert not live.progress_box.visible and [r['uid'] for r in live.latest()] == ['b', 'a']


def test_a_newer_search_ends_the_older_ones_line(monkeypatch):
    live = _live()

    async def _search():
        await asyncio.sleep(0.02)
        live.start()                       # another search: this one's follower leaves
        live.found([{'uid': 'new'}])
    assert _follow(live, monkeypatch, _search) == [] and live._running


def test_a_search_left_for_a_newer_one_is_not_heard():
    """Its thread runs on until it next asks whether to go on, and may still hand rows over."""
    live = _live()
    old = live.start()
    live.found([{'uid': 'old'}], old)
    assert [r['uid'] for r in live.latest()] == ['old']
    new = live.start()
    assert live.latest() == []
    live.found([{'uid': 'new'}], new)
    live.progress(3, 4, new)
    live.found([{'uid': 'old'}], old)
    live.progress(1, 2, old)
    assert [r['uid'] for r in live.latest()] == ['new'] and (live._now, live._all) == (3, 4)


def test_a_search_whose_page_is_gone_ends():
    with ui.column() as page:
        live = LiveSearch(on_change=lambda: None, on_start_over=lambda: None)
    page.clear()
    with pytest.raises(InterruptedError):
        live.progress(1, 2)
