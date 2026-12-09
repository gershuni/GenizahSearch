# -*- coding: utf-8 -*-
"""The search line's two sides on the real /search page, so the mode list keeps its place.

What a mode shows or hides -- the Gap, Tabular Search (and the Transcriptions, where served) --
sits on the query side, after the query; the mode list, Search and the tool buttons sit on the
other side, which keeps its width, so they do not move when the mode changes
(``web/pages/search_variant_choice.py::split_main_row``, ``web/static/common.css``). The Variants
levels are not on the line at all: a row of their own under it. The engine is a stub.
"""
from __future__ import annotations

import asyncio

from nicegui import ui

from tests.render_smoke.test_search_gap_tabular_render_smoke import (
    _Engine, _descendants, _entry, _gap, _mode_select,
)
from tests.render_smoke.test_search_url_open_dispatch import (
    _app, _connect, _elements, _get_page, _run,
)


def _side(user, name):
    sides = [e for e in _elements(user, ui.row) if name in e.classes]
    assert len(sides) == 1, (name, sides)
    return sides[0]


def test_what_a_mode_hides_is_on_the_query_side_and_the_list_and_search_on_the_other():
    seen = {}

    async def go():
        async with _app(_Engine()) as user:
            await _get_page(user, '/search')
            await _connect(user)
            await asyncio.sleep(0.3)
            query_side, action_side = _side(user, 'search-query-side'), _side(user, 'search-action-side')
            line = query_side.parent_slot.parent
            seen['line'] = 'search-main-row' in line.classes
            seen['line_holds'] = [c for c in line.default_slot.children if c.visible] == [query_side, action_side]
            in_query, in_action = _descendants(query_side), _descendants(action_side)
            seen['gap'] = _gap(user) in in_query
            seen['tabular'] = _entry(user) in in_query
            seen['query_first'] = any(isinstance(d, ui.input) for d in _descendants(query_side.default_slot.children[0]))
            seen['list'] = _mode_select(user) in in_action
            seen['search'] = any(isinstance(b, ui.button) and b.text == 'Search' for b in in_action)
            seen['levels_off_line'] = not any('variant-levels' in getattr(e, '_markers', [])
                                              for e in in_query + in_action)

    _run(go)
    assert seen == {'line': True, 'line_holds': True, 'gap': True, 'tabular': True, 'query_first': True,
                    'list': True, 'search': True, 'levels_off_line': True}, seen
