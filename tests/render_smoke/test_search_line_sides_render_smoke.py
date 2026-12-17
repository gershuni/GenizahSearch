# -*- coding: utf-8 -*-
"""The search form's two lines on the real /search page, so the mode list keeps its place.

The first line holds the query on one side, and the mode list, Search and the tool buttons on the
other, which keeps its width, so they do not move when the mode changes
(``web/pages/search_variant_choice.py::split_main_row``). What the query takes beside its words --
the Gap, Tabular Search, the Transcriptions where served -- is on the second line, right under it,
with the mode's own controls (the Variants levels, Advanced's, Title's switch), which there lose
their own full width (``second_line``, ``web/static/common.css``). The engine is a stub.
"""
from __future__ import annotations

import asyncio

from nicegui import ui

from tests.render_smoke.test_search_gap_tabular_render_smoke import (
    _Engine, _descendants, _entry, _gap, _mode_select, _responsa_row,
)
from tests.render_smoke.test_search_url_open_dispatch import (
    _app, _connect, _elements, _get_page, _run,
)


def _side(user, name):
    sides = [e for e in _elements(user, ui.row) if name in e.classes]
    assert len(sides) == 1, (name, sides)
    return sides[0]


def test_the_first_line_is_the_query_the_list_and_search_and_the_rest_is_on_the_second():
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
            seen['query_alone'] = (any(isinstance(d, ui.input) for d in in_query)
                                   and _gap(user) not in in_query and _entry(user) not in in_query)
            seen['list'] = _mode_select(user) in in_action
            seen['search'] = any(isinstance(b, ui.button) and b.text == 'Search'
                                 and 'search-go-btn' in b.classes for b in in_action)
            second = _side(user, 'search-options-line')
            column = line.parent_slot.parent.default_slot.children
            # Right under it, but for MiDRASH's note, which sits between the two lines
            # (web/components/midrash_link.py::note_under) and holds nothing else.
            between = column[column.index(line) + 1:column.index(second)]
            seen['right_under'] = column.index(second) > column.index(line) and all(
                any(m.startswith('midrash-mss') for d in _descendants(e) for m in getattr(d, '_markers', []))
                for e in between)
            in_second = _descendants(second)
            seen['gap_then_tabular'] = (in_second.index(_gap(user)) < in_second.index(_entry(user)))
            levels = [e for e in in_second if 'variant-levels' in getattr(e, '_markers', [])]
            responsa = _responsa_row(user)
            seen['mode_controls'] = len(levels) == 1 and responsa in in_second
            seen['no_full_width'] = not any('w-full' in c.classes for c in second.default_slot.children)

    _run(go)
    assert seen == {'line': True, 'line_holds': True, 'query_alone': True, 'list': True, 'search': True,
                    'right_under': True, 'gap_then_tabular': True, 'mode_controls': True,
                    'no_full_width': True}, seen


def test_the_transcriptions_selector_is_on_the_second_line_where_it_is_served(monkeypatch):
    """Where the scholarly transcriptions are served, their selector is on the second line, after
    Tabular Search, and shows in every mode that reads text, Fuzzy and Regex (the list's hidden
    choices) among them. (The modes that hide it hide it in ``on_mode_change``, which a mode set in
    code here does not run; tests/test_editions_web_page.py drives that.)"""
    import web.editions_assets as editions_assets
    from tests.render_smoke.test_search_gap_tabular_render_smoke import _shown
    from web.pages.search_editions import NO_SOURCES_MODES, SOURCE_CHOICES

    monkeypatch.setattr(editions_assets, 'served_to', lambda is_editor: True)
    seen, shown = {}, {}

    async def go():
        async with _app(_Engine()) as user:
            await _get_page(user, '/search')
            await _connect(user)
            await asyncio.sleep(0.3)
            selector = [e for e in _elements(user, ui.select) if set(e.options) == set(SOURCE_CHOICES)]
            seen['one'] = len(selector) == 1
            column = selector[0].parent_slot.parent
            in_second = _descendants(_side(user, 'search-options-line'))
            seen['second_line'] = column in in_second and in_second.index(column) > in_second.index(_entry(user))
            select = _mode_select(user)
            for mode in [m for m in select.options if m not in NO_SOURCES_MODES] + ['exact']:
                with user.client:
                    select.value = mode
                await asyncio.sleep(0.05)
                shown[mode] = _shown(column)

    _run(go)
    assert seen == {'one': True, 'second_line': True}, seen
    assert 'fuzzy' in shown and 'Regex' in shown, shown
    assert all(shown.values()), shown
