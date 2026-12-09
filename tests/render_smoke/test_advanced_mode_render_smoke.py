# -*- coding: utf-8 -*-
"""The Advanced search mode (formerly Responsa) on the real /search page: the mode list names it
with its sign, &, and the panel of options for every mode is More options, so it is not taken for
the mode. The engine is a stub; the harness is tests/render_smoke/test_search_url_open_dispatch.py's.
"""
from __future__ import annotations

import asyncio

from nicegui import ui

from tests.render_smoke.test_search_gap_tabular_render_smoke import _Engine, _mode_select
from tests.render_smoke.test_search_url_open_dispatch import _app, _connect, _elements, _get_page, _run


def test_the_mode_list_names_advanced_and_the_options_panel_is_more_options():
    seen = {}

    async def go():
        async with _app(_Engine()) as user:
            await _get_page(user, '/search')
            await _connect(user)
            await asyncio.sleep(0.3)
            seen['label'] = _mode_select(user).options['responsa']
            seen['panels'] = [e.props.get('label') for e in _elements(user, ui.expansion)]
            seen['buttons'] = [b.props.get('aria-label') for b in _elements(user, ui.button)
                               if b.props.get('aria-label') in ('More options', 'Advanced Options')]

    _run(go)
    assert seen['label'] == 'Advanced (&)', seen
    assert 'More options' in seen['panels'] and 'Advanced Options' not in seen['panels'], seen
    assert seen['buttons'] and set(seen['buttons']) == {'More options'}, seen


def test_typing_the_new_sign_searches_in_advanced():
    """``& שלום`` typed into the search box: an Advanced search for שלום, the mode list switched
    (R and a space, the old sign, is pinned in test_search_box_input_render_smoke.py)."""
    from tests.render_smoke.test_search_box_input_render_smoke import (
        _SignParsingEngine, _search_typed, _settle,
    )
    engine, seen = _SignParsingEngine(), {}

    async def go():
        async with _app(engine) as user:
            await _get_page(user, '/search')
            await _connect(user)
            await asyncio.sleep(0.3)
            await _settle()
            seen['typed'] = await _search_typed(user, engine, '& שלום')
            seen['mode'] = _mode_select(user).value

    _run(go)
    assert seen == {'typed': {'query': 'שלום', 'mode': 'responsa'}, 'mode': 'responsa'}, seen
