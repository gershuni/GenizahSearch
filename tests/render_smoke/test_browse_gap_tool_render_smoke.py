# -*- coding: utf-8 -*-
"""Render-smoke: the gap tool on ``/browse``: its button, its row under the image, that the page's hand is looked
for only when it is wanted, and nothing of it while its switch is off. What the browser does with it:
``tests/test_gap_tool_browser.py``.
"""
from __future__ import annotations

import asyncio
from unittest.mock import patch

import pytest
from nicegui import ui

from tests.render_smoke.test_browse_button_icons_render_smoke import OPEN_PAGE, _all_elements, _open_browse, _run_browse
from web.components import gap_tool, image_scale


def _rows(user) -> list:
    return [e for e in _all_elements(user) if isinstance(e, ui.html) and 'gap-tool-row' in e.content]


def _switches(user) -> list:
    return [e for e in _all_elements(user) if e._props.get('data-action') == 'gap']


@pytest.mark.parametrize('lang, hint, name', [('en', 'Drag across a gap', 'What fits in a gap'), ('he', 'גוררים לרוחב הפער', 'מה נכנס בפער')])
def test_the_row_its_switches_and_what_it_asks_for(monkeypatch, lang, hint, name):
    monkeypatch.setenv('GAP_TOOL_ENABLED', '1')
    asked = []

    def find(page):
        asked.append(image_scale.page_key(page))
        return {}

    async def driver(user):
        await _open_browse(user, lambda texts: bool(_rows(user)))
        [row] = _rows(user)
        assert hint in row.content and ' hidden ' in row.content
        [button] = _switches(user)
        assert button._props['aria-label'] == name
        assert any(isinstance(e, ui.menu_item) and name in str([c._text for c in e.descendants() if hasattr(c, '_text')] + [getattr(e, 'text', '')])
                   for e in _all_elements(user)), 'not in the menu of a phone'
        assert asked == [], 'the hand is looked for before the tool is on'
        [listener] = [one for one in row._event_listeners.values() if one.type == 'wanted']
        row._handle_event({'listener_id': listener.id, 'args': None})
        for _ in range(50):
            if asked:
                break
            await asyncio.sleep(0.02)
        assert f'data-page="{asked[0]}"' in row.content

    with patch.object(gap_tool, '_find', side_effect=find):
        _run_browse(OPEN_PAGE, driver, lang=lang)


def test_nothing_of_it_while_it_is_off(monkeypatch):
    monkeypatch.delenv('GAP_TOOL_ENABLED', raising=False)

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        assert _rows(user) == [] and _switches(user) == []

    _run_browse(OPEN_PAGE, driver)
