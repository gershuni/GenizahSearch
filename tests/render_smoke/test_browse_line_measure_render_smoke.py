# -*- coding: utf-8 -*-
"""Render-smoke: the row of a pressed line under the image on ``/browse``, that its lines are looked for only
when they are wanted, and nothing of it while either switch is off. What the browser does with it:
``tests/test_line_measure_browser.py``.
"""
from __future__ import annotations

import asyncio
from unittest.mock import patch

import pytest
from nicegui import ui

from tests.render_smoke.test_browse_button_icons_render_smoke import OPEN_PAGE, _all_elements, _open_browse, _run_browse
from web.components import image_scale, line_measure


def _rows(user) -> list:
    return [e for e in _all_elements(user) if isinstance(e, ui.html) and 'line-measure-row' in e.content]


@pytest.mark.parametrize('lang, hint', [('en', 'Press a line of writing'), ('he', 'לוחצים על שורת כתב')])
def test_the_row_and_what_it_asks_for(monkeypatch, lang, hint):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')
    monkeypatch.setenv('WORD_POSITIONS_ENABLED', '1')
    asked = []

    def find(page):
        asked.append(image_scale.page_key(page))

    async def driver(user):
        await _open_browse(user, lambda texts: bool(_rows(user)))
        [row] = _rows(user)
        assert hint in row.content and ' hidden ' in row.content
        assert asked == [], 'the lines are looked for before Measure is on'
        [listener] = [one for one in row._event_listeners.values() if one.type == 'wanted']
        row._handle_event({'listener_id': listener.id, 'args': None})
        for _ in range(50):
            if asked:
                break
            await asyncio.sleep(0.02)
        assert f'data-page="{asked[0]}"' in row.content

    with patch.object(line_measure, '_find', side_effect=find):
        _run_browse(OPEN_PAGE, driver, lang=lang)


@pytest.mark.parametrize('off', ['IMAGE_SCALE_ENABLED', 'WORD_POSITIONS_ENABLED'])
def test_nothing_of_it_while_a_switch_is_off(monkeypatch, off):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')
    monkeypatch.setenv('WORD_POSITIONS_ENABLED', '1')
    monkeypatch.setenv(off, '0')

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        assert _rows(user) == []

    _run_browse(OPEN_PAGE, driver)
