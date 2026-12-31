# -*- coding: utf-8 -*-
"""Render-smoke: the measuring tool on ``/browse``: its button, its entry in the phone's ⋮, its row,
its credit, and the image the script finds; and none of them while ``IMAGE_SCALE_ENABLED`` is off.
Harness: the stubbed browse page of ``test_browse_button_icons_render_smoke``. What the browser does
with them: ``tests/test_image_scale_browser.py``.
"""
from __future__ import annotations

from unittest.mock import patch

import pytest
from nicegui import ui

from shared.image_scale import PhotoSize
from tests.render_smoke.test_browse_button_icons_render_smoke import (
    OPEN_PAGE, SID, _all_elements, _buttons, _open_browse, _run_browse)
from tests.render_smoke.test_browse_zoom_render_smoke import _image_markup
from web.components import image_scale


def _drawn(user) -> dict:
    elements = _all_elements(user)
    return {
        'button': [b.props.get('aria-label') for b in _buttons(user) if b.props.get('data-action') == 'measure'],
        'entry': [e.props['data-image-entry'] for e in elements if e.props.get('data-image-entry')],
        'row': [e.content for e in elements if isinstance(e, ui.html) and 'image-scale-row' in e.content],
        'credit': [e.text for e in elements if isinstance(e, ui.label) and 'image-scale-credit' in e.classes],
        'image': _image_markup(user),
    }


@pytest.mark.parametrize('lang, name, credit', [('en', 'Measure', 'Scale: FGP measurements'),
                                                ('he', 'מדידה', 'קנה מידה: מדידות FGP')])
def test_the_tool_is_on_the_page(monkeypatch, lang, name, credit):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')
    monkeypatch.setenv('GAP_TOOL_ENABLED', '0')
    asked, told = [], []

    def size(sys_id, p_num, total_pages, **kwargs):
        asked.append((sys_id, p_num, total_pages))
        return PhotoSize(200.0, 150.0)

    def payload(page, found):
        told.append((image_scale.page_key(page), found))
        return {}

    async def driver(user):
        await _open_browse(user, lambda texts: bool(told))
        drawn = _drawn(user)
        assert drawn['button'] == [name]
        assert drawn['entry'] == ['rotate-left', 'rotate-right', 'zoom-reset', 'adjust', 'measure', 'hide-image']
        assert len(drawn['row']) == 1
        assert drawn['credit'][0] == credit and len(drawn['credit']) == 2
        assert asked[0] == (SID, 1, 3)
        # the answer names the page the image on the screen is drawn for
        assert f'data-scale-page="{told[-1][0]}"' in drawn['image']

    with patch.object(image_scale, 'page_photo_size', side_effect=size), patch.object(image_scale, 'payload', side_effect=payload):
        _run_browse(OPEN_PAGE, driver, lang=lang)


def test_nothing_of_it_while_the_switch_is_off(monkeypatch):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '0')
    monkeypatch.setenv('GAP_TOOL_ENABLED', '0')

    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        drawn = _drawn(user)
        assert (drawn['button'], drawn['row'], drawn['credit']) == ([], [], [])
        assert drawn['entry'] == ['rotate-left', 'rotate-right', 'zoom-reset', 'adjust', 'hide-image']
        assert 'data-scale-page' not in drawn['image']

    with patch.object(image_scale, 'page_photo_size', side_effect=AssertionError('asked while off')):
        _run_browse(OPEN_PAGE, driver)
