# -*- coding: utf-8 -*-
"""Render-smoke: free rotation under the Joins Lab's images, the fragment's and Compare's two: a button in the bar
opens the slider; each image has its own angle; the 90° buttons and Reset move the slider; another result begins at 0
with the slider still open. Not behind ``IMAGE_SCALE_ENABLED``. What the browser does with the angle:
``tests/test_image_scale_pair_browser.py``."""
from __future__ import annotations

import asyncio

import pytest
from nicegui import ElementFilter, ui

from tests.render_smoke.test_joins_lab_line_spacing_render_smoke import _marked
from tests.render_smoke.test_joins_lab_render_smoke import _click_element, _load_anchor_and_search, _result_images


def _angles(user) -> list:
    """The angles of the sliders on show."""
    found = []
    for line in _marked(user, 'anchor-turn'):
        with user._client:
            found += [label.text for label in ElementFilter(kind=ui.label).within(instance=line)]
    return found


def _press(user, label: str, n: int = 0) -> None:
    """The *n*-th button of that name in the images' bars, those in the slider's line left out."""
    with user._client:
        buttons = [b for b in ElementFilter(kind=ui.button).not_within(marker='anchor-turn')
                   if label in (b.props.get('aria-label'), b.text)]
    _click_element(user, buttons[n])


@pytest.mark.parametrize('scale', ['1', ''])
def test_each_image_turns_by_itself(joins_lab_smoke_runner, monkeypatch, scale):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', scale)

    async def driver(user):
        await user.open('/joins-lab')
        await _load_anchor_and_search(user)
        assert len(_marked(user, 'anchor-turn-button')) == 1 and _angles(user) == []
        _click_element(user, _marked(user, 'anchor-turn-button')[0])
        await asyncio.sleep(0.1)
        assert _angles(user) == ['0°']
        _click_element(user, _marked(user, 'anchor-turn-button')[0])
        await asyncio.sleep(0.1)
        assert _angles(user) == []

        _click_element(user, _result_images(user)[0])
        await asyncio.sleep(0.4)
        buttons = _marked(user, 'anchor-turn-button')
        assert len(buttons) == 3
        for button in buttons[1:]:
            _click_element(user, button)
        await asyncio.sleep(0.1)
        _, one, two = _marked(user, 'anchor-turn-slider', ui.slider)
        assert [two.props[key] for key in ('min', 'max', 'step')] == [-180, 180, 0.5]
        with user._client:
            two.value = -2.5
        await asyncio.sleep(0.1)
        assert _angles(user) == ['0°', '-2.5°']
        _press(user, 'Rotate right', 2)
        await asyncio.sleep(0.1)
        assert _angles(user) == ['0°', '87.5°']
        _press(user, 'Reset View', 2)
        await asyncio.sleep(0.1)
        assert _angles(user) == ['0°', '0°']

        with user._client:
            one.value, two.value = 1.5, 3
        _press(user, 'Next ›')
        await asyncio.sleep(0.5)
        assert _angles(user) == ['1.5°', '0°'], 'the fragment stays as it was laid; the next result begins at 0'

    joins_lab_smoke_runner(driver)
