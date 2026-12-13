# -*- coding: utf-8 -*-
"""The /browse image's adjustments as the page keeps them (web/pages/browse_state.py).

The sliders are drawn from these values on every rebuild; the browser applies them
(web/pages/browse_image_tools.py). A new image (page, library or manuscript) starts
from the defaults; a reload of the same page keeps them (image_key).
"""
from __future__ import annotations

from dataclasses import replace

import pytest

from web.pages.browse_state import (
    ADJUST_DEFAULTS,
    ADJUST_RANGES,
    BrowseState,
    clamp_adjustment,
    image_key,
    reset_adjustments,
    reset_view,
)


def test_a_new_page_state_holds_the_defaults():
    state = BrowseState()
    assert (state.brightness, state.contrast, state.gamma, state.invert) == (0, 0, 100, False)
    assert state.adjust_open is False
    for kind, value in ADJUST_DEFAULTS.items():
        assert getattr(state, kind) == value
        low, high = ADJUST_RANGES[kind]
        assert low <= value <= high


@pytest.mark.parametrize('kind, value, held', [
    ('brightness', 30.4, 30), ('brightness', -250, -100), ('contrast', 101, 100),
    ('gamma', 5, 20), ('gamma', 999, 300), ('gamma', 150, 150),
])
def test_a_value_is_held_to_its_slider(kind, value, held):
    assert clamp_adjustment(kind, value) == held


@pytest.mark.parametrize('bad', [None, 'abc', float('nan'), float('inf')])
def test_what_is_not_a_finite_number_is_the_default(bad):
    assert clamp_adjustment('gamma', bad) == 100
    assert clamp_adjustment('brightness', bad) == 0


def test_a_new_image_starts_afresh_and_reset_image_keeps_the_zoom():
    state = BrowseState()
    state.zoom_level, state.rotation = 2.25, -90
    state.brightness, state.contrast, state.gamma, state.invert = 30, -10, 150, True
    state.adjust_open = True
    reset_adjustments(state)
    assert (state.brightness, state.contrast, state.gamma, state.invert) == (0, 0, 100, False)
    assert (state.zoom_level, state.rotation) == (2.25, -90), 'Reset Image keeps the zoom'
    state.brightness = 40
    reset_view(state)
    assert (state.zoom_level, state.rotation, state.brightness) == (1.0, 0, 0)
    assert state.adjust_open is True, 'the row stays where the reader left it'


def test_the_image_key_tells_a_new_page_from_the_same_page_again():
    from web.services import BrowsePage

    page = BrowsePage(uid='u1', p_num=1, text='', full_header='', total_pages=3, current_idx=1,
                      sys_id='990000000000000001')
    assert image_key(None) is None
    assert image_key(page) == image_key(replace(page, text='corrected'))
    assert image_key(page) != image_key(replace(page, uid='u2', p_num=2, current_idx=2))
    assert image_key(page) != image_key(replace(page, sys_id='990000000000000002'))
