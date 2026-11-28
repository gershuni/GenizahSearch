# -*- coding: utf-8 -*-
"""Render-smoke: Browse's "Add to Puzzle" names the page by its place, not by its locator's FL id.

NLI renumbered its image ids; the search index's locators carry the old ones (none of 33 sampled
was in NLI's current manifests, 2026-11-28). The Puzzle took ``?add=<sys_id>,<FL>`` as it came and
asked NLI for that image, which it no longer has. ``?add=<sys_id>,page:<index>`` takes the image at
that index of the manuscript's current list, as Browse's own image does.
"""
from __future__ import annotations

from dataclasses import replace

from tests.render_smoke.test_browse_button_icons_render_smoke import (
    OPEN_PAGE, SID, _button_with_tooltip, _click, _run_browse, _wait_until,
)


def test_add_to_puzzle_sends_the_pages_place():
    page = replace(OPEN_PAGE, p_num=2, current_idx=2, uid='IE167754064_P000002_FL167754069',
                   fl_id='167754069')
    went = []

    async def driver(user):
        await user.open(f'/browse?sys_id={SID}&page=2')
        await _wait_until(lambda: any(getattr(e, 'text', '') == 'Add to Puzzle'
                                      for e in _all(user)))
        # The User's own navigator is ui.navigate while it runs (test_catalog_browse_criteria).
        user.navigate.to = lambda target, *a, **k: went.append(target)
        _click(user, _button_with_tooltip(user, 'Add to Puzzle'))
        await _wait_until(lambda: went)
        assert went == [f'/puzzle?add={SID},page:1']

    _run_browse(page, driver)


def _all(user):
    from tests.render_smoke.test_home_teaser_render_smoke import _all_elements
    return _all_elements(user)
