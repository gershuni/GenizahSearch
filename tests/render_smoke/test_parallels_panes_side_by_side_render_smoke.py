# -*- coding: utf-8 -*-
"""Render-smoke: Parallels Search keeps Options beside the text on a laptop screen.

The input card is one wrapping row: the text pane, then the `w-80` Options pane with Find
Parallels at its foot. A flex row wraps on its items' starting widths. The text pane used to
start from its contents (`flex-grow`, basis auto), and the paragraph separator row is about
700 px on one line, so below about 1430 px of window (side menu open) Options dropped under
the text and Find Parallels went off the bottom of the screen.

The text pane now starts from 0 (`flex: 1 1 0%`) and holds at least 24rem, or the whole row
on a phone, where the panes still stack. The simulated client lays nothing out, so this pins
the style the browser lays out from, on the rendered page, and that Options is the next pane
in the same row.
"""
from __future__ import annotations

from nicegui import ui
from nicegui.context import context as _nicegui_context

from tests.render_smoke._bounded_run import run_bounded
from tests.render_smoke.test_parallels_chunk_notice_render_smoke import _ChunkEngine, _parallels_user


def _text_pane_and_its_row(user):
    panes = [e for e in user.find(kind=ui.column).elements if 'parallels-text-pane' in e._classes]
    assert len(panes) == 1, f'expected one text pane, found {len(panes)}'
    pane = panes[0]
    return pane, pane.parent_slot.parent


def test_the_text_pane_starts_from_zero_and_keeps_24rem():
    saved_slot_stack = list(_nicegui_context.slot_stack)
    seen = {}

    async def _go():
        async with _parallels_user(_ChunkEngine()) as user:
            await user.open('/parallels')
            pane, row = _text_pane_and_its_row(user)
            seen['style'] = dict(pane._style)
            siblings = list(row.default_slot.children)
            seen['next_classes'] = list(siblings[siblings.index(pane) + 1]._classes)
            seen['has_text_box'] = any(
                isinstance(e, ui.textarea) for e in pane.descendants())

    try:
        run_bounded(_go())
    finally:
        _nicegui_context.slot_stack.clear()
        _nicegui_context.slot_stack.extend(saved_slot_stack)

    assert seen['has_text_box'], 'the text box is not in the pane this test pins'
    assert seen['style'].get('flex') == '1 1 0%', seen['style']
    assert seen['style'].get('min-width') == 'min(100%, 24rem)', seen['style']
    assert 'w-80' in seen['next_classes'], 'Options is no longer the next pane in the row'
