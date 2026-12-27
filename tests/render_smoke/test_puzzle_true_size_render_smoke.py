# -*- coding: utf-8 -*-
"""Render-smoke: the /puzzle page with fragments at true size (``IMAGE_SCALE_ENABLED``) and without.

* The script is on the page only with the switch, after the canvas's own script.
* The picture the website draws itself (the browser could not read its canvas) has the bar of the scale
  the browser answers; with the switch off the browser is not asked.
* The toolbar's "Same scale": on in a new puzzle, as it was saved in a saved one, kept with both.
"""
from __future__ import annotations

import asyncio
import json
import re

import pytest

from nicegui import app
from tests.render_smoke.test_puzzle_autosave_render_smoke import (  # noqa: F401  (fixtures)
    K1, Canvas, _drawn, _fire, _fragment, _meta, _open_with_draft, _stored, _until, canvas_scripts, offline,
)
from tests.render_smoke.test_puzzle_export_render_smoke import (  # noqa: F401  (fixtures)
    FL, _click_export, _open_with_one_fragment, _png, _run, _wait_for, downloads, image_service,
)
from tests.render_smoke.test_puzzle_image_ids_render_smoke import _click
from web.components import puzzle_true_size


@pytest.mark.parametrize('on', [True, False])
def test_the_script_is_on_the_page_only_with_the_switch(monkeypatch, on):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1' if on else '0')
    seen = {}

    async def driver(user):
        await user.open('/puzzle')
        seen['body'] = user._client._body_html

    _run(driver)
    canvas, script = (seen['body'].find(text) for text in ('window.puzzleCanvas = {', '/static/js/puzzle_true_size.js?v='))
    assert canvas > 0
    assert script > canvas if on else script < 0
    assert ('puzzleTrueSizeWords' in seen['body']) is on


@pytest.mark.parametrize('on', [True, False])
def test_the_websites_own_picture_has_the_bar(image_service, downloads, monkeypatch, on):  # noqa: F811
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1' if on else '0')
    path = image_service.get_cache_path(FL, 800, 30.0, True, False)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(_png())
    asked, drawn = [], []
    add = puzzle_true_size.add_scale_bar
    monkeypatch.setattr(puzzle_true_size, 'add_scale_bar',
                        lambda picture, scale: drawn.append((picture.height, scale)) or add(picture, scale))

    async def driver(user):
        user.javascript_rules[re.compile(r'.*trueSize\.forServer\(\)')] = \
            lambda _m: asked.append(1) or {'per_mm': 1.5, 'mixed': False}
        await _open_with_one_fragment(user)
        _click_export(user)
        src, _name, _kind = await _wait_for(downloads)
        assert src[:4] == b'\x89PNG'

    _run(driver)
    assert asked == ([1] if on else [])
    assert [scale for _, scale in drawn] == [{'per_mm': 1.5, 'mixed': False} if on else None]


# --- the switch "Same scale" ----------------------------------------------------------------

def _turned(scripts, how='open'):
    """What the page told the canvas's script of the switch, in order."""
    return [json.loads(m.group(1)) for js in scripts for m in re.finditer(rf'trueSize\.{how}\((\w+)\)', js)]


def _switches(user):
    return [one for one in user._client.elements.values() if 'puzzle-same-scale' in one._classes]


def _turn(user, on):
    """The reader turns it: what the browser sends."""
    switch, = _switches(user)
    for listener in list(switch._event_listeners.values()):
        if listener.type == 'update:modelValue':
            switch._handle_event({'listener_id': listener.id, 'args': on})


@pytest.mark.parametrize('was', [False, True])
def test_a_saved_puzzle_opens_with_the_switch_as_it_was_saved_and_keeps_a_turn(offline, canvas_scripts, monkeypatch, was):  # noqa: F811
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')

    async def driver(user):
        canvas = Canvas(user)
        canvas.scripts = canvas_scripts
        owner = await _open_with_draft(user, offline, [_fragment(K1[:15], 10, 20)])
        doc = _stored(offline, owner)[0]
        doc.same_scale = was
        offline.save_document(doc, owner_key=owner)
        await _until(lambda: K1 in canvas.added)
        assert _turned(canvas.scripts) == [was] and _switches(user)[0].value is was
        assert _turned(canvas.scripts, 'same') == []                 # opened: nothing on it is resized
        _fire(user, 'puzzle-add-result', {'key': K1, 'success': True})
        canvas.state = _drawn(K1, 10, 20)
        await asyncio.sleep(0.3)

        _turn(user, not was)
        assert _turned(canvas.scripts, 'same') == [not was]
        await _until(lambda: _stored(offline, owner)[0].same_scale is (not was))

        # turned on the canvas itself, or by Undo: the toolbar follows, and does not tell the canvas again
        _fire(user, 'puzzle-same-scale', {'on': was})
        await _until(lambda: _stored(offline, owner)[0].same_scale is was)
        assert _switches(user)[0].value is was
        assert _turned(canvas.scripts, 'same') == [not was]

    _run(driver)


def test_a_new_puzzle_starts_with_the_switch_on_and_a_reload_keeps_it(offline, canvas_scripts, monkeypatch):  # noqa: F811
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')

    async def driver(user):
        Canvas(user)                                                 # the browser answers
        await user.open('/puzzle')
        await _until(lambda: _turned(canvas_scripts) == [True])      # an empty canvas
        _turn(user, False)
        with user._client:
            app.storage.tab['puzzle_fragments'] = {K1: _meta(K1)}
            assert app.storage.tab['puzzle_same_scale'] is False
        canvas_scripts.clear()
        await user.open('/puzzle')
        await _until(lambda: _turned(canvas_scripts) == [False])
        assert _switches(user)[0].value is False
        _click(user, lambda element, _l: element._props.get('icon') == 'note_add', 'New Puzzle')
        await _until(lambda: _turned(canvas_scripts) == [False, True])
        assert _switches(user)[0].value is True

    _run(driver)


def test_while_it_is_off_there_is_no_switch_and_a_saved_one_is_kept(offline, canvas_scripts, monkeypatch):  # noqa: F811
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '0')

    async def driver(user):
        canvas = Canvas(user)
        canvas.scripts = canvas_scripts
        owner = await _open_with_draft(user, offline, [_fragment(K1[:15], 10, 20)])
        doc = _stored(offline, owner)[0]
        doc.same_scale = True
        offline.save_document(doc, owner_key=owner)
        await _until(lambda: K1 in canvas.added)
        assert _switches(user) == [] and 'trueSize.' not in ''.join(canvas.scripts)
        with user._client:
            assert 'puzzle_same_scale' not in app.storage.tab
        _fire(user, 'puzzle-add-result', {'key': K1, 'success': True})
        canvas.state = _drawn(K1, 250, 20)
        _fire(user, 'puzzle-object-modified', {'key': K1})
        await _until(lambda: _stored(offline, owner)[1][K1].x == 250)
        assert _stored(offline, owner)[0].same_scale is True

    _run(driver)
