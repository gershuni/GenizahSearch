# -*- coding: utf-8 -*-
"""Render-smoke: the /puzzle page with the switch "Extend the lines" and without it.

* The script is on the page only with the switch, after ``puzzle_true_size.js``, which it needs.
* The switch is off when the page opens; turning it tells the canvas's script and saves nothing.
"""
from __future__ import annotations

import asyncio
import json
import re

import pytest

from tests.render_smoke.test_puzzle_autosave_render_smoke import (  # noqa: F401  (fixtures)
    K1, Canvas, _drawn, _fire, _fragment, _open_with_draft, _stored, _until, canvas_scripts, offline,
)
from tests.render_smoke.test_puzzle_export_render_smoke import _run
from web.components import puzzle_line_guides


@pytest.mark.parametrize('on', [True, False])
def test_the_script_and_the_switch_are_on_the_page_only_when_enabled(monkeypatch, on):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')
    monkeypatch.setattr(puzzle_line_guides, 'enabled', lambda: on)
    seen = {}

    async def driver(user):
        await user.open('/puzzle')
        seen['body'] = user._client._body_html
        seen['switch'] = [one.value for one in user._client.elements.values() if 'puzzle-same-scale puzzle-lines-part' in ' '.join(one._classes)]

    _run(driver)
    size, lines = (seen['body'].find(f'/static/js/{name}.js?v=') for name in ('puzzle_true_size', 'puzzle_line_guides'))
    assert size > 0
    assert lines > size if on else lines < 0
    assert seen['switch'] == ([False] if on else [])


def test_turning_it_tells_the_canvas_and_saves_nothing(offline, canvas_scripts, monkeypatch):  # noqa: F811
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')
    monkeypatch.setattr(puzzle_line_guides, 'enabled', lambda: True)
    saved = []

    async def driver(user):
        canvas = Canvas(user)
        canvas.scripts = canvas_scripts
        owner = await _open_with_draft(user, offline, [_fragment(K1[:15], 10, 20)])
        await _until(lambda: K1 in canvas.added)
        _fire(user, 'puzzle-add-result', {'key': K1, 'success': True})
        canvas.state = _drawn(K1, 10, 20)
        await asyncio.sleep(0.3)
        before = _stored(offline, owner)[0]
        save = offline.save_document
        monkeypatch.setattr(offline, 'save_document', lambda *args, **how: saved.append(args) or save(*args, **how))
        switch, = [one for one in user._client.elements.values() if 'puzzle-lines-part' in one._classes and hasattr(one, 'value')]
        for on in (True, False):
            for listener in list(switch._event_listeners.values()):
                if listener.type == 'update:modelValue':
                    switch._handle_event({'listener_id': listener.id, 'args': on})
        told = [json.loads(m.group(1)) for js in canvas_scripts for m in re.finditer(r'lineGuides\.turn\((\w+)\)', js)]
        assert told == [True, False]
        await asyncio.sleep(2.5)                         # longer than an edit waits to be saved
        assert saved == [] and _stored(offline, owner)[0] == before

    _run(driver)
