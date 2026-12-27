# -*- coding: utf-8 -*-
"""The handles of the Fragment Puzzle's selected fragment in a real browser, headless: Chromium through
Python's Playwright, with Fabric from its CDN; skipped where either is missing. The scale and rotation
sliders and "Fit all" change the fragment or the view from outside Fabric's own mouse handling, and its
handles stayed where they had been: drawn away from the corners, and answering there."""
from __future__ import annotations

import base64
import io

import pytest

from web.pages import puzzle as puzzle_page


@pytest.fixture(scope='module')
def tab():
    playwright = pytest.importorskip('playwright.sync_api')
    image = pytest.importorskip('PIL.Image')
    out = io.BytesIO()
    image.new('RGB', (800, 1000), (214, 196, 160)).save(out, 'PNG')
    picture = 'data:image/png;base64,' + base64.b64encode(out.getvalue()).decode('ascii')
    with playwright.sync_playwright() as p:
        try:
            chromium = p.chromium.launch()
        except Exception as exc:  # noqa: BLE001 - no browser installed for Playwright
            pytest.skip(f'Chromium cannot start: {exc}')
        page = chromium.new_page(viewport={'width': 1000, 'height': 700})
        page.set_content(f'''<!doctype html><meta charset="utf-8">{puzzle_page.FABRIC_JS_CDN}{puzzle_page.PUZZLE_STYLES}
            <style>body {{ margin: 0; }}</style>
            <div class="puzzle-canvas-wrap" style="height:600px"><canvas id="puzzleCanvas"></canvas></div>
            {puzzle_page.PUZZLE_CANVAS_JS}
            <script>if (window.fabric) window.puzzleCanvas.init('puzzleCanvas');</script>''')
        if not page.evaluate('() => !!window.fabric'):
            pytest.skip('Fabric cannot be reached')
        page.evaluate('''(picture) => {
            const pc = window.puzzleCanvas;
            pc._loadImageWithFallbacks = async () => ({ url: picture });
            pc.loadFolios = async () => {};
            pc.addFragment('A,1r', '', 60, 60, 0, 0.3, false, false, { fl_id: '1' }, false, false);
        }''', picture)
        page.wait_for_function("() => window.puzzleCanvas.fragments['A,1r']")
        yield page
        chromium.close()


CORNERS = '''() => {
    const o = window.puzzleCanvas.fragments['A,1r'], c = window.puzzleCanvas.canvas;
    c.setActiveObject(o);
    const at = (p) => [Math.round(p.x), Math.round(p.y)];
    const view = c.viewportTransform, m = o.calcTransformMatrix();
    const corner = (x, y) => fabric.util.transformPoint(fabric.util.transformPoint(
        new fabric.Point(x * o.width / 2, y * o.height / 2), m), view);
    return { handles: [at(o.oCoords.tl), at(o.oCoords.br)], corners: [at(corner(-1, -1)), at(corner(1, 1))] };
}'''


@pytest.mark.parametrize('act', [
    'setSelectedScale(0.5)', 'setSelectedRotation(30)', 'fitAll()', 'setSelectedScale(0.2)',
])
def test_the_handles_are_at_the_corners(tab, act):
    before = tab.evaluate(CORNERS)
    tab.evaluate(f'() => window.puzzleCanvas.{act}')
    now = tab.evaluate(CORNERS)
    assert now['handles'] == now['corners'] != before['corners']
