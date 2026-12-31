# -*- coding: utf-8 -*-
"""The Fragment Puzzle at true size in a real browser, headless: Chromium through Python's Playwright,
with Fabric from its CDN; skipped where either is missing. The page has the real canvas script
(``PUZZLE_CANVAS_JS``) and the real script, styles and words (``web/components/puzzle_true_size.py``);
the images and their sizes come from a small server on this machine.

* measured fragments come in at one scale, the canvas's bar is as long as it says at any zoom, and a
  fragment that does not fit zooms the view out;
* a fragment of unknown size, or sized by hand, is marked, with a way back;
* "Same scale" on: one that is resized takes the others with it; turned on, it brings them to one scale;
  off: each is resized alone. One Undo takes back a whole step;
* what is said over the canvas can be closed;
* the scale follows the image: the other side, the background, a crop;
* a saved arrangement is drawn as it was saved, and is brought to size only on request;
* the exported picture has the bar.
"""
from __future__ import annotations

import io
import json
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest

from shared.genizah_translations import TRANSLATIONS
from web.components import puzzle_true_size
from web.pages import puzzle as puzzle_page
from web.puzzle_js import apply_crop_js

STATIC = Path(__file__).resolve().parents[1] / 'web' / 'static'

# An image by its id: its pixels, and the millimetres its photograph covers (None: not known).
IMAGES = {
    '11': ((800, 1000), (200, 250)), '12': ((800, 800), (240, 240)),      # A: a leaf's two sides
    '21': ((800, 600), (100, 75)), '22': ((800, 600), None),              # B: its other side not known
    '31': ((800, 800), None), '32': ((800, 800), (160, 160)),             # U: the first side not known
    '41': ((800, 1000), (200, 200)), '42': ((800, 1000), None),           # M: of other proportions
    '51': ((800, 800), (1200, 1200)), '52': ((800, 800), (1200, 1200)),   # BIG
}
A, B, U, M, BIG = ('A,1r', 'B,1r', 'U,1r', 'M,1r', 'BIG,1r')
FIRST = {A: '11', B: '21', U: '31', M: '41', BIG: '51'}


def _picture(size) -> bytes:
    from PIL import Image
    out = io.BytesIO()
    Image.new('RGB', size, (214, 196, 160)).save(out, 'PNG')
    return out.getvalue()


class _Site(BaseHTTPRequestHandler):
    page = ''
    asked: list[str] = []

    def do_GET(self):
        url = urlsplit(self.path)
        fl_id = parse_qs(url.query).get('fl_id', [''])[0]
        kind, status = 'application/json', 200
        if url.path == '/api/puzzle_image':
            body, kind = _picture(IMAGES[fl_id][0]), 'image/png'
        elif url.path.startswith('/api/puzzle_photo_size/'):
            _Site.asked.append(self.path)
            size = IMAGES[fl_id][1]
            body = json.dumps({'size': {'w': size[0], 'h': size[1]} if size else None}).encode()
        elif url.path.startswith('/api/puzzle_folios/'):
            first = FIRST[url.path.split('/')[-1] + ',1r']
            body = json.dumps([{'fl_id': first, 'label': '1r'}, {'fl_id': first[0] + '2', 'label': '1v'}]).encode()
        elif url.path.startswith('/static/'):
            body, kind = (STATIC / url.path[len('/static/'):]).read_bytes(), 'text/javascript; charset=utf-8'
        elif url.path == '/':
            body, kind = self.page.encode('utf-8'), 'text/html; charset=utf-8'
        else:
            body, status = b'', 404
        self.send_response(status)
        self.send_header('Content-Type', kind)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


@pytest.fixture(scope='module')
def site():
    server = ThreadingHTTPServer(('127.0.0.1', 0), _Site)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f'http://127.0.0.1:{server.server_address[1]}'
    server.shutdown()
    server.server_close()


@pytest.fixture(scope='module')
def browser():
    playwright = pytest.importorskip('playwright.sync_api')
    pytest.importorskip('PIL')
    with playwright.sync_playwright() as p:
        try:
            chromium = p.chromium.launch()
        except Exception as exc:  # noqa: BLE001 - no browser installed for Playwright
            pytest.skip(f'Chromium cannot start: {exc}')
        yield chromium
        chromium.close()


@pytest.fixture
def open_page(browser, site, monkeypatch):
    contexts = []

    def _open(*, on=True, hebrew=False, phone=False):
        monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1' if on else '0')
        monkeypatch.setattr(puzzle_true_size, 'tr', (lambda text: TRANSLATIONS.get(text, text)) if hebrew else str)
        _Site.asked.clear()
        _Site.page = f'''<!doctype html><html dir="{'rtl' if hebrew else 'ltr'}"><head><meta charset="utf-8">
            {puzzle_page.FABRIC_JS_CDN}{puzzle_page.PUZZLE_STYLES}
            <style>body {{ margin: 0; font: 14px sans-serif; }}</style></head><body>
            <div class="puzzle-canvas-wrap" style="height:600px"><canvas id="puzzleCanvas"></canvas></div>
            {puzzle_page.PUZZLE_CANVAS_JS}{puzzle_true_size.body_html()}
            <script>window.saves = 0;
              document.getElementById('puzzleCanvas').addEventListener('puzzle-object-modified', () => {{ window.saves += 1; }});
              if (window.fabric) window.puzzleCanvas.init('puzzleCanvas');</script></body></html>'''
        context = browser.new_context(viewport={'width': 390 if phone else 1000, 'height': 700}, accept_downloads=True)
        contexts.append(context)
        tab = context.new_page()
        tab.errors = []
        tab.on('pageerror', lambda e: tab.errors.append(str(e)))
        tab.goto(site)
        if not tab.evaluate('() => !!window.fabric'):
            pytest.skip('Fabric cannot be reached')
        return tab

    yield _open
    for context in contexts:
        for tab in context.pages:
            assert getattr(tab, 'errors', []) == []
        context.close()


def add(tab, *keys, at=(60, 60), scale=1, saved=False, meta=None):
    """Add fragments as the page does: new ones at the usual size, or (*saved*) as they were left."""
    for key in keys:
        tab.evaluate('''([key, x, y, scale, saved, meta]) => window.puzzleCanvas.addFragment(
            key, '', x, y, 0, scale, false, false, meta, saved, false)''',
                     [key, at[0], at[1], scale, saved, {'fl_id': FIRST[key], 'sys_id': key.split(',')[0], **(meta or {})}])
        tab.wait_for_function('(key) => window.puzzleCanvas.fragments[key] && window.puzzleCanvas.folioData[key]', arg=key)
    tab.wait_for_timeout(120)


def seen(tab) -> dict:
    """What the reader sees: each fragment's width on the canvas, the bar, the marks and the line."""
    return tab.evaluate('''() => {
        const pc = window.puzzleCanvas, zoom = pc.canvas.getZoom(), q = (s) => document.querySelector(s);
        const show = (e) => !!e && getComputedStyle(e).display !== 'none';
        const bar = q('.puzzle-size-bar'), line = q('.puzzle-size-line'), wide = {}, tags = {};
        for (const key in pc.fragments) wide[key] = Math.round(pc.fragments[key].getObjectScaling().x * pc.fragments[key].getElement().naturalWidth * 100) / 100;
        document.querySelectorAll('.puzzle-size-tag').forEach((t) => { if (show(t)) tags[Math.round(t.getBoundingClientRect().left) + ',' + Math.round(t.getBoundingClientRect().top)] = t.innerText.replace(/\\n/g, ' '); });
        return { wide, zoom, bar: show(bar) ? bar.querySelector('span').textContent : null,
                 px: show(bar) ? bar.querySelector('i').getBoundingClientRect().width : 0,
                 tags: Object.values(tags).sort(), line: show(line) ? line.innerText.replace(/\\n/g, ' ').trim() : '' }; }''')


def switch(tab, on, *, opened=True):
    """The toolbar's "Same scale": as a puzzle that was opened has it, or (*opened* False) turned by the reader."""
    tab.evaluate(f"(on) => window.puzzleCanvas.trueSize.{'open' if opened else 'same'}(on)", on)
    tab.wait_for_timeout(100)


def places(tab) -> dict:
    """Each fragment's scale (across, down), middle, angle, flip and crop."""
    return tab.evaluate('''() => Object.fromEntries(Object.entries(window.puzzleCanvas.fragments).map(([k, o]) => {
        const by = o.getObjectScaling(), m = o.calcTransformMatrix();
        return [k, { x: by.x, y: by.y, cx: m[4], cy: m[5], rest: [o.angle, o.flipX, o.flipY, o.cropX, o.cropY, o.width, o.height] }]; }))''')


def all_in_view(tab) -> bool:
    return tab.evaluate('''() => { const c = window.puzzleCanvas.canvas, v = c.viewportTransform;
        return c.getObjects().every((o) => { const b = o.getBoundingRect();
            return b.left * v[0] + v[4] >= 0 && (b.left + b.width) * v[0] + v[4] <= c.getWidth()
                && b.top * v[3] + v[5] >= 0 && (b.top + b.height) * v[3] + v[5] <= c.getHeight(); }); }''')


def drag_corner(tab, by):
    x, y = tab.evaluate('''() => { const c = window.puzzleCanvas.canvas.getActiveObject().oCoords.br;
        const b = document.querySelector('.upper-canvas').getBoundingClientRect(); return [b.x + c.x, b.y + c.y]; }''')
    tab.mouse.move(x, y)
    tab.mouse.down()
    tab.mouse.move(x + by / 2, y + by / 2)
    tab.mouse.move(x + by, y + by)
    tab.mouse.up()
    tab.wait_for_timeout(100)


def mm(text):
    number, unit = text.split()
    return float(number) * (10 if unit in ('cm', TRANSLATIONS['cm']) else 1)


MIXED = 'Not all fragments are at one scale: a fit may mislead.'
ALIGNED, LEFT = 'Brought to one scale.', 'Size not known, left as they are: {n}'
TOGETHER, NOTHING = 'All were resized together.', 'No fragment here has a known size, so there is nothing to align by.'
PER_MM = 1.44               # A at 60% of the 600 px canvas: 0.36 of its 1000 px, 288 px for its 200 mm


@pytest.mark.parametrize('first', [1, 2])
def test_a_pair_that_was_handed_over_stands_side_by_side(open_page, first):
    """The first at the right, in whatever order their pictures come; and only on a canvas of their own."""
    boxes = '''() => Object.fromEntries(Object.entries(window.puzzleCanvas.fragments).map(([k, o]) => {
        const b = o.getBoundingRect(true); return [k, [b.left, b.left + b.width, b.top]]; }))'''
    tab = open_page()
    for key, place in ((A, 1), (B, 2)) if first == 1 else ((B, 2), (A, 1)):
        add(tab, key, meta={'pair': place})
    at = tab.evaluate(boxes)
    assert 0 < at[B][0] < at[B][1] < at[A][0] and at[A][2] == at[B][2] and all_in_view(tab)
    assert tab.evaluate("() => Object.values(window.puzzleCanvas.fragments).every((o) => !('pair' in o._fragmentMeta))")
    add(tab, U)
    was = tab.evaluate(boxes)
    add(tab, B, meta={'pair': 2})
    assert {k: v for k, v in tab.evaluate(boxes).items() if k != B} == {k: v for k, v in was.items() if k != B}


def test_measured_fragments_come_in_at_one_scale(open_page):
    tab = open_page()
    add(tab, A, B)
    at = seen(tab)
    assert at['wide'] == {A: pytest.approx(200 * PER_MM, abs=0.1), B: pytest.approx(100 * PER_MM, abs=0.1)}
    assert (at['bar'], at['tags'], at['line'], at['zoom']) == ('10 cm', [], '', 1)
    assert at['px'] == pytest.approx(100 * PER_MM, abs=0.6)
    for zoom in (0.4, 2.2, 6):
        tab.evaluate('(z) => window.puzzleCanvas.canvas.zoomToPoint({ x: 300, y: 200 }, z)', zoom)
        tab.wait_for_timeout(100)
        at = seen(tab)
        assert at['px'] == pytest.approx(mm(at['bar']) * PER_MM * zoom, rel=0.01), at


def test_a_fragment_far_larger_zooms_the_canvas_out(open_page):
    tab = open_page()
    add(tab, A, BIG)
    at = seen(tab)
    assert at['wide'] == {A: pytest.approx(200 * PER_MM, abs=0.1), BIG: pytest.approx(1200 * PER_MM, abs=0.1)}
    assert at['zoom'] < 0.5
    assert all_in_view(tab)
    assert at['px'] == pytest.approx(mm(at['bar']) * PER_MM * at['zoom'], rel=0.01)


def test_a_fragment_of_unknown_size_comes_in_as_before_and_is_marked(open_page):
    tab = open_page()
    add(tab, A, U, M)
    at = seen(tab)
    assert at['wide'][U] == pytest.approx(360, abs=0.1) and at['wide'][M] == pytest.approx(288, abs=0.1)
    assert at['tags'] == ['Size not known'] * 2
    assert at['line'] == MIXED                 # nothing to bring to size: no button
    tab = open_page()
    add(tab, U)
    at = seen(tab)
    assert (at['bar'], at['tags'], at['line']) == (None, ['Size not known'], '')


def test_a_fragment_sized_by_hand_is_marked_and_goes_back(open_page):
    tab = open_page()
    add(tab, A, B)
    switch(tab, False)
    tab.evaluate('() => { window.puzzleCanvas.setSelectedScale(0.5); window.saves = 0; }')
    tab.wait_for_timeout(100)
    at = seen(tab)
    assert (at['wide'][B], at['tags']) == (400, ['Not at true size True size'])
    assert at['line'] == MIXED + ' Same scale'
    assert at['bar'] == '10 cm'
    centre = '() => { const p = window.puzzleCanvas.fragments["B,1r"].getCenterPoint(); return [p.x, p.y]; }'
    before = tab.evaluate(centre)
    tab.click('.puzzle-size-tag button')
    tab.wait_for_timeout(100)
    at = seen(tab)
    assert at['wide'][B] == pytest.approx(100 * PER_MM, abs=0.1)
    assert (at['tags'], at['line']) == ([], 'Brought to true size Undo')
    assert tab.evaluate(centre) == pytest.approx(before)
    assert tab.evaluate('() => window.saves') == 1
    tab.click('.puzzle-size-line button:visible')
    tab.wait_for_timeout(100)
    at = seen(tab)
    assert (at['wide'][B], at['tags']) == (400, ['Not at true size True size'])
    assert tab.evaluate(centre) == pytest.approx(before)


def test_the_marks_are_under_their_fragments_and_not_over_each_other(open_page):
    tab = open_page()
    add(tab, A)
    add(tab, U, at=(400, 20), scale=0.3, saved=True)
    add(tab, M, at=(400, 20), scale=0.24, saved=True)          # the same bottom edge, over the same middle
    boxes = tab.evaluate('''() => [...document.querySelectorAll('.puzzle-size-tag')].map((e) => {
        const b = e.getBoundingClientRect(); return [b.left, b.top, b.right, b.bottom]; })''')
    (left, top, right, bottom), below = sorted(boxes, key=lambda b: b[1])
    under = tab.evaluate('''() => { const b = window.puzzleCanvas.fragments["U,1r"].getBoundingRect();
        return [b.left + b.width / 2, b.top + b.height]; }''')
    assert below[1] >= bottom
    assert (left + right) / 2 == pytest.approx(under[0], abs=1.5) and top == pytest.approx(under[1] + 6, abs=1.5)


def test_a_corner_drag_marks_it_and_two_sized_together_stay_at_one_scale(open_page):
    tab = open_page()
    add(tab, A)
    add(tab, B, at=(600, 300))
    switch(tab, False)
    before = places(tab)
    drag_corner(tab, 60)
    assert places(tab)[A] == before[A]                         # the switch is off: that one alone
    at = seen(tab)
    assert at['wide'][B] > 100 * PER_MM + 20 and at['tags'] == ['Not at true size True size']
    tab.click('.puzzle-size-tag button')
    tab.evaluate('''() => { const pc = window.puzzleCanvas, c = pc.canvas;
        c.setActiveObject(new fabric.ActiveSelection(Object.values(pc.fragments), { canvas: c })); c.requestRenderAll(); }''')
    drag_corner(tab, -150)
    at = seen(tab)
    assert at['wide'][A] < 200 * PER_MM - 20
    assert at['wide'][A] / at['wide'][B] == pytest.approx(2, rel=0.001)
    assert (at['tags'], at['line']) == ([], '')
    assert at['px'] == pytest.approx(mm(at['bar']) * at['wide'][A] / 200, rel=0.01)
    tab.evaluate('() => window.puzzleCanvas.canvas.discardActiveObject()')
    tab.wait_for_timeout(100)
    assert seen(tab)['tags'] == []


def _near(now, then, by=1, about=(0, 0)):
    """The places *now* are those *then*, resized by *by* about one point of the canvas; the rest is as it was."""
    assert now.keys() == then.keys()
    for key, was in then.items():
        is_ = now[key]
        assert (is_['x'], is_['y']) == pytest.approx((was['x'] * by, was['y'] * by), rel=1e-6), key
        want = (about[0] + (was['cx'] - about[0]) * by, about[1] + (was['cy'] - about[1]) * by)
        assert (is_['cx'], is_['cy']) == pytest.approx(want, abs=0.01), key
        assert is_['rest'] == was['rest'], key


def _laid(tab):
    """Three fragments beside each other, B turned, flipped and cropped, U of unknown size; B is held."""
    add(tab, A, at=(20, 20))
    add(tab, U, at=(600, 20))
    add(tab, B, at=(330, 60))
    tab.evaluate('''() => { const pc = window.puzzleCanvas, b = pc.fragments['B,1r'];
        pc.toggleCropMode(true); pc.cropEdge('left', 200); pc.cropConfirm();
        b.set({ angle: 30, flipX: true }); b.setCoords(); pc.canvas.requestRenderAll(); window.saves = 0; }''')
    tab.wait_for_timeout(100)
    return places(tab)


def test_while_the_switch_is_on_one_resized_takes_the_others_with_it(open_page):
    tab = open_page()
    before = _laid(tab)
    corner = tab.evaluate('''() => { const c = window.puzzleCanvas.fragments['B,1r'].aCoords.tl; return [c.x, c.y]; }''')
    drag_corner(tab, 40)
    now = places(tab)
    by = now[B]['x'] / before[B]['x']
    assert abs(by - 1) > 0.1
    _near(now, before, by, corner)             # about the corner that a drag of the opposite one leaves in place
    at = seen(tab)
    assert (at['tags'], at['line']) == (['Size not known'], TOGETHER + ' Undo')
    assert at['px'] == pytest.approx(mm(at['bar']) * PER_MM * by, rel=0.01)
    assert tab.evaluate('() => window.saves') == 1
    tab.click('.puzzle-size-line button:visible')
    tab.wait_for_timeout(100)
    _near(places(tab), before)
    assert seen(tab)['line'] == MIXED          # U's size is still not known
    # a new one comes in at the scale they have now
    tab.evaluate('() => { const pc = window.puzzleCanvas; pc.canvas.setActiveObject(pc.fragments["B,1r"]); pc.setSelectedScale(0.36); }')
    add(tab, BIG)
    at = seen(tab)
    assert at['wide'][BIG] / at['wide'][A] == pytest.approx(6, rel=0.001)


def test_the_steps_of_the_slider_are_one_step_to_take_back(open_page):
    tab = open_page()
    before = _laid(tab)
    tab.evaluate('() => { for (const s of [0.2, 0.25, 0.3, 0.36]) window.puzzleCanvas.setSelectedScale(s); }')
    tab.wait_for_timeout(100)
    now = places(tab)
    assert now[B]['x'] == 0.36 and now[A]['x'] / before[A]['x'] == pytest.approx(2, rel=1e-6)
    assert now[U]['x'] / before[U]['x'] == pytest.approx(2, rel=1e-6)
    assert seen(tab)['line'] == TOGETHER + ' Undo'
    tab.click('.puzzle-size-line button:visible')
    tab.wait_for_timeout(100)
    _near(places(tab), before)


def close(tab, where):
    tab.click(f'{where} .puzzle-size-close')
    tab.wait_for_timeout(100)


def test_what_is_said_can_be_closed(open_page):
    tab = open_page()
    add(tab, A, B, U)
    switch(tab, False)
    tab.evaluate('() => { const pc = window.puzzleCanvas; pc.canvas.setActiveObject(pc.fragments["B,1r"]); pc.setSelectedScale(0.5); }')
    tab.wait_for_timeout(100)
    before = places(tab)
    assert (len(seen(tab)['tags']), seen(tab)['line']) == (2, MIXED + ' Same scale')
    assert tab.get_attribute('.puzzle-size-line .puzzle-size-close', 'aria-label') == 'Close'
    close(tab, '.puzzle-size-line')
    assert (len(seen(tab)['tags']), seen(tab)['line']) == (2, '')
    close(tab, '.puzzle-size-tag[data-kind=off]')
    assert seen(tab)['tags'] == ['Size not known']
    close(tab, '.puzzle-size-tag')
    at = seen(tab)
    assert (at['tags'], at['line'], at['bar']) == ([], '', '10 cm') and places(tab) == before
    assert tab.evaluate('() => window.puzzleCanvas.trueSize.forServer().mixed')     # the file still says it
    tab.evaluate('() => window.puzzleCanvas.setSelectedScale(0.4)')                 # the same fragment: not again
    tab.wait_for_timeout(100)
    assert (seen(tab)['tags'], seen(tab)['line']) == ([], '')
    add(tab, M)                                                                     # another one
    assert (seen(tab)['tags'], seen(tab)['line']) == (['Size not known'], MIXED + ' Same scale')
    close(tab, '.puzzle-size-line')
    switch(tab, True, opened=False)                                                 # what was closed is said again
    at = seen(tab)
    assert at['tags'] == ['Size not known', 'Size not known'] and at['line'].startswith(ALIGNED)
    close(tab, '.puzzle-size-line')
    assert seen(tab)['line'] == ''                                                  # one press, whatever it had to say


def test_a_common_resize_is_not_said_again_once_that_was_closed(open_page):
    tab = open_page()
    add(tab, A, B)
    drag_corner(tab, 40)
    assert seen(tab)['line'] == TOGETHER + ' Undo'
    close(tab, '.puzzle-size-line')
    assert seen(tab)['line'] == ''
    drag_corner(tab, 40)
    assert seen(tab)['line'] == ''
    switch(tab, True)                                                               # another puzzle
    drag_corner(tab, -40)
    assert seen(tab)['line'] == TOGETHER + ' Undo'


def test_a_selection_resized_takes_the_rest_with_it_and_nothing_is_stretched(open_page):
    tab = open_page()
    before = _laid(tab)
    tab.evaluate('''() => { const pc = window.puzzleCanvas, c = pc.canvas;
        c.setActiveObject(new fabric.ActiveSelection([pc.fragments['A,1r'], pc.fragments['B,1r']], { canvas: c })); c.renderAll(); }''')
    sides = '() => { const s = window.puzzleCanvas.canvas.getActiveObject(); return ["mt", "mb", "ml", "mr"].map((k) => s.isControlVisible(k)); }'
    assert tab.evaluate(sides) == [False] * 4
    tab.keyboard.down('Shift')
    drag_corner(tab, -80)
    tab.keyboard.up('Shift')
    now = places(tab)
    by = now[A]['x'] / before[A]['x']
    assert by < 0.95
    for key in (A, B, U):
        assert (now[key]['x'], now[key]['y']) == pytest.approx((before[key]['x'] * by, before[key]['y'] * by), rel=1e-6)
    apart = lambda at: (at[U]['cx'] - at[A]['cx'], at[U]['cy'] - at[A]['cy'])  # noqa: E731
    assert apart(now) == pytest.approx([one * by for one in apart(before)], abs=0.01)
    switch(tab, False, opened=False)
    assert tab.evaluate(sides) == [True] * 4
    _near(places(tab), now)                    # turned off: nothing changes


def _twice(tab, key):
    """The one of this key made twice as large, by the slider."""
    tab.evaluate('''(key) => { const pc = window.puzzleCanvas, o = pc.fragments[key];
        pc.canvas.setActiveObject(o); pc.setSelectedScale(2 * o.scaleX); }''', key)
    tab.wait_for_timeout(100)


def _apart(at, one, other):
    return [(at[one][c] - at[other][c]) / at[other]['x'] for c in ('cx', 'cy')] + [at[one]['x'] / at[other]['x']]


def test_one_added_after_all_were_resized_is_not_undone_with_them(open_page):
    tab = open_page()
    _laid(tab)
    _twice(tab, A)
    assert seen(tab)['line'].endswith(' Undo')
    add(tab, M, at=(300, 100))
    before = places(tab)
    assert 'Undo' not in seen(tab)['line']
    tab.evaluate('() => window.puzzleCanvas.trueSize && document.querySelectorAll(".puzzle-size-line button").forEach((b) => b.click())')
    assert places(tab)[M] == before[M]


@pytest.mark.parametrize('cropped', [False, True])
def test_a_saved_one_whose_picture_comes_late_still_fits(open_page, cropped):
    """The rest were resized meanwhile: it is, too, and until it comes they are saved as they fit it."""
    tab = open_page()
    add(tab, A, at=(100, 100), scale=0.3, saved=True)
    add(tab, B, at=(-60, 120), scale=0.15, saved=True)
    fit = _apart(places(tab), B, A)

    tab = open_page()
    add(tab, A, at=(100, 100), scale=0.3, saved=True)
    stored = json.loads(tab.evaluate('() => window.puzzleCanvas.getState()'))[A]
    assert 'opened' not in stored
    _twice(tab, A)
    _twice(tab, A)
    now = json.loads(tab.evaluate('() => window.puzzleCanvas.getState()'))[A]
    assert now['scaleX'] == pytest.approx(1.2)
    beside = puzzle_page._beside_missing({A: now})[A]
    assert {k: beside[k] for k in stored} == pytest.approx(stored)
    add(tab, B, at=(-60, 120), scale=0.15, saved=True)
    if cropped:                                 # the page puts a crop back when the picture has come
        tab.evaluate(apply_crop_js(B, {'cropX': 0, 'cropY': 0, 'crop_right': 0, 'crop_bottom': 0, 'x': -60, 'y': 120}))
    assert _apart(places(tab), B, A) == pytest.approx(fit)
    here = places(tab)
    _twice(tab, B)
    assert _apart(places(tab), B, A) == pytest.approx(fit)
    tab.click('.puzzle-size-line button:visible')
    tab.wait_for_timeout(100)
    _near(places(tab), here)
    tab.evaluate('() => window.puzzleCanvas.clearAll()')                    # another puzzle begins from its own places
    add(tab, A, at=(100, 100), scale=0.3, saved=True)
    assert places(tab)[A]['x'] == pytest.approx(0.3)


def test_one_that_comes_late_follows_where_the_rest_only_moved(open_page):
    """Larger about one and smaller about another: as large as before, and elsewhere."""
    tab = open_page()
    add(tab, A, at=(100, 100), scale=0.3, saved=True)
    add(tab, U, at=(500, 160), scale=0.3, saved=True)
    add(tab, B, at=(-60, 120), scale=0.15, saved=True)
    fit = _apart(places(tab), B, A)

    tab = open_page()
    add(tab, A, at=(100, 100), scale=0.3, saved=True)
    add(tab, U, at=(500, 160), scale=0.3, saved=True)
    before = places(tab)[A]
    stored = json.loads(tab.evaluate('() => window.puzzleCanvas.getState()'))[A]
    _twice(tab, A)
    tab.evaluate("""(key) => { const pc = window.puzzleCanvas, o = pc.fragments[key];
        pc.canvas.setActiveObject(o); pc.setSelectedScale(o.scaleX / 2); }""", U)
    tab.wait_for_timeout(100)
    after = places(tab)[A]
    assert after['x'] == before['x'] and abs(after['cx'] - before['cx']) > 50
    now = json.loads(tab.evaluate('() => window.puzzleCanvas.getState()'))[A]
    beside = puzzle_page._beside_missing({A: now})[A]
    places_it = ('centerX', 'centerY', 'scaleX', 'scaleY')               # x and y stand in only where there is no centre
    assert [beside[k] for k in places_it] == pytest.approx([stored[k] for k in places_it])
    add(tab, B, at=(-60, 120), scale=0.15, saved=True)
    assert _apart(places(tab), B, A) == pytest.approx(fit)


def test_all_stop_where_one_of_them_can_go_no_further(open_page):
    """A saved puzzle holds no scale under a millionth, and a picture of a very large one cannot be drawn."""
    tab = open_page()
    _laid(tab)
    switch(tab, False)
    tab.evaluate('''() => { const pc = window.puzzleCanvas; pc.canvas.setActiveObject(pc.fragments['B,1r']); pc.setSelectedScale(0.02); }''')
    switch(tab, True)
    before = places(tab)
    tab.evaluate('''() => { const pc = window.puzzleCanvas, o = pc.fragments['A,1r']; pc.canvas.setActiveObject(o);
        pc.setSelectedScale(o.scaleX / 10); }''')
    now = places(tab)
    assert [now[key]['x'] / before[key]['x'] for key in (A, B, U)] == pytest.approx([0.5] * 3)
    _near(places(tab), now)
    tab.evaluate('''() => { const pc = window.puzzleCanvas; pc.canvas.setActiveObject(pc.fragments['A,1r']); }''')
    drag_corner(tab, -60)
    after = places(tab)
    assert [after[key]['x'] for key in (A, B, U)] == pytest.approx([now[key]['x'] for key in (A, B, U)])


@pytest.mark.parametrize('on', [True, False])
def test_what_is_saved_of_a_selection_is_what_is_seen(open_page, on):
    """Saving comes while the selection is still held: the scale, turn and flip of each on the canvas are saved,
    not those within the selection."""
    tab = open_page()
    _laid(tab)
    switch(tab, on)
    tab.evaluate('''() => { const pc = window.puzzleCanvas, c = pc.canvas;
        pc.fragments['A,1r'].rotate(20); pc.fragments['B,1r'].set({ flipX: true });
        c.setActiveObject(new fabric.ActiveSelection([pc.fragments['A,1r'], pc.fragments['B,1r']], { canvas: c })); c.renderAll(); }''')
    drag_corner(tab, -80)
    tab.evaluate('() => window.puzzleCanvas.canvas.getActiveObject().rotate(15)')
    seen_at = places(tab)
    saved = json.loads(tab.evaluate('() => window.puzzleCanvas.getState()'))
    for key in (A, B, U):
        assert (saved[key]['scaleX'], saved[key]['centerX'], saved[key]['centerY']) == \
            pytest.approx((seen_at[key]['x'], seen_at[key]['cx'], seen_at[key]['cy']), abs=1e-3)
    matrices = '() => Object.values(window.puzzleCanvas.fragments).map((o) => o.calcTransformMatrix()).flat()'
    held = tab.evaluate(matrices)
    tab.evaluate('(saved) => { window.puzzleCanvas.canvas.discardActiveObject(); window.puzzleCanvas.restoreState(saved); }', saved)
    assert tab.evaluate(matrices) == pytest.approx(held, abs=1e-3)


def test_turned_on_it_brings_those_resized_one_by_one_to_one_scale(open_page):
    tab = open_page()
    first = _laid(tab)
    switch(tab, False, opened=False)
    _near(places(tab), first)
    tab.evaluate('() => window.puzzleCanvas.setSelectedScale(0.5)')
    tab.evaluate('() => { const pc = window.puzzleCanvas; pc.canvas.setActiveObject(pc.fragments["U,1r"]); pc.setSelectedScale(0.1); window.saves = 0; }')
    tab.wait_for_timeout(100)
    before = places(tab)
    assert before[A] == first[A] and (before[B]['x'], before[U]['x']) == (0.5, 0.1)
    assert seen(tab)['line'] == MIXED + ' Same scale'
    switch(tab, True, opened=False)
    now = places(tab)
    assert (now[A], now[U]) == (before[A], before[U])                # one at the scale, one of unknown size
    assert now[B]['x'] == now[B]['y'] == pytest.approx(first[B]['x'])
    assert {**now[B], 'x': 0, 'y': 0} == pytest.approx({**before[B], 'x': 0, 'y': 0})
    assert seen(tab)['line'] == ALIGNED + ' ' + LEFT.format(n=1) + ' Undo'
    assert tab.evaluate('() => [window.saves, window.puzzleCanvas.trueSize.look().same]') == [1, True]
    tab.click('.puzzle-size-line button:visible')
    tab.wait_for_timeout(100)
    _near(places(tab), before)
    assert tab.evaluate('() => window.puzzleCanvas.trueSize.look().same') is False      # as it was before the step


def test_one_grown_by_it_stays_in_view_and_with_nothing_to_bring_it_says_nothing(open_page):
    tab = open_page()
    switch(tab, False)
    add(tab, A, at=(-200, -200), saved=True, scale=0.36)
    add(tab, BIG, at=(300, -100), saved=True, scale=0.1)
    zoom = seen(tab)['zoom']
    assert all_in_view(tab)
    switch(tab, True, opened=False)
    at = seen(tab)
    assert at['wide'][BIG] == pytest.approx(1200 * PER_MM, abs=0.1) and at['line'] == ALIGNED + ' Undo'
    assert at['zoom'] < zoom and all_in_view(tab)
    switch(tab, False, opened=False)
    switch(tab, True, opened=False)
    assert seen(tab)['line'] == ''


def test_with_no_known_size_they_are_still_resized_together(open_page):
    tab = open_page()
    add(tab, U)
    add(tab, M, at=(500, 60))
    switch(tab, False, opened=False)
    switch(tab, True, opened=False)
    assert seen(tab)['line'] == NOTHING        # and nothing to take back
    before = places(tab)
    tab.evaluate('() => { const pc = window.puzzleCanvas; pc.canvas.setActiveObject(pc.fragments["M,1r"]); pc.setSelectedScale(0.72); }')
    tab.wait_for_timeout(100)
    now = places(tab)
    assert now[U]['x'] / before[U]['x'] == pytest.approx(0.72 / before[M]['x'])
    assert (seen(tab)['bar'], seen(tab)['line']) == (None, TOGETHER + ' Undo')


def turn(tab, key, by=1):
    tab.evaluate('([key, by]) => window.puzzleCanvas.navigateFolio(key, by)', [key, by])
    tab.wait_for_timeout(120)


def test_the_size_follows_the_image(open_page):
    tab = open_page()
    add(tab, A, B)
    turn(tab, A)                               # 240 mm over the same 800 pixels
    at = seen(tab)
    assert at['wide'][A] == pytest.approx(240 * PER_MM, abs=0.1) and at['tags'] == []
    turn(tab, A, -1)
    assert seen(tab)['wide'][A] == pytest.approx(200 * PER_MM, abs=0.1)
    turn(tab, B)                               # not known: as it was, and marked; back again: as before
    at = seen(tab)
    assert at['wide'][B] == pytest.approx(100 * PER_MM, abs=0.1) and at['tags'] == ['Size not known']
    turn(tab, B, -1)
    at = seen(tab)
    assert at['wide'][B] == pytest.approx(100 * PER_MM, abs=0.1) and at['tags'] == []
    # processed otherwise, and cropped: the same millimetres to a pixel
    tab.evaluate('() => window.puzzleCanvas.toggleSelectedBg()')
    tab.wait_for_timeout(300)
    tab.evaluate('''() => { const pc = window.puzzleCanvas; pc.toggleCropMode(true); pc.cropEdge('left', 200); pc.cropConfirm(); }''')
    tab.wait_for_timeout(100)
    at = seen(tab)
    assert at['wide'][B] == pytest.approx(100 * PER_MM, abs=0.1) and at['tags'] == []


def test_a_size_known_only_for_the_other_side_is_taken_when_it_comes(open_page):
    tab = open_page()
    add(tab, A, U)
    turn(tab, U)
    at = seen(tab)
    assert at['wide'][U] == pytest.approx(160 * PER_MM, abs=0.1) and (at['tags'], at['line']) == ([], '')


SAVED = {A: 0.36, B: 0.4, U: 0.25}


def test_a_saved_arrangement_opens_as_it_was_and_is_brought_to_size_on_request(open_page):
    found = []
    for on in (False, True):
        tab = open_page(on=on)
        tab.evaluate("""() => document.getElementById('puzzleCanvas').addEventListener('puzzle-same-scale',
            (e) => { window.told = JSON.parse(e.detail); })""")
        if on:
            switch(tab, False)
        for n, (key, scale) in enumerate(SAVED.items()):
            add(tab, key, at=(50 + 250 * n, 40), scale=scale, saved=True)
        found.append((places(tab), tab.evaluate('() => window.puzzleCanvas.canvas.viewportTransform')))
        assert tab.evaluate('() => window.saves') == 0
    assert found[0] == found[1]
    at = seen(tab)
    assert at['tags'] == ['Not at true size True size', 'Size not known']
    assert at['line'] == MIXED + ' Same scale'
    tab.click('.puzzle-size-line button:visible')
    tab.wait_for_timeout(100)
    at = seen(tab)
    assert at['line'] == ALIGNED + ' ' + LEFT.format(n=1) + ' Undo'
    assert tab.evaluate('() => window.told') == {'on': True}         # the page's switch follows
    assert at['wide'] == {A: 288, B: pytest.approx(144, abs=0.1), U: 200}
    assert places(tab)[A] == found[0][0][A] and places(tab)[U] == found[0][0][U]
    assert tab.evaluate('() => window.saves') == 1


def test_a_saved_arrangement_at_one_scale_keeps_it_for_what_comes_next(open_page):
    tab = open_page()
    add(tab, A, scale=0.1, saved=True)         # 80 px for 200 mm
    add(tab, B, scale=0.05, saved=True, at=(300, 60))
    at = seen(tab)
    assert (at['tags'], at['line']) == ([], '') and at['px'] == pytest.approx(mm(at['bar']) * 0.4, rel=0.01)
    add(tab, BIG)
    assert seen(tab)['wide'][BIG] == pytest.approx(480, abs=0.1)


def test_a_cleared_canvas_starts_again(open_page):
    tab = open_page()
    add(tab, A)
    tab.evaluate('() => window.puzzleCanvas.clearAll()')
    tab.wait_for_timeout(100)
    at = seen(tab)
    assert (at['bar'], at['tags'], at['line']) == (None, [], '')
    add(tab, BIG)
    assert seen(tab)['wide'][BIG] == pytest.approx(360, abs=0.1)


def test_nothing_changes_while_it_is_off(open_page):
    tab = open_page(on=False)
    add(tab, A, B, BIG)
    assert seen(tab) == {'wide': {A: 288, B: 480, BIG: 360}, 'zoom': 1, 'bar': None, 'px': 0, 'tags': [], 'line': ''}
    assert _Site.asked == [] and tab.locator('.puzzle-size').count() == 0


def export(tab):
    from PIL import Image
    with tab.expect_download() as download:
        assert tab.evaluate("() => window.puzzleCanvas.exportPng('A + B', 'a.png')") == 'ok'
    return Image.open(download.value.path()).convert('RGB')


def test_the_exported_picture_has_the_bar(open_page):
    tab = open_page()
    add(tab, A)
    add(tab, B, at=(600, 60))
    before = seen(tab)
    picture = export(tab)
    assert seen(tab) == before                 # drawing the file does not touch the screen's marks
    # A's width in the file, its 200 mm; then the longest dark run under the pictures: the bar
    paper, ink = (214, 196, 160), (48, 48, 48)
    pixels = picture.load()
    row = next(y for y in range(picture.height) if pixels[200, y] == paper) + 5
    across = [x for x in range(picture.width // 2) if pixels[x, row] == paper]
    per_mm = (across[-1] - across[0] + 1) / 200
    longest = max(len(run) for y in range(row, picture.height)
                  for run in re.findall('1+', ''.join('1' if pixels[x, y] == ink else '0' for x in range(picture.width))))
    assert longest / per_mm == pytest.approx(100, rel=0.01)
    unknown = open_page()
    add(unknown, U)
    plain = open_page(on=False)
    add(plain, U)
    assert export(unknown).tobytes() == export(plain).tobytes()


@pytest.mark.parametrize('phone', [False, True])
def test_in_hebrew_and_on_a_phone_everything_is_in_the_canvas(open_page, phone):
    tab = open_page(hebrew=True, phone=phone)
    add(tab, A, B, U)
    switch(tab, False)
    tab.evaluate('() => { const pc = window.puzzleCanvas; pc.canvas.setActiveObject(pc.fragments["B,1r"]); pc.setSelectedScale(0.3); }')
    tab.wait_for_timeout(100)
    at = seen(tab)
    assert at['tags'] == sorted(['גודל לא ידוע', 'לא בגודל אמיתי גודל אמיתי'])
    assert at['line'] == TRANSLATIONS[MIXED] + ' אותו קנה מידה'
    assert TRANSLATIONS['cm'] in at['bar']
    outside = tab.evaluate('''() => { const f = document.querySelector('.puzzle-size').getBoundingClientRect();
        return [...document.querySelectorAll('.puzzle-size > *')].filter((e) => { const b = e.getBoundingClientRect();
            return b.width && (b.left < f.left || b.right > f.right || b.top < f.top || b.bottom > f.bottom); }).length; }''')
    assert outside == 0
