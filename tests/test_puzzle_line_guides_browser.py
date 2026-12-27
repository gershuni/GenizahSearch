# -*- coding: utf-8 -*-
"""The Fragment Puzzle's "Extend the lines" in a real browser, headless: the page of
``tests/test_puzzle_true_size_browser.py``, with the switch's script and its real words; skipped where Chromium
or Fabric is missing.

* off, nothing is asked, drawn or said, and the exported picture is as it was;
* on, the lines are drawn from the fragment's edge on, move and turn with it, and cross a neighbour;
* a fragment without lines gets none, and the switch says so; the reader may draw one;
* it is no edit, and nothing of it is in what is saved.
"""
from __future__ import annotations

import io
import json
import re

import pytest

from shared.genizah_translations import TRANSLATIONS
from tests import test_puzzle_true_size_browser as base
from tests.test_puzzle_true_size_browser import A, B, U, add, browser, site  # noqa: F401  (fixtures)
from web.components import puzzle_line_guides

# A has five level lines from 0.3 to 0.7 of its width; its other side has one. B and U: not known.
LINES = {
    '11': {'aspect': 0.8, 'lines': [{'p': [0.3, y, 0.7, y], 'l': [-1, 0], 'r': [1, 0]} for y in (0.25, 0.45, 0.65, 0.85, 1.05)]},
    '12': {'aspect': 1.0, 'lines': [{'p': [0.3, 0.5, 0.7, 0.5], 'l': [-1, 0], 'r': [1, 0]}]},
}
ORANGE, BLUE = (255, 159, 28), (46, 196, 255)


base_page = base.open_page                   # the fixture, by another name


@pytest.fixture
def open_page(base_page, monkeypatch):
    def _open(**how):
        monkeypatch.setattr(puzzle_line_guides, 'enabled', lambda: True)
        monkeypatch.setattr(puzzle_line_guides, 'tr',
                            (lambda text: TRANSLATIONS.get(text, text)) if how.get('hebrew') else str)
        tab = base_page(**how)
        tab.asked = []

        def lines(route):
            tab.asked.append(route.request.url.split('/api/')[1])
            fl_id = re.search(r'fl_id=(\d+)', route.request.url).group(1)
            route.fulfill(json=LINES.get(fl_id, {'lines': []}))
        tab.route('**/api/puzzle_lines/**', lines)
        return tab
    return _open


@pytest.fixture(autouse=True)
def _with_the_switch(monkeypatch):
    """The page of the other file, with this script after that one and the note above the canvas."""
    whole = base.puzzle_true_size.body_html
    monkeypatch.setattr(base.puzzle_true_size, 'body_html', lambda: whole() + puzzle_line_guides.body_html()
                        + f'<div class="puzzle-toolbar" style="background:#222">{puzzle_line_guides.note_html()}</div>')


def turn(tab, on=True):
    tab.evaluate('(on) => window.puzzleCanvas.lineGuides.turn(on)', on)
    tab.wait_for_timeout(200)


def ink(tab, x, y, colour) -> bool:
    """Is there a line of this colour at a point of the canvas, within two pixels of it?"""
    return tab.evaluate('''([x, y, c]) => {
        const canvas = window.puzzleCanvas.canvas, by = canvas.getRetinaScaling(), v = canvas.viewportTransform;
        const px = canvas.getContext().getImageData(Math.round((x * v[0] + v[4]) * by), Math.round((y * v[3] + v[5] - 2) * by), 1, 5).data;
        for (let i = 0; i < px.length; i += 4) if ([0, 1, 2].every((k) => Math.abs(px[i + k] - c[k]) < 60)) return true;
        return false; }''', [x, y, list(colour)])


def box(tab, key):
    return tab.evaluate('''(key) => { const o = window.puzzleCanvas.fragments[key], c = o.getCenterPoint();
        const w = o.width * o.scaleX, h = o.height * o.scaleY; return { x: c.x - w / 2, y: c.y - h / 2, w, h, cx: c.x, cy: c.y }; }''', key)


def note(tab):
    """What the switch says, once the canvas is drawn again: the note changes with it, a frame after a press."""
    return tab.evaluate('''async () => {
        for (let i = 0; i < 3; i += 1) await new Promise(requestAnimationFrame);
        const n = document.querySelector('.puzzle-lines-note'), b = n.querySelector('button');
        return [n.querySelector('span').textContent, b.hidden ? null : b.textContent]; }''')


def move(tab, key, x, y, angle=0):
    tab.evaluate('''([key, x, y, angle]) => { const o = window.puzzleCanvas.fragments[key]; o.rotate(angle);
        o.setPositionByOrigin(new fabric.Point(x, y), 'center', 'center'); o.setCoords();
        window.puzzleCanvas.canvas.discardActiveObject(); window.puzzleCanvas.canvas.requestRenderAll(); }''', [key, x, y, angle])
    tab.wait_for_timeout(100)


def test_off_nothing_is_asked_drawn_or_said(open_page):
    tab = open_page()
    add(tab, A, B)
    move(tab, A, 300, 250)
    at = box(tab, A)
    assert not ink(tab, at['x'] + at['w'] + 30, at['y'] + 0.45 * at['w'], ORANGE)
    assert tab.asked == [] and note(tab) == ['', None]


def test_the_lines_go_on_past_the_fragments_edge_and_move_and_turn_with_it(open_page):
    tab = open_page()
    add(tab, A)
    turn(tab)
    for x, y in ((300, 250), (500, 300)):
        move(tab, A, x, y)
        at = box(tab, A)
        for share in (0.25, 0.65, 1.05):
            for side in (at['x'] - 40, at['x'] + at['w'] + 40):
                assert ink(tab, side, at['y'] + share * at['w'], ORANGE)
            assert not ink(tab, at['x'] + at['w'] + 40, at['y'] + (share + 0.1) * at['w'], ORANGE)
        assert not ink(tab, at['cx'], at['y'] + 0.45 * at['w'], ORANGE)      # faint on the fragment itself
    move(tab, A, 500, 300, angle=90)            # its right is down now; the third line is 0.025 below its middle
    at = box(tab, A)
    assert tab.evaluate('''([x, y]) => { const c = window.puzzleCanvas.canvas, by = c.getRetinaScaling(), v = c.viewportTransform;
        const px = c.getContext().getImageData(Math.round((x * v[0] + v[4] - 3) * by), Math.round((y * v[3] + v[5]) * by), 7, 1).data;
        for (let i = 0; i < px.length; i += 4) if (px[i] > 200 && px[i + 2] < 90) return true; return false; }''',
                        [at['cx'] - 0.025 * at['w'], at['cy'] + at['w'] / 2 + 20])


def test_a_line_crosses_its_neighbour_and_each_fragment_has_its_colour(open_page):
    tab = open_page()
    add(tab, A)
    add(tab, B)
    tab.route('**/api/puzzle_lines/B?**', lambda route: route.fulfill(json={'aspect': 800 / 600, 'lines': [
        {'p': [0.3, 0.4, 0.7, 0.4], 'l': [-1, 0], 'r': [1, 0]}]}))
    turn(tab)
    move(tab, A, 250, 300)
    a = box(tab, A)
    b = box(tab, B)
    move(tab, B, a['x'] + a['w'] + b['w'] / 2, 300)
    b = box(tab, B)
    assert ink(tab, b['x'] + b['w'] + 5, a['y'] + 0.65 * a['w'], ORANGE)
    assert ink(tab, a['x'] - 5, b['y'] + 0.4 * b['w'], BLUE)


def test_strong_from_where_the_paper_ends_when_the_background_was_removed(open_page):
    tab = open_page()
    tab.route('**/api/puzzle_image?**', lambda route: route.fulfill(body=_paper(0.15, 0.85), content_type='image/png'))
    add(tab, A)
    turn(tab)
    move(tab, A, 400, 300)
    at = box(tab, A)
    y = at['y'] + 0.45 * at['w']
    assert [ink(tab, at['x'] + share * at['w'], y, ORANGE) for share in (0.05, 0.2, 0.5, 0.8, 0.95)] == [True, False, False, False, True]


@pytest.mark.parametrize('turned', [False, True])
def test_on_a_photograph_that_is_upside_down_the_lines_are_too(open_page, monkeypatch, turned):
    """A library's own image is sometimes the photograph upside down; its proportions do not show it."""
    monkeypatch.setenv('WORD_POSITIONS_ENABLED', '1')
    tab = open_page()
    rows = (0.15, 0.2, 0.25, 0.3, 0.35, 0.4)                  # the upper half is written, the lower is not
    tab.route('**/api/puzzle_image?**', lambda route: route.fulfill(
        body=_paper(0.1, 0.9, rows, turned), content_type='image/png'))
    tab.route('**/api/puzzle_lines/A?**', lambda route: route.fulfill(json={'aspect': 0.8, 'lines': [
        {'p': [0.3, y, 0.7, y], 't': 0.02, 'l': [-1, 0], 'r': [1, 0]} for y in rows]}))
    add(tab, A)
    assert tab.evaluate('() => !!window.wordPositions')
    turn(tab)
    move(tab, A, 400, 300)
    at = box(tab, A)
    for y in rows:
        for share, there in ((y, not turned), (1.25 - y, turned)):
            assert ink(tab, at['x'] + at['w'] + 30, at['y'] + share * at['w'], ORANGE) is there


def _paper(left, right, rows=(), turned=False):
    from PIL import Image
    image = Image.new('RGBA', (800, 1000), (0, 0, 0, 0))
    image.paste((214, 196, 160, 255), (int(left * 800), 0, int(right * 800), 1000))
    for y in rows:
        for x in range(240, 560, 24):           # letters
            image.paste((60, 40, 30, 255), (x, int(800 * y) - 8, x + 12, int(800 * y) + 8))
            image.paste((0, 0, 0, 0), (x, 992 - int(800 * y), x + 18, 1008 - int(800 * y)))     # holes: no writing
    image = image.rotate(180) if turned else image
    out = io.BytesIO()
    image.save(out, 'PNG')
    return out.getvalue()


def test_the_lines_are_of_the_side_shown_and_of_what_the_crop_leaves(open_page):
    tab = open_page()
    add(tab, A)
    turn(tab)
    tab.evaluate('(key) => window.puzzleCanvas.navigateFolio(key, 1)', A)
    tab.wait_for_timeout(500)
    move(tab, A, 400, 300)
    at = box(tab, A)
    assert ink(tab, at['x'] + at['w'] + 20, at['y'] + 0.5 * at['w'], ORANGE)
    assert not ink(tab, at['x'] + at['w'] + 20, at['y'] + 0.25 * at['w'], ORANGE)
    tab.evaluate('''(key) => window.puzzleCanvas.fragments[key].set({ cropY: 480, height: 320 })''', A)
    move(tab, A, 400, 300)
    at = box(tab, A)
    assert not ink(tab, at['x'] + at['w'] + 20, at['y'] - 0.1 * at['w'], ORANGE)
    assert tab.asked == ['puzzle_lines/A?fl_id=11', 'puzzle_lines/A?fl_id=12']


@pytest.mark.parametrize('hebrew', [False, True])
def test_a_fragment_without_lines_gets_none_and_the_switch_says_so(open_page, hebrew):
    tab = open_page(hebrew=hebrew)
    add(tab, A)
    turn(tab)
    assert note(tab) == ['', None]
    add(tab, B, U)
    tab.wait_for_timeout(200)
    words = ['Fragments whose lines are not known: {n}', 'Draw a line']
    assert note(tab) == [(TRANSLATIONS[text] if hebrew else text).replace('{n}', '2') for text in words]
    turn(tab, False)
    assert note(tab) == ['', None]


def test_the_reader_draws_a_line_of_a_fragment_that_has_none(open_page):
    tab = open_page()
    add(tab, A, B)
    turn(tab)
    move(tab, A, 250, 300)
    move(tab, B, 650, 300)
    b = box(tab, B)
    frame = tab.evaluate("() => { const r = document.querySelector('.upper-canvas').getBoundingClientRect(); return [r.x, r.y]; }")
    view = tab.evaluate('() => window.puzzleCanvas.canvas.viewportTransform')

    def drag(x0, y0, x1, y1):
        at = [(frame[0] + x * view[0] + view[4], frame[1] + y * view[3] + view[5]) for x, y in ((x0, y0), (x1, y1))]
        tab.mouse.move(*at[0])
        tab.mouse.down()
        tab.mouse.move((at[0][0] + at[1][0]) / 2, (at[0][1] + at[1][1]) / 2)
        tab.mouse.move(*at[1])
        tab.mouse.up()
        tab.wait_for_timeout(100)

    before, y = base.places(tab), b['cy'] - 0.1 * b['h']
    tab.click('.puzzle-lines-note button')
    assert note(tab) == ['Drag along a line of writing.', 'Cancel']
    drag(250, 300, 330, 300)                                  # on A, whose lines are known: nothing
    assert note(tab)[1] == 'Cancel'
    drag(b['cx'] - 0.3 * b['w'], y, b['cx'] + 0.3 * b['w'], y)
    assert note(tab) == ['', 'Draw a line']
    assert base.places(tab) == before
    assert ink(tab, b['x'] + b['w'] + 10, y, BLUE) and ink(tab, b['x'] - 10, y, BLUE)
    tab.click('.puzzle-lines-note button')
    tab.keyboard.press('Escape')
    assert note(tab) == ['', 'Draw a line']
    assert tab.locator('.puzzle-lines-sheet').count() == 0


def test_it_is_no_edit_and_nothing_of_it_is_saved(open_page):
    tab = open_page()
    add(tab, A, B)
    state = 'JSON.stringify(window.puzzleCanvas.getState())'
    before, saves = tab.evaluate(state), tab.evaluate('window.saves')
    turn(tab)
    assert (tab.evaluate(state), tab.evaluate('window.saves')) == (before, saves)
    assert 'lines' not in json.loads(before)


@pytest.mark.parametrize('on', [False, True])
def test_the_exported_picture_has_the_lines_only_with_the_switch_on(open_page, on):
    tab = open_page()
    add(tab, A, B)
    move(tab, A, 250, 300)
    a, b = box(tab, A), box(tab, B)
    move(tab, B, a['x'] + a['w'] + 60 + b['w'] / 2, 300)
    turn(tab)
    turn(tab, on)
    picture = base.export(tab)
    orange = sum(count for count, c in picture.getcolors(1 << 24) if all(abs(p - q) < 25 for p, q in zip(c, ORANGE)))
    assert (orange > 100) is on
