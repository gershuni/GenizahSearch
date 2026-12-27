# -*- coding: utf-8 -*-
"""The gap tool in a real browser, headless: Chromium through Python's Playwright, skipped where it is missing.
The page plays Browse's image card with the real viewer (``manuscript_viewer.js``), the real script, styles and
row (``web/components/gap_tool.py``), and a leaf drawn here: a block for every word of a page whose letters'
widths are known (``tests/test_gap_letters.py``), with a hole in one line.

* a drag across the hole gives the letters it had, at any zoom and rotation, and typed words are judged;
* a press on a word lays its ink in the gap, the next one beside it; a copy is moved, turned and removed, and
  the image itself does not change or move;
* a page without words asks for some clear writing first, and then measures by it;
* what was laid is there when the page is drawn anew, and on that page alone;
* the number on the image hides as little writing as it can, is dragged elsewhere, and closed for good;
* one tool at a time: Measure and this one turn each other off.
"""
from __future__ import annotations

import io
import json
import re
import threading
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace

import pytest

from shared import gap_letters
from shared.genizah_translations import TRANSLATIONS
from tests.test_gap_letters import page as written
from web.components import gap_tool, image_scale

STATIC = Path(__file__).resolve().parents[1] / 'web' / 'static'
W, H = 2100, 1400
LINE, FIRST, LAST = 6, 3, 4                    # the hole: two words of the seventh line
PAGE = SimpleNamespace(sys_id='990000000010205171', volume_ie='IE1', p_num=1, total_pages=2, volume_suffix=1)
NEXT = SimpleNamespace(**{**vars(PAGE), 'p_num': 2})
READING, SAID = written([20] * 12, words=9, hide=(LINE, FIRST, LAST))
LOST = SAID[LINE][FIRST:LAST + 1]
IMAGE = {'src': '/api/image?page=1', 'from': 'nli'}


def _picture(hole_is=None, down_to=1.0) -> bytes:
    """*hole_is*: what is seen through the hole, from its top to so much of its height."""
    from PIL import Image, ImageDraw
    leaf = Image.new('RGB', (W, H), (214, 196, 160))
    pen = ImageDraw.Draw(leaf)
    for w in READING.words:
        (x0, y0), _, (x1, y1), _ = w.polygon
        pen.rectangle((x0 + 3, y0 + 8, x1 - 3, y1 - 8), fill=(50, 40, 30))
    if hole_is:
        (right, y), (left, _) = hole()
        pen.rectangle((left + 8, y - 60, right - 8, y - 60 + 120 * down_to), fill=hole_is)
    out = io.BytesIO()
    leaf.save(out, 'PNG')
    return out.getvalue()


class _Site(BaseHTTPRequestHandler):
    page, leaf = '', b''

    def do_GET(self):
        if self.path.startswith('/api/image'):
            body, kind = self.leaf, 'image/png'
        elif self.path.startswith('/static/'):
            body, kind = (STATIC / self.path.split('?')[0][len('/static/'):]).read_bytes(), 'text/javascript'
        else:
            body, kind = self.page.encode('utf-8'), 'text/html; charset=utf-8'
        self.send_response(200)
        self.send_header('Content-Type', kind)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


@pytest.fixture(scope='module')
def site():
    pytest.importorskip('PIL')
    _Site.leaf = _picture()
    server = ThreadingHTTPServer(('127.0.0.1', 0), _Site)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f'http://127.0.0.1:{server.server_address[1]}'
    server.shutdown()
    server.server_close()


@pytest.fixture(scope='module')
def browser():
    playwright = pytest.importorskip('playwright.sync_api')
    with playwright.sync_playwright() as p:
        try:
            chromium = p.chromium.launch()
        except Exception as exc:  # noqa: BLE001 - no browser installed for Playwright
            pytest.skip(f'Chromium cannot start: {exc}')
        yield chromium
        chromium.close()


def _card(page, src, name) -> str:
    return f'''<div class="browse-image-card">{image_scale.row_html()}
        <div class="image-container" style="position:relative;overflow:hidden;height:420px"><div
          style="display:flex;align-items:center;justify-content:center;width:100%;height:100%">
          <img src="{src}" class="zoomable-image" {image_scale.image_attr(page)} draggable="false"
               style="transform: translate(0px, 0px) rotate(0deg) scale(1)"></div></div>
        {gap_tool.row_html(gap_tool.page_key(page), name)}</div>'''


@pytest.fixture
def open_page(browser, site, monkeypatch):
    for name in ('GAP_TOOL_ENABLED', 'IMAGE_SCALE_ENABLED'):
        monkeypatch.setenv(name, '1')
    contexts = []

    def _open(*, words=True, phone=False, hebrew=False, on=True, beside='', way=1):
        for module in (gap_tool, image_scale):
            monkeypatch.setattr(module, 'tr', (lambda text: TRANSLATIONS.get(text, text)) if hebrew else str)
        hand = gap_letters.hand_of(replace(READING, origin=beside or READING.origin), lambda x, y: (x / W, y / W))
        told = {name: gap_tool.payload(IMAGE, name, {'nli': (W / H, hand)} if words else {}) for name in ('one', 'two')}
        told['again'] = {**told['one'], 'row': 'again', 'image': {**IMAGE, 'other': True}}      # page 1 from another library's site
        _Site.page = f'''<!doctype html><html dir="{'rtl' if hebrew else 'ltr'}"><head><meta charset="utf-8"><style>
            :root {{ --image-frame: #1c1c1c; --image-frame-raised: #2a2a2a; --image-frame-line: #444;
                     --text-on-image-frame: #fff; --text-on-image-frame-muted: #bbb; }}
            body {{ margin: 0; font: 14px sans-serif; background: #1c1c1c; color: #fff; }}
            .zoomable-image {{ max-width: 100%; max-height: 100%; object-fit: contain; }}</style>
            <script src="/static/manuscript_viewer.js"></script>{image_scale.head_html()}{gap_tool.head_html()}</head><body>
            <button class="q-btn" data-action="measure" onclick="({image_scale.TOGGLE_JS})()">Measure</button>
            <button class="q-btn" data-action="gap" onclick="({gap_tool.TOGGLE_JS})()">Gap</button>
            <div id="card">{_card(PAGE, '/api/image?page=1', 'one')}</div>
            <template id="next">{_card(NEXT, '/api/image?page=2', 'two')}</template>
            <template id="again">{_card(PAGE, '/api/image?page=1&other', 'again')}</template>
            <script>
              window.wordPositions = {{ whose: (img, image) => img.src.includes('other') === !!image.other ? 'nli' : null, wayUp: () => {way} }};      // word_positions.js says both on Browse
              const told = {json.dumps(told)}, cards = {{ one: document.getElementById('card').innerHTML, two: document.getElementById('next').innerHTML,
                again: document.getElementById('again').innerHTML }};
              window.asked = 0;
              function show(name) {{
                document.getElementById('card').innerHTML = cards[name];
                document.querySelector('.gap-tool-row').addEventListener('wanted', () => {{ window.asked++; setTimeout(() => window.gapTool.set(told[name]), 50); }});
                window.manuscriptViewer = createManuscriptViewer({{ imageSelector: '.zoomable-image', containerSelector: '.image-container' }});
                window.manuscriptViewer.init();
                if (window.gapTool) window.gapTool.drawn();
                if (window.imageScale) window.imageScale.show({{ page: document.querySelector('.zoomable-image').dataset.scalePage, size: {{ w: 210, h: 140 }} }});
              }}
              addEventListener('load', () => show('one'));</script></body></html>'''
        context = browser.new_context(viewport={'width': 390 if phone else 900, 'height': 760}, has_touch=phone)
        contexts.append(context)
        tab = context.new_page()
        tab.errors = []
        tab.on('pageerror', lambda e: tab.errors.append(str(e)))
        tab.goto(site)
        if on:
            press(tab, 'gap')
        return tab

    yield _open
    for context in contexts:
        for tab in context.pages:
            assert getattr(tab, 'errors', []) == []
        context.close()


def press(tab, action):
    tab.click(f'.q-btn[data-action="{action}"]')
    tab.wait_for_timeout(700)


def do(tab, act):
    tab.click(f'[data-gap-do="{act}"]:visible')
    tab.wait_for_timeout(50)


def shown(tab) -> dict:
    return tab.evaluate('''() => {
        const seen = (e) => !!e && e.offsetParent !== null, row = document.querySelector('.gap-tool-row');
        const text = (s) => { const e = document.querySelector(s); return seen(e) ? e.textContent : null; };
        return { row: seen(row) ? row.dataset.state : null, letters: text('.gap-tool-letters'), fit: text('.gap-tool-fit'), typed: text('.gap-tool-text'),
                 count: text('.gap-tool-count span'), pieces: document.querySelectorAll('.gap-tool-piece').length, tools: seen(document.querySelector('.gap-tool .gap-tool-tools')),
                 pressed: document.querySelector('[data-action="gap"]').getAttribute('aria-pressed'), says: [...row.querySelectorAll('p')].filter(seen).map(p => p.innerText).join(' '),
                 ruler: seen(document.querySelector('.image-scale-row')), transform: document.querySelector('.zoomable-image').style.transform,
                 image: document.querySelector('.zoomable-image').getBoundingClientRect().toJSON() }; }''')


def spot(tab, x, y):
    """Where a pixel of the leaf is on the screen, as the browser has it."""
    return tab.evaluate('''([x, y]) => { const i = document.querySelector('.zoomable-image'), b = i.getBoundingClientRect(), m = new DOMMatrix(getComputedStyle(i).transform);
        const k = Math.min(i.offsetWidth / %d, i.offsetHeight / %d), dx = (x - %d) * k, dy = (y - %d) * k;
        return [b.x + b.width / 2 + m.a * dx + m.c * dy, b.y + b.height / 2 + m.b * dx + m.d * dy]; }''' % (W, H, W / 2, H / 2), [x, y])


def drag(tab, start, end, by=(0, 0)):
    a, b = spot(tab, *start), spot(tab, *end)
    tab.mouse.move(a[0] + by[0], a[1] + by[1])
    tab.mouse.down()
    tab.mouse.move((a[0] + b[0]) / 2, (a[1] + b[1]) / 2)
    tab.mouse.move(b[0] + by[0], b[1] + by[1])
    tab.mouse.up()
    tab.wait_for_timeout(50)


def hole():
    """The hole's two ends, on the leaf: the left end of the word before it and the right end of the one after."""
    row = sorted((w for w in READING.words if w.line == LINE), key=lambda w: w.start)
    before, after = row[FIRST - 1].polygon, row[FIRST].polygon
    y = (before[0][1] + before[1][1]) / 2
    return (before[0][0], y), (after[3][0], y)


def middle(word):
    (x0, y0), _, (x1, y1), _ = word.polygon
    return (x0 + x1) / 2, (y0 + y1) / 2


def pieces(tab):
    """The copies on the screen: [left, top, right, bottom] of each."""
    return tab.evaluate('''() => [...document.querySelectorAll('.gap-tool-piece')].map(e => { const b = e.getBoundingClientRect(); return [b.left, b.top, b.right, b.bottom]; })''')


@pytest.mark.parametrize('hebrew', [False, True])
def test_the_letters_of_a_gap_and_the_words_that_fit_it(open_page, hebrew):
    tab = open_page(hebrew=hebrew)
    before = shown(tab)
    assert (before['row'], before['letters'], before['pressed']) == ('page', '', 'true')
    assert ('כולל הרווחים. לחיצה על מילה' if hebrew else 'counting spaces. Press a word') in before['says']
    assert tab.evaluate("() => getComputedStyle(document.querySelector('.gap-tool-press')).display") == 'inline'     # one text, not two columns
    drag(tab, *hole())
    n, got = len(' '.join(LOST)) + 2, shown(tab)                    # with the spaces, and those beside the hole
    low, high = (int(v) for v in re.findall(r'\d+', got['letters']))
    assert low <= n <= high and got['count'] == got['letters']
    assert got['transform'] == before['transform'] and got['image'] == before['image']        # the image stayed where it was
    tab.fill('.gap-tool-typed', ' '.join(LOST))
    fits, long, short = shown(tab), 'אמר רבי יוחנן משום רבי שמעון בן יוחי', 'בן'
    assert fits['typed'] == ' '.join(LOST) and fits['fit'] == (TRANSLATIONS['Yes, they fit'] if hebrew else 'Yes, they fit')
    tab.fill('.gap-tool-typed', long)
    assert ('ארוך מדי' if hebrew else 'Too long') in shown(tab)['fit']
    tab.fill('.gap-tool-typed', short)
    assert ('קצר מדי' if hebrew else 'Too short') in shown(tab)['fit']


def tag(tab):
    """The number on the image: [left, top, right, bottom] on the screen, None while it is not seen."""
    return tab.evaluate('''() => { const e = document.querySelector('.gap-tool-count'), b = e && e.getBoundingClientRect(); return b && b.width ? [b.left, b.top, b.right, b.bottom] : null; }''')


def hidden_words(tab, box):
    """How many of the leaf's words are under a box of the screen."""
    out = 0
    for word in READING.words:
        (x0, y0), _, (x1, y1), _ = word.polygon
        (left, top), (right, foot) = spot(tab, x0, y0 + 8), spot(tab, x1, y1 - 8)
        out += left < box[2] and right > box[0] and top < box[3] and foot > box[1]
    return out


def of_line(n, first, last):
    """The ends of a drag over some words of a line, from its right end."""
    row = sorted((w for w in READING.words if w.line == n), key=lambda w: w.start)[first:last + 1]
    return (row[0].polygon[3][0], middle(row[0])[1]), (row[-1].polygon[0][0], middle(row[-1])[1])


def test_the_number_on_the_image_hides_no_writing_where_there_is_room(open_page):
    tab = open_page()
    last = max(w.line for w in READING.words)
    drag(tab, *of_line(last, 3, 5))                                  # under the last line there is none
    under, line = tag(tab), spot(tab, *of_line(last, 3, 5)[0])[1]
    assert under[1] > line and hidden_words(tab, under) == 0
    drag(tab, *of_line(0, 3, 5))                                     # and over the first
    over = tag(tab)
    assert over[3] < spot(tab, *of_line(0, 3, 5)[0])[1] and hidden_words(tab, over) == 0


def test_the_number_is_dragged_elsewhere_and_another_gap_has_its_own(open_page):
    tab = open_page()
    drag(tab, *hole())
    before, box = shown(tab), tag(tab)
    x, y = box[0] + 12, (box[1] + box[3]) / 2
    assert tab.evaluate("([x, y]) => getComputedStyle(document.elementFromPoint(x, y)).cursor", [x, y]) == 'move'
    tab.mouse.move(x, y)
    tab.mouse.down()
    tab.mouse.move(x + 30, y + 60)
    tab.mouse.move(x + 60, y + 90)
    tab.mouse.up()
    tab.wait_for_timeout(50)
    moved = tag(tab)
    assert moved == pytest.approx([box[0] + 60, box[1] + 90, box[2] + 60, box[3] + 90], abs=1.5)
    assert shown(tab) == before                                      # the gap is as it was, and no word was copied
    # it is at that place of the image, whatever is done to the image
    middle_was = spot(tab, *hole()[0])
    tab.evaluate("() => { document.querySelector('.zoomable-image').style.transform = 'translate(25px, 15px) rotate(0deg) scale(1)'; }")
    tab.wait_for_timeout(500)
    now = spot(tab, *hole()[0])
    assert (now[0] - middle_was[0], now[1] - middle_was[1]) == pytest.approx((25, 15), abs=0.5)
    assert tag(tab) == pytest.approx([moved[0] + 25, moved[1] + 15, moved[2] + 25, moved[3] + 15], abs=1.5)
    # an end that is moved leaves it there; a gap that is drawn elsewhere has its number beside it
    a, b = hole()
    drag(tab, b, (b[0] - 60, b[1]))
    assert (tag(tab)[0] + tag(tab)[2]) / 2 == pytest.approx((moved[0] + moved[2]) / 2 + 25, abs=2)
    drag(tab, *of_line(0, 3, 5))
    assert tag(tab)[3] < spot(tab, *of_line(0, 3, 5)[0])[1]


@pytest.mark.parametrize('hebrew', [False, True])
def test_the_number_is_closed_and_asked_for_again(open_page, hebrew):
    tab = open_page(hebrew=hebrew)
    said = (lambda text: TRANSLATIONS[text]) if hebrew else str
    drag(tab, *hole())
    letters = shown(tab)['letters']
    again = tab.get_by_role('button', name=said('Show the number on the image'))
    assert not again.is_visible()
    tab.get_by_role('button', name=said('Hide the number on the image')).click()
    tab.wait_for_timeout(50)
    got = shown(tab)
    assert tag(tab) is None and got['letters'] == letters and got['pieces'] == 0 and again.is_visible()
    # for good, but for the time a gap is drawn
    tab.reload()
    press(tab, 'gap')
    assert shown(tab)['letters'] == letters and tag(tab) is None
    a, b = (spot(tab, *p) for p in of_line(0, 3, 5))
    tab.mouse.move(*a)
    tab.mouse.down()
    tab.mouse.move((a[0] + b[0]) / 2, a[1])
    tab.mouse.move(*b)
    assert tag(tab) is not None
    tab.mouse.up()
    tab.wait_for_timeout(50)
    assert tag(tab) is None
    again.click()
    tab.wait_for_timeout(50)
    assert tag(tab) is not None and not again.is_visible()
    tab.reload()
    press(tab, 'gap')
    assert tag(tab) is not None


def test_the_number_of_a_gap_out_of_sight_covers_nothing(open_page):
    tab = open_page()
    drag(tab, *hole())
    tab.evaluate("() => { document.querySelector('.zoomable-image').style.transform = 'translate(0px, 900px) rotate(0deg) scale(2)'; }")
    tab.wait_for_timeout(500)
    assert tag(tab) is None and shown(tab)['letters']


@pytest.mark.parametrize('turn', [0, 180, 37])
def test_the_number_does_not_depend_on_zoom_or_rotation(open_page, turn):
    tab = open_page()
    drag(tab, *hole())
    first = shown(tab)['letters']
    tab.evaluate(f'''() => {{ const i = document.querySelector('.zoomable-image'); i.style.transform = 'translate(12px, -20px) rotate({turn}deg) scale(1.6)'; }}''')
    tab.wait_for_timeout(500)
    drag(tab, *hole()[::-1])
    assert shown(tab)['letters'] == first


def test_a_slow_page_does_not_leave_the_gap_behind(open_page):
    """The zoom moves the image over a moment that begins with the first frame, however late that is."""
    tab = open_page()
    tab.add_style_tag(content='.zoomable-image { transition: transform 0.1s ease-out; }')
    drag(tab, *hole())
    wide = """() => { const b = document.querySelector('.gap-tool path.is-line').getBoundingClientRect(); return b.width; }"""
    before = tab.evaluate(wide)
    tab.evaluate('''() => new Promise((done) => {
        const img = document.querySelector('.zoomable-image');
        new MutationObserver(() => setTimeout(() => {
            for (const from = performance.now(); performance.now() - from < 700;);
            setTimeout(done, 600);
        }, 0)).observe(img, { attributes: true });
        img.style.transform = 'translate(0px, 0px) rotate(0deg) scale(2)';
    })''')
    assert tab.evaluate(wide) == pytest.approx(2 * before, rel=0.03)


def test_the_typed_words_are_as_wide_on_the_image_as_the_scribe_would_write_them(open_page):
    tab = open_page()
    drag(tab, *hole())
    tab.fill('.gap-tool-typed', ' '.join(LOST))
    got = tab.evaluate("() => { const b = document.querySelector('.gap-tool-text').getBoundingClientRect(); return [b.left, b.right]; }")
    (right, _), (left, _) = spot(tab, *hole()[0]), spot(tab, *hole()[1])
    assert got[1] - got[0] == pytest.approx(right - left, rel=0.2) and left - 4 < got[0] < got[1] < right + 4


def test_the_font_of_the_typed_words_comes_with_the_tool_and_not_before(open_page):
    tab = open_page(on=False)
    asked, held = [], []
    tab.on('request', lambda r: asked.append(r.url) if r.url.split('?')[0].endswith('.woff2') else None)
    tab.route('**/*.woff2*', lambda route: held.append(route))      # a slow line: the words are typed before it is here
    has = """() => document.fonts.check('16px "Keter Aram Tsova"', '\u05d0')"""
    wide = "() => { const e = document.querySelector('.gap-tool-text'), b = e.getBoundingClientRect(); return [b.width, e.offsetWidth]; }"
    tab.wait_for_timeout(200)
    assert asked == [] and not tab.evaluate(has)
    press(tab, 'gap')
    drag(tab, *hole())
    tab.fill('.gap-tool-typed', ' '.join(LOST))
    before = tab.evaluate(wide)
    assert len(asked) == 1 and not tab.evaluate(has)
    held[0].continue_()
    tab.wait_for_function(has)
    tab.wait_for_timeout(100)
    after = tab.evaluate(wide)
    assert after[1] != before[1] and after[0] == pytest.approx(before[0], abs=1)       # another font, as wide on the image


def test_copies_of_words_go_into_the_gap_side_by_side(open_page):
    tab = open_page()
    start = shown(tab)
    drag(tab, *hole())
    for word in READING.words[:2]:
        tab.mouse.click(*spot(tab, *middle(word)))
    one, two = pieces(tab)
    (right, y), (left, _) = spot(tab, *hole()[0]), spot(tab, *hole()[1])
    assert one[2] == pytest.approx(right, abs=3) and two[2] < one[0] and two[2] > one[0] - 12
    assert one[1] < y < one[3] and shown(tab)['tools']
    # the gap's line, its number and the typed words are not drawn over the copies
    tab.fill('.gap-tool-typed', 'אמר')
    assert shown(tab)['typed'] is shown(tab)['count'] is None and shown(tab)['fit'].startswith('Too short')
    # its ink, in blue, and nothing of the parchment
    ink = tab.evaluate('''() => { const c = document.querySelector('.gap-tool-piece canvas'), p = c.getContext('2d');
        return [[...p.getImageData(c.width / 2, c.height / 2, 1, 1).data], p.getImageData(c.width / 2, 1, 1, 1).data[3]]; }''')
    assert ink == [[18, 58, 188, 255], 0]
    assert shown(tab)['image'] == start['image']


@pytest.mark.parametrize('ground, down_to, colour', [
    ((0, 104, 200), 1.0, [255, 226, 120]),              # Cambridge's blue, on which the blue ink was lost
    ((60, 112, 168), 0.75, [255, 226, 120]),             # a lighter one, and the copy partly on the parchment
    ((150, 130, 100), 1.0, [18, 58, 188]),              # another leaf, brown
])
def test_a_copy_is_seen_on_whatever_shows_through_the_hole(open_page, monkeypatch, ground, down_to, colour):
    tab = open_page(on=False)
    monkeypatch.setattr(_Site, 'leaf', _picture(ground, down_to))
    tab.reload()
    press(tab, 'gap')
    drag(tab, *hole())
    tab.mouse.click(*spot(tab, *middle(READING.words[0])))
    ink = tab.evaluate('''() => { const c = document.querySelector('.gap-tool-piece canvas');
        return [...c.getContext('2d').getImageData(c.width / 2, c.height / 2, 1, 1).data]; }''')
    assert ink == [*colour, 255]


def test_a_copy_is_moved_turned_and_removed(open_page):
    tab = open_page()
    word = max(READING.words, key=lambda w: w.polygon[2][0] - w.polygon[0][0])
    tab.mouse.click(*spot(tab, *middle(word)))
    [was] = pieces(tab)
    centre = (was[0] + was[2]) / 2, (was[1] + was[3]) / 2
    tab.mouse.move(*centre)
    tab.mouse.down()
    tab.mouse.move(centre[0] - 60, centre[1] - 20)
    tab.mouse.move(centre[0] - 120, centre[1] - 40)
    tab.mouse.up()
    [now] = pieces(tab)
    assert [round(b - a) for a, b in zip(was, now)] == [-120, -40, -120, -40]
    for _ in range(6):
        do(tab, 'right')
    [turned] = pieces(tab)
    assert turned[3] - turned[1] > now[3] - now[1] + 2
    tab.focus('.gap-tool-piece')
    tab.keyboard.press('Shift+ArrowLeft')
    assert pieces(tab)[0][0] == pytest.approx(turned[0] - 10, abs=0.6)
    do(tab, 'remove')
    assert shown(tab)['pieces'] == 0 and not shown(tab)['tools']


def test_a_copys_outline_is_as_thin_on_a_zoomed_image(open_page):
    tab = open_page()
    x, y = spot(tab, *middle(READING.words[0]))
    tab.mouse.click(x, y)
    tab.keyboard.press('Escape')
    tab.evaluate(f'''() => {{ const i = document.querySelector('.zoomable-image'), b = i.getBoundingClientRect();
        i.style.transform = `translate(${{8 * (b.x + b.width / 2 - {x})}}px, ${{8 * (b.y + b.height / 2 - {y})}}px) scale(8)`; }}''')
    tab.wait_for_timeout(600)
    [box] = pieces(tab)
    edge = tab.screenshot(clip={'x': box[0] - 8, 'y': box[1] + 12, 'width': 14, 'height': 1})      # above its ink
    from PIL import Image
    row = [Image.open(io.BytesIO(edge)).convert('RGB').getpixel((x, 0)) for x in range(14)]
    paper = [p == (214, 196, 160) for p in row]
    assert paper[:4] == [True] * 4 and paper[-2:] == [True] * 2 and 1 <= paper.count(False) <= 5, row


def test_a_box_round_any_piece_gives_a_copy(open_page):
    tab = open_page(words=False)
    do(tab, 'cut')
    x, y = middle(READING.words[3])
    drag(tab, (x - 60, y - 30), (x + 60, y + 30))
    [box] = pieces(tab)
    k = spot(tab, 100, 0)[0] - spot(tab, 0, 0)[0]
    assert box[2] - box[0] == pytest.approx(1.2 * k, abs=2)
    drag(tab, (300, 100), (500, 100))                    # one box for one press of the button
    assert shown(tab)['pieces'] == 1


def test_a_page_without_words_is_measured_by_writing_the_reader_marks(open_page):
    tab = open_page(words=False)
    assert shown(tab)['row'] == 'show' and 'clear writing' in shown(tab)['says']
    row = [w for w in READING.words if w.line == 2]
    text = ' '.join(READING.text[w.start:w.end] for w in row)
    drag(tab, (row[-1].polygon[0][0], middle(row[0])[1]), (row[0].polygon[3][0], middle(row[0])[1]))
    assert tab.is_disabled('[data-gap-do="shown"]')
    tab.keyboard.type(text)                              # the box has the focus after the drag
    tab.keyboard.press('Enter')
    assert shown(tab)['row'] == 'hand'
    drag(tab, *hole())
    low, high = (int(v) for v in re.findall(r'\d+', shown(tab)['letters']))
    assert low <= len(' '.join(LOST)) + 2 <= high
    do(tab, 'forget')
    assert shown(tab)['row'] == 'show'


@pytest.mark.parametrize('origin, row', [('fgp', 'page'), ('kraken', 'show')])
def test_words_that_do_not_lie_on_the_writing(open_page, origin, row):
    """An edition's are as wide as the words though they lie beside them: they measure, and are not pressed. A
    recogniser's that lie elsewhere are not this image's."""
    tab = open_page(beside=origin, way=0)
    assert shown(tab)['row'] == row and 'Press a word' not in shown(tab)['says']
    if row == 'page':
        drag(tab, *hole())
        low, high = (int(v) for v in re.findall(r'\d+', shown(tab)['letters']))
        assert low <= len(' '.join(LOST)) + 2 <= high
        tab.mouse.click(*spot(tab, *middle(READING.words[0])))
        assert shown(tab)['pieces'] == 0
        do(tab, 'show')
        assert shown(tab)['row'] == 'show'


def test_what_is_known_to_be_written_there_is_filled_in(open_page):
    """The reader measures by another stretch of a page whose words are known: they are in the box, to correct,
    and the stretch is theirs from end to end."""
    tab = open_page()
    do(tab, 'show')
    assert shown(tab)['row'] == 'check' and 'correct the words' in shown(tab)['says']
    row = [w for w in READING.words if w.line == 2]
    words = [READING.text[w.start:w.end] for w in row]
    y = middle(row[0])[1]
    drag(tab, (middle(row[1])[0] + 20, y), (middle(row[4])[0] - 20, y + 12))
    assert tab.input_value('.gap-tool-shown') == ' '.join(words[1:5])
    x = [float(v) for v in re.findall(r'M([-\d.]+) ', tab.get_attribute('.gap-tool path.is-line', 'd'))]
    assert max(x) == pytest.approx(spot(tab, row[1].polygon[3][0], y)[0], abs=2)
    assert min(x) == pytest.approx(spot(tab, row[4].polygon[0][0], y)[0], abs=2)
    # marked again, the words are again those that lie there; the reader's own stay
    drag(tab, (middle(row[0])[0] + 20, y + 60), (middle(row[0])[0] - 200, y + 60))
    assert tab.input_value('.gap-tool-shown') not in ('', ' '.join(words[1:5]))
    tab.fill('.gap-tool-shown', 'אמר רבי')
    drag(tab, (middle(row[1])[0] + 20, y), (middle(row[4])[0] - 20, y))
    assert tab.input_value('.gap-tool-shown') == 'אמר רבי'
    tab.fill('.gap-tool-shown', ' '.join(words[1:5]))
    tab.keyboard.press('Enter')
    assert shown(tab)['row'] == 'hand'
    drag(tab, *hole())
    low, high = (int(v) for v in re.findall(r'\d+', shown(tab)['letters']))
    assert low <= len(' '.join(LOST)) + 2 <= high


def test_what_was_laid_is_kept_for_that_page_alone(open_page):
    tab = open_page()
    drag(tab, *hole())
    tab.mouse.click(*spot(tab, *middle(READING.words[0])))
    tab.fill('.gap-tool-typed', 'אמר')
    was = shown(tab)
    tab.evaluate("() => show('one')")                    # the same page drawn anew: another source, full screen
    tab.wait_for_timeout(700)
    again = shown(tab)
    assert (again['letters'], again['pieces'], again['fit'], again['row']) == (was['letters'], 1, was['fit'], 'page')
    tab.evaluate("() => show('two')")
    tab.wait_for_timeout(700)
    other = shown(tab)
    assert (other['letters'], other['pieces'], other['fit']) == ('', 0, '')
    tab.evaluate("() => show('one')")
    tab.wait_for_timeout(700)
    assert shown(tab)['pieces'] == 1
    press(tab, 'gap')                                    # off: the photograph as it is
    off = shown(tab)
    assert (off['pieces'], off['row'], off['pressed']) == (0, None, 'false')


def test_the_same_page_from_another_source_is_asked_for_anew(open_page):
    """Whose image it is goes by what the website says of the image that is shown, not of the one before it."""
    tab = open_page()
    drag(tab, *hole())
    was = shown(tab)['letters']
    tab.evaluate("() => { window.asked = 0; show('again'); }")
    tab.wait_for_timeout(700)
    assert (tab.evaluate('() => window.asked'), shown(tab)['row'], shown(tab)['letters']) == (1, 'page', was)


def test_a_late_answer_is_not_this_pages(open_page):
    """The next page is drawn before the last one's answer came: it asks for its own, and the last one's, sooner or
    later than its own, does nothing to it."""
    tab = open_page()
    tab.evaluate("() => { window.asked = 0; show('two'); window.gapTool.set({...told.one, images: {}}); }")
    tab.wait_for_timeout(700)
    assert (tab.evaluate('() => window.asked'), shown(tab)['row']) == (1, 'page')
    tab.evaluate('() => window.gapTool.set({...told.one, images: {}})')
    tab.wait_for_timeout(300)
    assert shown(tab)['row'] == 'page'


def test_an_image_that_is_long_in_coming_is_measured_when_it_comes(open_page):
    tab, held = open_page(), []
    tab.route(re.compile(r'/api/image\?page=2'), lambda route: held.append(route))
    tab.evaluate("() => { window.asked = 0; show('two'); }")
    tab.wait_for_timeout(3500)                                          # longer than the script asks after it by itself
    assert len(held) == 1 and tab.evaluate('() => window.asked') == 0 and shown(tab)['row'] is None
    held[0].continue_()
    tab.wait_for_timeout(700)
    assert (tab.evaluate('() => window.asked'), shown(tab)['row']) == (1, 'page')


def test_one_tool_at_a_time(open_page):
    tab = open_page()
    press(tab, 'measure')
    assert (shown(tab)['row'], shown(tab)['ruler']) == (None, True)
    press(tab, 'gap')
    assert (shown(tab)['row'], shown(tab)['ruler']) == ('page', False)


def test_when_it_is_off_the_viewer_has_the_drag_and_nothing_was_asked(open_page):
    tab = open_page(on=False)
    assert tab.evaluate('() => window.asked') == 0
    tab.evaluate('() => window.manuscriptViewer.zoomIn && window.manuscriptViewer.zoomIn()')
    before = shown(tab)['transform']
    drag(tab, (900, 700), (1200, 800))
    assert shown(tab)['transform'] != before and shown(tab)['letters'] is None


def test_on_a_phone_by_touch(open_page):
    tab = open_page(phone=True)
    before = shown(tab)
    a, b = (spot(tab, *p) for p in hole())
    tab.evaluate('''([a, b]) => {
        const frame = document.querySelector('.image-container');
        const send = (type, p) => frame.dispatchEvent(new PointerEvent(type, { pointerId: 5, pointerType: 'touch', isPrimary: true, bubbles: true, cancelable: true,
            button: type === 'pointermove' ? -1 : 0, clientX: p[0], clientY: p[1] }));
        send('pointerdown', a); send('pointermove', [(a[0] + b[0]) / 2, a[1]]); send('pointermove', b); send('pointerup', b); }''', [a, b])
    got = shown(tab)
    assert got['letters'] and got['image'] == before['image']
    tab.touchscreen.tap(*spot(tab, *middle(READING.words[0])))
    tab.wait_for_timeout(100)
    assert shown(tab)['pieces'] == 1
    assert tab.evaluate("() => document.querySelector('.gap-tool-row').scrollWidth <= document.documentElement.clientWidth")
