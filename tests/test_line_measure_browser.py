# -*- coding: utf-8 -*-
"""A press on a line of writing, in a real browser, headless: Chromium through Python's Playwright, skipped
where it is missing. The page is that of ``tests/test_image_scale_browser.py`` -- the real viewer, scripts,
styles and rows -- with the lines of a photograph drawn here, whose sizes are known.

* a press marks the line that is there, at any zoom and rotation, and its figures are the photograph's;
* a drag between two points is what it was, and the two do not stand together;
* the page in figures, one page or two, from the lines or, without them, from FGP;
* without a scale the line is marked and the size said not to be known, and a scale by hand gives it;
* without lines, or on an image they were not found on, nothing is marked and the row says so;
* what is said on the image keeps off the writing, can be moved and closed, and is then in the row alone;
* nothing under the image moves it, and with Measure off nothing of this is there.
"""
from __future__ import annotations

import io
from urllib.parse import urlsplit

import pytest

from shared.fgp_writing import Writing
from shared.genizah_translations import TRANSLATIONS
from shared.image_scale import PhotoSize
from shared.line_measure import measure, strips_of
from shared.word_positions import PlacedLine, PlacedWord, Reading
from shared.word_positions_service import KRAKEN, KRAKEN_BY, PageLines
from tests.test_image_scale_browser import NEXT, PAGE, SIZE, _Site, browser, change, drag, middle, shown, site, tell  # noqa: F401 - fixtures
from web.components import image_scale, line_measure, word_positions

# The photograph: 800 x 600 for 200 x 150 mm, 4 pixels to the millimetre; 2.8 on the screen, where it is
# 560 x 420. Six lines 480 long and 60 apart, their letters 24 high; the outlines are 40 high.
TOPS = [100 + 60 * n for n in range(6)]
LEFT, RIGHT, LETTERS = 160, 640, 24        # the letters are found a pixel too high at either edge: set for a pen's
IMAGE = {'src': '/api/image?page=1&lines=1', 'from': 'nli'}


def _photograph(turned: bool = False, sideways: bool = False) -> bytes:
    from PIL import Image, ImageDraw
    image = Image.new('RGB', (800, 600), (214, 196, 160))
    pen = ImageDraw.Draw(image)
    for top in TOPS:
        for x in range(LEFT, RIGHT, 24):
            if (x - LEFT) % 96 == 72:
                continue                                # a space between words
            pen.rectangle([x, top - LETTERS // 2, x + 18, top - LETTERS // 2 + 4], fill=(40, 30, 20))      # the roof
            pen.rectangle([x + 13, top - LETTERS // 2, x + 18, top + LETTERS // 2 - 1], fill=(40, 30, 20))   # the leg
            pen.rectangle([x, top + LETTERS // 2 - 5, x + 18, top + LETTERS // 2 - 1], fill=(40, 30, 20))
        pen.line([RIGHT - 60, top, RIGHT - 60, top + 26], fill=(40, 30, 20), width=4)      # a stroke that goes down
    out = io.BytesIO()
    (image.rotate(180) if turned else image.rotate(-90, expand=True) if sideways else image).save(out, 'PNG')
    return out.getvalue()


def _lines(tops=TOPS, spans=((LEFT, RIGHT),), sideways=False) -> list[PageLines]:
    """What ``WordPositionsService.lines`` gives for the photograph, by the real geometry."""
    lines, words, at = [], [], 0
    for top in tops:
        for left, right in spans:
            ends = [(x, min(x + 66, right)) for x in range(left, right, 96)][::-1]
            for n, (a, b) in enumerate(ends):
                words.append(PlacedWord(at + 5 * n, at + 5 * n + 4, len(lines), ((a, top - 20), (a, top + 20), (b, top + 20), (b, top - 20))))
            lines.append(PlacedLine(at, at + 5 * len(ends), ((left, top - 20), (left, top + 20), (right, top + 20), (right, top - 20))))
            at += 5 * len(ends)
    reading = Reading(KRAKEN, 'אבגד ' * (at // 5), tuple(lines), tuple(words))
    if sideways:                                        # a quarter turn clockwise: 600 wide, the lines running down
        return [PageLines('nli', 600 / 800, measure(strips_of(reading, lambda x, y: ((600 - y) / 600, x / 600))))]
    page = measure(strips_of(reading, lambda x, y: (x / 800, y / 800)))
    return [PageLines('nli', 800 / 600, page)]


_OTHERS = _Site.do_GET


def _serve(self) -> None:
    """The same server, with the photograph for an address that asks for its lines."""
    query = urlsplit(self.path).query
    if 'lines=1' not in query:
        _OTHERS(self)
        return
    body = _photograph('turned=1' in query, 'sideways=1' in query)
    self.send_response(200)
    self.send_header('Content-Type', 'image/png')
    self.send_header('Content-Length', str(len(body)))
    if 'said=none' not in query:
        self.send_header('Server-Timing', 'page-image;desc="own"')
    self.end_headers()
    self.wfile.write(body)


@pytest.fixture
def open_page(browser, site, monkeypatch):  # noqa: F811 - fixtures
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')
    monkeypatch.setenv('WORD_POSITIONS_ENABLED', '1')
    monkeypatch.setattr(_Site, 'do_GET', _serve)
    contexts = []

    def _open(*, src=IMAGE['src'], size=SIZE, lines=None, writing=(), phone=False, hebrew=False, measuring=True):
        for part in (image_scale, line_measure):
            monkeypatch.setattr(part, 'tr', (lambda text: TRANSLATIONS.get(text, text)) if hebrew else str)
        _Site.page = f'''<!doctype html><html lang="{'he' if hebrew else 'en'}" dir="{'rtl' if hebrew else 'ltr'}"><head><meta charset="utf-8"><style>
            :root {{ --image-frame: #1c1c1c; --image-frame-raised: #2a2a2a; --image-frame-line: #444;
                     --text-on-image-frame: #fff; --text-on-image-frame-muted: #bbb; }}
            body {{ margin: 0; font: 14px sans-serif; background: #1c1c1c; color: #fff; }}
            .zoomable-image {{ max-width: 100%; max-height: 100%; object-fit: contain; }}</style>
            <script src="/static/manuscript_viewer.js"></script>
            {word_positions.head_html()}{image_scale.head_html()}{line_measure.head_html()}</head><body>
            <button class="q-btn" data-action="measure" onclick="({image_scale.TOGGLE_JS})()">Measure</button>
            {image_scale.row_html()}
            <div class="image-container" style="position:relative;overflow:hidden;height:420px"><div
              style="display:flex;align-items:center;justify-content:center;width:100%;height:100%">
              <img src="{src}" class="zoomable-image" {image_scale.image_attr(PAGE)} draggable="false"
                   style="transform: translate(0px, 0px) rotate(0deg) scale(1)"></div></div>
            <div id="under">{line_measure.row_html(image_scale.page_key(PAGE), 'first')}</div>
            <script>window.manuscriptViewer = createManuscriptViewer({{
              imageSelector: '.zoomable-image', containerSelector: '.image-container' }});
              window.manuscriptViewer.init(); window.wanted = 0;
              document.getElementById('under').addEventListener('wanted', () => {{ window.wanted++; }});</script></body></html>'''
        context = browser.new_context(viewport={'width': 390 if phone else 900, 'height': 700}, has_touch=phone)
        contexts.append(context)
        tab = context.new_page()
        tab.errors = []
        tab.on('pageerror', lambda e: tab.errors.append(str(e)))
        tab.goto(site)
        tell(tab, PAGE, size)
        if measuring:
            tab.click('[data-action="measure"]')
            tab.wait_for_function('() => window.wanted > 0')
            answer(tab, _lines() if lines is None else lines, writing)
        return tab

    yield _open
    for context in contexts:
        for tab in context.pages:
            assert getattr(tab, 'errors', []) == []
        context.close()


def answer(tab, lines, writing=(), row='first', image=IMAGE):
    tab.evaluate('(p) => window.lineMeasure.set(p)', line_measure.payload(image, row, lines, list(writing)))
    tab.wait_for_timeout(400)


def draw_again(tab, page, row, src):
    """The website draws the row and the image anew, for another page or another source."""
    key = image_scale.page_key(page)
    tab.evaluate('''([row, key, src]) => {
        document.getElementById('under').innerHTML = row; window.wanted = 0;
        const old = document.querySelector('img'), img = old.cloneNode(); img.dataset.scalePage = key; img.src = src;
        old.replaceWith(img); window.manuscriptViewer.init(); }''', [line_measure.row_html(key, row), key, src])
    tell(tab, page, SIZE)
    tab.evaluate('() => window.lineMeasure.drawn()')
    tab.wait_for_timeout(700)


def at_line(tab, n, x=0.0):
    """Where line *n* is on the screen, *x* millimetres from the middle of the image."""
    cx, cy = middle(tab)
    return cx + 2.8 * x, cy + (TOPS[n] - 300) / 4 * 2.8


def press(tab, n, x=0.0):
    tab.mouse.click(*at_line(tab, n, x))
    tab.wait_for_timeout(50)


def seen(tab) -> dict:
    return tab.evaluate('''() => {
        const row = document.querySelector('.line-measure-row'), over = document.querySelector('.line-measure');
        const line = over && over.querySelector('.is-line').getBoundingClientRect(), label = over && over.lastChild;
        const shown = (e) => !!e && e.offsetParent !== null;
        return { row: shown(row) ? row.dataset.state : null,
                 says: [...row.querySelectorAll('p, small')].filter(shown).map(e => e.textContent),
                 page: [...row.querySelectorAll('.line-measure-page span')].map(e => e.textContent),
                 label: label && !label.hidden ? label.firstChild.textContent : null, said: row.querySelector('[role=status]').textContent,
                 box: label && !label.hidden ? [line.left, line.top, line.right, line.bottom] : null,
                 over: !!over && over.querySelector('.is-over').getAttribute('d') !== '' }; }''')


FIGURES = 'Length 12.0 cm · Letters {} mm high · Next line 15.0 mm away'


def letters(label: str) -> float:
    return float(label.split('Letters ')[1].split()[0])


def test_a_press_measures_the_line_that_is_there(open_page):
    tab = open_page()
    press(tab, 1)
    got = seen(tab)
    assert got['label'] == FIGURES.format(letters(got['label'])) == got['said']
    assert letters(got['label']) == pytest.approx(LETTERS / 4, abs=0.6)
    # what is drawn round it: from its beginning to its end, and down to the next line
    left, top, right, bottom = got['box']
    (cx, cy), high = middle(tab), 2.8 / 4
    assert (left - cx, right - cx) == (pytest.approx((LEFT - 400) * high, abs=3), pytest.approx((RIGHT - 400) * high, abs=3))
    assert (top - cy, bottom - cy) == (pytest.approx((TOPS[1] - 320) * high, abs=3), pytest.approx((TOPS[2] - 300) * high, abs=3))
    press(tab, 5, x=40)                               # the last one has none after it
    assert seen(tab)['label'].startswith('Length 12.0 cm') and 'Next' not in seen(tab)['label']
    x, y = middle(tab)
    tab.mouse.click(x - 250, y - 200)                 # beside the writing
    assert seen(tab)['label'] is None


@pytest.mark.parametrize('zoom, turn', [(2.5, 0), (1, 90), (1.5, -37), (1, 180)])
def test_wherever_the_viewer_has_taken_the_image(open_page, zoom, turn):
    from math import cos, radians, sin
    tab = open_page()
    change(tab, f'update({zoom}, {turn})')
    x, y = middle(tab)
    down = (TOPS[2] - 300) / 4 * 2.8 * zoom
    tab.mouse.click(x - down * sin(radians(turn)), y + down * cos(radians(turn)))
    assert seen(tab)['label'].startswith('Length 12.0 cm')
    left, top, right, bottom = seen(tab)['box']
    assert max(right - left, bottom - top) >= 120 * 2.8 * zoom * max(abs(cos(radians(turn))), abs(sin(radians(turn)))) - 4
    before = seen(tab)['box']
    change(tab, f'update({zoom * 1.5}, {turn})')      # and it stays on its line
    after = seen(tab)['box']
    assert after[2] - after[0] == pytest.approx(1.5 * (before[2] - before[0]), rel=0.03)


def test_a_slow_page_does_not_leave_the_line_behind(open_page):
    """The zoom moves the image over a moment that begins with the first frame, however late that is."""
    tab = open_page()
    tab.add_style_tag(content='.zoomable-image { transition: transform 0.1s ease-out; }')
    press(tab, 1)
    before = seen(tab)['box']
    tab.evaluate('''() => new Promise((done) => {
        const img = document.querySelector('.zoomable-image');
        new MutationObserver(() => setTimeout(() => {
            for (const from = performance.now(); performance.now() - from < 700;);
            setTimeout(done, 600);
        }, 0)).observe(img, { attributes: true });
        img.style.transform = 'translate(0px, 0px) rotate(0deg) scale(2)';
    })''')
    after = seen(tab)['box']
    assert after[2] - after[0] == pytest.approx(2 * (before[2] - before[0]), rel=0.03)


def test_a_drag_is_what_it_was(open_page):
    tab = open_page()
    press(tab, 1)
    assert seen(tab)['label']
    drag(tab, (-140, -80), (140, -80))                # it starts on a line
    assert (shown(tab)['result'], seen(tab)['label']) == ('10.0 cm · 0.0°', None)
    assert tab.inner_text('.image-scale-length span') == '10.0 cm · 0.0°'
    press(tab, 4)                                     # and a press puts the drag's line away
    assert (shown(tab)['result'], bool(seen(tab)['label'])) == ('', True)
    assert (shown(tab)['row'], shown(tab)['pressed']) == ('fgp', 'true')
    drag(tab, (-140, 0), (140, 0))
    x, y = middle(tab)
    tab.mouse.click(x - 250, y - 200)                 # a press on nothing leaves it
    assert shown(tab)['result'] == '10.0 cm · 0.0°'


def test_the_page_in_figures(open_page):
    tab = open_page()
    got = seen(tab)
    lines, spacing, high, area = got['page']
    assert (got['row'], lines, spacing) == ('lines', '6 lines', 'Line spacing 15.0 mm')
    assert float(high.split()[1]) == pytest.approx(LETTERS / 4, abs=0.6)
    assert area == 'Written area 12.0 cm wide, 8.5 cm high'           # five spacings and an outline
    assert got['says'] == ['Press a line of writing: its length, the height of its letters and the distance to the next line.',
                           'Lines: ' + '\n'.join(KRAKEN_BY)]


def test_two_pages_on_one_photograph(open_page):
    tab = open_page(lines=_lines(spans=((60, 340), (460, 740))))
    lines, spacing, *_, area = seen(tab)['page']
    assert (lines, spacing, area) == ('6 + 6 lines', 'Line spacing 15.0 mm', 'Written area 7.0 + 7.0 cm wide, 8.5 + 8.5 cm high')
    press(tab, 2, x=50)
    assert seen(tab)['label'].startswith('Length 7.0 cm') and seen(tab)['label'].endswith('Next line 15.0 mm away')


def test_the_line_under_the_pointer_is_shown_before_it_is_pressed(open_page):
    tab = open_page()
    tab.mouse.move(*at_line(tab, 3))
    assert (seen(tab)['over'], seen(tab)['label']) == (True, None)
    x, y = middle(tab)
    tab.mouse.move(x - 250, y - 200)
    assert not seen(tab)['over']


def test_an_image_that_is_upside_down(open_page):
    tab = open_page(src='/api/image?page=1&lines=1&turned=1')
    x, y = middle(tab)
    tab.mouse.click(x, y + (300 - TOPS[0]) / 4 * 2.8)                 # its first line is the last one there
    assert seen(tab)['label'].endswith('Next line 15.0 mm away')
    assert letters(seen(tab)['label']) == pytest.approx(LETTERS / 4, abs=0.6)


def test_a_photograph_taken_sideways(open_page):
    """Its lines run down the image, and are where they are, not where they would be upside down."""
    tab = open_page(src='/api/image?page=1&lines=1&sideways=1', size=PhotoSize(150.0, 200.0), lines=_lines(sideways=True))
    (x, y), high = middle(tab), 420 / 800
    tab.mouse.click(x + (300 - TOPS[5]) * high, y)                    # the last line, the leftmost there
    got = seen(tab)
    assert got['label'].startswith('Length 12.0 cm') and 'Next' not in got['label']
    left, top, right, bottom = got['box']
    assert (left + right) / 2 - x == pytest.approx((300 - TOPS[5]) * high, abs=4) and bottom - top > right - left


def test_without_a_scale_the_size_is_not_known_until_it_is_set_by_hand(open_page):
    tab = open_page(size=None)
    got = seen(tab)
    assert (got['row'], got['page']) == ('unknown', ['6 lines'])
    assert got['says'][0] == 'Set the scale by hand, and a press on a line of writing shows its length.'
    press(tab, 1)
    assert seen(tab)['label'] == 'The size is not known'
    tab.click('[data-scale-do="mark"]')
    assert seen(tab)['label'] is None
    press(tab, 1)                                      # nothing is pressed while the scale is being set
    assert seen(tab)['label'] is None
    drag(tab, (-70, 0), (70, 0))
    tab.keyboard.type('5')
    tab.keyboard.press('Enter')
    tab.wait_for_timeout(300)
    assert (shown(tab)['row'], seen(tab)['row'], seen(tab)['page'][1]) == ('hand', 'lines', 'Line spacing 15.0 mm')
    press(tab, 1)
    assert seen(tab)['label'].startswith('Length 12.0 cm')


NOT_MARKED = 'The lines of writing are not marked on this image.'


def test_a_page_whose_lines_are_not_known(open_page):
    writing = [Writing(20, 7.5, 3.25, 104.5, 146.0), Writing(10, 7.5, 6.25, 98.0, 71.0)]
    tab = open_page(lines=[], writing=writing)
    got = seen(tab)
    assert (got['row'], got['says']) == ('none', [NOT_MARKED, 'Measured by the Friedberg Genizah Project'])
    assert got['page'] == ['20 + 10 lines', 'Line spacing 7.5 mm', 'Letters 4.3 mm high', 'Written area 10.4 + 9.8 cm wide, 14.6 + 7.1 cm high']
    press(tab, 1)
    assert seen(tab)['label'] is None
    drag(tab, (-140, 0), (140, 0))
    assert shown(tab)['result'] == '10.0 cm · 0.0°'
    bare = open_page(lines=[])
    assert (seen(bare)['says'], seen(bare)['page']) == ([NOT_MARKED], [])


@pytest.mark.parametrize('src', ['/api/image?page=1&lines=1&said=none',          # it only stands in for the page's
                                 '/api/image?page=9&lines=1'])                    # not the one Browse chose
def test_an_image_the_lines_were_not_found_on(open_page, src):
    tab = open_page(src=src)
    assert (seen(tab)['row'], seen(tab)['says']) == ('none', [NOT_MARKED])
    press(tab, 1)
    assert seen(tab)['label'] is None


def test_another_image_or_another_page(open_page):
    tab = open_page()
    press(tab, 1)
    tab.evaluate("() => { document.querySelector('img').src = '/api/image?page=9'; }")
    tab.wait_for_timeout(700)
    assert (seen(tab)['row'], seen(tab)['label']) == ('none', None)
    # The next page is drawn: its lines are asked for, once, and nothing of the last page is left.
    draw_again(tab, NEXT, 'second', IMAGE['src'])
    assert (tab.evaluate('() => window.wanted'), seen(tab)['row'], seen(tab)['label']) == (1, None, None)
    answer(tab, [])                                   # a late answer, to the page before
    assert seen(tab)['row'] is None
    answer(tab, _lines(), row='second')
    answer(tab, [])                                   # and one that comes after this page's own
    assert seen(tab)['row'] == 'lines'
    press(tab, 1)
    assert seen(tab)['label'].startswith('Length 12.0 cm')
    tab.click('[data-action="measure"]')
    tab.click('[data-action="measure"]')
    tab.wait_for_timeout(400)
    assert (tab.evaluate('() => window.wanted'), seen(tab)['row']) == (1, 'lines')


def test_another_source_of_the_same_page(open_page):
    """The page is the same and its image another library's: whose it is comes with a new answer."""
    tab = open_page()
    other = {'src': '/api/image?page=1&lines=1&of=cambridge', 'from': 'cambridge'}
    draw_again(tab, PAGE, 'second', other['src'])
    assert (tab.evaluate('() => window.wanted'), seen(tab)['row']) == (1, None)
    [nli] = _lines()
    answer(tab, [PageLines('cambridge', nli.aspect, nli.page)], row='second', image=other)
    press(tab, 1)
    assert (seen(tab)['row'], seen(tab)['label'].split(' · ')[0]) == ('lines', 'Length 12.0 cm')


def test_with_measure_off_there_is_nothing(open_page):
    tab = open_page(measuring=False)
    tab.wait_for_timeout(300)
    x, y = middle(tab)
    tab.mouse.click(x, y)
    assert (seen(tab)['row'], seen(tab)['label'], tab.evaluate('() => window.wanted')) == (None, None, 0)
    before = shown(tab)['transform']
    drag(tab, (0, 0), (60, 0))                        # the viewer's own drag
    assert shown(tab)['transform'] != before
    tab.click('[data-action="measure"]')
    tab.wait_for_function('() => window.wanted > 0')
    answer(tab, _lines())
    change(tab, 'update(1, 0)')
    tab.evaluate('() => window.manuscriptViewer.reset && window.manuscriptViewer.reset()')
    tab.wait_for_timeout(500)
    press(tab, 1)
    assert seen(tab)['label']
    tab.click('.image-scale-close')
    assert (seen(tab)['row'], seen(tab)['label']) == (None, None)
    tab.click('[data-action="measure"]')              # asked once
    tab.wait_for_timeout(200)
    assert (seen(tab)['row'], seen(tab)['label'], tab.evaluate('() => window.wanted')) == ('lines', None, 1)


@pytest.mark.parametrize('hebrew', [False, True])
@pytest.mark.parametrize('width', [390, 900])
def test_nothing_moves_the_image(open_page, hebrew, width):
    tab = open_page(hebrew=hebrew, phone=width == 390)
    where = '() => [document.querySelector(".image-container").getBoundingClientRect().top, document.body.scrollHeight, document.body.scrollWidth]'
    before = tab.evaluate(where)
    assert before[2] <= width
    press(tab, 1)
    assert tab.evaluate(where) == before
    label = tab.evaluate('() => { const r = document.querySelector(".line-measure > div").getBoundingClientRect(); return [r.left, r.right]; }')
    assert label[0] >= 0 and label[1] <= width
    drag(tab, (-90, 0), (90, 0))
    assert (tab.evaluate(where), shown(tab)['result'].split(' · ')[1]) == (before, '0.0°')


def test_a_finger_presses_a_line_and_two_do_not(open_page):
    tab = open_page(phone=True)
    x, y = middle(tab)
    cdp = tab.context.new_cdp_session(tab)

    def touch(kind, *points):
        cdp.send('Input.dispatchTouchEvent', {'type': kind, 'touchPoints': [{'x': px, 'y': py, 'id': i} for i, (px, py) in enumerate(points)]})

    down = (TOPS[1] - 300) / 4 * 390 / 200            # the phone's image is as wide as its window
    touch('touchStart', (x, y + down))
    touch('touchEnd')
    tab.wait_for_timeout(100)
    assert seen(tab)['label'].startswith('Length 12.0 cm')
    tab.touchscreen.tap(x - 190, y - 200)
    tab.wait_for_timeout(100)
    assert seen(tab)['label'] is None
    touch('touchStart', (x, y + down))
    touch('touchStart', (x, y + down), (x + 60, y + down))
    touch('touchEnd')
    tab.wait_for_timeout(100)
    assert seen(tab)['label'] is None


def test_it_is_not_printed(open_page):
    tab = open_page()
    press(tab, 1)
    tab.emulate_media(media='print')
    assert tab.evaluate('() => getComputedStyle(document.querySelector(".line-measure")).display') == 'none'


@pytest.mark.parametrize('enlarged', ['word', 'corner'])
def test_no_word_is_enlarged_while_measure_is_on(open_page, enlarged):
    """The enlarged word would cover the line to be measured: it goes, its outline stays, and it is back after."""
    tab = open_page(measuring=False)
    tab.evaluate('''([image, look]) => {
        const text = document.createElement('div');
        text.className = 'browse-print-text-body'; text.innerHTML = '<div class="transcription-text">אבגד הוזח</div>';
        document.body.append(text);
        const at = [2000, 1300, 2000, 2000, 3200, 2000, 3200, 1300];
        window.wordPositions.setLook(look); window.wordPositions.setOn(true);
        window.wordPositions.show({ image, images: { nli: { aspect: 1.33333, marks: [[0, 0, 4, 0, at]] } }, lines: [9], peek: '' });
    }''', [IMAGE, {'enlarge': enlarged, 'zoom': 2.5, 'line': True}])
    tab.wait_for_function("() => document.documentElement.hasAttribute('data-word-places')")
    drawn = "() => [document.querySelectorAll('.word-places-lens').length, document.querySelectorAll('.word-places path').length > 0]"
    first = tab.evaluate('''() => { const r = document.createRange(), n = document.querySelector('.transcription-text').firstChild;
        r.setStart(n, 1); r.setEnd(n, 2); const b = r.getBoundingClientRect(); return [b.x + b.width / 2, b.y + b.height / 2]; }''')
    tab.mouse.move(*first)
    assert tab.evaluate(drawn) == [1, True]
    toggle = "() => document.querySelector('[data-action=\"measure\"]').click()"      # the pointer stays on the word
    tab.evaluate(toggle)
    tab.wait_for_timeout(100)
    assert tab.evaluate(drawn) == [0, True]
    tab.mouse.move(first[0] + 1, first[1])
    assert tab.evaluate(drawn) == [0, True]
    tab.evaluate(toggle)
    tab.wait_for_timeout(100)
    assert tab.evaluate(drawn) == [1, True]
    for on, shown in (('yes', 0), ('no', 1)):          # the tool that says what fits in a gap marks the page so
        tab.evaluate("(on) => document.documentElement.setAttribute('data-gap-tool-on', on)", on)
        tab.wait_for_timeout(100)
        assert tab.evaluate(drawn) == [shown, True]


# ---- what is said on the image: off the writing, moved, closed ----

def tag(tab, of='.line-measure > .image-tag'):
    """A tag on the image, [left, top, right, bottom] on the screen; None while it is not seen."""
    return tab.evaluate("(s) => { const e = document.querySelector(s), b = e && e.getBoundingClientRect(); return b && b.width ? [b.left, b.top, b.right, b.bottom] : null; }", of)


DRAWN = '.image-scale-length'


def hides(tab, box, scale=2.8):
    """How many lines of writing are under a box of the screen, by their letters."""
    x, y = middle(tab)
    left, right = x + (LEFT - 400) / 4 * scale, x + (RIGHT - 400) / 4 * scale
    return sum(left < box[2] and right > box[0] and y + (top - 312) / 4 * scale + 1 < box[3] and y + (top - 288) / 4 * scale - 1 > box[1] for top in TOPS)


def test_what_was_measured_hides_no_writing_where_there_is_room(open_page):
    tab = open_page()
    for n in range(6):                                  # a press on any line, also one between two others
        press(tab, n)
        assert hides(tab, tag(tab)) == 0, n
    drag(tab, (-160, -28 * 3), (100, -28 * 3))          # and a line drawn over the writing
    assert hides(tab, tag(tab, DRAWN)) == 0
    bar = tag(tab, '.image-scale-bar')
    for box in (tag(tab, DRAWN), (press(tab, 5), tag(tab))[1]):
        assert box[2] <= bar[0] or box[0] >= bar[2] or box[3] <= bar[1] or box[1] >= bar[3]


@pytest.mark.parametrize('kind', ['pressed', 'drawn'])
def test_the_tag_is_dragged_elsewhere_and_another_line_has_its_own(open_page, kind):
    tab = open_page()
    of = DRAWN if kind == 'drawn' else '.line-measure > .image-tag'

    def measured(n):
        if kind == 'pressed':
            press(tab, n)
        else:
            drag(tab, (-100, (TOPS[n] - 300) * 0.7), (40, (TOPS[n] - 300) * 0.7))
        return seen(tab)['label'], shown(tab)['result']
    before, box = measured(1), tag(tab, of)
    x, y = box[0] + 12, (box[1] + box[3]) / 2
    assert tab.evaluate("([x, y]) => getComputedStyle(document.elementFromPoint(x, y)).cursor", [x, y]) == 'move'
    tab.mouse.move(x, y)
    assert not seen(tab)['over']                        # the line under it is not the one it points at
    tab.mouse.down()
    tab.mouse.move(x + 20, y + 40)
    tab.mouse.move(x + 40, y + 80)
    tab.mouse.up()
    tab.wait_for_timeout(50)
    moved = tag(tab, of)
    assert moved == pytest.approx([box[0] + 40, box[1] + 80, box[2] + 40, box[3] + 80], abs=1.5)
    assert (seen(tab)['label'], shown(tab)['result']) == before          # nothing was drawn or pressed under it
    tab.evaluate("() => { document.querySelector('.zoomable-image').style.transform = 'translate(25px, 15px) rotate(0deg) scale(1)'; }")
    tab.wait_for_timeout(500)
    assert tag(tab, of) == pytest.approx([moved[0] + 25, moved[1] + 15, moved[2] + 25, moved[3] + 15], abs=1.5)
    change(tab, 'update(1, 0)')
    tab.evaluate("() => { document.querySelector('.zoomable-image').style.transform = 'translate(0px, 0px) rotate(0deg) scale(1)'; }")
    tab.wait_for_timeout(500)
    if kind == 'drawn':                                 # an end that is moved leaves it there
        drag(tab, (40, (TOPS[1] - 300) * 0.7), (60, (TOPS[1] - 300) * 0.7))
        now = tag(tab, of)
        assert ((now[0] + now[2]) / 2, now[1]) == (pytest.approx((moved[0] + moved[2]) / 2, abs=1.5), pytest.approx(moved[1], abs=1.5))
    measured(4)
    fresh = tag(tab, of)
    assert hides(tab, fresh) == 0
    press(tab, 2)
    assert measured(4) and tag(tab, of) == pytest.approx(fresh, abs=1.5)


@pytest.mark.parametrize('hebrew', [False, True])
def test_the_tag_is_closed_and_asked_for_again(open_page, hebrew):
    tab = open_page(hebrew=hebrew)
    says = (lambda text: TRANSLATIONS[text]) if hebrew else str
    again = tab.get_by_role('button', name=says('Show the number on the image'))
    press(tab, 1)
    label = seen(tab)['label']
    assert not again.is_visible() and not tab.locator('.line-measure-said').bounding_box()['height'] > 2
    tab.locator('.line-measure .image-tag').get_by_role('button', name=says('Hide the number on the image')).click()
    tab.wait_for_timeout(100)
    got = seen(tab)
    # the line stays marked, and what it measured is in the row, in sight
    assert (got['label'], got['said'], got['says'][0] if got['says'] else '') == (None, label, got['says'][0]) and ' cm' not in got['says'][0]
    assert tag(tab) is None and tab.locator('.line-measure-said').bounding_box()['height'] > 10 and again.is_visible()
    assert tab.evaluate("() => document.querySelector('.line-measure .is-line').getAttribute('d')")
    press(tab, 3)
    assert tag(tab) is None and seen(tab)['said'].split()[1] == '12.0'
    # so is a line that is drawn, but for the time it is drawn
    x, y = middle(tab)
    tab.mouse.move(x - 140, y)
    tab.mouse.down()
    tab.mouse.move(x, y)
    tab.mouse.move(x + 140, y)
    assert tag(tab, DRAWN) is not None
    tab.mouse.up()
    tab.wait_for_timeout(50)
    assert tag(tab, DRAWN) is None and shown(tab)['result'].startswith('10.0') and seen(tab)['said'] == ''
    # for good
    tab.reload()
    tell(tab, PAGE, SIZE)
    tab.click('[data-action="measure"]')
    tab.wait_for_function('() => window.wanted > 0')
    answer(tab, _lines())
    press(tab, 1)
    assert tag(tab) is None and seen(tab)['said'] == label
    again.click()
    tab.wait_for_timeout(100)
    assert tag(tab) is not None and seen(tab)['label'] == label and not again.is_visible()


def test_the_tag_of_a_line_out_of_sight_covers_nothing(open_page):
    tab = open_page()
    press(tab, 1)
    said = seen(tab)['said']
    tab.evaluate("() => { document.querySelector('.zoomable-image').style.transform = 'translate(0px, 900px) rotate(0deg) scale(2)'; }")
    tab.wait_for_timeout(500)
    assert tag(tab) is None and seen(tab)['said'] == said


def test_a_finger_drags_the_tag_and_closes_it(open_page):
    tab = open_page(phone=True)
    scale, (x, y) = 390 / 200, middle(tab)
    cdp = tab.context.new_cdp_session(tab)

    def touch(kind, *points):
        cdp.send('Input.dispatchTouchEvent', {'type': kind, 'touchPoints': [{'x': px, 'y': py, 'id': i} for i, (px, py) in enumerate(points)]})
    tab.touchscreen.tap(x, y + (TOPS[1] - 300) / 4 * scale)
    tab.wait_for_timeout(100)
    tab.add_style_tag(content='@media (max-width: 768px) { button { min-height: 44px; } }')         # the site's own rule
    label, box = seen(tab)['label'], tag(tab)
    assert box[0] >= 0 and box[2] <= 390 and tab.locator('.line-measure .image-tag button').bounding_box()['height'] < 20
    at = box[0] + 20, (box[1] + box[3]) / 2
    touch('touchStart', at)
    touch('touchMove', (at[0], at[1] + 30))
    touch('touchMove', (at[0], at[1] + 60))
    touch('touchEnd')
    tab.wait_for_timeout(100)
    moved = tag(tab)
    assert moved[1] == pytest.approx(box[1] + 60, abs=2) and seen(tab)['label'] == label
    # a second finger is a pinch: the tag is where it was, and the line stays
    at = moved[0] + 20, (moved[1] + moved[3]) / 2
    touch('touchStart', at)
    touch('touchMove', (at[0], at[1] - 30))
    touch('touchStart', (at[0], at[1] - 30), (at[0] + 90, at[1] + 40))
    touch('touchEnd')
    tab.wait_for_timeout(500)
    assert seen(tab)['label'] == label
    cross = tab.locator('.line-measure .image-tag button').bounding_box()
    tab.touchscreen.tap(cross['x'] + cross['width'] / 2, cross['y'] + cross['height'] / 2)
    tab.wait_for_timeout(100)
    assert tag(tab) is None and seen(tab)['said'] == label
