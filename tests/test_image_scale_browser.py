# -*- coding: utf-8 -*-
"""The scale bar and the measuring tool in a real browser, headless: Chromium through Python's
Playwright, skipped where it is missing. The page plays Browse's image card with the real viewer
(``manuscript_viewer.js``), the real script, styles and row (``web/components/image_scale.py``), and
images from a small server on this machine, which says whose each is as the website does
(``Server-Timing: page-image``).

* the bar is as long on the screen as its millimetres are on the image, at any zoom and rotation;
* no bar on an image the website did not vouch for, or of other proportions than the photograph's;
* a line's length is the image's, whatever the zoom, and its angle what is seen;
* without a scale the tool says so, and one set by hand is kept for that image alone;
* while it measures the viewer does not move; when it does not, nothing has changed for the viewer.
"""
from __future__ import annotations

import io
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pytest

from shared.genizah_translations import TRANSLATIONS
from shared.image_scale import PhotoSize
from web.components import image_scale

STATIC = Path(__file__).resolve().parents[1] / 'web' / 'static'
SIZE = PhotoSize(200.0, 150.0)          # the photograph: 20 cm by 15
PAGE = SimpleNamespace(sys_id='990000000010205171', volume_ie='IE1', p_num=1, total_pages=2, volume_suffix=1)
NEXT = SimpleNamespace(**{**vars(PAGE), 'p_num': 2})


def _picture(width: int, height: int) -> bytes:
    from PIL import Image
    out = io.BytesIO()
    Image.new('RGB', (width, height), (214, 196, 160)).save(out, 'PNG')
    return out.getvalue()


class _Site(BaseHTTPRequestHandler):
    """``/api/image?page=&said=&w=&h=``: an image of that size, said to be ``said``. ``/image``: one the
    script does not listen for, so that it waits its whole time for a record."""
    page = ''

    def do_GET(self):
        url = urlsplit(self.path)
        ask = {k: v[0] for k, v in parse_qs(url.query, keep_blank_values=True).items()}
        said = ask.get('said', 'own')
        if url.path in ('/api/image', '/image'):
            body, kind = _picture(int(ask.get('w', 800)), int(ask.get('h', 600))), 'image/png'
        elif url.path.startswith('/static/'):
            body, kind = (STATIC / url.path[len('/static/'):]).read_bytes(), 'text/javascript'
        else:
            body, kind = self.page.encode('utf-8'), 'text/html; charset=utf-8'
        self.send_response(200)
        self.send_header('Content-Type', kind)
        self.send_header('Content-Length', str(len(body)))
        if url.path == '/api/image' and said:
            self.send_header('Server-Timing', f'page-image;desc="{said}"')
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
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')
    contexts = []

    def _open(*, src='/api/image?page=1', page=PAGE, size=SIZE, phone=False, context=None, hebrew=False):
        monkeypatch.setattr(image_scale, 'tr', (lambda text: TRANSLATIONS.get(text, text)) if hebrew else str)
        _Site.page = f'''<!doctype html><html lang="{'he' if hebrew else 'en'}" dir="{'rtl' if hebrew else 'ltr'}"><head><meta charset="utf-8"><style>
            :root {{ --image-frame: #1c1c1c; --image-frame-raised: #2a2a2a; --image-frame-line: #444;
                     --text-on-image-frame: #fff; --text-on-image-frame-muted: #bbb; }}
            body {{ margin: 0; font: 14px sans-serif; background: #1c1c1c; color: #fff; }}
            .zoomable-image {{ max-width: 100%; max-height: 100%; object-fit: contain; }}</style>
            <script src="/static/manuscript_viewer.js"></script>{image_scale.head_html()}</head><body>
            <button class="q-btn" data-action="measure" onclick="({image_scale.TOGGLE_JS})()">Measure</button>
            {image_scale.row_html()}
            <div class="image-container" style="position:relative;overflow:hidden;height:420px"><div
              style="display:flex;align-items:center;justify-content:center;width:100%;height:100%">
              <img src="{src}" class="zoomable-image" {image_scale.image_attr(page)} draggable="false"
                   style="transform: translate(0px, 0px) rotate(0deg) scale(1)"></div></div>
            <span class="image-scale-credit is-fgp">FGP</span><span class="image-scale-credit is-hand">hand</span>
            <script>window.manuscriptViewer = createManuscriptViewer({{
              imageSelector: '.zoomable-image', containerSelector: '.image-container' }});
              window.manuscriptViewer.init();</script></body></html>'''
        if context is None:
            context = browser.new_context(viewport={'width': 390 if phone else 900, 'height': 700}, has_touch=phone)
            contexts.append(context)
        tab = context.new_page()
        tab.errors = []
        tab.on('pageerror', lambda e: tab.errors.append(str(e)))
        tab.goto(site)
        tell(tab, page, size)
        return tab

    yield _open
    for context in contexts:
        for tab in context.pages:
            assert getattr(tab, 'errors', []) == []
        context.close()


def tell(tab, page, size):
    tab.evaluate('(p) => window.imageScale.show(p)', image_scale.payload(page, size))
    tab.wait_for_timeout(500)       # the load's record, and the image's transition


def shown(tab) -> dict:
    return tab.evaluate('''() => {
        const seen = (s) => { const e = document.querySelector(s); return !!e && e.offsetParent !== null; };
        const bar = document.querySelector('.image-scale-bar'), rule = bar && bar.querySelector('i').getBoundingClientRect();
        const row = document.querySelector('.image-scale-row'), out = row.querySelector('output');
        return { bar: seen('.image-scale-bar') ? bar.querySelector('span').textContent : null,
                 px: rule ? rule.width : 0, label: bar && bar.getAttribute('aria-label'),
                 fgp: seen('.image-scale-credit.is-fgp'), hand: seen('.image-scale-credit.is-hand'),
                 row: seen('.image-scale-row') ? row.dataset.state : null,
                 says: [...row.querySelectorAll('p')].filter(p => p.offsetParent).map(p => p.textContent).join(' '),
                 result: out.textContent, pressed: document.querySelector('[data-action="measure"]').getAttribute('aria-pressed'),
                 transform: document.querySelector('img').style.transform }; }''')


def drag(tab, start, end):
    """A drag on the image's frame, from *start* to *end*: pixels from the middle of the image."""
    x, y = middle(tab)
    tab.mouse.move(x + start[0], y + start[1])
    tab.mouse.down()
    tab.mouse.move(x + (start[0] + end[0]) / 2, y + (start[1] + end[1]) / 2)
    tab.mouse.move(x + end[0], y + end[1])
    tab.mouse.up()


def middle(tab):
    box = tab.evaluate("() => { const b = document.querySelector('.image-container').getBoundingClientRect();"
                       " return [b.x + b.width / 2, b.y + b.height / 2]; }")
    return box


def change(tab, call):
    tab.evaluate(f'() => window.manuscriptViewer.{call}')
    tab.wait_for_timeout(500)


def mm(text):
    number, unit = text.split()
    return float(number) * (10 if unit == 'cm' else 1)


# The image is 800 x 600 in a frame 420 high: 560 x 420 on the screen, 2.8 pixels to the millimetre.

def test_quick_view_measures_and_returns_the_space_to_the_image(browser, site, monkeypatch):
    from web.pages import quick_view_bars, search_results

    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')
    monkeypatch.setattr(image_scale, 'tr', str)
    tag = search_results.quick_view_img_html('/api/image?page=1', PAGE.sys_id, 0, is_oxford=False, page=PAGE)
    _Site.page = f'''<!doctype html><html><head><meta charset="utf-8">
        <style>{(STATIC / 'common.css').read_text(encoding='utf-8')}
        .qv-image-card {{ display:flex; flex-direction:column; width:600px; }}
        .adv-image-container > div {{ height:100%; width:100%; display:flex; align-items:center; justify-content:center; }}</style>
        {quick_view_bars.viewer_head_html()}</head><body>
        <div class="qv-image-card qv-scale-12">
          <button data-action="measure" onclick="({image_scale.toggle_js('qv-scale-12')})()">Measure</button>
          <div>{image_scale.row_html(named=True)}</div>
          <div class="adv-image-container image-container" style="height:420px"><div>{tag}</div></div>
        </div></body></html>'''
    tab = browser.new_page()
    errors = []
    tab.on('pageerror', lambda exc: errors.append(str(exc)))
    try:
        tab.goto(site)
        tab.evaluate('(p) => window.imageScale.show(p)', {**image_scale.payload(PAGE, SIZE), 'root': 'qv-scale-12'})
        tab.locator('.image-scale-bar').wait_for(state='visible', timeout=5000)
        frame = tab.locator('.adv-image-container')
        button = tab.locator('[data-action="measure"]')
        y = frame.bounding_box()['y']
        box = button.bounding_box()
        gap = tab.locator('.qv-image-card').evaluate('e => parseFloat(getComputedStyle(e).rowGap)')
        assert y - (box['y'] + box['height']) == pytest.approx(gap, abs=1)
        button.click()
        assert shown(tab)['row'] == 'fgp'
        drag(tab, (-70, 0), (70, 0))
        assert shown(tab)['result'] == '5.0 cm · 0.0°'
        tab.locator('.image-scale-close').click()
        assert shown(tab)['row'] is None and frame.bounding_box()['y'] == y
        assert not errors
    finally:
        tab.close()


def test_the_bar_is_the_images_length_at_every_zoom_and_rotation(open_page):
    tab = open_page()
    at = shown(tab)
    assert (at['bar'], at['label']) == ('5 cm', 'Scale: 5 cm')
    assert at['px'] == pytest.approx(140, abs=0.5)
    assert (at['fgp'], at['hand'], at['row']) == (True, False, None)
    seen = {at['bar']}
    for zoom in (0.5, 1.5, 3, 8):
        for turn in (0, 90, -37):
            change(tab, f'update({zoom}, {turn})')
            at = shown(tab)
            assert at['px'] == pytest.approx(mm(at['bar']) * 2.8 * zoom, rel=0.01), (zoom, turn, at)
            seen.add(at['bar'])
    assert len(seen) >= 4, seen


def test_a_slow_page_does_not_leave_the_bar_behind(open_page):
    """The zoom moves the image over a moment that begins with the first frame, however late that is."""
    tab = open_page()
    tab.add_style_tag(content='.zoomable-image { transition: transform 0.1s ease-out; }')
    assert shown(tab)['px'] == pytest.approx(140, abs=0.5)
    tab.evaluate('''() => new Promise((done) => {
        const img = document.querySelector('.zoomable-image');
        new MutationObserver(() => setTimeout(() => {
            for (const from = performance.now(); performance.now() - from < 700;);
            setTimeout(done, 600);
        }, 0)).observe(img, { attributes: true });
        img.style.transform = 'translate(0px, 0px) rotate(0deg) scale(2)';
    })''')
    at = shown(tab)
    assert at['px'] == pytest.approx(mm(at['bar']) * 2.8 * 2, rel=0.01), at


def test_the_bar_follows_the_frame(open_page):
    tab = open_page()
    tab.evaluate("() => { document.querySelector('.image-container').style.height = '210px'; }")
    tab.wait_for_timeout(300)
    at = shown(tab)
    assert at['px'] == pytest.approx(mm(at['bar']) * 1.4, rel=0.01)


@pytest.mark.parametrize('src, bar', [
    ('/api/image?page=1&said=nli', True),                       # NLI's scan of the same page
    ('/api/image?page=1&w=600&h=800', True),                    # the photograph on its side
    ('/api/image?page=1&said=', False),                         # an image that stands in for the page's
    ('/api/image?page=1&w=800&h=560', False),                   # cropped: another photograph
])
def test_only_on_the_photograph_that_was_measured(open_page, src, bar):
    at = shown(open_page(src=src))
    assert bool(at['bar']) is bar
    assert at['fgp'] is bar


def test_an_image_on_its_side_is_as_wide_as_the_photograph_is_high(open_page):
    at = shown(open_page(src='/api/image?page=1&w=600&h=800'))
    assert at['px'] == pytest.approx(mm(at['bar']) * 315 / 150, rel=0.01)


def test_no_bar_without_a_size_or_for_another_page(open_page):
    tab = open_page(size=None)
    assert (shown(tab)['bar'], shown(tab)['fgp']) == (None, False)
    tell(tab, NEXT, SIZE)                     # the answer for a page that is not on the screen
    assert shown(tab)['bar'] is None


def test_another_image_in_its_place_loses_the_bar_until_it_is_known(open_page):
    tab = open_page()
    assert shown(tab)['bar']
    gone = tab.evaluate('''async () => {
        document.querySelector('img').src = '/api/image?page=9&said=';
        await new Promise(r => setTimeout(r, 0));
        return document.querySelector('.image-scale-bar').hidden || !document.querySelector('.image-scale-bar').isConnected; }''')
    tab.wait_for_timeout(600)
    assert gone and shown(tab)['bar'] is None
    # its full image after its preview: the same image
    tab.evaluate("() => { document.querySelector('img').src = '/api/image?page=1&w=1600&h=1200'; }")
    tab.wait_for_timeout(700)
    assert shown(tab)['bar'] == '5 cm'


def test_a_line_is_measured_on_the_image(open_page):
    tab = open_page()
    tab.click('[data-action="measure"]')
    at = shown(tab)
    assert (at['row'], at['pressed'], at['result']) == ('fgp', 'true', '')
    drag(tab, (-140, 0), (140, 0))
    assert shown(tab)['result'] == '10.0 cm · 0.0°'
    drag(tab, (-100, 100), (0, 0))            # up to the right; a new line
    assert shown(tab)['result'] == '5.1 cm · 45.0°'
    # The line is the image's: a zoom changes neither, a rotation the angle alone.
    change(tab, 'update(2, 0)')
    assert shown(tab)['result'] == '5.1 cm · 45.0°'
    change(tab, 'update(2, 45)')
    assert shown(tab)['result'] == '5.1 cm · 0.0°'
    assert tab.inner_text('.image-scale-length span') == '5.1 cm · 0.0°'


WHERE = """() => [document.querySelector('.image-container').getBoundingClientRect().top,
                  document.querySelector('.image-scale-row').offsetHeight]"""


@pytest.mark.parametrize('hebrew', [False, True])
@pytest.mark.parametrize('size', [SIZE, None])
def test_the_image_stays_where_it_is_as_the_result_comes(open_page, hebrew, size):
    """The first result wrapped to a second line of the row, and the image moved down under the pointer:
    a level line came out at 13.8 degrees. The row keeps the result's room, at any width of the pane."""
    tab = open_page(hebrew=hebrew, size=size)
    for window in (1280, 640):                # a wide window's row, and a phone's
        tab.set_viewport_size({'width': window, 'height': 800})
        tab.click('[data-action="measure"]')
        tab.wait_for_timeout(100)
        heights, moved = tab.evaluate("""([widest, longest]) => {
            const row = document.querySelector('.image-scale-row'), out = row.querySelector('output');
            const heights = new Set(), moved = [];
            for (let width = 300; width <= widest; width += 4) {
                row.style.width = width + 'px';
                out.textContent = '';
                const empty = row.offsetHeight;
                out.textContent = longest;
                if (row.offsetHeight !== empty) moved.push(width);
                heights.add(empty);
            }
            row.style.width = ''; out.textContent = '';
            return [heights.size, moved]; }""",
            [window, '45.0°' if size is None else f'388.8 {TRANSLATIONS["cm"] if hebrew else "cm"} · 45.0°'])
        assert moved == []
        assert heights > 1, 'no width in which the row wraps was tried'
        tab.click('.image-scale-close')


@pytest.mark.parametrize('hebrew', [False, True])
def test_a_level_line_is_level_from_the_first_drag(open_page, hebrew):
    tab = open_page(hebrew=hebrew)
    for width in (390, 520, 600, 680, 726, 1100):
        tab.set_viewport_size({'width': width, 'height': 800})
        tab.click('[data-action="measure"]')
        tab.wait_for_timeout(100)
        before = tab.evaluate(WHERE)
        drag(tab, (-90, 0), (90, 0))
        assert (tab.evaluate(WHERE), shown(tab)['result'].split(' · ')[1]) == (before, '0.0°'), width
        tab.click('.image-scale-close')


def test_the_image_stays_where_it_is_when_the_full_image_comes_during_a_drag(open_page):
    tab = open_page(src='/image?page=1')
    tab.click('[data-action="measure"]')
    assert shown(tab)['row'] == 'none'
    before, (x, y) = tab.evaluate(WHERE), middle(tab)
    tab.mouse.move(x - 140, y)
    tab.mouse.down()
    tab.mouse.move(x, y)
    tab.evaluate("() => { document.querySelector('img').src = '/image?page=1&w=1600&h=1200'; }")
    seen = set()
    for step in range(12):                    # for a while it is not known whose the new image is
        tab.mouse.move(x + 5 * step, y)
        seen.add((*tab.evaluate(WHERE), shown(tab)['row']))
        tab.wait_for_timeout(50)
    assert seen == {(*before, 'none')}
    tab.mouse.move(x + 140, y)
    tab.evaluate("() => { document.querySelector('.image-scale-row').dataset.state = 'wait'; }")
    tab.mouse.up()                            # what changed meanwhile is said once the drag is over
    assert (shown(tab)['row'], shown(tab)['result']) == ('none', '0.0°')


def test_an_end_of_the_line_can_be_moved(open_page):
    tab = open_page()
    tab.click('[data-action="measure"]')
    drag(tab, (-140, 0), (140, 0))
    drag(tab, (143, 2), (3, 2))               # takes hold of the right end
    assert shown(tab)['result'] == '5.0 cm · 0.0°'
    drag(tab, (-140, 0), (-280, 0))           # the left one
    assert shown(tab)['result'] == '10.0 cm · 0.0°'


def test_the_viewer_stays_where_it_is_while_measuring_and_moves_again_after(open_page):
    tab = open_page()
    change(tab, 'update(2, 0)')
    before = shown(tab)['transform']
    tab.click('[data-action="measure"]')
    drag(tab, (-100, 0), (100, 50))
    x, y = middle(tab)
    tab.mouse.dblclick(x, y)
    assert shown(tab)['transform'] == before
    tab.mouse.move(x, y)
    assert tab.evaluate("([x, y]) => !!document.elementFromPoint(x, y).closest('.image-tag')", [x, y])
    tab.mouse.wheel(0, -200)                  # the wheel still zooms, also over what is said on the image
    tab.wait_for_timeout(400)
    zoomed = shown(tab)['transform']
    assert zoomed != before
    tab.click('.image-scale-close')
    at = shown(tab)
    assert (at['row'], at['result'], at['pressed']) == (None, '', 'false')
    drag(tab, (0, 0), (60, 0))
    assert shown(tab)['transform'] != zoomed


def test_without_a_scale_the_tool_says_so_and_takes_one_by_hand(open_page):
    tab = open_page(size=None)
    tab.click('[data-action="measure"]')
    at = shown(tab)
    assert at['row'] == 'none' and 'not known' in at['says']
    drag(tab, (-100, 100), (0, 0))
    assert shown(tab)['result'] == '45.0°'

    tab.click('[data-scale-do="mark"]')
    assert shown(tab)['row'] == 'mark'
    assert tab.is_disabled('[data-scale-do="set"]')
    drag(tab, (-70, 0), (70, 0))
    assert tab.evaluate('() => document.activeElement.tagName') == 'INPUT'
    tab.keyboard.type('5,0')                  # a decimal comma
    tab.keyboard.press('Enter')
    tab.wait_for_timeout(200)
    at = shown(tab)
    assert (at['row'], at['result'], at['hand'], at['fgp']) == ('hand', '5.0 cm · 0.0°', True, False)
    assert at['px'] == pytest.approx(mm(at['bar']) * 2.8, rel=0.01)

    # Kept for this image, and for no other
    again = open_page(size=None, context=tab.context)
    assert shown(again)['bar'] == '5 cm'
    other = open_page(size=None, src='/api/image?page=2', context=tab.context)
    assert shown(other)['bar'] is None
    # a size that comes to be known is the one used
    known = open_page(context=tab.context)
    assert (shown(known)['fgp'], shown(known)['hand']) == (True, False)

    again.click('[data-action="measure"]')
    again.click('[data-scale-do="forget"]')
    again.wait_for_timeout(200)
    assert (shown(again)['bar'], shown(again)['row']) == (None, 'none')
    assert shown(open_page(size=None, context=tab.context))['bar'] is None


def test_a_scale_for_an_image_the_site_did_not_vouch_for_is_not_kept(open_page):
    src = '/api/image?page=1&said='
    tab = open_page(src=src)
    tab.click('[data-action="measure"]')
    tab.click('[data-scale-do="mark"]')
    drag(tab, (-70, 0), (70, 0))
    tab.keyboard.type('5')
    tab.click('[data-scale-do="set"]')
    tab.wait_for_timeout(200)
    assert shown(tab)['bar'] == '5 cm'
    assert shown(open_page(src=src, context=tab.context))['bar'] is None


def test_calibration_can_be_left(open_page):
    tab = open_page(size=None)
    tab.click('[data-action="measure"]')
    for leave in (lambda: tab.click('[data-scale-do="cancel"]'), lambda: tab.keyboard.press('Escape')):
        tab.click('[data-scale-do="mark"]')
        drag(tab, (-70, 0), (70, 0))
        leave()
        assert (shown(tab)['row'], shown(tab)['bar']) == ('none', None)


def test_a_finger_measures_and_two_do_not(open_page):
    tab = open_page(phone=True)
    tab.click('[data-action="measure"]')
    x, y = middle(tab)
    cdp = tab.context.new_cdp_session(tab)

    def touch(kind, *points):
        cdp.send('Input.dispatchTouchEvent', {'type': kind, 'touchPoints': [
            {'x': x + dx, 'y': y + dy, 'id': i} for i, (dx, dy) in enumerate(points)]})

    touch('touchStart', (-50, 0))
    touch('touchMove', (0, 0))
    touch('touchMove', (50, 0))
    touch('touchEnd')
    before = shown(tab)
    assert mm(before['result'].split(' · ')[0]) == pytest.approx(100 / (390 / 200), abs=1)
    touch('touchStart', (-60, 40))
    touch('touchMove', (-40, 40))
    touch('touchStart', (-40, 40), (40, 40))      # the second finger
    touch('touchMove', (-90, 40), (90, 40))
    touch('touchEnd')
    tab.wait_for_timeout(300)
    after = shown(tab)
    assert after['result'] == before['result'], 'a pinch draws no line'


def test_the_bar_and_the_line_are_not_printed(open_page):
    tab = open_page()
    tab.emulate_media(media='print')
    assert (shown(tab)['bar'], shown(tab)['fgp']) == (None, False)
