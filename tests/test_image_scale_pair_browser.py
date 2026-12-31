# -*- coding: utf-8 -*-
"""Several images with a scale on one page, and two of them at one scale: the Joins Lab's viewer and its
Compare, in a real browser, headless. The page plays Compare: the viewer's own head and image
(``web/components/anchor_viewer.py``), the script, the rows and the strip (``web/components/image_scale.py``)
and the site's stylesheet; the images are from test_image_scale_browser.py's small server.

* two images whose sizes are known are drawn at one scale, both whole; a zoom of one is a zoom of both, and a
  drag is its own;
* the switch parts them; another page or another candidate finds the scale anew;
* where a size is not known the image says so, and a scale set by hand turns the pair on;
* what belongs to one image (its bar, its row, its line) is not another's;
* a switch draws the lines of writing on to the edge of each image, and they go with it; where they are not
  known the image says so;
* free rotation turns one image, at once and about the middle of what is seen; the pair keeps its scale, and the
  lines and the bar follow;
* ``scaleOf`` gives the millimetres an image's width covers, and who said so.
"""
from __future__ import annotations

import math
from types import SimpleNamespace

import pytest

from shared.genizah_translations import TRANSLATIONS
from shared.image_scale import PhotoSize
from tests.test_image_scale_browser import _Site, browser, mm, site  # noqa: F401  (two of them fixtures)
from web.components import anchor_viewer, image_scale, line_guides, line_spacing

ONE, TWO, ALONE = 'avc901', 'avc902', 'avc903'
#: The photographs, 800 x 600 pixels each: 20 cm by 15, and one half as wide.
LARGE, SMALL = PhotoSize(200.0, 150.0), PhotoSize(100.0, 75.0)


def _page(name, p_num=1):
    return SimpleNamespace(sys_id=f'9900000000{name[3:]}0205171', volume_ie='IE1', p_num=p_num, total_pages=2, volume_suffix=1)


def _img(name, p_num, src):
    viewer = anchor_viewer.AnchorViewer.__new__(anchor_viewer.AnchorViewer)
    viewer._viewer_id, viewer._rotation, viewer._zoom, viewer._scale_page = name, 0, 1.0, _page(name, p_num)
    return viewer._build_img_html(src)


def _viewer(name, src, height='40vh'):
    return f'''<div class="anchor-viewer-container {name}"><div class="anchor-image-pane">
      <div class="image-container relative" style="max-height:{height};min-height:0"><div>{_img(name, 1, src)}</div></div>
      {image_scale.row_html(named=True)}
      <div class="anchor-controls-bar"><span class="zoom-level-label">100%</span>
        <button data-action="measure" onclick="({image_scale.toggle_js(name)})()">Measure</button></div></div></div>'''


@pytest.fixture
def open_pair(browser, site, monkeypatch):  # noqa: F811
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', '1')
    monkeypatch.setenv('WORD_POSITIONS_ENABLED', '1')
    monkeypatch.setattr(line_guides, 'get_word_positions_service', lambda: SimpleNamespace(is_available=lambda: True))
    contexts = []

    def _open(one=LARGE, two=SMALL, *, src_one='/api/image?page=1', src_two='/api/image?page=2', phone=False, hebrew=False,
              src_alone='/api/image?page=3', context=None):
        for module in (image_scale, line_guides):
            monkeypatch.setattr(module, 'tr', (lambda text: TRANSLATIONS.get(text, text)) if hebrew else str)
        _Site.page = f'''<!doctype html><html lang="{'he' if hebrew else 'en'}" dir="{'rtl' if hebrew else 'ltr'}"><head><meta charset="utf-8">
          <meta name="viewport" content="width=device-width"><style>{(_Site_css())}
            * {{ box-sizing: border-box; }} body {{ margin: 0; font: 14px sans-serif; }}</style>
          {image_scale.head_html()}{line_guides.head_html()}{anchor_viewer._VIEWER_HEAD}</head><body>
          <div id="compare" {image_scale.PAIR_ATTR} style="height:100vh;display:flex;flex-direction:column">
            <div class="compare-header"><button class="q-btn compare-same-scale" data-scale-do="same">=</button>
              <button class="q-btn compare-extend-lines" data-scale-do="guides">=</button></div>
            <div class="compare-scale">{image_scale.pair_html(line_guides.switch_html())}</div>
            <div class="compare-panes" style="display:flex;flex-wrap:wrap;align-items:flex-start">
              <div class="nicegui-column" style="flex:1 1 0%">{_viewer(ONE, src_one)}</div>
              <div class="nicegui-column" style="flex:1 1 0%" id="two">{_viewer(TWO, src_two)}</div></div></div>
          <div class="jl-frag" style="width:380px"><button data-testid="joins-tab-image"></button>{_viewer(ALONE, src_alone, '300px')}</div>
          <script>window.sent = []; window.emitEvent = (name, said) => window.sent.push([name, said]);</script></body></html>'''
        if context is None:
            context = browser.new_context(viewport={'width': 390, 'height': 844} if phone else {'width': 1280, 'height': 800})
            contexts.append(context)
        tab = context.new_page()
        tab.errors = []
        tab.on('pageerror', lambda e: tab.errors.append(str(e)))
        tab.goto(site)
        tell(tab, ONE, one)
        tell(tab, TWO, two)
        _still(tab, 700)
        return tab

    yield _open
    for context in contexts:
        for tab in context.pages:
            assert getattr(tab, 'errors', []) == []
        context.close()


def _Site_css():
    from tests.test_image_scale_browser import STATIC
    return (STATIC / 'common.css').read_text(encoding='utf-8')


def _still(tab, wait):
    """The page's own waits are over (*wait* ms), every image has answered, and nothing has moved for ten frames: a
    busy computer draws late."""
    tab.wait_for_timeout(wait)
    tab.evaluate("""() => new Promise((done) => { let before = '', same = 0, left = 600;
        const next = () => { const images = [...document.images];
            const now = JSON.stringify(images.map((i) => { const b = i.getBoundingClientRect(); return [i.complete, b.x, b.y, b.width]; }));
            same = now === before && images.every((i) => i.complete) ? same + 1 : 0; before = now;
            if (same >= 10 || !left--) done(); else requestAnimationFrame(next); }; next(); })""")


def tell(tab, name, size, p_num=1):
    tab.evaluate('(p) => window.imageScale.show(p)', {**image_scale.payload(_page(name, p_num), size), 'root': name})


def turn(tab, name, size, p_num, src):
    """The viewer goes to another page: its skeleton, then the new image, then what is known of it."""
    tab.evaluate('''([name, html]) => { const frame = document.querySelector('.' + name + ' .image-container');
        frame.firstElementChild.remove(); frame.insertAdjacentHTML('afterbegin', '<div class="anchor-viewer-skeleton"></div>');
        setTimeout(() => { frame.firstElementChild.remove(); frame.insertAdjacentHTML('afterbegin', '<div>' + html + '</div>'); }, 60); }''',
                 [name, _img(name, p_num, src)])
    _still(tab, 150)
    if src:
        tell(tab, name, size, p_num)
    _still(tab, 700)


def at(tab, name) -> dict:
    """The image of *name* as it is on the screen: its width there, its pixels to the millimetre, its bar."""
    return tab.evaluate('''(name) => { const root = document.querySelector('.' + name), img = root.querySelector('img');
        const box = img.getBoundingClientRect(), frame = root.querySelector('.image-container').getBoundingClientRect();
        const seen = (e) => !!e && e.offsetParent !== null, bar = root.querySelector('.image-scale-bar');
        const known = window.imageScale.scaleOf(img), ask = root.querySelector('.image-scale-ask');
        return { width: box.width, known, per: known ? box.width / known.mm : null,
                 whole: box.left >= frame.left - 2 && box.right <= frame.right + 2 && box.top >= frame.top - 2 && box.bottom <= frame.bottom + 2,
                 fills: Math.max(box.width / frame.width, box.height / frame.height),
                 middle: [box.x + box.width / 2 - frame.x - frame.width / 2, box.y + box.height / 2 - frame.y - frame.height / 2],
                 bar: seen(bar) ? bar.querySelector('span').textContent : null, credit: seen(bar) ? bar.querySelector('small').textContent : null,
                 ask: seen(ask) ? [ask.children[0], ask.children[1]].map((e) => e.innerText).join(' ').replace(/\\s+/g, ' ') : null, row: seen(root.querySelector('.image-scale-row')),
                 label: root.querySelector('.zoom-level-label').textContent,
                 result: root.querySelector('output').textContent }; }''', name)


def pair(tab) -> dict:
    return tab.evaluate('''() => { const root = document.getElementById('compare'), strip = root.querySelector('.image-scale-pair');
        const seen = (e) => !!e && e.offsetParent !== null, bar = strip.querySelector('.image-scale-bar');
        const buttons = [...root.querySelectorAll('[data-scale-do="same"]')], shown = buttons.filter(seen);
        return { on: shown.map(b => b.getAttribute('aria-pressed')), can: shown.map(b => !b.disabled),
                 bar: seen(bar) ? bar.querySelector('span').textContent : null, px: bar.querySelector('i').getBoundingClientRect().width,
                 credit: [...strip.querySelectorAll('.is-fgp, .is-hand')].filter(seen).map(e => e.textContent).join() }; }''')


def zoom(tab, name, call):
    tab.evaluate(f"() => window.__msViewers['{name}'].{call}")
    _still(tab, 500)


def drag_half(tab, name):
    """A level line over half the image's width."""
    box = tab.locator(f'.{name} img').bounding_box()
    y = box['y'] + box['height'] / 2
    tab.mouse.move(box['x'] + box['width'] * 0.25, y)
    tab.mouse.down()
    tab.mouse.move(box['x'] + box['width'] * 0.75, y, steps=3)
    tab.mouse.up()


def same_scale(tab):
    one, two = at(tab, ONE), at(tab, TWO)
    assert one['per'] == pytest.approx(two['per'], rel=0.005), (one, two)
    return one, two


def test_both_are_drawn_at_one_scale_and_whole(open_pair):
    tab = open_pair()
    one, two = same_scale(tab)
    assert one['width'] == pytest.approx(2 * two['width'], rel=0.005)
    assert one['whole'] and two['whole']
    assert one['fills'] == pytest.approx(1, abs=0.02), 'the one that needs the greater reduction fills its frame'
    now = pair(tab)
    assert (now['on'], now['can'], now['credit']) == (['true'], [True], 'Scale: FGP measurements')
    assert now['px'] == pytest.approx(mm(now['bar']) * one['per'], rel=0.01)
    assert (one['bar'], two['bar']) == (None, None), 'one bar for both'


def test_a_zoom_of_one_is_a_zoom_of_both_and_a_drag_is_its_own(open_pair):
    tab = open_pair()
    before, _ = same_scale(tab)
    zoom(tab, TWO, 'zoomIn()')
    one, two = same_scale(tab)
    assert one['per'] == pytest.approx(1.5 * before['per'], rel=0.005)
    box = tab.locator(f'.{ONE} .image-container').bounding_box()
    tab.mouse.move(box['x'] + box['width'] / 2, box['y'] + box['height'] / 2)
    tab.mouse.wheel(0, -300)
    _still(tab, 500)
    wheeled, _ = same_scale(tab)
    assert wheeled['per'] > one['per']
    assert wheeled['label'] == f"{round(tab.evaluate('() => window.__msViewers.%s.state.scale' % ONE) * 100)}%"
    still = at(tab, TWO)['middle']
    tab.mouse.down()
    tab.mouse.move(box['x'] + box['width'] / 2 + 40, box['y'] + box['height'] / 2 + 10, steps=4)
    tab.mouse.up()
    _still(tab, 400)
    assert at(tab, ONE)['middle'][0] == pytest.approx(wheeled['middle'][0] + 40, abs=1.5)
    assert at(tab, TWO)['middle'] == still
    same_scale(tab)


def test_reset_shows_both_whole_again(open_pair):
    tab = open_pair()
    first, _ = same_scale(tab)
    zoom(tab, ONE, 'zoomBy(4)')
    tab.evaluate(f"() => {{ window.__msViewers['{TWO}'].reset(); window.imageScale.reset('{TWO}'); }}")
    _still(tab, 500)
    one, two = same_scale(tab)
    assert one['per'] == pytest.approx(first['per'], rel=0.005) and one['whole'] and two['whole']
    assert tab.evaluate(f"() => window.imageScale.reset('{ALONE}')") is False


def test_a_rotated_leaf_still_fits(open_pair):
    tab = open_pair()
    before, _ = same_scale(tab)
    zoom(tab, ONE, 'setRotation(90)')
    one, two = at(tab, ONE), at(tab, TWO)
    assert one['whole'] and two['whole']
    # on its side, the 200 mm stand upright: the image's width on the screen is its 150 mm
    assert one['width'] / 150 == pytest.approx(two['per'], rel=0.005)
    assert two['per'] < before['per']


def tilt(tab, name, angle):
    """What the rotation slider sends as it moves."""
    tab.evaluate('([name, angle]) => window.__msTurn(name, angle)', [name, angle])


def turned(tab, name) -> tuple:
    """The angle on the screen, the viewer's own, and the scale."""
    return tuple(tab.evaluate('''(name) => { const viewer = window.__msViewers[name], m = new DOMMatrix(getComputedStyle(viewer.el).transform);
        return [Math.atan2(m.b, m.a) * 180 / Math.PI, viewer.state.rotation, Math.hypot(m.a, m.b)]; }''', name))


def test_the_slider_turns_one_image_at_once_and_no_size(open_pair):
    tab = open_pair()
    tab.add_style_tag(content='.zoomable-image { transition: transform 0.2s ease-out; }')
    before, other = turned(tab, ONE), at(tab, TWO)
    assert before[:2] == (0, 0)
    for angle in (0.5, -2.5, 30.5):
        tilt(tab, ONE, angle)
        assert turned(tab, ONE) == pytest.approx((angle, angle, before[2]), abs=0.001), 'with the slider, not after it'
    _still(tab, 500)
    assert turned(tab, ONE) == pytest.approx((30.5, 30.5, before[2]), abs=0.001), 'nor does the pair fit it anew'
    assert at(tab, TWO) == other, 'the other image is its own'
    assert tab.evaluate(f"() => window.__msViewers['{ONE}'].el.style.transition") == '', 'the buttons\' steps glide as before'


def test_the_slider_goes_the_shorter_way(open_pair):
    """After the 90° buttons went round: the slider's -170 is 190 there."""
    tab = open_pair()
    zoom(tab, ONE, 'setRotation(180)')
    tilt(tab, ONE, -170)
    assert turned(tab, ONE)[1] == 190
    zoom(tab, ONE, 'setRotation(-360)')
    tilt(tab, ONE, 2.5)
    assert turned(tab, ONE)[1] == -357.5


def test_what_is_in_the_middle_stays_there_as_the_image_turns(open_pair):
    tab = open_pair()
    zoom(tab, ONE, 'zoomBy(3)')
    box = tab.locator(f'.{ONE} .image-container').bounding_box()
    tab.mouse.move(box['x'] + 200, box['y'] + 100)
    tab.mouse.down()
    tab.mouse.move(box['x'] + 330, box['y'] + 160, steps=4)
    tab.mouse.up()
    _still(tab, 400)
    seen = '''(name) => { const el = window.__msViewers[name].el, m = new DOMMatrix(getComputedStyle(el).transform).inverse(),
        box = el.getBoundingClientRect(), frame = el.closest('.image-container').getBoundingClientRect();
        const x = frame.x + frame.width / 2 - box.x - box.width / 2, y = frame.y + frame.height / 2 - box.y - box.height / 2;
        return [m.a * x + m.c * y, m.b * x + m.d * y]; }'''
    before = tab.evaluate(seen, ONE)
    assert max(map(abs, before)) > 20, 'the image was moved'
    for angle in (10, 25.5, -40):
        tilt(tab, ONE, angle)
    _still(tab, 400)
    assert tab.evaluate(seen, ONE) == pytest.approx(before, abs=0.6)


def test_the_lines_and_the_bar_follow_the_slider(open_pair):
    tab = open_pair()
    writing(tab, ONE)
    tab.click('.is-guides')
    _still(tab, 100)
    bar = pair(tab)['px']
    for angle in (4.5, -12):
        tilt(tab, ONE, angle)
        tab.wait_for_timeout(60)
        (begin, end), *_ = guides(tab, ONE)['lines']
        assert math.degrees(math.atan2(end[1] - begin[1], end[0] - begin[0])) == pytest.approx(angle, abs=0.5)
    _still(tab, 400)
    assert pair(tab)['px'] == pytest.approx(bar, rel=0.005)


def test_the_switch_parts_them_and_joins_them_again(open_pair):
    tab = open_pair()
    first, _ = same_scale(tab)
    tab.click('.image-scale-same')
    _still(tab, 500)
    one, two = at(tab, ONE), at(tab, TWO)
    assert pair(tab)['on'] == ['false'] and pair(tab)['bar'] is None
    assert two['width'] == pytest.approx(one['width'], rel=0.005), 'each as it is without the other'
    assert one['bar'] and two['bar'], 'and each with its own bar'
    assert two['credit'] == 'Scale: FGP measurements'
    zoom(tab, ONE, 'zoomIn()')
    assert at(tab, TWO)['width'] == pytest.approx(two['width'], rel=0.005)
    tab.click('.image-scale-same')
    _still(tab, 500)
    again, _ = same_scale(tab)
    assert again['per'] == pytest.approx(first['per'], rel=0.005)


def test_another_page_finds_the_scale_anew(open_pair):
    tab = open_pair()
    zoom(tab, ONE, 'zoomIn()')
    turn(tab, TWO, PhotoSize(400.0, 300.0), 2, '/api/image?page=4')
    one, two = same_scale(tab)
    assert two['known'] == {'mm': pytest.approx(400), 'by': 'fgp'}
    assert one['whole'] and two['whole'] and two['fills'] == pytest.approx(1, abs=0.02)


def test_a_page_of_unknown_size_leaves_the_other_as_it_is_alone(open_pair):
    tab = open_pair(two=PhotoSize(400.0, 300.0))
    assert at(tab, ONE)['fills'] < 0.6
    turn(tab, TWO, None, 2, '/api/image?page=5')
    one, two = at(tab, ONE), at(tab, TWO)
    assert one['label'] == '100%' and one['bar']
    assert two['known'] is None and two['bar'] is None
    assert two['ask'] == 'The scale of this photograph is not known. Set the scale by hand'
    assert (pair(tab)['on'], pair(tab)['can'], pair(tab)['credit']) == (['false'], [False], '')
    zoom(tab, ONE, 'zoomIn()')
    assert at(tab, TWO)['width'] == pytest.approx(two['width'], rel=0.005), 'the zoom is separate'
    turn(tab, TWO, SMALL, 1, '/api/image?page=2')
    same_scale(tab)


def test_a_page_with_no_image_leaves_the_other_as_it_is_alone(open_pair):
    tab = open_pair(two=PhotoSize(400.0, 300.0))
    tab.evaluate(f"() => {{ document.querySelector('.{TWO} img').remove(); }}")
    tab.evaluate('(p) => window.imageScale.show(p)', {'page': None, 'root': TWO})
    _still(tab, 500)
    assert at(tab, ONE)['label'] == '100%'
    assert tab.locator(f'.{TWO} .image-scale').count() == 0


@pytest.mark.parametrize('hebrew', [False, True])
def test_a_scale_by_hand_turns_the_pair_on(open_pair, hebrew):
    tab = open_pair(two=None, hebrew=hebrew)
    tab.click(f'.{TWO} .image-scale-ask button')
    assert at(tab, TWO)['row'] and not at(tab, ONE)['row']
    assert at(tab, TWO)['ask'] is None
    drag_half(tab, TWO)
    tab.keyboard.type('5')                    # half the image: 5 cm
    tab.keyboard.press('Enter')
    _still(tab, 600)
    one, two = same_scale(tab)
    assert two['known'] == {'mm': pytest.approx(100, rel=0.01), 'by': 'hand'}
    assert not two['row'], 'the tool closes once it has done what it was opened for'
    now = pair(tab)
    assert now['on'] == ['true'] and now['credit'] == ('קנה מידה: כיול ידני' if hebrew else 'Scale: set by hand')


def test_a_scale_by_hand_turns_the_switch_on_that_was_off(open_pair):
    tab = open_pair()
    tab.click('.image-scale-same')
    turn(tab, TWO, None, 2, '/api/image?page=6')
    tab.click(f'.{TWO} .image-scale-ask button')
    drag_half(tab, TWO)
    tab.keyboard.type('4')
    tab.keyboard.press('Enter')
    _still(tab, 600)
    assert pair(tab)['on'] == ['true']
    same_scale(tab)


def test_a_scale_by_hand_reaches_the_same_photograph_in_another_viewer(open_pair):
    """The lab's own image is Compare's first, in another size: what is set or removed there holds here at once."""
    tab = open_pair(one=None, src_alone='/api/image?page=1&w=400&h=300')
    tell(tab, ALONE, None)
    _still(tab, 600)
    assert at(tab, ALONE)['known'] is None
    tab.click(f'.{ONE} .image-scale-ask button')
    drag_half(tab, ONE)
    tab.keyboard.type('5')
    tab.keyboard.press('Enter')
    _still(tab, 300)
    known = {'mm': pytest.approx(100, rel=0.01), 'by': 'hand'}
    assert (at(tab, ONE)['known'], at(tab, ALONE)['known']) == (known, known)
    assert at(tab, ALONE)['credit'] == 'Scale: set by hand'
    assert at(tab, TWO)['known'] == {'mm': 100, 'by': 'fgp'}, 'another photograph'
    tab.click(f'.{ONE} [data-action="measure"]')
    tab.click(f'.{ONE} [data-scale-do="forget"]')
    _still(tab, 300)
    assert (at(tab, ONE)['known'], at(tab, ALONE)['known']) == (None, None)


def _lines_down(tab, name, share=0.5):
    """A line straight down over that share of the image's height."""
    box = tab.locator(f'.{name} img').bounding_box()
    x = box['x'] + box['width'] / 2
    tab.mouse.move(x, box['y'] + box['height'] * 0.25)
    tab.mouse.down()
    tab.mouse.move(x, box['y'] + box['height'] * (0.25 + share), steps=3)
    tab.mouse.up()


def _row(tab, name) -> str:
    return ' '.join(tab.locator(f'.{name} .image-scale-row').inner_text().split())


@pytest.mark.parametrize('phone', [False, True])
def test_the_reader_measures_the_line_spacing_of_the_fragment(open_pair, phone):
    tab = open_pair(phone=phone)
    tell(tab, ALONE, LARGE)
    _still(tab, 600)
    tab.evaluate(line_spacing._MEASURE_JS)
    _still(tab, 700)
    assert 'Number of gaps' in _row(tab, ALONE) and 'Length in cm' not in _row(tab, ALONE)
    assert [at(tab, name)['row'] for name in (ONE, TWO)] == [False, False], "the fragment's own image only"
    sum_up = tab.locator(f'.{ALONE} [data-scale-do="lines"]')
    assert sum_up.is_disabled()
    _lines_down(tab, ALONE)                    # half of 150 mm
    tab.keyboard.type('1')
    assert sum_up.is_disabled(), 'one gap alone may be a third off'
    tab.keyboard.type('0')
    assert at(tab, ALONE)['result'] == '7.5 mm'
    tab.keyboard.press('Enter')
    [[name, said]] = tab.evaluate('window.sent')
    assert (name, said['page'], said['mm']) == ('line_spacing', image_scale.page_key(_page(ALONE)), pytest.approx(7.5, rel=0.01))
    assert not at(tab, ALONE)['row']
    assert at(tab, ALONE)['known'] == {'mm': 200, 'by': 'fgp'}, 'the scale is as it was'


def test_with_no_scale_known_it_is_set_first(open_pair):
    tab = open_pair()
    tell(tab, ALONE, None)
    _still(tab, 600)
    tab.evaluate(line_spacing._MEASURE_JS)
    _still(tab, 700)
    assert 'Length in cm' in _row(tab, ALONE) and 'Number of gaps' not in _row(tab, ALONE)
    drag_half(tab, ALONE)
    tab.keyboard.type('5')                     # half the image: 5 cm, so it is 100 mm by 75
    tab.keyboard.press('Enter')
    _still(tab, 200)
    assert 'Number of gaps' in _row(tab, ALONE) and at(tab, ALONE)['result'] == ''
    assert tab.evaluate('window.sent') == []
    _lines_down(tab, ALONE)
    tab.keyboard.type('5')
    tab.click(f'.{ALONE} [data-scale-do="lines"]')
    assert tab.evaluate('window.sent')[0][1]['mm'] == pytest.approx(7.5, rel=0.01)


def test_the_measuring_of_lines_can_be_left(open_pair):
    tab = open_pair()
    tell(tab, ALONE, LARGE)
    _still(tab, 600)
    tab.evaluate(line_spacing._MEASURE_JS)
    _still(tab, 500)
    tab.click(f'.{ALONE} .image-scale-close')
    assert not at(tab, ALONE)['row']
    tab.click(f'.{ALONE} [data-action="measure"]')
    _lines_down(tab, ALONE)
    assert at(tab, ALONE)['result'] == '7.5 cm · 90.0°', 'the ordinary measurement again'
    assert tab.evaluate('window.sent') == []


def test_what_is_measured_on_one_image_is_not_on_another(open_pair):
    tab = open_pair()
    tell(tab, ALONE, LARGE)
    _still(tab, 600)
    tab.click(f'.{ONE} [data-action="measure"]')
    drag_half(tab, ONE)
    assert at(tab, ONE)['result'] == '10.0 cm · 0.0°'
    for other in (TWO, ALONE):
        assert (at(tab, other)['row'], at(tab, other)['result']) == (False, '')
        assert tab.evaluate(f"() => getComputedStyle(document.querySelector('.{other} img')).cursor") != 'crosshair'
    same_scale(tab)
    # the image that stands alone has a bar of its own, and says whose the scale is
    assert (at(tab, ALONE)['bar'], at(tab, ALONE)['credit']) == ('5 cm', 'Scale: FGP measurements')
    tab.click(f'.{ONE} .image-scale-close')
    assert not at(tab, ONE)['row']


def test_a_scrap_beside_a_large_leaf(open_pair):
    """The scrap goes far below a quarter of its frame, where a viewer alone would stop."""
    tab = open_pair(one=PhotoSize(600.0, 450.0), two=PhotoSize(60.0, 45.0))
    one, two = same_scale(tab)
    assert one['whole'] and two['width'] == pytest.approx(one['width'] / 10, rel=0.01)
    zoom(tab, ONE, 'zoomIn()')
    same_scale(tab)


def test_on_a_phone_the_images_keep_their_room(open_pair):
    tab = open_pair(phone=True)
    one, two = same_scale(tab)
    assert not tab.locator('.image-scale-pair').is_visible(), 'the strip would take the images\' room'
    assert (pair(tab)['on'], pair(tab)['can']) == (['true'], [True]), 'its switch is in the head'
    assert one['bar'] and one['credit'] == two['credit'] == 'Scale: FGP measurements'
    tab.click('.compare-same-scale')
    _still(tab, 500)
    assert at(tab, ONE)['width'] == pytest.approx(at(tab, TWO)['width'], rel=0.005)


def test_the_window_can_change_its_size(open_pair):
    tab = open_pair()
    tab.set_viewport_size({'width': 900, 'height': 500})
    _still(tab, 600)
    one, two = same_scale(tab)
    assert one['whole'] and one['fills'] == pytest.approx(1, abs=0.02)


def test_scale_of_gives_the_image_its_millimetres(open_pair):
    tab = open_pair(two=None)
    assert at(tab, ONE)['known'] == {'mm': pytest.approx(200), 'by': 'fgp'}
    assert at(tab, TWO)['known'] is None
    assert tab.evaluate('() => [window.imageScale.scaleOf(null), window.imageScale.scaleOf(document.createElement("img"))]') == [None, None]


# ---- the lines of writing, drawn on to the edge ----

def writing(tab, name, *, p_num=1, whose='own', aspect=4 / 3, lines=(0.2, 0.3)):
    """What the website sends of the lines on the image of *name*: level ones, from 0.2 to 0.8 of its width."""
    ends = [e for y in lines for e in ([8000, round(y * 10000), 10000, 0], [2000, round(y * 10000), -10000, 0])]
    images = {'nli': {'aspect': aspect, 'boxes': [], 'ends': ends}} if lines else {}
    tab.evaluate('(p) => window.imageScale.writing(p)',
                 {'root': name, 'page': image_scale.page_key(_page(name, p_num)), 'from': 'nli' if whose == 'own' else whose, 'images': images})
    _still(tab, 500)


def guides(tab, name) -> dict:
    """The guides of *name*: each line's beginning and end, and what the image says instead; from the
    middle of its frame, as ``at``'s ``middle``."""
    return tab.evaluate('''(name) => { const over = document.querySelector('.' + name + ' .image-scale'), frame = over.getBoundingClientRect();
        const svg = over.querySelector('.image-scale-guides'), note = over.querySelector('.image-scale-note');
        const d = getComputedStyle(svg).display === 'none' ? '' : svg.querySelector('.is-line').getAttribute('d') || '';
        return { lines: d.split('M').slice(1).map(l => l.split('L').map(p => { const [x, y] = p.split(' ').map(Number); return [x - frame.width / 2, y - frame.height / 2]; })),
                 half: frame.width / 2, note: note.offsetParent ? note.firstChild.textContent : null }; }''', name)


def test_the_lines_are_drawn_on_to_the_edge_when_the_reader_asks(open_pair):
    tab = open_pair()
    writing(tab, ONE)
    writing(tab, TWO)
    assert (guides(tab, ONE)['lines'], guides(tab, ONE)['note']) == ([], None), 'off at first'
    tab.click('.is-guides')
    _still(tab, 100)
    assert tab.locator('.is-guides').get_attribute('aria-pressed') == 'true'
    for name in (ONE, TWO):
        got = guides(tab, name)
        begins = [begin for begin, _ in got['lines']]
        shown = at(tab, name)
        left = shown['middle'][0] - shown['width'] / 2
        assert [x for x, _ in begins] == pytest.approx([left + shown['width'] * share for share in (0.8, 0.2, 0.8, 0.2)], abs=1.5)
        assert begins[2][1] - begins[0][1] == pytest.approx(shown['width'] * 0.1, abs=1)
        assert got['lines'][0][1][0] >= got['half'] and got['lines'][1][1][0] <= -got['half']
        assert got['note'] is None
    tab.click('.is-guides')
    _still(tab, 100)
    assert guides(tab, ONE)['lines'] == guides(tab, TWO)['lines'] == []


def test_what_is_said_on_the_images_can_be_closed(open_pair):
    tab = open_pair(one=None, two=None)
    writing(tab, ONE, lines=())
    writing(tab, TWO, lines=())
    tab.click('.is-guides')
    _still(tab, 100)
    assert all(at(tab, name)['ask'] and guides(tab, name)['note'] for name in (ONE, TWO))
    assert tab.locator(f'.{ONE} .image-scale-ask .image-scale-shut').get_attribute('aria-label') == 'Close'
    tab.click(f'.{ONE} .image-scale-ask .image-scale-shut')
    assert [at(tab, name)['ask'] for name in (ONE, TWO)] == [None, None], 'once for both'
    assert guides(tab, ONE)['note'] and not at(tab, ONE)['row']
    tab.click(f'.{TWO} .image-scale-note .image-scale-shut')
    assert [guides(tab, name)['note'] for name in (ONE, TWO)] == [None, None]
    turn(tab, TWO, None, 2, '/api/image?page=6')
    writing(tab, TWO, p_num=2, lines=())
    assert (at(tab, TWO)['ask'], guides(tab, TWO)['note']) == (None, None), 'nor on the next image'
    for _ in range(2):
        tab.click('.is-guides')
        _still(tab, 100)
    assert guides(tab, ONE)['note'], 'asked for again'


def test_it_is_closed_while_the_reader_measures_too(open_pair):
    tab = open_pair()
    writing(tab, ONE, lines=())
    writing(tab, TWO, lines=())
    tab.click('.is-guides')
    tab.click(f'.{ONE} [data-action="measure"]')
    tab.click(f'.{ONE} .image-scale-note .image-scale-shut')
    assert guides(tab, ONE)['note'] is None


def test_the_lines_pass_under_the_bar_and_the_words(open_pair):
    """What is painted later lies above: nothing said on the image is struck through."""
    tab = open_pair()
    writing(tab, ONE)
    tab.click('.is-guides')
    _still(tab, 100)
    assert len(guides(tab, ONE)['lines']) == 4
    painted = tab.evaluate("""(name) => [...document.querySelector('.' + name + ' .image-scale').children].map((el) => {
        const css = getComputedStyle(el);
        return [el.getAttribute('class').split(' ')[0], css.position, css.zIndex];
    })""", ONE)
    assert [css for _, *css in painted] == [['absolute', 'auto']] * len(painted), 'their order in the page decides'
    names = [name for name, *_ in painted]
    assert names[0] == 'image-scale-guides'
    assert {'image-scale-tool', 'image-scale-length', 'image-scale-bar', 'image-scale-ask', 'image-scale-note'} == set(names[1:])


def test_the_lines_go_with_the_image_until_they_meet(open_pair):
    tab = open_pair()
    writing(tab, ONE)
    writing(tab, TWO)
    tab.click('.is-guides')
    _still(tab, 100)
    want, have = guides(tab, ONE)['lines'][0][0][1], guides(tab, TWO)['lines'][0][0][1]
    assert abs(want - have) > 5
    box = tab.locator(f'.{TWO} .image-container').bounding_box()
    x, y = box['x'] + box['width'] / 2, box['y'] + box['height'] / 2
    tab.mouse.move(x, y)
    tab.mouse.down()
    tab.mouse.move(x, y + want - have, steps=4)
    tab.mouse.up()
    _still(tab, 500)
    assert guides(tab, TWO)['lines'][0][0][1] == pytest.approx(want, abs=1.5)
    assert guides(tab, ONE)['lines'][0][0][1] == pytest.approx(want, abs=0.5)
    zoom(tab, ONE, 'setRotation(90)')
    (begin, end), *_ = guides(tab, ONE)['lines']
    assert begin[0] == pytest.approx(end[0], abs=1) and end[1] > begin[1], 'and they turn with it'


@pytest.mark.parametrize('why', ['no lines', 'another photograph', 'other proportions', 'no one said whose'])
def test_an_image_whose_lines_are_not_known_says_so(open_pair, why):
    tab = open_pair(src_two='/api/image?page=2&said=cambridge' if why == 'another photograph' else
                    '/api/image?page=2&said=' if why == 'no one said whose' else '/api/image?page=2')
    writing(tab, ONE)
    writing(tab, TWO, lines=() if why == 'no lines' else (0.2, 0.3), aspect=0.7 if why == 'other proportions' else 4 / 3)
    assert guides(tab, TWO)['note'] is None, 'not before the reader asks'
    tab.click('.is-guides')
    _still(tab, 100)
    assert (guides(tab, TWO)['lines'], guides(tab, TWO)['note']) == ([], 'The lines of this photograph are not known.')
    assert len(guides(tab, ONE)['lines']) == 4 and guides(tab, ONE)['note'] is None


def test_another_page_has_its_own_lines(open_pair):
    """The switch stays as it was; nothing is drawn, or said, till the new page's lines come."""
    tab = open_pair()
    writing(tab, TWO)
    tab.click('.is-guides')
    turn(tab, TWO, SMALL, 2, '/api/image?page=4')
    assert (guides(tab, TWO)['lines'], guides(tab, TWO)['note']) == ([], None)
    writing(tab, TWO, p_num=1)
    assert guides(tab, TWO)['lines'] == [], 'an answer that comes late is not this page\'s'
    writing(tab, TWO, p_num=2, lines=(0.5,))
    assert len(guides(tab, TWO)['lines']) == 2
    writing(tab, TWO, p_num=1)
    assert len(guides(tab, TWO)['lines']) == 2, 'nor does it take this page\'s away'
    writing(tab, TWO, p_num=3, lines=(0.1, 0.2, 0.3))
    turn(tab, TWO, SMALL, 3, '/api/image?page=5')
    assert len(guides(tab, TWO)['lines']) == 6, 'and one may come before its page'


def test_an_image_that_hangs_upside_down_has_its_lines_turned(open_pair):
    tab = open_pair()
    tab.click('.is-guides')
    tab.evaluate('() => { window.wordPositions.wayUp = () => -1; }')
    writing(tab, ONE, lines=(0.2,))
    shown, (begin, end) = at(tab, ONE), guides(tab, ONE)['lines'][0]
    assert begin[0] == pytest.approx(shown['middle'][0] - 0.3 * shown['width'], abs=1.5) and end[0] < begin[0]
    assert begin[1] == pytest.approx(shown['middle'][1] + (0.375 - 0.2) * shown['width'], abs=1.5)
    tab.evaluate('() => { window.wordPositions.wayUp = () => 0; }')
    writing(tab, ONE)
    assert guides(tab, ONE)['note'] == 'The lines of this photograph are not known.', 'and in doubt there are none'


@pytest.mark.parametrize('hebrew', [False, True])
def test_on_a_phone_the_switch_is_there_only_where_the_images_stand_side_by_side(open_pair, hebrew):
    tab = open_pair(phone=True, hebrew=hebrew)
    writing(tab, ONE)
    seen = "() => [...document.querySelectorAll('[data-scale-do=\"guides\"]')].filter(e => e.offsetParent).map(e => e.className)"
    assert tab.evaluate(seen) == []
    tab.set_viewport_size({'width': 844, 'height': 390})
    _still(tab, 300)
    assert tab.evaluate(seen) == ['q-btn compare-extend-lines']
    tab.click('.compare-extend-lines')
    _still(tab, 300)
    assert len(guides(tab, ONE)['lines']) == 4
    tab.set_viewport_size({'width': 390, 'height': 844})
    _still(tab, 300)
    assert guides(tab, ONE)['lines'] == [], 'one above the other they have no edge to meet at'


def test_a_slow_page_does_not_leave_the_lines_behind(open_pair):
    """The zoom moves the image over a moment that begins with the first frame, however late that is."""
    tab = open_pair()
    writing(tab, ONE)
    tab.click('.is-guides')
    tab.add_style_tag(content='.zoomable-image { transition: transform 0.1s ease-out !important; }')
    _still(tab, 500)
    tab.evaluate('''(name) => new Promise((done) => {
        new MutationObserver((_all, self) => { self.disconnect(); setTimeout(() => {
            for (const from = performance.now(); performance.now() - from < 700;);
            setTimeout(done, 600);
        }, 0); }).observe(document.querySelector('.' + name + ' img'), { attributes: true });
        window.__msViewers[name].zoomIn();
    })''', ONE)
    shown, ((begin, _end), *_) = at(tab, ONE), guides(tab, ONE)['lines']
    assert begin[0] == pytest.approx(shown['middle'][0] + 0.3 * shown['width'], abs=1.5)
