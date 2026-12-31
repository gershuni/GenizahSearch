# -*- coding: utf-8 -*-
"""The marks of the words no other automatic reading has, and the line that shows them, in a real browser, headless: Chromium
through Python's Playwright, skipped where it is missing. The page is a text pane as Browse draws one, with the
real scripts and styles. Made-up words only."""
from __future__ import annotations

import json
from pathlib import Path

import pytest

from shared.reading_differences import differences
from tests.test_image_scale_browser import browser  # noqa: F401 - fixture
from tests.test_reading_differences import DICTA_TEXT, KRAKEN_TEXT, READINGS
from web.components import reading_differences as rd

JS = Path(__file__).resolve().parents[1] / 'web/static/js'
LINES = ''.join(f'<div class="line-numbered-body-row line">{line}</div>' for line in DICTA_TEXT.split('\n'))


@pytest.fixture
def tab(browser, monkeypatch):  # noqa: F811
    monkeypatch.setenv('WORD_POSITIONS_ENABLED', '1')
    monkeypatch.setenv('READING_DIFFERENCES_ENABLED', '1')
    monkeypatch.setattr(rd, 'tr', str)
    context = browser.new_context(viewport={'width': 900, 'height': 600})
    page = context.new_page()
    page.on('pageerror', lambda error: pytest.fail(str(error)))
    body = f'''<!doctype html><html dir="ltr"><head>{rd._STYLE}</head><body style="margin: 0; font: 20px sans-serif">
        <button class="reading-differences-switch">differences</button>
        <div class="browse-print-text-body" tabindex="0" dir="rtl" style="height: 200px; overflow: auto; padding: 40px; line-height: 2">
        {LINES}</div><div class="reading-differences-line" hidden></div><p id="elsewhere">elsewhere</p></body></html>'''
    page.route('http://browse.test/', lambda route: route.fulfill(body=body, content_type='text/html; charset=utf-8'))
    page.goto('http://browse.test/')            # a page with an address, by which the image is known
    for name in ('word_positions.js', 'reading_differences.js'):
        page.add_script_tag(path=str(JS / name))
    yield page
    context.close()


def _drawn(tab):
    """What the page does on the next frames is done, however late a busy computer draws them."""
    tab.evaluate("""() => new Promise((done) => { let left = 4;
        const next = () => (left-- ? requestAnimationFrame(next) : setTimeout(done, 30)); next(); })""")


def _show(tab, on=True):
    sent = rd.payload(DICTA_TEXT, differences(DICTA_TEXT, READINGS, [KRAKEN_TEXT]))
    tab.evaluate(f'readingDifferences.setOn({json.dumps(on)}); readingDifferences.show({json.dumps(sent)})')
    _drawn(tab)


def _marked(tab):
    return tab.evaluate("""() => ['reading-differs', 'reading-lacks'].map((name) =>
        CSS.highlights.has(name) ? [...CSS.highlights.get(name)].map(String) : [])""")


def _press(tab, n):
    at = tab.evaluate("""(n) => { const all = [...(CSS.highlights.get('reading-differs') || []), ...(CSS.highlights.get('reading-lacks') || [])];
        const r = all[n].getBoundingClientRect(); return [r.left + r.width / 2, r.top + r.height / 2]; }""", n)
    tab.mouse.click(*at)
    _drawn(tab)


def _line(tab):
    """What the line at the text's foot says: each reading's name after its word; None while it is hidden."""
    return tab.evaluate("""(() => { const l = document.querySelector('.reading-differences-line');
        return l.hidden ? null : [...l.querySelectorAll('dl > div')].flatMap((d) => [d.children[0].textContent, d.children[1].textContent])
            .concat(l.querySelector('.is-walk span').textContent); })()""")


def test_the_words_are_marked_once_the_reader_asks(tab):
    _show(tab, on=False)
    assert _marked(tab) == [[], []] and tab.is_visible('.reading-differences-switch')
    tab.evaluate('readingDifferences.setOn(true)')
    assert _marked(tab) == [['חדש', 'כלממ'], [' ']]
    tab.evaluate('readingDifferences.setOn(false)')
    assert _marked(tab) == [[], []]


def test_another_text_in_the_pane_takes_the_marks_and_the_button_away(tab):
    _show(tab)
    tab.evaluate("document.querySelector('.line').textContent = 'אבג'")
    _drawn(tab)
    assert _marked(tab) == [[], []] and not tab.is_visible('.reading-differences-switch')


def test_a_press_shows_the_readings_and_the_arrows_go_round(tab):
    _show(tab)
    _press(tab, 0)
    assert _line(tab) == ['MiDRASH-Dicta', 'חדש', 'MiDRASH-v0.8, Kraken', 'no word here', '1 / 3']
    assert tab.evaluate("[...CSS.highlights.get('reading-chosen')].map(String)") == ['חדש']
    tab.click('[aria-label="Next marked word"]')
    assert _line(tab)[:4] == ['MiDRASH-Dicta', 'no word here', 'MiDRASH-v0.8, Kraken', 'נוסף']
    tab.click('[aria-label="Previous marked word"]')
    tab.click('[aria-label="Previous marked word"]')
    assert '3 / 3' in _line(tab)
    assert tab.evaluate("[...document.querySelectorAll('.reading-differences-line b')].map((b) => b.textContent)") == ['נ', 'ט']


@pytest.mark.parametrize('direction', ['ltr', 'rtl'])
def test_the_arrows_point_away_from_the_count(tab, direction):
    """The browser turns the two signs round in right-to-left text, so the page sends the same ones for both."""
    tab.evaluate(f"document.documentElement.dir = '{direction}'")
    _show(tab)
    _press(tab, 0)
    walk = tab.locator('.reading-differences-line .is-walk')
    assert walk.locator('button').all_inner_texts() == ['\u2039', '\u203a'] and walk.locator('span').get_attribute('dir') == 'ltr'
    before, after = (tab.locator(f'[aria-label="{name} marked word"]').bounding_box()['x'] for name in ('Previous', 'Next'))
    assert (before < after) == (direction == 'ltr')


@pytest.mark.parametrize('how', ['escape', 'closer', 'unmarked', 'off', 'another text', 'another page'])
def test_what_closes_the_line(tab, how):
    _show(tab)
    _press(tab, 0)
    assert _line(tab)
    if how == 'escape':
        tab.keyboard.press('Escape')
    elif how == 'closer':
        tab.click('[aria-label="Close"]')
    elif how == 'unmarked':
        box = tab.locator('.line').first.bounding_box()
        tab.mouse.click(box['x'] + box['width'] - 8, box['y'] + box['height'] / 2)
    elif how == 'off':
        tab.evaluate('readingDifferences.setOn(false)')
    elif how == 'another page':
        tab.evaluate("document.querySelector('.browse-print-text-body').remove()")
    else:
        tab.evaluate('readingDifferences.clear()')
    _drawn(tab)
    assert _line(tab) is None and not tab.evaluate("CSS.highlights.has('reading-chosen')")


def test_the_line_stays_for_a_press_outside_the_text(tab):
    """The image's own buttons, say: the reader looks at the word there."""
    _show(tab)
    _press(tab, 0)
    tab.click('#elsewhere')
    assert '1 / 3' in _line(tab)


def _as_browse(tab):
    """The text in a pane of its own height, as Browse has it."""
    tab.evaluate("""() => { const pane = document.querySelector('.browse-print-text-body'), area = document.createElement('div'),
        inner = document.createElement('div'); area.className = 'q-scrollarea'; inner.className = 'q-scrollarea__container';
        pane.style = 'line-height: 2'; area.style = 'height: calc(60vh - 80px)'; inner.style = 'height: 100%; overflow: auto';
        inner.append(...pane.childNodes); area.append(inner); pane.append(area);
        document.querySelector('.reading-differences-line').style.marginTop = 0; inner.lastElementChild.style.paddingTop = '150px'; }""")


def test_the_line_takes_its_room_from_the_text(tab):
    """It covers no word, the page does not move, and a word at the pane's foot is brought over it."""
    _as_browse(tab)
    _show(tab)
    foot = tab.locator('#elsewhere').bounding_box()['y']
    _press(tab, 0)
    line = tab.locator('.reading-differences-line').bounding_box()
    assert abs(tab.locator('.q-scrollarea').bounding_box()['height'] + line['height'] - 280) < 1.5
    assert abs(tab.locator('#elsewhere').bounding_box()['y'] - foot) < 1.5
    tab.click('[aria-label="Previous marked word"]')
    word = tab.evaluate("[...CSS.highlights.get('reading-chosen')][0].getBoundingClientRect().bottom")
    assert word <= tab.locator('.reading-differences-line').bounding_box()['y'] + 1
    tab.keyboard.press('Escape')
    assert abs(tab.locator('.q-scrollarea').bounding_box()['height'] - 280) < 1.5


def test_on_a_phone_the_line_lies_at_the_windows_foot_and_not_over_the_word(tab):
    """There the page scrolls, not the text: the line stands over the phone's bar, and over the dictionary."""
    tab.set_viewport_size({'width': 380, 'height': 500})
    tab.evaluate("""() => { document.body.style.setProperty('--phone-bar-room', '58px');
        document.querySelector('.browse-print-text-body').style = 'line-height: 2; padding: 420px 40px 900px'; }""")
    _show(tab)
    tab.evaluate('window.scrollTo(0, 20)')
    _press(tab, 0)
    line = tab.locator('.reading-differences-line').bounding_box()
    word = tab.evaluate("[...CSS.highlights.get('reading-chosen')][0].getBoundingClientRect().bottom")
    assert abs(line['y'] + line['height'] - 442) < 1.5 and word <= line['y'] - 7
    tab.evaluate("""() => { const d = document.createElement('div'); d.className = 'gs-blau-popover';
        d.style = 'position: fixed; left: 0; right: 0; bottom: 0; height: 200px'; document.body.append(d); }""")
    _drawn(tab)
    line = tab.locator('.reading-differences-line').bounding_box()
    assert abs(line['y'] + line['height'] - 300) < 1.5


@pytest.mark.parametrize('direction', ['ltr', 'rtl'])
@pytest.mark.parametrize('width', [900, 380])
def test_the_button_in_the_windows_corner_covers_nothing_of_the_line(tab, width, direction):
    """How to cite stands over the page, on the right in both languages. Nothing in the line's last rows is under it."""
    tab.set_viewport_size({'width': width, 'height': 500})
    tab.evaluate("""(direction) => { document.documentElement.dir = direction; const chip = document.createElement('div');
        chip.className = 'citation-chip'; chip.style = 'position: fixed; right: 14px; bottom: 14px; width: 60px; height: 32px';
        document.body.append(chip);
        document.querySelector('.browse-print-text-body').style = 'line-height: 2; padding: 20px 40px 900px'; }""", direction)
    _show(tab)
    _press(tab, 0)
    tab.wait_for_selector('.reading-differences-line:not([hidden])')
    under = tab.evaluate("""() => { const line = document.querySelector('.reading-differences-line'), chip = document.querySelector('.citation-chip');
        const c = chip.getBoundingClientRect(), box = line.getBoundingClientRect();
        const parts = [...line.querySelectorAll('button, dd, dt, canvas')].map((x) => x.getBoundingClientRect());
        return [box.right - c.left, box.bottom - c.bottom, parts.filter((p) => p.right > c.left && p.left < c.right && p.bottom > c.top && p.top < c.bottom).length,
                parts.length]; }""")
    assert under[0] > 0 and under[1] > 0                             # the button does stand over the line
    assert under[2] == 0 and under[3] > 6


_IMAGE = """(line) => new Promise((done) => {
    const box = document.createElement('div'), img = document.createElement('img'), c = document.createElement('canvas');
    window.manuscriptViewer = undefined;
    c.width = 400; c.height = 200; const pen = c.getContext('2d'); pen.fillStyle = '#ddc'; pen.fillRect(0, 0, 400, 200);
    pen.fillStyle = '#000'; for (let x = 20; x < 380; x += 12) for (const y of [40, 100, 160]) pen.fillRect(x, y, 6, 20);
    box.className = 'image-container'; box.style = 'position: relative; width: 400px; height: 200px';
    img.className = 'zoomable-image'; img.style = 'width: 400px; height: 200px; transform: none'; box.append(img);
    document.body.prepend(box); img.src = c.toDataURL();
    const at = (x0, x1, y) => [x0, y, x1, y, x1, y + 1000, x0, y + 1000];
    const marks = line ? [[0, 5, 8, 1, at(500, 9500, 2000)]] : [[0, 0, 4, 0, at(8000, 9500, 2000)], [0, 5, 8, 0, at(6000, 7500, 2000)]];
    img.decode().then(() => { wordPositions.show({ lines: [LINES], images: { nli: { aspect: 2, marks } }, image: { src: img.src, from: 'nli' }, peek: 'the word' });
        setTimeout(done, 600); }); })""".replace('LINES', ', '.join(str(len(line)) for line in DICTA_TEXT.split('\n')))


def test_the_word_is_cut_from_the_image_and_stays_enlarged_in_its_corner(tab):
    """While the line is open, whatever the pointer is over; the reader's own way to show a word comes back after."""
    tab.evaluate(_IMAGE, False)
    _show(tab)
    _press(tab, 0)
    word = tab.evaluate("(() => { const m = readingDifferences && [...CSS.highlights.get('reading-chosen')][0]; return String(m); })()")
    lens = "(document.querySelector('.word-places-lens') || {}).className"
    assert word == 'חדש' and tab.evaluate(lens) == 'word-places-lens is-corner'
    cut = tab.locator('.reading-differences-line canvas')
    assert cut.get_attribute('aria-label') == 'the word' and 0 < cut.bounding_box()['height'] <= 62.5
    tab.mouse.move(5, 590)
    tab.click('[aria-label="Next marked word"]')
    tab.mouse.move(880, 5)
    assert tab.evaluate(lens) == 'word-places-lens is-corner'
    tab.keyboard.press('Escape')
    assert not tab.evaluate(lens)


@pytest.mark.parametrize('line, light', [(False, [255, 216, 77]), (True, [255, 239, 176])])
def test_with_the_image_out_of_sight_the_word_is_shown_at_the_windows_foot_lit(tab, line, light):
    """The word places' own strip, for a reader who scrolled down to the text; the readings' marks are off. The word is lit
    as it is on the image: the paper (#ddc) takes the yellow, and a line of which no word's place is known a paler one."""
    tab.evaluate(_IMAGE, line)
    tab.evaluate("document.querySelector('.image-container').style.marginBottom = '700px'")
    tab.evaluate("window.scrollTo(0, 800)")
    _drawn(tab)
    word = tab.evaluate("(() => { const text = document.querySelector('.browse-print-text-body'), r = document.createRange();"
                        " const at = document.createTreeWalker(text, NodeFilter.SHOW_TEXT); let n = at.nextNode(); while (!n.data.trim()) n = at.nextNode();"
                        " r.setStart(n, 5); r.setEnd(n, 8); const b = r.getBoundingClientRect(); return [b.x + b.width / 2, b.y + b.height / 2]; })()")
    tab.mouse.click(*word)
    tab.wait_for_selector('#word-places-peek canvas')
    paper = [round(255 * a / 255 * b / 255) for a, b in zip((0xdd, 0xdd, 0xcc), light, strict=True)]
    found = tab.evaluate("""(paper) => { const c = document.querySelector('#word-places-peek canvas'), d = c.getContext('2d').getImageData(0, 0, c.width, c.height).data;
        let n = 0; for (let i = 0; i < d.length; i += 4) if (paper.every((v, k) => Math.abs(d[i + k] - v) < 3)) n++; return n / (d.length / 4); }""", paper)
    assert found > 0.05


def test_of_a_line_without_its_words_the_part_with_the_word_is_shown(tab):
    """Only the line's place is known: the cut is a part of it, not all of it made small."""
    tab.evaluate(_IMAGE, True)
    _show(tab)
    _press(tab, 0)
    cut = tab.locator('.reading-differences-line canvas').bounding_box()
    assert cut['height'] >= 61.5 and cut['width'] <= 168.5


def test_the_arrows_stay_where_they_are(tab):
    """They are pressed again and again: no reading's length and no missing word moves them."""
    _as_browse(tab)
    _show(tab)
    _press(tab, 0)
    places = set()
    for _ in range(3):
        box = tab.locator('[aria-label="Next marked word"]').bounding_box()
        places.add((round(box['x']), round(box['y'])))
        tab.click('[aria-label="Next marked word"]')
    tab.click('[aria-label="About the readings"]')
    box = tab.locator('[aria-label="Next marked word"]').bounding_box()
    places.add((round(box['x']), round(box['y'])))
    assert len(places) == 1


def test_the_marks_are_turned_off_from_the_line_and_the_credit_is_behind_a_button(tab):
    _show(tab)
    _press(tab, 0)
    assert not tab.is_visible('.reading-differences-line small')
    tab.click('[aria-label="About the readings"]')
    assert 'PP-OCRv6' in tab.inner_text('.reading-differences-line small')
    tab.evaluate("document.querySelector('.reading-differences-switch').onclick = () => { window.asked = (window.asked || 0) + 1; }; null")
    tab.click('[aria-label="Turn the marks off"]')
    assert _line(tab) is None and _marked(tab) == [[], []] and tab.evaluate('window.asked') == 1


def test_the_keyboard_opens_walks_and_comes_back(tab):
    _show(tab)
    tab.keyboard.press('Tab')           # the button
    tab.keyboard.press('Tab')           # the text
    tab.keyboard.press('Enter')
    assert '1 / 3' in _line(tab)
    tab.keyboard.press('Enter')
    assert '2 / 3' in _line(tab)
    tab.keyboard.press('Escape')
    assert _line(tab) is None
    assert tab.evaluate("document.activeElement.className").startswith('browse-print-text-body')


def test_a_selection_opens_nothing(tab):
    _show(tab)
    box = tab.locator('.line').first.bounding_box()
    y = box['y'] + box['height'] / 2
    tab.mouse.move(box['x'] + box['width'] - 5, y)
    tab.mouse.down()
    tab.mouse.move(box['x'] + 200, y, steps=4)
    tab.mouse.up()
    _drawn(tab)
    assert _line(tab) is None and tab.evaluate('String(getSelection()).length') > 5


def test_nothing_of_it_in_print(tab):
    _show(tab)
    _press(tab, 0)
    tab.emulate_media(media='print')
    assert not tab.is_visible('.reading-differences-line')
