# -*- coding: utf-8 -*-
"""The keyboard's green ring is not drawn after a tap (common.css, web/static/js/shortcuts.js), in a real browser
with the framework itself: Chromium through Python's Playwright, skipped where it is missing.

When a finger is lifted Quasar moves the focus by script (to an empty helper inside the button, the list item
or the checkbox, to a menu that opened, back to the button when it closes), and the browser counts that as the
keyboard's. An iPhone does not give what was tapped the focus itself, so there the ring stayed; the tests
play that by holding back the browser's own focus. From the keyboard every ring is drawn as before.
"""
from __future__ import annotations

from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
_CSS = (ROOT / 'web' / 'static' / 'common.css').read_text(encoding='utf-8')
_JS = (ROOT / 'web' / 'static' / 'js' / 'shortcuts.js').read_text(encoding='utf-8')

_PAGE = """<!DOCTYPE html><html data-theme="dark"><head></head><body data-theme="dark"><div id="app">
  <q-item id="item" clickable v-ripple @click="n++"><q-item-section>A row</q-item-section></q-item>
  <q-checkbox id="box" v-model="on" label="A box"></q-checkbox>
  <q-btn id="opens" label="Menu"><q-menu><q-item id="inside" clickable v-close-popup><q-item-section>In it</q-item-section></q-item></q-menu></q-btn>
  <q-btn id="asks" label="Dialog" @click="ask = true"></q-btn>
  <input id="words">
  <q-dialog v-model="ask"><q-card><q-btn id="closes" label="Close" v-close-popup></q-btn></q-card></q-dialog>
</div></body></html>"""

#: Every ring drawn, from the moment of each focus: (what has it, its size).
_WATCH = """() => {
    window.rings = [];
    document.addEventListener('focusin', (event) => {
        const look = () => {
            const style = getComputedStyle(event.target);
            if (event.target.isConnected && style.outlineStyle !== 'none' && parseFloat(style.outlineWidth) > 0)
                window.rings.push(event.target.id || event.target.className);
        };
        look(); requestAnimationFrame(look);
    });
}"""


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


#: As an iPhone: a tap does not give what was tapped the focus.
_NO_FOCUS_OF_ITS_OWN = "() => document.addEventListener('mousedown', (event) => event.preventDefault())"


@pytest.fixture
def page(browser):
    nicegui = pytest.importorskip('nicegui')
    static = Path(nicegui.__file__).parent / 'static'
    context = browser.new_context(viewport={'width': 390, 'height': 800}, has_touch=True, is_mobile=True)
    page = context.new_page()
    page.set_content(_PAGE)
    for sheet in ('quasar.unimportant.prod.css', 'quasar.important.prod.css'):
        page.add_style_tag(path=str(static / sheet))
    page.add_style_tag(content=_CSS)
    page.add_script_tag(content=_JS)
    page.evaluate("""async (source) => {
        const vue = await import(URL.createObjectURL(new Blob([source], { type: 'text/javascript' })));
        window.Vue = { ...vue };
    }""", (static / 'vue.esm-browser.prod.js').read_text(encoding='utf-8'))
    page.add_script_tag(path=str(static / 'quasar.umd.prod.js'))
    page.evaluate("""() => Vue.createApp({ data: () => ({ n: 0, on: false, ask: false }) }).use(Quasar).mount('#app')""")
    page.evaluate(_WATCH)
    yield page
    context.close()


def _rings(page) -> list:
    page.wait_for_timeout(450)          # a menu's and a dialog's opening
    return page.evaluate('() => window.rings.splice(0)')


@pytest.mark.parametrize('steps', [('#item',), ('#box',), ('#opens', '#inside'), ('#asks', '#closes')])
@pytest.mark.parametrize('iphone', [False, True])
def test_a_tap_draws_no_ring(page, steps, iphone):
    if iphone:
        page.evaluate(_NO_FOCUS_OF_ITS_OWN)
    for target in steps:
        page.tap(target)
        assert _rings(page) == [], target
        assert page.evaluate("() => getComputedStyle(document.activeElement).outlineStyle") == 'none', target


def test_the_keyboard_has_its_rings_also_after_a_tap(page):
    page.tap('#box')
    _rings(page)
    page.keyboard.press('Shift+Tab')
    page.keyboard.press('Tab')
    page.keyboard.press('Tab')
    seen = _rings(page)
    assert 'opens' in seen, seen
    assert page.evaluate('() => getComputedStyle(document.activeElement).outlineStyle') == 'solid'


def test_a_key_pressed_after_a_tap_brings_the_ring_back(page):
    """A key outside a box is a real keyboard's, and what it opens has its ring; typing in a box is not."""
    page.tap('#words')
    page.keyboard.type('ab')
    page.evaluate("() => document.querySelector('#opens').focus()")
    assert 'opens' not in _rings(page)
    page.keyboard.press('?')
    page.evaluate("() => document.querySelector('#asks').focus()")
    assert 'asks' in _rings(page)
