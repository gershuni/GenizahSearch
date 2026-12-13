# -*- coding: utf-8 -*-
"""Quick View's full screen in a real browser (web/pages/search_results.py::_QUICK_VIEW_FULLSCREEN_JS):
Chromium through Python's Playwright, skipped where it is missing. The page plays the dialog: the card,
the header's Full screen button and, while in full screen, the Exit button -- the server's side of a
click (the card's class, the Exit button drawn or removed) comes a moment after the click, as a round
trip does. The click handlers run as NiceGUI runs them (``eval``).

* a click on Full screen asks for the browser's own full screen; Exit, or Full screen again, leaves it;
* leaving the browser's full screen otherwise (Esc) presses Exit, so the layout follows; while a result
  loads (no Exit drawn), the header's button;
* where the browser refuses (no click of the reader's), the layout alone, and Exit asks nothing;
* the dialog's ``hide`` leaves the browser's full screen and stops listening.
"""
from __future__ import annotations

import pytest

from web.pages import search_results
from web.pages.search_results import QUICK_VIEW_FULLSCREEN_CLASS, QUICK_VIEW_FULLSCREEN_EXIT_ATTR, QUICK_VIEW_KEY_ATTR

ROOT = 'c42'

_PAGE = f"""<!doctype html><html><head><meta charset="utf-8"></head><body>
<div class="q-dialog"><div id="{ROOT}" class="q-card">
  <button id="toggle" {QUICK_VIEW_KEY_ATTR}="fullscreen">full screen</button>
  <div id="bar"></div>
</div></div>
<script>
window.log = [];
const card = document.getElementById('{ROOT}');
// The server's side of a click, a round trip later: the card's class and the Exit button.
function server(on) {{
  setTimeout(() => {{
    card.classList.toggle('{QUICK_VIEW_FULLSCREEN_CLASS}', on);
    document.getElementById('bar').innerHTML = on
      ? '<button id="exit" {QUICK_VIEW_FULLSCREEN_EXIT_ATTR}>exit</button>' : '';
    window.log.push(on ? 'on' : 'off');
  }}, 40);
}}
function wire(handlerSource) {{
  const handler = eval(handlerSource);
  document.getElementById('toggle').addEventListener('click', () => {{
    handler(); server(!card.classList.contains('{QUICK_VIEW_FULLSCREEN_CLASS}'));
  }});
  document.addEventListener('click', (e) => {{
    if (e.target.id === 'exit') {{ handler(); server(false); }}
  }});
}}
</script>
</body></html>"""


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


def _page(browser):
    page = browser.new_page()
    page.set_content(_PAGE)
    page.evaluate('src => wire(src)', search_results._quick_view_fullscreen_js(ROOT))
    return page


def _fullscreen(page):
    return page.evaluate('() => document.fullscreenElement === document.documentElement')


def _state(page):
    """(browser full screen, the card's class, the server's log)"""
    page.wait_for_timeout(150)
    return (_fullscreen(page),
            page.evaluate(f"() => card.classList.contains('{QUICK_VIEW_FULLSCREEN_CLASS}')"),
            page.evaluate('() => window.log'))


def test_full_screen_asks_the_browser_and_exit_leaves_it(browser):
    page = _page(browser)
    page.click('#toggle')
    assert _state(page) == (True, True, ['on'])
    page.click('#exit')
    assert _state(page) == (False, False, ['on', 'off'])
    page.close()


def test_the_header_button_again_leaves_the_browser_s_full_screen(browser):
    page = _page(browser)
    page.click('#toggle')
    assert _state(page) == (True, True, ['on'])
    page.click('#toggle')
    assert _state(page) == (False, False, ['on', 'off'])
    page.close()


def test_leaving_the_browser_s_full_screen_presses_exit(browser):
    """Esc in the browser's full screen is the browser's: the page sees only that it left."""
    page = _page(browser)
    page.click('#toggle')
    assert _state(page) == (True, True, ['on'])
    page.evaluate('() => document.exitFullscreen()')
    assert _state(page) == (False, False, ['on', 'off'])
    # Again: the listener is still there for the next time.
    page.click('#toggle')
    assert _state(page) == (True, True, ['on', 'off', 'on'])
    page.evaluate('() => document.exitFullscreen()')
    assert _state(page) == (False, False, ['on', 'off', 'on', 'off'])
    page.close()


def test_leaving_the_browser_s_full_screen_while_a_result_loads_presses_the_header_button(browser):
    """Next result in full screen: its loading sign replaces the page, and Exit with it. Esc then still
    leaves Quick View's full screen, by the header's button."""
    page = _page(browser)
    page.click('#toggle')
    assert _state(page) == (True, True, ['on'])
    page.evaluate("() => { document.getElementById('bar').innerHTML = ''; }")   # the loading sign
    page.evaluate('() => document.exitFullscreen()')
    assert _state(page) == (False, False, ['on', 'off']), 'the layout stayed in full screen'
    page.close()


@pytest.mark.parametrize('browser_side', [
    'Element.prototype.requestFullscreen = () => Promise.reject(new TypeError("refused"))',
    'delete Element.prototype.requestFullscreen',   # an iPhone's Safari has none
    'Element.prototype.requestFullscreen = () => { throw new Error("not here"); }',
], ids=['refused', 'missing', 'throws'])
def test_where_the_browser_refuses_the_layout_goes_alone(browser, browser_side):
    page = _page(browser)
    page.evaluate(f'() => {{ {browser_side}; }}')
    page.click('#toggle')
    assert _state(page) == (False, True, ['on'])
    page.click('#exit')
    assert _state(page) == (False, False, ['on', 'off'])
    page.close()


def test_hide_leaves_the_browser_s_full_screen_and_stops_listening(browser):
    page = _page(browser)
    page.click('#toggle')
    assert _state(page) == (True, True, ['on'])
    page.evaluate('src => eval(src)()', search_results._QUICK_VIEW_FULLSCREEN_OFF_JS)
    fullscreen, _, log = _state(page)
    assert not fullscreen, 'Quick View closed, the browser still full screen'
    assert log == ['on'], 'the hide pressed Exit: nothing is left to press it for'
    assert page.evaluate(f"() => window['{search_results._QUICK_VIEW_FULLSCREEN_WINDOW}']") is None
    page.close()
