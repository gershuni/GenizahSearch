# -*- coding: utf-8 -*-
"""Browse's reading mode in a real browser (web/pages/browse_reading.py's ``SCRIPT`` and browse.py's
key script): Chromium through Python's Playwright, skipped where it is missing. The page plays
Browse: its column, the green card's button (F presses it) and the mode's bar with a page button,
a search result's button and Exit. The server's side of a click (the column's class) comes a moment
after it, as a round trip does. The click handlers run as NiceGUI runs them (``eval``), the key
script as the page loads it.

* the green card's button asks for the browser's own full screen; Exit, or the button again, leaves it;
* leaving the browser's full screen otherwise (Esc is the browser's there) presses Exit;
* where the browser refuses (no click of the reader's, an iPhone), the layout alone;
* in the mode without the browser's full screen (a reload, the search's next result), a tap on the
  bar asks for it again; not Exit, nor a button that leaves the page;
* F presses the button (or, over the image's own full screen, the image's); Esc outside the
  browser's full screen presses Exit, unless the dictionary's panel took it.
"""
from __future__ import annotations

from pathlib import Path

import pytest

from web.pages import browse_reading as br

REPO = Path(__file__).resolve().parents[1]

_PAGE = f"""<!doctype html><html><head><meta charset="utf-8"></head><body>
<div class="browse-root" id="root">
  <button id="toggle" data-action="{br.ACTION}">reading mode</button>
  <div class="browse-content">
    <div id="bar" class="{br.BAR_CLASS}">
      <button id="next-page">next page</button>
      <button id="next-result" {br.NO_RESUME_ATTR}>next result</button>
      <button id="exit" {br.EXIT_ATTR}>exit</button>
    </div>
  </div>
</div>
<script>
window.log = [];
const root = document.getElementById('root');
// The server's side of a click, a round trip later: the column's class.
function server(on) {{
  setTimeout(() => {{ root.classList.toggle('{br.READING_CLASS}', on); window.log.push(on ? 'on' : 'off'); }}, 40);
}}
function wire(toggleJs, leaveJs, resumeJs) {{
  const toggle = eval(toggleJs), leave = eval(leaveJs), resume = eval(resumeJs);
  document.getElementById('toggle').addEventListener('click', (e) => {{
    toggle(e); server(!root.classList.contains('{br.READING_CLASS}'));
  }});
  // Quasar's tooltip closes on the mouse leaving its button.
  document.getElementById('toggle').addEventListener('mouseleave', () => {{ window.tipsClosed = (window.tipsClosed || 0) + 1; }});
  document.getElementById('exit').addEventListener('click', () => {{ leave(); server(false); }});
  document.getElementById('bar').addEventListener('click', (e) => resume(e));
}}
</script>
</body></html>"""


def _key_script() -> str:
    """browse.py's key script, as the page loads it (English: the arrows as drawn)."""
    source = (REPO / 'web' / 'pages' / 'browse.py').read_text(encoding='utf-8')
    start = source.index('<script>', source.index('# Keyboard shortcuts (listed on the card'))
    end = source.index('</script>', start)
    return source[start + len('<script>'):end].replace('__BROWSE_RTL__', 'false')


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


def _page(browser, *, reading=False, keys=False):
    page = browser.new_page()
    page.set_content(_PAGE)
    page.add_script_tag(content=br.SCRIPT)
    page.evaluate('([t, l, r]) => wire(t, l, r)', [br.TOGGLE_JS, br.LEAVE_JS, br.RESUME_JS])
    if reading:   # opened in the mode (``reading=1``): no click of the reader's yet
        page.evaluate(f"() => root.classList.add('{br.READING_CLASS}')")
    if keys:
        page.add_script_tag(content=_key_script())
    return page


def _state(page):
    """(browser full screen, the mode's class, the server's log)"""
    page.wait_for_timeout(150)
    return (page.evaluate('() => document.fullscreenElement === document.documentElement'),
            page.evaluate(f"() => root.classList.contains('{br.READING_CLASS}')"),
            page.evaluate('() => window.log'))


def test_the_button_asks_for_the_browser_s_full_screen_and_exit_leaves_it(browser):
    page = _page(browser)
    page.click('#toggle')
    assert _state(page) == (True, True, ['on'])
    page.click('#exit')
    assert _state(page) == (False, False, ['on', 'off'])
    page.close()


def test_the_button_again_leaves_the_browser_s_full_screen(browser):
    page = _page(browser)
    page.click('#toggle')
    assert _state(page) == (True, True, ['on'])
    page.click('#toggle')
    assert _state(page) == (False, False, ['on', 'off'])
    page.close()


def test_leaving_the_browser_s_full_screen_presses_exit(browser):
    page = _page(browser)
    page.click('#toggle')
    assert _state(page) == (True, True, ['on'])
    page.evaluate('() => document.exitFullscreen()')
    assert _state(page) == (False, False, ['on', 'off'])
    # Again: the listener is still there, and only one (one Exit per leaving).
    page.click('#toggle')
    assert _state(page) == (True, True, ['on', 'off', 'on'])
    page.evaluate('() => document.exitFullscreen()')
    assert _state(page) == (False, False, ['on', 'off', 'on', 'off'])
    page.close()


def test_a_page_turn_keeps_the_browser_s_full_screen(browser):
    """A page turn draws the bar again (a new Exit): the full screen and the mode stay."""
    page = _page(browser)
    page.click('#toggle')
    assert _state(page) == (True, True, ['on'])
    page.click('#next-page')
    page.evaluate(f"""() => {{
      const bar = document.getElementById('bar'), exit = document.getElementById('exit');
      const fresh = exit.cloneNode(true); exit.remove(); bar.appendChild(fresh);
      fresh.addEventListener('click', () => {{ eval({br.LEAVE_JS!r})(); server(false); }});
    }}""")
    assert _state(page) == (True, True, ['on'])
    page.evaluate('() => document.exitFullscreen()')
    assert _state(page) == (False, False, ['on', 'off']), 'the new Exit was not pressed'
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


def test_opened_in_the_mode_a_tap_on_the_bar_asks_for_full_screen_again(browser):
    page = _page(browser, reading=True)
    assert _state(page) == (False, True, [])
    # A button that leaves the page asks nothing (the next page could not keep it).
    page.click('#next-result')
    assert _state(page) == (False, True, [])
    page.click('#next-page')
    assert _state(page) == (True, True, [])
    # ...and leaving it now leaves the mode, as when it was asked for by the button.
    page.evaluate('() => document.exitFullscreen()')
    assert _state(page) == (False, False, ['off'])
    page.close()


def test_opened_in_the_mode_exit_asks_nothing(browser):
    page = _page(browser, reading=True)
    page.click('#exit')
    assert _state(page) == (False, False, ['off'])
    page.close()


def test_f_presses_the_button_and_over_the_image_s_full_screen_the_image_s(browser):
    page = _page(browser, keys=True)
    page.keyboard.press('f')
    assert _state(page) == (True, True, ['on'])
    page.keyboard.press('f')
    assert _state(page) == (False, False, ['on', 'off'])
    # The image's own full screen: F leaves that, through its button.
    page.evaluate("""() => {
      const card = document.createElement('div'); card.className = 'fullscreen-mode';
      const b = document.createElement('button'); b.setAttribute('data-action', 'fullscreen');
      b.addEventListener('click', () => { card.remove(); window.log.push('image'); });
      card.appendChild(b); document.body.appendChild(card);
    }""")
    page.keyboard.press('f')
    assert _state(page) == (False, False, ['on', 'off', 'image'])
    page.close()


def test_esc_outside_the_browser_s_full_screen_presses_exit(browser):
    page = _page(browser, reading=True, keys=True)
    page.keyboard.press('Escape')
    assert _state(page) == (False, False, ['off'])
    page.close()


def test_esc_the_dictionary_took_leaves_the_mode_on(browser):
    """The dictionary's panel closes on Esc and prevents its default (web/static/js/blau_lookup.js,
    a listener of the document's that may come after the page's)."""
    page = _page(browser, reading=True, keys=True)
    page.evaluate("() => document.addEventListener('keydown', (e) => { if (e.key === 'Escape') e.preventDefault(); })")
    page.keyboard.press('Escape')
    assert _state(page) == (False, True, [])
    page.close()


def test_esc_without_the_bar_does_nothing(browser):
    """A page drawn without the bar (an error) is not in the mode's layout: Esc is not its."""
    page = _page(browser, reading=True, keys=True)
    page.evaluate("() => document.getElementById('bar').remove()")
    page.keyboard.press('Escape')
    assert _state(page) == (False, True, [])
    page.close()


def test_the_button_closes_its_tooltip_as_it_goes_out_of_sight(browser):
    """The green card is hidden in the mode, under the pointer: no mouse leaves the button, and its
    tooltip stayed over the reading view (seen 2026-12-13, desktop and phone)."""
    page = _page(browser)
    page.click('#toggle')
    assert _state(page) == (True, True, ['on'])
    assert page.evaluate('() => window.tipsClosed') == 1
    page.close()
