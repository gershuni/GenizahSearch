# -*- coding: utf-8 -*-
"""A phone's bar at the screen's foot (web/phone_bar.py), its rules in common.css, in a real browser:
Chromium through Python's Playwright, skipped where it is missing. The page carries common.css and
plays the layout: the header with its side-menu button, What's New and the theme button, the page,
the "How to cite" chip and the bar (Quasar's footer).

* at 640px and under the bar shows, 58px high, and the header's side-menu button, What's New and
  the theme button go (the bar's Menu, the side menu's row and its foot have them); above 640px the
  bar is not shown and nothing in the header changes;
* the chip rises above the bar, and comes down with it when it hides (Quasar's reveal), when a field
  is typed in (the bar steps aside) and in Browse's full screen and reading mode (no bar);
* a short page fills the screen down to the bar, not under it.
"""
from __future__ import annotations

from pathlib import Path

import pytest

_CSS = (Path(__file__).resolve().parents[1] / 'web' / 'static' / 'common.css').read_text(encoding='utf-8')

_PAGE = """<!DOCTYPE html><html><head><style>{css}</style>
<style>/* Quasar's own, which the page needs: its footer and header are fixed, its hidden footer slides away */
.q-header {{ position: fixed; top: 0; left: 0; right: 0; height: 64px; }}
.q-footer {{ position: fixed; bottom: 0; left: 0; right: 0; }}
.q-footer--hidden {{ transform: translateY(110%); }}
.q-btn {{ display: inline-flex; width: 36px; height: 36px; }}
</style></head>
<body data-theme="light">
<div class="q-layout">
  <header class="q-header nicegui-header"><div class="app-header nicegui-row" style="display:flex">
    <div class="header-left nicegui-row" style="display:flex"><button class="q-btn header-menu-btn"></button>
      <a class="header-logo-link"><span class="header-logo-text">Dicta Genizah Search</span></a></div>
    <div class="header-right nicegui-row" style="display:flex"><button class="q-btn theme-btn-header"></button>
      <button class="q-btn whats-new-btn-header"></button></div>
  </div></header>
  <div class="q-page-container"><main class="q-page"><div class="nicegui-content">
    <div class="main-content" id="content"><input id="field" type="text">{extra}</div>
    <div class="citation-chip" style="position: fixed; bottom: 14px; right: 14px; z-index: 2000;">How to cite</div>
  </div></main></div>
  <footer class="q-footer phone-bar print-hide" id="bar"><nav class="phone-bar-tabs">
    <a class="phone-bar-tab is-current"><span class="phone-bar-pill"></span><div class="phone-bar-name">Home</div></a>
    <button type="button" class="phone-bar-tab phone-bar-menu"><span class="phone-bar-pill"></span>
      <div class="phone-bar-name">Menu</div></button>
  </nav></footer>
</div>
<div class="q-drawer"><div class="nav-item" id="news-row">What's new<span class="whats-new-dot nav-news-dot" id="news-dot"></span></div></div>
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


def _page(browser, *, width: int, extra: str = ''):
    page = browser.new_page(viewport={'width': width, 'height': 800})
    page.set_content(_PAGE.format(css=_CSS, extra=extra))
    return page


_STATE = """() => {
    const shown = (sel) => getComputedStyle(document.querySelector(sel)).display !== 'none';
    const bar = document.querySelector('#bar');
    return {
        bar: shown('#bar') ? Math.round(bar.getBoundingClientRect().height) : 0,
        barMoved: getComputedStyle(bar).transform !== 'none',
        chip: getComputedStyle(document.querySelector('.citation-chip')).bottom,
        menu: shown('.header-menu-btn'), news: shown('.whats-new-btn-header'), theme: shown('.theme-btn-header'),
        newsRow: shown('#news-row'), newsDot: shown('#news-dot'), name: shown('.header-logo-text'),
        content: getComputedStyle(document.querySelector('#content')).minHeight,
    };
}"""


def _state(page) -> dict:
    page.evaluate("""async () => {          // the chip's move, however long this computer takes for it
        await new Promise((r) => requestAnimationFrame(() => requestAnimationFrame(r)));
        await Promise.all(document.getAnimations().map((a) => a.finished.catch(() => {})));
    }""")
    return page.evaluate(_STATE)


def test_a_phone_has_the_bar_and_the_header_gives_menu_news_and_theme_to_it(browser):
    page = _page(browser, width=390)
    state = _state(page)
    assert state['bar'] == 58
    assert (state['menu'], state['news'], state['theme']) == (False, False, False)
    assert state['newsRow'] and state['newsDot'], "the side menu's What's New row, with its dot"
    assert state['name'], "the site's name beside its mark"
    assert state['chip'] == '72px', 'the chip 14px above the bar'
    assert state['content'] == f'{800 - 64 - 58}px', 'a short page fills the screen down to the bar'


@pytest.mark.parametrize('width', [641, 700, 1100, 1440])
def test_wider_screens_are_unchanged(browser, width):
    state = _state(_page(browser, width=width))
    assert state['bar'] == 0
    assert (state['menu'], state['news'], state['newsRow']) == (True, True, True)
    assert not state['newsDot'], "the header's button has the dot"
    assert state['chip'] == '14px' and state['content'] == f'{800 - 64}px'


def test_the_chip_comes_down_when_the_bar_hides_on_the_way_down(browser):
    page = _page(browser, width=390)
    page.evaluate("document.querySelector('#bar').classList.add('q-footer--hidden')")
    assert _state(page)['chip'] == '14px'
    page.evaluate("document.querySelector('#bar').classList.remove('q-footer--hidden')")
    assert _state(page)['chip'] == '72px'


def test_typing_moves_the_bar_aside(browser):
    page = _page(browser, width=390)
    page.focus('#field')
    state = _state(page)
    assert state['barMoved'] and state['chip'] == '14px'
    page.evaluate("document.activeElement.blur()")
    state = _state(page)
    assert not state['barMoved'] and state['chip'] == '72px'


@pytest.mark.parametrize('extra', [
    '<div class="browse-image-card fullscreen-mode"></div>',
    '<div class="browse-reading"><div class="browse-reading-bar"></div></div>',
    '<div class="fullscreen-edit-overlay"></div>',
])
def test_no_bar_in_full_screen_or_reading_mode(browser, extra):
    state = _state(_page(browser, width=390, extra=extra))
    assert state['bar'] == 0 and state['chip'] == '14px'
