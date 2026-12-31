# -*- coding: utf-8 -*-
"""Browse's image tools where there is room, in a real browser: Chromium
through Python's Playwright, skipped where it is missing. The page carries Browse's own styles and
page script (``web.pages.browse.VIEWER_STYLES``) and the reading mode's styles, and plays the image's
card: its head (the sources or the Bodleian's links, full screen's page arrows, zoom, the view's five
tools, full screen, Hide image and the ⋮), the ⋮'s menu with its real entries, and the adjustments'
row.

* a phone's head keeps the view and Hide image in its ⋮ where showing them would add a line or run
  past its edge, and shows them, the ⋮ gone, where they fit: full screen, a wider phone;
* each entry of the ⋮ presses the one head button it names;
* full screen and the reading mode never show Hide image, in the head or the ⋮;
* Reset Image's words are shown where they add no line to the adjustments' row, its icon alone
  otherwise, and the mark survives the server rewriting the row's classes (opening it).
"""
from __future__ import annotations

import json
import re

import pytest

from web.pages import browse, browse_reading
from web.pages.browse_toolbars import _press_js, phone_image_entries

PHONE_IMAGE_MENU = phone_image_entries(measure=True, gap=True)      # both are behind switches
_ACTIONS = ('zoom-out', 'zoom-in', 'rotate-left', 'rotate-right', 'zoom-reset', 'adjust', 'fullscreen', 'hide-image')


def _viewer_parts() -> tuple[str, str]:
    """VIEWER_STYLES' own style sheet and page script (its external scripts left out)."""
    styles = browse.VIEWER_STYLES
    css = re.search(r'<style>(.*?)</style>', styles, re.S).group(1)
    script = re.search(r'</style>\s*<script>(.*?)</script>', styles, re.S).group(1)
    return css, script


def _button(cls: str = '', action: str = '') -> str:
    data = f' data-action="{action}"' if action else ''
    return f'<button class="q-btn {cls}" aria-label="{action or cls}"{data}></button>'


def _card(*, sources: int, card_width: int, bodleian: bool, adjust_open: bool, words: bool = False, gap: bool = False) -> tuple[str, str]:
    """The image's card, and its ⋮'s menu (Quasar draws it in the body, outside Browse's root)."""
    chips = ''.join(f'<button class="q-btn browse-source-chip">{name}</button>' + _button('browse-source-link')
                    for name in ('NLI', 'Cambridge', 'JTS')[:sources])
    links = ('<div class="bodleian" style="display:flex;gap:8px;width:170px"><span>Bodleian</span>'
             '<a href="#">This page</a><a href="#">Whole manuscript</a></div>') if bodleian else ''
    view = ''.join(_button('', a) for a in ('rotate-left', 'rotate-right', 'zoom-reset', 'adjust', 'measure', *(['gap'] if gap else [])))
    view += _button('word-places-switch', 'word-places') if words else ''
    pair = ('<div class="browse-adjust-pair" style="display:flex;align-items:center;gap:4px">'
            '<i style="width:16px;height:16px;display:inline-block"></i>'
            '<div class="q-slider" style="width:80px;height:20px"></div></div>')
    menu = ''.join(
        f'<div class="q-item browse-menu-item{" browse-image-hide-entry" if action == "hide-image" else ""}"'
        f' data-image-entry="{action}" tabindex="0">{words}</div>' for words, _icon, action in PHONE_IMAGE_MENU)
    return f"""
<div class="viewer-panels">
<div id="card" class="browse-image-card" style="width:{card_width}px">
  <div id="head" class="browse-image-head" style="display:flex;flex-wrap:wrap;align-items:center;justify-content:space-between">
    <div class="browse-image-sources" style="display:flex;gap:4px;align-items:center">{chips}</div>
    {links}
    <div class="browse-image-tools" style="display:flex;align-items:center">
      <div class="browse-fs-nav">{_button('', 'previous-page-arrow')}{_button('', 'next-page-arrow')}</div>
      <div class="browse-image-group" style="display:flex">{_button('', 'zoom-out')}{_button('', 'zoom-in')}</div>
      <div id="view" class="browse-image-group browse-wide-only" style="display:flex">{view}</div>
      <div class="browse-image-group" style="display:flex">
        {_button('', 'fullscreen')}{_button('browse-image-hide browse-wide-only', 'hide-image')}
        {_button('browse-phone-only browse-image-more', '')}
      </div>
    </div>
  </div>
  <div id="adjust" class="browse-image-adjust browse-reset-row{' is-open' if adjust_open else ''}"
       style="flex-wrap:wrap;align-items:center;gap:6px;padding:4px 12px">
    <div class="browse-adjust-pair browse-rotate-pair" style="display:flex;align-items:center;gap:4px">
      <i style="width:16px;height:16px;display:inline-block"></i><div class="q-slider browse-rotate-slider" style="width:96px;height:20px"></div>
    </div>
    {pair}{pair}{pair}
    {_button('', '')}
    <button class="q-btn browse-reset-image" aria-label="Reset Image" style="display:inline-flex;align-items:center;height:34px">
      <i style="width:20px;height:20px;display:inline-block"></i><div class="browse-reset-words">Reset Image</div>
    </button>
  </div>
</div>
</div>""", menu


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


def _page(browser, *, width: int, sources: int = 2, card_width: int, bodleian: bool = False,
          adjust_open: bool = True, reading: bool = False, words: bool = False, gap: bool = False):
    css, script = _viewer_parts()
    root = 'browse-root browse-reading' if reading else 'browse-root'
    bar = '<div class="browse-reading-bar"></div>' if reading else ''
    page = browser.new_page(viewport={'width': width, 'height': 800})
    card, menu = _card(sources=sources, card_width=card_width, bodleian=bodleian, adjust_open=adjust_open, words=words, gap=gap)
    page.set_content(
        f'<!doctype html><html><head><meta charset="utf-8"><style>{css}</style>{browse_reading.STYLES}</head>'
        f'<body style="margin:0;font:14px sans-serif"><div class="{root}"><div class="browse-content">{bar}'
        f'{card}</div></div><div id="menu" class="q-menu browse-more-menu browse-image-menu">{menu}</div>'
        f'</body></html>')
    page.add_script_tag(content='window.createManuscriptViewer = function() { return {}; };')
    page.add_script_tag(content=script)
    # each head button records its press; each ⋮ entry runs its own handler, as NiceGUI runs it
    page.evaluate("""(entries) => {
        window.pressed = [];
        document.querySelectorAll('#head [data-action]').forEach(b =>
            b.addEventListener('click', () => window.pressed.push(b.dataset.action)));
        document.querySelectorAll('[data-image-entry]').forEach(item =>
            item.addEventListener('click', eval(entries[item.dataset.imageEntry])));
    }""", {action: _press_js(action) for _w, _i, action in PHONE_IMAGE_MENU})
    _settle(page)                # the observers' first pass
    return page


def _settle(page):
    """Until the page's observers have run: a few drawn frames, however slow the computer is."""
    page.wait_for_timeout(150)
    page.evaluate('''() => new Promise((done) => {
        let left = 4;
        const frame = () => (--left ? requestAnimationFrame(frame) : setTimeout(done, 0));
        requestAnimationFrame(frame);
    })''')


def _shown(page) -> dict:
    return page.evaluate("""() => {
        const head = document.getElementById('head'), adjust = document.getElementById('adjust');
        const seen = (el) => !!el && getComputedStyle(el).display !== 'none' && el.offsetParent !== null;
        const one = (s) => head.querySelector(s);
        return {roomy: 'roomy' in head.dataset, view: seen(one('#view')), hide: seen(one('[data-action="hide-image"]')),
                more: seen(one('.browse-image-more')), headH: Math.round(head.getBoundingClientRect().height),
                hideEntry: getComputedStyle(document.querySelector('[data-image-entry="hide-image"]')).display !== 'none',
                words: seen(adjust.querySelector('.browse-reset-words'))};
    }""")


def _set_full_screen(page, on: bool):
    page.evaluate(f"() => document.getElementById('card').classList.toggle('fullscreen-mode', {json.dumps(on)})")
    _settle(page)


def test_a_phone_with_two_sources_keeps_the_view_in_its_menu_and_full_screen_shows_it(browser):
    page = _page(browser, width=390, card_width=350)
    shown = _shown(page)
    assert not shown['roomy'] and shown['headH'] < 50, shown       # one line, the view in the ⋮
    assert (shown['view'], shown['hide'], shown['more']) == (False, False, True)
    # full screen: the card takes the window, the sources go, its page arrows come, and the tools fit
    _set_full_screen(page, True)
    shown = _shown(page)
    assert shown['roomy'] and shown['headH'] < 50, shown
    assert (shown['view'], shown['hide'], shown['more']) == (True, False, False), 'no Hide image in full screen'
    assert not shown['hideEntry']
    # out of it again: back in the ⋮
    _set_full_screen(page, False)
    shown = _shown(page)
    assert (shown['roomy'], shown['view'], shown['more']) == (False, False, True), shown
    page.close()


def test_the_word_places_button_comes_with_the_places_and_the_head_is_fitted_again(browser):
    """In sight only while the page's words have places (word_positions.js marks the page): the tools then have
    one more button, and in a narrow phone's full screen go back to the ⋮, on one line either way."""
    page = _page(browser, width=390, card_width=350, words=True)
    page.add_style_tag(content='html:not([data-word-places]) .word-places-switch { display: none !important; }')
    _set_full_screen(page, True)
    for places, roomy in ((False, True), (True, False), (False, True)):
        page.evaluate(f"() => document.documentElement.toggleAttribute('data-word-places', {json.dumps(places)})")
        page.wait_for_timeout(100)
        shown = _shown(page)
        assert (shown['roomy'], shown['more']) == (roomy, not roomy) and shown['headH'] < 50, (places, shown)
    page.close()


def test_with_the_gap_tool_as_well_a_phones_head_stays_one_line_and_its_tools_in_the_menu(browser):
    page = _page(browser, width=390, card_width=350, gap=True)
    for full_screen in (False, True):
        _set_full_screen(page, full_screen)
        shown = _shown(page)
        assert (shown['headH'] < 50, shown['view'], shown['more']) == (True, False, True), shown
    page.close()


@pytest.mark.parametrize('gap', [False, True])
def test_a_wider_phone_shows_the_view_and_hide_image_and_no_menu(browser, gap):
    page = _page(browser, width=600, sources=1, card_width=560, gap=gap)
    shown = _shown(page)
    assert shown['roomy'] and shown['headH'] < 50, shown
    assert (shown['view'], shown['hide'], shown['more']) == (True, True, False)
    page.close()


def test_the_tools_stay_in_the_menu_where_they_would_take_a_line_beside_other_links(browser):
    """The Bodleian's links share the head's line with zoom, full screen and the ⋮; the view beside them
    would push the tools to a line of their own (counted by the buttons alone, they are all on one line
    while the head grows a line)."""
    page = _page(browser, width=390, sources=0, card_width=350, bodleian=True)
    shown = _shown(page)
    assert not shown['roomy'] and shown['headH'] < 50, shown
    assert (shown['view'], shown['more']) == (False, True)
    page.close()


def test_each_menu_entry_presses_the_one_button_it_names(browser):
    page = _page(browser, width=390, card_width=350, gap=True)
    for _words, _icon, action in PHONE_IMAGE_MENU:
        sel = f'.browse-image-head .q-btn[data-action="{action}"]'
        assert page.evaluate(f'() => document.querySelectorAll({json.dumps(sel)}).length') == 1, action
        page.evaluate(f"() => document.querySelector('[data-image-entry=\"{action}\"]').click()")
    assert page.evaluate('() => window.pressed') == [action for _w, _i, action in PHONE_IMAGE_MENU]
    page.close()


def test_the_reading_mode_offers_no_hide_image_anywhere(browser):
    # a narrow phone: the view in the ⋮, which has no Hide image; a wider one: in sight, without it
    for width, sources, card_width, menu in ((390, 2, 350, True), (600, 1, 560, False)):
        page = _page(browser, width=width, sources=sources, card_width=card_width, reading=True)
        shown = _shown(page)
        assert shown['more'] is menu and shown['view'] is not menu, (width, shown)
        assert (shown['hide'], shown['hideEntry']) == (False, False), (width, shown)
        page.close()


def test_reset_images_words_only_where_they_add_no_line(browser):
    # a phone's row: the icon alone (its words took a third line)
    page = _page(browser, width=390, card_width=300)
    assert _shown(page)['words'] is False
    page.close()
    # a wide row, opened after the page is drawn: the words beside the icon, and still there after the
    # server rewrites the row's classes as it hears the row opened (Vue sets them whole)
    page = _page(browser, width=1000, card_width=900, adjust_open=False)
    assert _shown(page)['words'] is False
    page.evaluate("() => document.getElementById('adjust').classList.add('is-open')")
    page.wait_for_timeout(150)
    assert _shown(page)['words'] is True
    page.evaluate("() => { document.getElementById('adjust').className = 'browse-image-adjust browse-reset-row is-open'; }")
    page.wait_for_timeout(150)
    assert _shown(page)['words'] is True
    page.close()
