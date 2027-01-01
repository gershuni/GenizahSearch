# -*- coding: utf-8 -*-
"""Render-smoke: full screen in the search page's Quick View (web/pages/search_results.py).

Full screen used to hide the info bar and little else: the panels kept the content's width cap
(1152 px on a 1600 px window, measured 2026-12-13) and gained 60 px of height. It now takes the
whole window, and the browser's own full screen is asked for in the click
(``_QUICK_VIEW_FULLSCREEN_JS``, run in the browser; tests/test_quick_view_fullscreen_browser.py drives
it in Chromium). Drives the real dialog over the stubs of
test_quick_view_without_automatic_text_render_smoke.py. Pinned here, on the server's side:

* Full screen marks the card, drops the content's width cap, draws the full-screen layout and turns
  the header button into Exit Fullscreen (icon, label, tooltip), the one Exit there is (a second in
  full screen's own bar read as two, owner's UAT 2026-12-22); it again puts all of it back;
* another result keeps full screen;
* the button carries the browser's click handler for the dialog's own card; the dialog's ``hide``
  leaves the browser's full screen.
"""
from __future__ import annotations

from nicegui import ui

from tests.render_smoke.test_quick_view_arrow_keys_render_smoke import (
    _dialog, _listeners, _open, _tooltip,
)
from tests.render_smoke.test_quick_view_without_automatic_text_render_smoke import (
    _button, _click, _labels, _run, _wait_until,
)
from web.pages import search_results
from web.pages.search_results import QUICK_VIEW_FULLSCREEN_CLASS, QUICK_VIEW_KEY_ATTR

CAP = search_results._QUICK_VIEW_CONTENT_CAP


def _card(user):
    [card] = [c for c in _dialog(user).default_slot.children if isinstance(c, ui.card)]
    return card


def _content(user):
    [content] = [e for e in _card(user).descendants() if 'adv-content' in e.classes]
    return content


def _header_button(user):
    """The header's Full screen button: its label says which way it goes."""
    found = _button(user, 'Fullscreen') + [b for b in _button(user, 'Exit Fullscreen') if b.props.get('color') == 'white']
    assert len(found) == 1, found
    return found[0]


def _header_tip(button):
    [tip] = [c for c in button.default_slot.children if isinstance(c, ui.tooltip)]
    return tip.text


def _fullscreen_drawn(user):
    """Full screen's own layout (its bar and panes) is on screen."""
    return any('qv-fs-bar' in e.classes for e in _card(user).descendants())


def _click_js(button):
    return [listener.js_handler for listener in _listeners(button, 'click') if listener.js_handler]


def _assert_normal(user):
    assert QUICK_VIEW_FULLSCREEN_CLASS not in _card(user).classes
    assert CAP in _content(user).classes, 'the content lost its width cap outside full screen'
    header = _header_button(user)
    assert header.props.get('icon') == 'fullscreen' and header.props.get('aria-label') == 'Fullscreen'
    assert _header_tip(header) == 'Fullscreen (F)'
    assert header.props.get(QUICK_VIEW_KEY_ATTR) == 'fullscreen', 'F has no button to press'
    assert not _fullscreen_drawn(user)


def _assert_fullscreen(user):
    assert QUICK_VIEW_FULLSCREEN_CLASS in _card(user).classes
    assert CAP not in _content(user).classes, 'full screen kept the width cap'
    header = _header_button(user)
    assert header.props.get('icon') == 'fullscreen_exit' and header.props.get('aria-label') == 'Exit Fullscreen'
    assert _header_tip(header) == 'Exit Fullscreen (F)'
    assert header.props.get(QUICK_VIEW_KEY_ATTR) == 'fullscreen', 'F cannot leave full screen'
    assert _fullscreen_drawn(user)
    assert _button(user, 'Exit Fullscreen') == [header], 'full screen has a second Exit beside the header\'s'


async def _enter(user):
    _click(user, _header_button(user))
    await _wait_until(lambda: _fullscreen_drawn(user))
    _assert_fullscreen(user)


def test_full_screen_takes_the_whole_window_and_the_header_button_puts_it_back():
    async def driver(user):
        await _open(user)
        _assert_normal(user)
        await _enter(user)
        assert 'Page 2/2' in _labels(user), 'the full-screen layout was not drawn'
        assert not _button(user, 'Copy Text'), 'the normal layout is still drawn'
        _click(user, _header_button(user))
        await _wait_until(lambda: _button(user, 'Copy Text'))
        _assert_normal(user)

    _run(driver)


def test_full_screen_has_the_normal_layouts_image_card_and_its_text_fills_its_pane():
    # Until the design review of 2026-12 full screen had zoom, one turn and reset, and no credit; its text
    # sat against the pane's far side. Hide image stays the normal layout's: full screen is text and image.
    async def driver(user):
        await _open(user)
        await _enter(user)
        for name in ('Zoom out', 'Zoom in', 'Rotate Left', 'Rotate Right', 'Reset View', 'Measure', 'Image adjustments',
                     'Invert Colors', 'Reset Image'):
            assert len(_button(user, name)) == 1, name
        assert not _button(user, 'Hide image')
        elements = list(_card(user).descendants())
        [image_card] = [e for e in elements if 'qv-fs-image' in e.classes]
        image_parts = list(image_card.descendants())
        assert [e for e in image_parts if 'adv-image-head' in e.classes]
        assert [e for e in image_parts if 'browse-image-credit' in e.classes], 'full screen has no credit'
        assert [e for e in elements if isinstance(e, ui.scroll_area) and 'adv-text-scroll' in e.classes]

    _run(driver)


def test_another_result_keeps_full_screen():
    async def driver(user):
        await _open(user)
        await _enter(user)
        [following] = _button(user, 'Next')
        _click(user, following)
        await _wait_until(lambda: 'Result 2 / 2' in _labels(user))
        await _wait_until(lambda: _fullscreen_drawn(user))
        assert 'Result 2 / 2' in _labels(user)
        _assert_fullscreen(user)

    _run(driver)


def test_the_button_asks_the_browser_and_hide_leaves_its_full_screen():
    async def driver(user):
        await _open(user)
        expected = search_results._quick_view_fullscreen_js(_card(user).html_id)
        assert f"getElementById('{_card(user).html_id}')" in expected
        assert _click_js(_header_button(user)) == [expected], 'the header button does not ask the browser'
        await _enter(user)
        assert _click_js(_header_button(user)) == [expected], 'Exit does not leave the browser\'s full screen'
        hides = [h.js_handler for h in _listeners(_dialog(user), 'hide')]
        assert search_results._QUICK_VIEW_FULLSCREEN_OFF_JS in hides, 'closing would keep the browser full screen'

    _run(driver)


def test_the_page_buttons_keep_their_names_in_full_screen():
    """The arrow keys (Shift) press them there too."""
    async def driver(user):
        await _open(user)
        await _enter(user)
        names = sorted(b.props.get(search_results.QUICK_VIEW_KEY_ATTR) for b in _card(user).descendants()
                       if isinstance(b, ui.button) and b.props.get(search_results.QUICK_VIEW_KEY_ATTR))
        assert names == ['fullscreen', 'next-page', 'next-result', 'prev-page', 'prev-result'], names
        [prev_page] = [b for b in _card(user).descendants() if isinstance(b, ui.button)
                       and b.props.get(search_results.QUICK_VIEW_KEY_ATTR) == 'prev-page']
        assert _tooltip(user, prev_page) == 'Previous Page (Shift+←)'

    _run(driver)
