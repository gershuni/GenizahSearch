# -*- coding: utf-8 -*-
"""Render-smoke: the arrow keys in the search page's Quick View (web/pages/search_results.py).

The arrows go to the previous / next result, with Shift to the previous / next page, by pressing those
buttons: ``_QUICK_VIEW_KEYS_JS`` runs in the browser (tests/test_quick_view_keys_browser.py drives it in
Chromium). Drives the real dialog (``open_advanced_dialog``) over the stubs of
test_quick_view_without_automatic_text_render_smoke.py. Pinned here, on the server's side:

* the dialog adds the listener on its ``show``, for its own card and in the page's direction, and takes
  it off on its ``hide`` -- nothing listens while Quick View is closed;
* the buttons the script presses carry their names (the header's result buttons, the page buttons beside
  the text and in full screen), and pressing a named button does what its name says;
* the first result's Previous and the last's Next are disabled, and so are the first page's and the last
  page's, so the script presses nothing there; a result opened on its own has neither;
* the tooltips name the keys, mirrored in Hebrew.
"""
from __future__ import annotations

from types import SimpleNamespace

from nicegui import ui

from tests.render_smoke.test_quick_view_without_automatic_text_render_smoke import (
    RESULTS, _button, _click, _elements, _html, _labels, _run, _wait_until,
)
from web.pages import search_results
from web.pages.search_results import QUICK_VIEW_KEY_ATTR
from web.translations import tr, using_language

PAGE = '/_render_smoke/quick-view-arrow-keys'


@ui.page(PAGE)
def _quick_view_page(case: str = 'hit,no-edition', lang: str = 'en'):
    # 'a,b': two results, opened on the first; one: a result opened on its own (no result navigation)
    results = [RESULTS[c] for c in case.split(',')]
    search_state = SimpleNamespace(displayed_results=results, title_translations={}, printed_ids=set(),
                                   translation_data={})
    with using_language(lang):
        search_results.open_advanced_dialog(search_state, SimpleNamespace(), 0 if len(results) > 1 else None,
                                            results[0])


def _dialog(user):
    [dialog] = [e for e in _elements(user) if isinstance(e, ui.dialog)]
    return dialog


def _listeners(element, event):
    return [listener for listener in element._event_listeners.values() if listener.type == event]


def _named(user, name):
    return [b for b in _elements(user) if isinstance(b, ui.button) and b.props.get(QUICK_VIEW_KEY_ATTR) == name]


def _one(user, name):
    found = _named(user, name)
    assert len(found) == 1, f'{len(found)} buttons named {name!r}'
    return found[0]


def _tooltip(user, button):
    """The tooltip's text: NiceGUI's tooltip is an element of its own, targeting the button by its id, or
    (the full-screen button's, whose text changes) the button's child."""
    [tip] = ([e for e in _elements(user) if isinstance(e, ui.tooltip) and e.props.get('target') == f'#{button.html_id}']
             or [c for c in button.default_slot.children if isinstance(c, ui.tooltip)])
    return tip.text


async def _open(user, case='hit,no-edition', lang='en'):
    """Quick View open on the first result's page 2 of 2, its text drawn."""
    await user.open(f'{PAGE}?case={case}&lang={lang}')
    await _wait_until(lambda: 'שנייה' in _html(user) and _named(user, 'prev-page'))
    assert _named(user, 'prev-page'), 'the page buttons were never drawn'


def test_the_dialog_adds_the_key_listener_on_show_for_its_card_and_takes_it_off_on_hide():
    for lang, rtl in (('en', False), ('he', True)):
        async def driver(user, lang=lang, rtl=rtl):
            await _open(user, lang=lang)
            dialog = _dialog(user)
            [card] = [c for c in dialog.default_slot.children if isinstance(c, ui.card)]
            [show] = _listeners(dialog, 'show')
            [hide] = [h for h in _listeners(dialog, 'hide')
                      if h.js_handler == search_results._QUICK_VIEW_KEYS_OFF_JS]
            assert show.js_handler == search_results._quick_view_keys_js(card.html_id, rtl), lang
            assert f"const root = '{card.html_id}', rtl = {'true' if rtl else 'false'}" in show.js_handler, lang
            assert "document.removeEventListener('keydown'" in hide.js_handler
            # The browser alone: no round trip to the server for a key.
            assert show.handler is None and hide.handler is None

        _run(driver)


def test_the_named_buttons_are_the_dialog_s_own_and_disabled_at_either_end():
    async def driver(user):
        await _open(user)
        # Result 1 of 2, page 2 of 2.
        assert not _one(user, 'prev-result').enabled and _one(user, 'next-result').enabled
        assert _one(user, 'prev-page').enabled and not _one(user, 'next-page').enabled
        assert _one(user, 'prev-result') is _button(user, 'Previous')[0]
        assert _one(user, 'next-result') is _button(user, 'Next')[0]

        _click(user, _one(user, 'prev-page'))
        await _wait_until(lambda: 'Page 1' in _labels(user))
        assert 'Page 1' in _labels(user), sorted(_labels(user))
        assert not _one(user, 'prev-page').enabled and _one(user, 'next-page').enabled

        _click(user, _one(user, 'next-page'))
        await _wait_until(lambda: 'Page 2' in _labels(user))
        assert 'Page 2' in _labels(user), sorted(_labels(user))

        _click(user, _one(user, 'next-result'))
        await _wait_until(lambda: 'Result 2 / 2' in _labels(user))
        assert 'Result 2 / 2' in _labels(user), sorted(_labels(user))
        assert _one(user, 'prev-result').enabled and not _one(user, 'next-result').enabled

        _click(user, _one(user, 'prev-result'))
        await _wait_until(lambda: 'Result 1 / 2' in _labels(user))
        assert 'Result 1 / 2' in _labels(user), sorted(_labels(user))

    _run(driver)


def test_full_screen_names_its_own_page_buttons():
    async def driver(user):
        await _open(user)
        [fullscreen] = _button(user, 'Fullscreen')
        _click(user, fullscreen)
        def exit_button():   # full screen's own Exit (the header button reads Exit Fullscreen too)
            return [b for b in _button(user, 'Exit Fullscreen')
                    if search_results.QUICK_VIEW_FULLSCREEN_EXIT_ATTR in b.props]
        await _wait_until(exit_button)
        assert exit_button(), 'full screen never drawn'
        # Only full screen's pair now: the text's went with the redraw.
        assert _one(user, 'prev-page').props.get('size') == 'sm'
        assert not _one(user, 'next-page').enabled
        _click(user, _one(user, 'prev-page'))
        await _wait_until(lambda: 'Page 1/2' in _labels(user))
        assert 'Page 1/2' in _labels(user), sorted(_labels(user))
        assert not _one(user, 'prev-page').enabled and _one(user, 'next-page').enabled

    _run(driver)


def test_a_result_opened_on_its_own_has_no_result_to_go_to():
    async def driver(user):
        await _open(user, case='hit')
        assert not _one(user, 'prev-result').enabled and not _one(user, 'next-result').enabled
        assert _one(user, 'prev-page').enabled

    _run(driver)


def test_the_tooltips_name_the_keys_mirrored_in_hebrew():
    for lang, forward, back in (('en', '→', '←'), ('he', '←', '→')):
        async def driver(user, lang=lang, forward=forward, back=back):
            await _open(user, lang=lang)
            with using_language(lang):
                expected = {
                    'next-result': f"{tr('Next')} ({forward})",
                    'prev-result': f"{tr('Previous')} ({back})",
                    'next-page': f"{tr('Next Page')} (Shift+{forward})",
                    'prev-page': f"{tr('Previous Page')} (Shift+{back})",
                    'fullscreen': f"{tr('Fullscreen')} (F)",
                }
            for name, text in expected.items():
                assert _tooltip(user, _one(user, name)) == text, (lang, name)

        _run(driver)
