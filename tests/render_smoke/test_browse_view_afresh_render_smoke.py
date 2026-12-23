# -*- coding: utf-8 -*-
"""Render-smoke: every new /browse image starts from the whole page, upright and unadjusted.

A page turn, another library's photograph and another manuscript are each a new image: what
the reader set for one is not what the next needs (decided 2026-12-13). The rotation used to
carry over into the next manuscript. A reload of the same page (after a correction or a
comment) keeps the view, and a click on the library already on screen draws nothing. The
adjustments are applied in the browser and the page only keeps them, and full screen has its
own page buttons. Harness: ``test_browse_button_icons_render_smoke``; the browser side is
``tests/js/manuscript_viewer_zoom_check.js``.
"""
from __future__ import annotations

import asyncio
import threading
from dataclasses import replace
from unittest.mock import AsyncMock, MagicMock, patch

from nicegui import ui

from tests.render_smoke.test_browse_button_icons_render_smoke import (
    OPEN_PAGE,
    SID,
    SWITCH_PAGE,
    _all_elements,
    _button,
    _button_with_tooltip,
    _buttons,
    _click,
    _external_images,
    _open_browse,
    _run_browse,
    _service,
    _wait_until,
)
from tests.render_smoke.test_browse_zoom_render_smoke import _image_markup, _rebuild, _tell_the_page
from tests.render_smoke.test_home_teaser_render_smoke import _run_home_smoke
from web.pages import browse
from web.pages.browse_image_tools import (
    ADJUST_TOGGLE_JS,
    INVERT_JS,
    RESET_IMAGE_ICON,
    RESET_IMAGE_JS,
    VIEW_AFRESH_JS,
)

NEXT_PAGE = replace(OPEN_PAGE, uid='u1-2', p_num=2, current_idx=2)
THIRD_PAGE = replace(OPEN_PAGE, uid='u1-3', p_num=3, current_idx=3)
OTHER_MANUSCRIPT = replace(OPEN_PAGE, sys_id='990000000000000002', shelfmark='T-S 12.002', uid='u2')


def _image_element(user):
    found = [e for e in _all_elements(user) if isinstance(e, ui.html) and 'class="zoomable-image"' in e.content]
    return found[0] if found else None


async def _settled_image(user, quiet=1.0, limit=15.0):
    """The image once nothing has redrawn it for ``quiet`` seconds: Phase B's enrichment
    draws the page again in its own time, which a check of what a click draws must wait out."""
    loop = asyncio.get_running_loop()
    end = loop.time() + limit
    shown, since = _image_element(user), loop.time()
    while loop.time() < end:
        await asyncio.sleep(0.1)
        now = _image_element(user)
        if now is not shown:
            shown, since = now, loop.time()
        elif loop.time() - since >= quiet:
            return shown
    raise AssertionError('the image never settled')


def _slider(user, label):
    [slider] = [e for e in _all_elements(user) if isinstance(e, ui.slider) and e.props.get('aria-label') == label]
    return slider


def _set(user, slider, value):
    """The reader moves the slider (the client's update:model-value reaching the server)."""
    with user._client:
        slider.value = value


def _action_button(user, action):
    [button] = [b for b in _buttons(user) if b.props.get('data-action') == action]
    return button


async def _turn_the_page(user):
    old = _image_element(user)
    _click(user, _action_button(user, 'next'))
    await _wait_until(lambda: _image_element(user) is not None and _image_element(user) is not old)
    assert _image_element(user) is not old, 'the next page was not drawn'


def _set_a_view(user):
    _tell_the_page(user, {'scale': 2.25, 'seq': 1})
    _click(user, _button_with_tooltip(user, 'Rotate Left'))
    _set(user, _slider(user, 'Brightness'), 30)
    _set(user, _slider(user, 'Gamma'), 150)


async def _load_and_watch(user, page):
    """The next load returns ``page``; what it sent to the browser."""
    browse.get_service().get_browse_page.return_value = page
    with patch.object(user._client, 'run_javascript', wraps=user._client.run_javascript) as run_js:
        await _turn_the_page(user)
    return ' '.join(str(c.args[0]) for c in run_js.call_args_list)


def _assert_afresh(user, sent):
    assert VIEW_AFRESH_JS in sent, sent
    markup = _image_markup(user)
    assert 'scale(1.0)' in markup and 'rotate(0deg)' in markup, markup
    assert _slider(user, 'Brightness').value == 0
    assert _slider(user, 'Gamma').value == 100


def test_every_new_page_starts_afresh_and_the_same_page_again_keeps_the_view():
    async def driver(user):
        await _open_browse(user, lambda texts: 'Metadata' in texts)
        _set_a_view(user)
        # The same page loaded again (as after a correction): the same image, the view kept.
        sent = await _load_and_watch(user, OPEN_PAGE)
        assert VIEW_AFRESH_JS not in sent, sent
        markup = _image_markup(user)
        assert 'scale(2.25)' in markup and 'rotate(-90deg)' in markup, markup
        assert _slider(user, 'Brightness').value == 30

        # The next page: a new image.
        _assert_afresh(user, await _load_and_watch(user, NEXT_PAGE))

        # Another manuscript: a new image, the rotation not carried into it.
        _set_a_view(user)
        _assert_afresh(user, await _load_and_watch(user, OTHER_MANUSCRIPT))

    _run_browse(OPEN_PAGE, driver)


def test_a_load_overtaken_during_its_title_lookup_leaves_the_newer_page_alone():
    """Load A pauses in its title lookup; load B draws the next page and the reader zooms
    there; A then resumes. It must not reset B's page (nor redraw it)."""
    entered, release = threading.Event(), threading.Event()
    hold = {'armed': False}

    class _Titles:
        def __init__(self, *a, **k):
            pass

        def titles_available(self):
            if hold['armed']:
                hold['armed'] = False
                entered.set()
                release.wait(10)
            return False

        def close(self):
            pass

    async def driver(user):
        await _open_browse(user, lambda texts: 'Metadata' in texts)
        try:
            hold['armed'] = True
            browse.get_service().get_browse_page.return_value = NEXT_PAGE
            _click(user, _action_button(user, 'next'))           # load A
            await _wait_until(entered.is_set)
            assert entered.is_set(), 'load A never reached its title lookup'
            await _turn_the_page_to(user, THIRD_PAGE)              # load B, drawn
            _set_a_view(user)
            shown = await _settled_image(user)
            with patch.object(user._client, 'run_javascript', wraps=user._client.run_javascript) as run_js:
                release.set()                                      # A resumes
                await asyncio.sleep(0.5)
            sent = ' '.join(str(c.args[0]) for c in run_js.call_args_list)
            assert VIEW_AFRESH_JS not in sent, 'the overtaken load reset the newer page'
            assert _image_element(user) is shown, 'the overtaken load drew the page again'
            # The view is kept in the page's state; the markup shows it only once the page is
            # drawn again, and Phase B's redraw may or may not have come after the zoom (it
            # failed about one run in three when it came first). Draw it again here.
            _rebuild(user)
            await _wait_until(lambda: _image_element(user) not in (None, shown))
            markup = _image_markup(user)
            assert 'scale(2.25)' in markup and 'rotate(-90deg)' in markup, markup
            assert _slider(user, 'Brightness').value == 30
        finally:
            release.set()

    async def _turn_the_page_to(user, page):
        browse.get_service().get_browse_page.return_value = page
        await _turn_the_page(user)

    with patch('shared.translation_service.TranslationService', _Titles):
        _run_browse(OPEN_PAGE, driver)


def test_another_library_starts_afresh_and_the_one_on_screen_draws_nothing():
    svc = _service(SWITCH_PAGE)

    async def driver(user):
        await _open_browse(user, lambda texts: {'NLI', 'Cambridge'} <= {b.text for b in _buttons(user)})
        _tell_the_page(user, {'scale': 2.25, 'seq': 1})
        _rebuild(user)
        await _wait_until(lambda: 'scale(2.25)' in _image_markup(user))
        shown = await _settled_image(user)
        [nli] = _button(user, 'NLI')  # the library on screen
        _click(user, nli)
        await asyncio.sleep(0.3)
        assert _image_element(user) is shown, 'the library on screen was drawn again'
        [cudl] = _button(user, 'Cambridge')
        with patch.object(user._client, 'run_javascript', wraps=user._client.run_javascript) as run_js:
            _click(user, cudl)
            await _wait_until(lambda: f'/api/cambridge_image/{SID}' in _image_markup(user))
        sent = ' '.join(str(c.args[0]) for c in run_js.call_args_list)
        assert VIEW_AFRESH_JS in sent, sent
        assert 'scale(1.0)' in _image_markup(user), 'the other library kept the zoom'

    crossref = MagicMock()
    crossref.is_available.return_value = False
    with patch.object(browse, 'get_service', return_value=svc), \
            patch('shared.nli_crossref_service.get_nli_crossref_service', return_value=crossref), \
            patch('web.components.image_resolution.resolve_external_images', side_effect=_external_images(SWITCH_PAGE)), \
            patch.object(browse, 'load_connected_fragments_into', AsyncMock()), \
            patch.object(browse.GlobalAuthState, 'is_logged_in', return_value=True), \
            patch.object(browse.GlobalAuthState, 'get_user_id', return_value=None):
        _run_home_smoke(driver, lang='en')


def test_the_adjustments_apply_in_the_browser_and_a_rebuild_keeps_them():
    async def driver(user):
        await _open_browse(user, lambda texts: 'Metadata' in texts)
        brightness = _slider(user, 'Brightness')
        # (NiceGUI stores the event name camelCase: update:modelValue)
        live = [l.js_handler for l in brightness._event_listeners.values()
                if l.type.replace('-v', 'V') == 'update:modelValue' and l.js_handler]
        assert live == ["(value) => { if (window.browseAdjust) window.browseAdjust('brightness', value); }"]
        with patch.object(ui, 'run_javascript') as run_js:
            _set(user, brightness, -40)
        run_js.assert_not_called()  # applied in the browser already
        _rebuild(user)
        await _wait_until(lambda: _slider(user, 'Brightness') is not brightness)
        assert _slider(user, 'Brightness').value == -40

        # Invert flips in the browser and says the new state; the page keeps it.
        [invert] = [b for b in _buttons(user) if b.props.get('aria-label') == 'Invert Colors']
        [listener] = [l for l in invert._event_listeners.values() if l.type == 'click']
        assert listener.js_handler == INVERT_JS and listener.handler is not None

        # Reset Image: an icon of its own, not Reset View's, its words beside it where they add no line
        # (the browser decides: test_browse_image_head_fit_browser); done in the browser, recorded here,
        # the zoom kept.
        _tell_the_page(user, {'scale': 1.5, 'seq': 2})
        [reset] = [b for b in _buttons(user) if b.props.get('aria-label') == 'Reset Image']
        assert reset.props.get('icon') == RESET_IMAGE_ICON != 'restart_alt'
        assert [w.text for w in reset.descendants() if 'browse-reset-words' in w.classes] == ['Reset Image']
        [listener] = [l for l in reset._event_listeners.values() if l.type == 'click']
        assert listener.js_handler == RESET_IMAGE_JS
        with patch.object(ui, 'run_javascript') as run_js:
            _click(user, reset)
        run_js.assert_not_called()
        assert _slider(user, 'Brightness').value == 0
        _rebuild(user)
        await _wait_until(lambda: 'scale(1.5)' in _image_markup(user))
        assert _slider(user, 'Brightness').value == 0

    _run_browse(OPEN_PAGE, driver)


def test_the_tune_row_opens_in_the_browser_and_stays_open_on_the_next_page():
    async def driver(user):
        await _open_browse(user, lambda texts: 'Metadata' in texts)
        toggle = _button_with_tooltip(user, 'Image adjustments')
        [listener] = [l for l in toggle._event_listeners.values() if l.type == 'click']
        assert listener.js_handler == ADJUST_TOGGLE_JS
        _click(user, toggle)
        await _turn_the_page(user)
        [row] = [e for e in _all_elements(user) if isinstance(e, ui.row) and 'browse-image-adjust' in e.classes]
        assert 'is-open' in row.classes

    _run_browse(OPEN_PAGE, driver)


def test_full_screen_has_its_own_page_buttons():
    async def driver(user):
        await _open_browse(user, lambda texts: 'Metadata' in texts)
        [nav] = [e for e in _all_elements(user) if isinstance(e, ui.row) and 'browse-fs-nav' in e.classes]
        prev_, next_ = [c for c in nav.default_slot.children if isinstance(c, ui.button)]
        assert prev_.props.get('aria-label') == 'Previous Page' and next_.props.get('aria-label') == 'Next Page'
        assert 'disabled' in prev_.props and 'disabled' not in next_.props  # page 1 of 3
        assert not prev_.props.get('data-action') and not next_.props.get('data-action'), \
            'the arrow keys click the page buttons, which must come first'
        assert [c.text for c in nav.default_slot.children if isinstance(c, ui.label)] == ['1 / 3']
        await _turn_the_page_with(user, next_)

    async def _turn_the_page_with(user, button):
        old = _image_element(user)
        calls = browse.get_service().get_browse_page.call_count
        _click(user, button)
        await _wait_until(lambda: _image_element(user) is not old)
        assert browse.get_service().get_browse_page.call_count > calls

    _run_browse(OPEN_PAGE, driver)
