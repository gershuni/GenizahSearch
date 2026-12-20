# -*- coding: utf-8 -*-
"""Render-smoke: the Browse page's text buttons carry an icon.

The rules: website only; an icon goes next to the text, and may stand
in for it only where the text would widen a row on a phone. Every control here
keeps its text in the render tree. Where the phone CSS hides that text
(``browse-icon-collapse``), the button keeps its name through ``aria-label``,
so this adds no nameless icon-only buttons; the tracker already lists about
158 of those.

Drives the real ``/browse`` against a stubbed browse service (harness: the
homepage User context of ``test_home_teaser_render_smoke.py``), plus the
enrichment chips through ``populate_bib_catalog_buttons`` on a page of its own.
"""
from __future__ import annotations

import asyncio
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from nicegui import events, ui

from tests.render_smoke.test_home_teaser_render_smoke import _all_elements, _run_home_smoke
from web.pages import browse
from web.pages.browse_enrichment import populate_bib_catalog_buttons
from web.pages.browse_state import BrowseState
from web.services import BrowsePage
from web.translations import using_language

SID = '990000000000000001'
CUDL_URL = 'https://cudl.lib.cam.ac.uk/view/MS-TS-00012-00001'

# A Cambridge fragment with NLI images too, but no Cambridge images of its own:
# each source chip then opens that library's viewer in a new tab.
OPEN_PAGE = BrowsePage(
    uid='u1', p_num=1, text='שלום', full_header='V0.8', total_pages=3, current_idx=1,
    sys_id=SID, shelfmark='T-S 12.001', library_code='CUL',
    is_cambridge=True, external_url=CUDL_URL,
    image_source_info={'nli_fgp': True, 'cambridge': True, 'image_count': 3},
)
# The same fragment WITH Cambridge images: the chips switch the images shown here.
SWITCH_PAGE = replace(OPEN_PAGE, cambridge_images=[{'url': 'https://example.org/iiif/1/full/max/0/default.jpg'}])


def _service(page):
    svc = MagicMock()
    svc.is_ready.return_value = True
    svc.get_browse_page.return_value = page
    svc.get_browse_page_by_fl.return_value = page
    return svc


def _buttons(user):
    return [e for e in _all_elements(user) if isinstance(e, ui.button)]


def _button(user, text):
    found = [b for b in _buttons(user) if b.text == text]
    assert found, f'no {text!r} button; buttons: {sorted({b.text for b in _buttons(user) if b.text})}'
    return found


async def _wait_until(ready, timeout=10.0):
    """Poll until ``ready()`` holds, at most ``timeout`` s; the assertion after
    it says what is missing. Fixed sleeps were too short on Windows CI: the
    page had not drawn its chips 0.5 s after opening (PR #419), while the same
    open takes ~0.25 s on Linux."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not ready() and loop.time() < deadline:
        await asyncio.sleep(0.05)


def _texts(user):
    return [b.text for b in _buttons(user)]


def _labels(user):
    return {e.text for e in _all_elements(user) if isinstance(e, ui.label)}


async def _open_browse(user, ready):
    await user.open(f'/browse?sys_id={SID}')
    await _wait_until(lambda: ready(_texts(user)))


def _button_with_tooltip(user, text):
    """``.tooltip()`` adds a sibling ui.tooltip that targets the button's html id."""
    targets = {t.props.get('target') for t in _all_elements(user)
               if isinstance(t, ui.tooltip) and t.text == text}
    [button] = [b for b in _buttons(user) if f'#{b.html_id}' in targets]
    return button


def _click(user, element):
    """Fire the button's click listeners. Not UserInteraction.click(): these
    handlers rebuild the page, which changes the listener dict it iterates."""
    with user._client:
        for listener in list(element._event_listeners.values()):
            if listener.element_id == element.id and listener.type == 'click':
                args = events.ClickEventArguments(sender=element, client=user._client)
                events.handle_event(listener.handler, args)


def _external_images(page):
    """What the enrichment's resolver answers for *page*: its own library images.

    Since the images-sooner change, Phase B replaces the page's library images with the
    resolver's answer, and an empty answer withdraws them; the real resolver reads the
    metadata cache, empty here, so without this the chips would follow no images at all."""
    return lambda _sys_id, meta_mgr=None: {
        'cambridge_images': list(page.cambridge_images or []),
        'external_provider': page.external_provider or '',
        'cambridge_alignment': page.cambridge_alignment,
        'cambridge_resolution': {},
    }


def _run_browse(page, driver, lang='en', *, crossref=None):
    # The metadata panel's related-fragments loader goes to the network; stub it.
    # The browse enrichment overwrites the stubbed page's image_source_info from
    # nli_crossref.db when that sidecar is present (it is locally, not on CI), so
    # make it absent: the chips must come from the page above, not local data.
    if crossref is None:
        crossref = MagicMock()
        crossref.is_available.return_value = False
    with patch.object(browse, 'get_service', return_value=_service(page)), \
            patch('shared.nli_crossref_service.get_nli_crossref_service', return_value=crossref), \
            patch('web.components.image_resolution.resolve_external_images', side_effect=_external_images(page)), \
            patch.object(browse, 'load_connected_fragments_into', AsyncMock()), \
            patch.object(browse.GlobalAuthState, 'is_logged_in', return_value=True), \
            patch.object(browse.GlobalAuthState, 'get_user_id', return_value=None):
        _run_home_smoke(driver, lang=lang)


def _assert_collapsing(button, icon, text):
    """Icon and text, and a name that survives the phone CSS hiding the text."""
    assert button.props.get('icon') == icon, (text, button.props)
    assert button.text == text
    assert 'browse-icon-collapse' in button.classes
    assert button.props.get('aria-label') == text, button.props


def test_the_lookup_go_button_carries_an_icon_and_keeps_its_text():
    """The lookup's Go. The page's own Go is gone: its arrow, alone on a phone,
    read as forward; the page is chosen from a list (tests/render_smoke/test_browse_phone_top_render_smoke.py)."""
    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        [go] = _button(user, 'Go')
        _assert_collapsing(go, 'search', 'Go')

    _run_browse(OPEN_PAGE, driver)


def test_chips_that_open_a_library_viewer_carry_open_in_new_and_replace_the_icon_button():
    async def driver(user):
        await _open_browse(user, lambda texts: {'NLI', 'Cambridge'} <= set(texts))
        for name in ('NLI', 'Cambridge'):
            [chip] = _button(user, name)
            assert chip.props.get('icon-right') == 'open_in_new', chip.props
        # The chip opens the viewer itself, so the separate icon-only button is gone.
        assert not [b for b in _buttons(user) if not b.text and b.props.get('icon') == 'open_in_new']

    _run_browse(OPEN_PAGE, driver)


def test_chips_that_switch_images_carry_an_image_icon_and_keep_a_named_external_button():
    async def driver(user):
        await _open_browse(user, lambda texts: {'NLI', 'Cambridge'} <= set(texts))
        for name in ('NLI', 'Cambridge'):
            [chip] = _button(user, name)
            assert chip.props.get('icon') == 'image', chip.props
            assert 'browse-icon-wide' in chip.classes
        external = [b for b in _buttons(user) if not b.text and b.props.get('icon') == 'open_in_new']
        assert sorted(b.props.get('aria-label') for b in external) == [
            'Open in Cambridge Digital Library', 'Open in NLI KTIV',
        ]

    _run_browse(SWITCH_PAGE, driver)


def _server_click_listeners(element):
    return [l for l in element._event_listeners.values()
            if l.element_id == element.id and l.type == 'click' and l.handler is not None]


def _js_click_handlers(element):
    return [l.js_handler for l in element._event_listeners.values()
            if l.element_id == element.id and l.type == 'click' and l.js_handler]


def test_library_viewer_chips_open_in_the_browser_without_a_round_trip():
    """The NLI / CUDL buttons sometimes did nothing: they asked the server,
    which sent back window.open after a round trip -- late enough for a popup blocker.
    Cambridge is now a link; NLI opens its tab during the click, then fetches the FL id."""
    async def driver(user):
        await _open_browse(user, lambda texts: {'NLI', 'Cambridge'} <= set(texts))
        [cudl] = _button(user, 'Cambridge')
        assert cudl.props.get('href') == CUDL_URL and cudl.props.get('target') == '_blank', cudl.props
        assert not _server_click_listeners(cudl)
        [nli] = _button(user, 'NLI')
        assert not _server_click_listeners(nli)
        [js] = _js_click_handlers(nli)
        assert js.index('window.open(') < js.index(f'fetch("/api/fl_ids/{SID}")'), js
        assert 'PNX_MANUSCRIPTS' + SID in js

    _run_browse(OPEN_PAGE, driver)


def test_the_external_icon_buttons_beside_switching_chips_open_in_the_browser_too():
    async def driver(user):
        await _open_browse(user, lambda texts: {'NLI', 'Cambridge'} <= set(texts))
        external = {b.props.get('aria-label'): b for b in _buttons(user)
                    if not b.text and b.props.get('icon') == 'open_in_new'}
        cudl = external['Open in Cambridge Digital Library']
        assert cudl.props.get('href') == CUDL_URL and not _server_click_listeners(cudl)
        nli = external['Open in NLI KTIV']
        assert _js_click_handlers(nli) and not _server_click_listeners(nli)

    _run_browse(SWITCH_PAGE, driver)


def _viewer_image_html(user):
    return ' '.join(e.content for e in _all_elements(user)
                    if isinstance(e, ui.html) and 'zoomable-image' in (e.content or ''))


def test_switching_the_image_source_does_not_load_the_page_again():
    """The source chips reloaded the page (load_page): the page dimmed, then Phase B asked
    every enrichment source again and rebuilt the page a second time. Now only the image
    is drawn again, from the page already loaded."""
    svc = _service(SWITCH_PAGE)

    async def driver(user):
        await _open_browse(user, lambda texts: {'NLI', 'Cambridge'} <= set(texts))
        assert f'/api/nli_image_by_sysid/{SID}' in _viewer_image_html(user)
        fetches = svc.get_browse_page.call_count
        [cudl] = _button(user, 'Cambridge')
        _click(user, cudl)
        await _wait_until(lambda: f'/api/cambridge_image/{SID}' in _viewer_image_html(user))
        assert f'/api/cambridge_image/{SID}' in _viewer_image_html(user)
        await asyncio.sleep(0.3)
        assert svc.get_browse_page.call_count == fetches, 'the page was fetched again'

    crossref = MagicMock()
    crossref.is_available.return_value = False
    with patch.object(browse, 'get_service', return_value=svc),             patch('shared.nli_crossref_service.get_nli_crossref_service', return_value=crossref),             patch('web.components.image_resolution.resolve_external_images', side_effect=_external_images(SWITCH_PAGE)),             patch.object(browse, 'load_connected_fragments_into', AsyncMock()),             patch.object(browse.GlobalAuthState, 'is_logged_in', return_value=True),             patch.object(browse.GlobalAuthState, 'get_user_id', return_value=None):
        _run_home_smoke(driver, lang='en')


def test_external_links_carry_open_in_new_after_their_text():
    async def driver(user):
        await _open_browse(user, lambda texts: 'Metadata' in texts)
        [show] = _button(user, 'Metadata')            # its name says the action: "Show Metadata"
        _click(user, show)
        await _wait_until(lambda: {'NLI Ktiv', 'Cambridge CUDL'} <= _labels(user))
        links = {}
        for link in (e for e in _all_elements(user) if isinstance(e, ui.link)):
            children = link.default_slot.children
            labels = [c.text for c in children if isinstance(c, ui.label)]
            icons = [c.props.get('name') for c in children if isinstance(c, ui.icon)]
            if labels:
                links[labels[0]] = (icons, link.props.get('href'), link.classes)
        for text in ('NLI Ktiv', 'Cambridge CUDL'):
            assert text in links, sorted(links)
            icons, href, classes = links[text]
            assert icons == ['open_in_new'], (text, icons)
            assert 'browse-icon-wide' in classes
        assert links['Cambridge CUDL'][1] == CUDL_URL

    _run_browse(OPEN_PAGE, driver)


def test_both_submit_buttons_carry_send_and_keep_their_text():
    async def driver(user):
        await _open_browse(user, lambda texts: 'Edit' in texts)
        [edit] = _button(user, 'Edit')
        _click(user, edit)
        await _wait_until(lambda: 'Submit' in _texts(user))
        [submit] = _button(user, 'Submit')
        _assert_collapsing(submit, 'send', 'Submit')
        assert 'browse-icon-flip-rtl' in submit.classes

        # The fullscreen editor has its own Submit; the inline one stays underneath.
        _click(user, _button_with_tooltip(user, 'Fullscreen Edit'))
        await _wait_until(lambda: _texts(user).count('Submit') >= 2)
        submits = _button(user, 'Submit')
        assert len(submits) == 2
        for submit in submits:
            _assert_collapsing(submit, 'send', 'Submit')

    _run_browse(OPEN_PAGE, driver)


ENRICHMENT_PAGE = '/_render_smoke/browse-enrichment-chips'


@ui.page(ENRICHMENT_PAGE)
def _enrichment_chips_page():
    state = BrowseState()
    state.fjms_data = {
        'bibliography': [{'title': 'A study'}, {'title': 'Another study'}],
        'source_names': ['Catalogue A'],
        'has_measurements': True,
        'has_visual_suggestions': True,
        'visual_suggestion_count': 7,
    }
    container = ui.element('span')
    with using_language('en'):
        populate_bib_catalog_buttons(container, state, SimpleNamespace(sys_id=SID, shelfmark='T-S 12.001', p_num=1))


def test_enrichment_chips_carry_an_icon_and_keep_their_text():
    expected = {
        'Bib. FJMS (2)': 'menu_book',
        'Bib. Ktiv (1)': 'menu_book',
        'Catalog rec. (1)': 'info',
        'Measurements': 'straighten',
        'Visual Similarity (7)': 'compare',
    }

    async def driver(user):
        await user.open(ENRICHMENT_PAGE)
        chips = {b.text: b for b in _buttons(user) if b.text in expected}
        assert sorted(chips) == sorted(expected), sorted(b.text for b in _buttons(user))
        for text, icon in expected.items():
            assert chips[text].props.get('icon') == icon, (text, chips[text].props)
            assert 'browse-icon-wide' in chips[text].classes

    from web.state import state as app_state
    nli_cache = {SID: {'marc': {'bibliography': ['Ref. 1']}}}
    with patch.object(app_state, 'meta_mgr', SimpleNamespace(nli_cache=nli_cache)):
        _run_home_smoke(driver, lang='en')


def test_the_phone_rules_ship_with_the_page():
    """The classes above only keep rows from widening on a phone with these rules."""
    styles = browse.VIEWER_STYLES
    assert '@media (max-width: 599px)' in styles
    assert '.browse-icon-collapse .q-btn__content > .block { font-size: 0; width: 0; overflow: hidden; }' in styles
    assert '.browse-icon-wide .q-icon { display: none; }' in styles
    assert '[dir="rtl"] .browse-icon-flip-rtl .q-icon { transform: scaleX(-1); }' in styles


def test_the_image_source_chips_keep_their_own_colours():
    """The Cambridge chip shown read green on blue (light) and grey on blue (dark). Quasar's
    `.text-primary` is `!important` and beat the chip's own `color`; the chips and their links carry none.
    Their colour is the page's class (`.browse-source-chip`, `.browse-source-link`: the theme's main
    colour, the source shown filled), not a colour of each library's in the element's style."""
    seen = {}

    async def driver(user):
        await _open_browse(user, lambda texts: {'NLI', 'Cambridge'} <= set(texts))
        seen['chips'] = [(e.text, e.props.get('color'), e._style.get('color'), set(e.classes))
                         for e in _all_elements(user) if isinstance(e, ui.button) and e.text in ('NLI', 'Cambridge')]
        seen['links'] = [(e.props.get('color'), e._style.get('color'), set(e.classes)) for e in _all_elements(user)
                         if isinstance(e, ui.button) and e.props.get('icon') == 'open_in_new' and not e.text]

    _run_browse(OPEN_PAGE, driver)
    assert sorted(name for name, *_rest in seen['chips']) == ['Cambridge', 'NLI']
    assert all(color is None and own is None and 'browse-source-chip' in classes
               for _n, color, own, classes in seen['chips']), seen['chips']
    assert [name for name, *_r, classes in seen['chips'] if 'is-active' in classes] == ['NLI'], seen['chips']
    assert all(color is None and own is None and 'browse-source-link' in classes
                                 for color, own, classes in seen['links']), seen['links']
    styles = browse.VIEWER_STYLES
    assert '.q-btn.browse-source-chip.is-active {' in styles and '.q-btn.browse-source-link {' in styles
