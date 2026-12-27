"""Render-smoke: a phone's bar at the screen's foot (web/phone_bar.py), drawn by `create_layout`.

* The bar is Quasar's footer: Home, Search, Browse and Parallels, each a link with the side menu's
  name, the page shown marked as the current one; then Menu, which opens and closes the side menu.
* What's New on a phone: its unread dot on Menu, and a row of the side menu (shown on a phone only,
  common.css) that is a link to the news; opening the news clears every dot.
* The header's side-menu button carries the class a phone's rule hides it by.

Which of these a reader sees at which width is common.css's, checked in a real browser by
tests/test_phone_bar_browser.py.
"""

from __future__ import annotations

import os
from contextlib import AsyncExitStack, asynccontextmanager
from unittest.mock import patch

import httpx
import pytest
from nicegui import app, core, ui
from nicegui.context import context as nicegui_context
from nicegui.testing.general import prepare_simulation
from nicegui.testing.user import User
from nicegui.ui_run import set_storage_secret
from shared.whats_new_tour import Stop
from tests.render_smoke._bounded_run import run_user_driver


def _stops(*stops):
    """The site's stops, as shared/whats_new_stops.py holds them."""
    return patch('shared.whats_new_stops.WEB', stops)


@pytest.fixture(autouse=True)
def _no_news():
    """No news unless a test has some (as tests/render_smoke/test_whats_new_render.py)."""
    with _stops():
        yield


def _news():
    from shared.whats_new_history import current_version
    return _stops(Stop('news', current_version(), 'search', '/search', ('News', 'חדשות'), ('Here.', 'כאן.')))


async def _return(user):
    """Open the home page as a reader who was here before their state was kept."""
    await user.open('/')
    with user._client:
        app.storage.user.pop('whats_new', None)
        app.storage.user['whats_new_dismissed'] = '12.0.0'      # what the earlier menu remembered
    await user.open('/')


@asynccontextmanager
async def _user(lang: str):
    saved_handlers = list(core.app._startup_handlers)
    core.app._startup_handlers.clear()
    try:
        prepare_simulation()
        set_storage_secret('phone-bar-render-smoke-secret', {})
        async with AsyncExitStack() as stack:
            stack.enter_context(patch('web.main._resolve_ui_language', return_value=lang))
            os.environ['NICEGUI_USER_SIMULATION'] = 'true'
            try:
                await stack.enter_async_context(core.app.router.lifespan_context(core.app))
                client = await stack.enter_async_context(httpx.AsyncClient(
                    transport=httpx.ASGITransport(core.app), base_url='http://test'))
                yield User(client)
            finally:
                os.environ.pop('NICEGUI_USER_SIMULATION', None)
    finally:
        core.app._startup_handlers.clear()
        core.app._startup_handlers.extend(saved_handlers)


def _run(driver, *, lang='en'):
    saved_slots = list(nicegui_context.slot_stack)
    try:
        run_user_driver(lambda: _user(lang), driver)
    finally:
        nicegui_context.slot_stack.clear()
        nicegui_context.slot_stack.extend(saved_slots)


def _elements(user):
    with user._client:
        return list(user._client.elements.values())


def _classes(element):
    return set(getattr(element, '_classes', None) or [])


def _marked(elements, mark):
    return [e for e in elements if mark in (getattr(e, '_markers', None) or [])]


def _bar(elements):
    [footer] = [e for e in elements if isinstance(e, ui.footer)]
    assert {'phone-bar', 'print-hide'} <= _classes(footer)
    return footer


def _tabs(footer):
    """(href or None for Menu, its name, is-current) per tab, in order."""
    tabs = []
    for tab in footer.descendants():
        if 'phone-bar-tab' not in _classes(tab):
            continue
        [name] = [d.text for d in tab.descendants() if 'phone-bar-name' in _classes(d)]
        current = 'is-current' in _classes(tab)
        assert current == (tab.props.get('aria-current') == 'page'), 'the mark and aria-current go together'
        tabs.append(((tab.props.get('href') or '').split('?')[0] or None, name, current))
    return tabs


@pytest.mark.parametrize('lang, names', [
    ('en', ['Home', 'Search', 'Browse', 'Parallels', 'Menu']),
    ('he', ['בית', 'חפש', 'עיון', 'מקבילות', 'תפריט']),
])
def test_the_bar_has_four_pages_and_menu_each_named(lang, names):
    seen = {}

    async def driver(user):
        await user.open('/search')
        seen['tabs'] = _tabs(_bar(_elements(user)))

    _run(driver, lang=lang)
    assert seen['tabs'] == [('/', names[0], False), ('/search', names[1], True), ('/browse', names[2], False),
                            ('/parallels', names[3], False), (None, names[4], False)]


def test_the_page_shown_is_the_one_marked():
    seen = []

    async def driver(user):
        for path in ('/', '/parallels', '/about'):
            await user.open(path)
            seen.append([href for href, _name, current in _tabs(_bar(_elements(user))) if current])

    _run(driver)
    assert seen == [['/'], ['/parallels'], []]


def test_menu_opens_and_closes_the_side_menu():
    seen = []

    async def driver(user):
        await user.open('/')
        elements = _elements(user)
        [drawer] = [e for e in elements if 'gs-main-drawer' in _classes(e)]
        [menu] = _marked(elements, 'phone-bar-menu')
        assert menu.tag == 'button' and menu.props.get('type') == 'button'
        seen.append(drawer.value)
        for _ in range(2):
            user.find(marker='phone-bar-menu').click()
            seen.append(drawer.value)

    _run(driver)
    assert seen == [False, True, False]


def test_the_headers_menu_button_carries_the_phones_class():
    seen = {}

    async def driver(user):
        await user.open('/')
        seen['buttons'] = [_classes(e) for e in _elements(user)
                           if isinstance(e, ui.button) and e.props.get('icon') == 'menu']

    _run(driver)
    [classes] = seen['buttons']
    assert 'header-menu-btn' in classes


def test_news_is_a_row_of_the_side_menu_and_a_dot_on_menu():
    """With news unread: one dot on Menu, and one row of the side menu (shown on a phone only), a
    link to the news with its own dot. Opening the news clears the dots."""
    seen = {}

    async def driver(user):
        await _return(user)
        elements = _elements(user)
        seen['bar_dots'] = sum('whats-new-dot' in _classes(e) for e in _bar(elements).descendants())
        [row] = _marked(elements, 'nav-whats-new')
        seen['row'] = ('nav-phone-only' in _classes(row), row.props.get('href'), row.props.get('aria-label'),
                       sum('whats-new-dot' in _classes(e) for e in row.descendants()))
        seen['dialogs'] = [e for e in elements if isinstance(e, ui.dialog) and e.value]
        await user.open('/whats-new')
        seen['on_the_page'] = _marked(_elements(user), 'nav-whats-new')
        await user.open('/')
        elements = _elements(user)
        seen['dots_after'] = [e for e in elements if 'whats-new-dot' in _classes(e)]
        seen['row_after'] = len(_marked(elements, 'nav-whats-new'))

    with _news():
        _run(driver)
    assert seen['bar_dots'] == 1
    assert seen['row'] == (True, '/whats-new', "What's new, not opened yet", 1)
    assert seen['dialogs'] == [], 'nothing opens by itself'
    assert seen['on_the_page'] == [] and seen['dots_after'] == []
    assert seen['row_after'] == 1, 'the way back to the news stays for a while'


def test_no_news_no_row_and_no_dot():
    seen = {}

    async def driver(user):
        await _return(user)
        elements = _elements(user)
        seen['row'] = _marked(elements, 'nav-whats-new')
        seen['dots'] = [e for e in elements if 'whats-new-dot' in _classes(e)]

    _run(driver)
    assert seen == {'row': [], 'dots': []}
