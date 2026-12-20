"""Server-render smoke coverage for the bilingual /start launchpad."""

from __future__ import annotations

import pytest

import os
from contextlib import asynccontextmanager
from unittest.mock import patch

import httpx
import web.discovery_assets as discovery_assets
import web.main as web_main
import web.pages.about as about_page
import web.pages.start as start_page
from nicegui import core, events
from nicegui.context import context as nicegui_context
from nicegui.testing.general import prepare_simulation
from nicegui.testing.user import User
from nicegui.ui_run import set_storage_secret
from tests.render_smoke._bounded_run import run_user_driver


@asynccontextmanager
async def _start_user(lang: str):
    saved_handlers = list(core.app._startup_handlers)
    core.app._startup_handlers.clear()
    try:
        prepare_simulation()
        set_storage_secret('start-render-smoke-secret', {})
        with patch('web.main._resolve_ui_language', return_value=lang):
            os.environ['NICEGUI_USER_SIMULATION'] = 'true'
            try:
                async with core.app.router.lifespan_context(core.app):
                    async with httpx.AsyncClient(
                        transport=httpx.ASGITransport(core.app),
                        base_url='http://test',
                    ) as client:
                        yield User(client)
            finally:
                os.environ.pop('NICEGUI_USER_SIMULATION', None)
    finally:
        core.app._startup_handlers.clear()
        core.app._startup_handlers.extend(saved_handlers)


def _run(lang, driver):
    saved_slots = list(nicegui_context.slot_stack)

    try:
        run_user_driver(lambda: _start_user(lang), driver)
    finally:
        nicegui_context.slot_stack.clear()
        nicegui_context.slot_stack.extend(saved_slots)


def _elements(user):
    with user._client:
        return list(user._client.elements.values())


def _marked(elements, marker):
    return [element for element in elements if marker in getattr(element, '_markers', [])]


# The layout's own links (the sidebar's pages, the header's logo and Help button) are
# <a href> since 2026-11-11 (web/client_nav.py); these tests are about the page's links.
_LAYOUT_LINK_CLASSES = {'nav-item', 'header-logo-link', 'help-btn-header'}


def _is_layout_link(element):
    return bool(_LAYOUT_LINK_CLASSES & set(getattr(element, '_classes', None) or []))


def _hrefs(elements):
    return {
        str((getattr(element, '_props', None) or {}).get('href'))
        for element in elements
        if (getattr(element, '_props', None) or {}).get('href') and not _is_layout_link(element)
    }


def _click_element(user, element):
    with user._client:
        for listener in element._event_listeners.values():
            if listener.element_id != element.id:
                continue
            arguments = events.GenericEventArguments(
                sender=element,
                client=user._client,
                args=None,
            )
            events.handle_event(listener.handler, arguments)


def _set_gates(monkeypatch, *, enabled: bool):
    launch_hash = '53725098ece6cf152a72425587dc2fe9119261427fc82e008a5b953dcbd2bce7'
    monkeypatch.setattr(start_page, 'atlas_preview_available', lambda: enabled)
    monkeypatch.setattr(start_page, 'discovery_available', lambda: enabled)
    monkeypatch.setattr(start_page, 'WEB_PUZZLE_ENABLED', enabled)
    monkeypatch.setattr(about_page, 'atlas_preview_available', lambda: enabled)
    monkeypatch.setattr(about_page, 'discovery_available', lambda: enabled)
    monkeypatch.setattr(about_page, 'WEB_PUZZLE_ENABLED', enabled)
    monkeypatch.setattr(web_main, 'atlas_preview_available', lambda: enabled)
    monkeypatch.setattr(web_main, 'discovery_available', lambda: enabled)
    monkeypatch.setattr(web_main, 'WEB_PUZZLE_ENABLED', enabled)
    monkeypatch.setattr(discovery_assets, 'discovery_available', lambda: enabled)
    monkeypatch.setattr(discovery_assets, 'discovery_meta', lambda key: launch_hash if enabled else None)


def test_start_renders_three_routes_one_h1_and_native_links_en(monkeypatch):
    _set_gates(monkeypatch, enabled=False)

    async def driver(user):
        await user.open('/start')
        elements = _elements(user)
        assert len(_marked(elements, 'start-page')) == 1
        assert len(_marked(elements, 'start-route-explore')) == 1
        assert len(_marked(elements, 'start-route-search')) == 1
        assert len(_marked(elements, 'start-route-research')) == 1
        revolutions = _marked(elements, 'start-revolutions')
        assert len(revolutions) == 1
        assert getattr(revolutions[0], 'tag', None) == 'details'
        assert 'open' not in (getattr(revolutions[0], '_props', None) or {})
        assert len(_marked(elements, 'start-revolutions-summary')) == 1
        assert len(_marked(elements, 'start-revolution-card')) == 4
        assert sum(getattr(element, 'tag_name', None) == 'h1' for element in elements) == 1
        root = _marked(elements, 'start-page')[0]
        assert (getattr(root, '_style', {}) or {}).get('direction') == 'ltr'

        hrefs = _hrefs(elements)
        assert '#start-explore' in hrefs
        assert any(href.startswith('/search?q=') for href in hrefs)
        assert any(href.startswith('/browse?sys_id=') for href in hrefs)
        assert any(href.startswith('/catalog-browse?work=') for href in hrefs)
        assert '/about' in hrefs
        assert 'https://www.midrash.eu/' in hrefs
        assert 'https://fjms.genizah.org/' in hrefs

        panels = {
            route_id: _marked(elements, f'start-route-{route_id}')[0]
            for route_id in ('explore', 'search', 'research')
        }
        assert panels['explore'].visible is True
        assert panels['search'].visible is False
        assert panels['research'].visible is False

        search_choice = _marked(elements, 'start-route-choice-search')[0]
        _click_element(user, search_choice)
        assert panels['explore'].visible is False
        assert panels['search'].visible is True
        assert panels['research'].visible is False
        assert 'start-route-card-active' in search_choice._classes

        # Different content types now have different visual grammars instead
        # of repeating the same paragraph card throughout the page.
        classes = [set(getattr(element, '_classes', [])) for element in _elements(user)]
        assert any('start-query-preview' in value for value in classes)
        assert sum('start-compact-link' in value for value in classes) >= 5

    _run('en', driver)


def test_start_renders_hebrew_rtl_without_english_title_leak(monkeypatch):
    _set_gates(monkeypatch, enabled=False)

    async def driver(user):
        await user.open('/start')
        elements = _elements(user)
        root = _marked(elements, 'start-page')[0]
        assert (getattr(root, '_style', {}) or {}).get('direction') == 'rtl'
        h1s = [element for element in elements if getattr(element, 'tag_name', None) == 'h1']
        assert len(h1s) == 1
        assert 'גלו את גניזת קהיר' in (getattr(h1s[0], 'content', '') or '')
        assert any(
            'ארבע המהפכות בחקר הגניזה' in (getattr(element, 'content', '') or '')
            for element in elements
        )

    _run('he', driver)


def test_optional_tools_and_frame_bound_candidates_hide_and_show_cleanly(monkeypatch):
    _set_gates(monkeypatch, enabled=False)

    async def hidden_driver(user):
        await user.open('/start')
        elements = _elements(user)
        hrefs = _hrefs(elements)
        assert '/atlas' not in hrefs
        assert '/computed-identifications' not in hrefs
        assert '/puzzle' not in hrefs
        assert not any('computed=1' in href for href in hrefs)
        assert not _marked(elements, 'start-computed-feature')

    _run('en', hidden_driver)

    _set_gates(monkeypatch, enabled=True)

    async def visible_driver(user):
        await user.open('/start')
        initial_elements = _elements(user)
        hrefs = _hrefs(initial_elements)
        assert '/atlas' in hrefs
        assert sum(
            (getattr(element, '_props', None) or {}).get('href') == '/atlas'
            for element in initial_elements if not _is_layout_link(element)
        ) == 1
        assert '/computed-identifications' in hrefs
        assert '/puzzle' in hrefs  # pending saved ID intentionally degrades to the generic tool
        computed_hrefs = {href for href in hrefs if 'computed=1' in href}
        assert len(computed_hrefs) == 4
        assert '/browse?sys_id=990051269760205171&page=2&computed=1' in computed_hrefs
        assert '/browse?sys_id=990053596740205171&page=2&computed=1' in computed_hrefs
        assert any(href.startswith('/parallels?text=') for href in hrefs)
        assert '/joins-lab?sys_id=990001403820205171&page=1' in hrefs
        assert len(_marked(_elements(user), 'start-computed-feature')) == 1
        image_sources = {
            str((getattr(element, '_props', None) or {}).get('src', ''))
            for element in _elements(user)
        }
        assert {
            '/api/nli_image_by_sysid/990051269760205171?page=1&width=640',
            '/api/nli_image_by_sysid/990053596740205171?page=1&width=640',
            '/api/nli_image_by_sysid/990051639550205171?page=7&width=640',
            '/api/nli_image_by_sysid/990051284490205171?page=0&width=640',
        } <= image_sources

        # The heavy Atlas renderer is absent from first paint, then mounts
        # inline without introducing a second page heading.
        assert not any(
            (getattr(element, '_props', {}) or {}).get('id') == 'start-atlas-canvas'
            for element in _elements(user)
        )
        user.find('Open the interactive Atlas here').click()
        elements = _elements(user)
        assert any(
            (getattr(element, '_props', {}) or {}).get('id') == 'start-atlas-canvas'
            for element in elements
        )
        assert sum(getattr(element, 'tag_name', None) == 'h1' for element in elements) == 1

    _run('en', visible_driver)


def test_about_and_start_are_bilingual_companion_pages(monkeypatch):
    _set_gates(monkeypatch, enabled=False)

    async def english_driver(user):
        await user.open('/about')
        elements = _elements(user)
        assert '/start' in _hrefs(elements)
        assert len(_marked(elements, 'about-start-bridge')) == 1
        await user.should_see('Ready to explore?')

    _run('en', english_driver)

    async def hebrew_driver(user):
        await user.open('/about')
        elements = _elements(user)
        assert '/start' in _hrefs(elements)
        assert len(_marked(elements, 'about-start-bridge')) == 1
        await user.should_see('רוצים להתחיל לחקור?')

    _run('he', hebrew_driver)


def test_each_route_ends_with_the_other_two_and_opens_them(monkeypatch):
    _set_gates(monkeypatch, enabled=False)
    routes = ('explore', 'search', 'research')

    async def driver(user):
        await user.open('/start')
        elements = _elements(user)
        panels = {route_id: _marked(elements, f'start-route-{route_id}')[0] for route_id in routes}
        for route_id in routes:
            ends = _marked(elements, f'start-route-next-{route_id}')
            assert len(ends) == 1
            assert ends[0].parent_slot.parent is panels[route_id]
            for other_id in routes:
                links = _marked(elements, f'start-route-next-{route_id}-{other_id}')
                if other_id == route_id:
                    assert links == []
                    continue
                assert len(links) == 1
                assert (getattr(links[0], '_props', None) or {}).get('href') == f'#start-{other_id}'

        # From the end of Explore, open Research: it shows alone and its card at the top is marked.
        _click_element(user, _marked(elements, 'start-route-next-explore-research')[0])
        assert panels['explore'].visible is False
        assert panels['search'].visible is False
        assert panels['research'].visible is True
        assert 'start-route-card-active' in _marked(elements, 'start-route-choice-research')[0]._classes
        assert 'start-route-card-active' not in _marked(elements, 'start-route-choice-explore')[0]._classes

        # The routes come straight after their choices; the tour and the revolutions follow them.
        order = [
            _marked(elements, 'start-route-choice-research')[0].id,
            panels['explore'].id,
            panels['search'].id,
            panels['research'].id,
            _marked(elements, 'start-tour')[0].id,
            _marked(elements, 'start-revolutions')[0].id,
        ]
        assert order == sorted(order)

    _run('en', driver)

    async def hebrew_driver(user):
        await user.open('/start')
        await user.should_see('המשיכו במסלול אחר')

    _run('he', hebrew_driver)


def test_start_lists_the_video_tour_chapters_as_youtube_links(monkeypatch):
    from web import video_tour

    _set_gates(monkeypatch, enabled=False)
    chapter_urls = {video_tour.watch_url(chapter.seconds) for chapter in video_tour.CHAPTERS}

    def check(user, lang):
        elements = _elements(user)
        sections = _marked(elements, 'start-tour')
        assert len(sections) == 1
        assert (getattr(sections[0], '_props', None) or {}).get('id') == video_tour.TOUR_ANCHOR
        hrefs = _hrefs(elements)
        assert video_tour.watch_url() in hrefs
        assert chapter_urls <= hrefs
        assert '/help' in hrefs
        links = _marked(elements, 'start-tour-chapter')
        assert len(links) == len(video_tour.CHAPTERS)
        assert all((getattr(link, '_props', None) or {}).get('target') == '_blank' for link in links)
        texts = {str(getattr(element, 'text', '') or '') for element in elements}
        headings = '\n'.join(str(getattr(element, 'content', '') or '') for element in elements)
        assert video_tour.words('heading', lang) in headings
        assert {video_tour.chapter_title(chapter, lang) for chapter in video_tour.CHAPTERS} <= texts
        assert {video_tour.clock(chapter.seconds) for chapter in video_tour.CHAPTERS} <= texts

    async def english_driver(user):
        await user.open('/start')
        check(user, 'en')

    _run('en', english_driver)

    async def hebrew_driver(user):
        await user.open('/start')
        check(user, 'he')

    _run('he', hebrew_driver)


@pytest.mark.parametrize('enabled', [True, False], ids=['ready', 'off'])
def test_about_tools_include_atlas_and_computed_only_when_ready(monkeypatch, enabled):
    """The About page's tools are the home page's cards (web/components/tool_card.py), each a
    link: Computed Identifications, the Atlas and the Puzzle are among them while their gates
    hold, under the side menu's names, and absent otherwise, in both languages."""
    _set_gates(monkeypatch, enabled=enabled)
    gated = {'/computed-identifications', '/atlas', '/puzzle'}
    seen = {}

    async def driver(user):
        await user.open('/about')
        elements = _elements(user)
        (tools,) = _marked(elements, 'about-tools')
        cards = [element for element in elements
                 if 'gs-home-tool' in (getattr(element, '_classes', None) or [])]
        seen['cards'] = {str(card._props.get('href')) for card in cards}
        seen['names'] = '\n'.join(str(getattr(element, 'content', '') or '') for element in elements)
        seen['tools'] = tools

    for lang, names in (('en', ('Computed Identifications', 'The Genizah Atlas', 'Fragment Puzzle')),
                        ('he', ('זיהויים מחושבים', 'אטלס הגניזה', 'פאזל קטעים'))):
        _run(lang, driver)
        assert {'/search', '/parallels', '/browse', '/catalog-browse', '/joins-lab', '/lists',
                '/discoveries', '/ai', '/download'} <= seen['cards'], seen['cards']
        assert (gated & seen['cards']) == (gated if enabled else set()), seen['cards']
        for name in names:
            assert (name in seen['names']) is enabled, (lang, name)
