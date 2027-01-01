# -*- coding: utf-8 -*-
"""Render-smoke test: NiceGUI User drives the live server-render path for `/`
(the home page's tools, its two boxes, its search block), and lends its harness to the other
render tests that open a page.

The file's name is from the home page's line for the Connections Atlas (once a card, the
"teaser"; then a name in a line of other tools under the four cards, which went in 2026-12).
Since then the side menu's tools without a card of their own are in one card, More tools, which
gates Computed Identifications and the Atlas on the predicates of their routes as the menu does
(``tests/test_atlas_flag_gating.py``, ``tests/render_smoke/test_atlas_four_surface.py``). What
this file proves about them: in every state of either predicate (flag off; flag on and the asset
missing; flag on and the asset loaded) the page renders and links to each only while its
predicate holds (flag AND loaded asset), never on the bare flag, so that a flag-ON/asset-missing
window offers no broken link; and the card lists what the menu lists, in its order.

Harness shape mirrors ``test_atlas_render_smoke.py``: a NiceGUI ``User`` over
``httpx.ASGITransport(core.app)``, auto-tagged ``render_smoke`` by
``tests/conftest.py``. The package ``conftest.py`` imports ``web.main`` at
collection time, registering the ``@ui.page('/')`` route on ``core.app``; we
clear ``_startup_handlers`` so the real SearchEngine/MetadataManager are never
built (the homepage degrades gracefully to `state.searcher is None` etc. --
see ``web/state.py::AppState.is_ready``).
"""

from __future__ import annotations

import asyncio
import html
import os
import re
from contextlib import asynccontextmanager
from typing import Callable
from unittest.mock import patch

import httpx
import pytest

# Import web.main at module load — registers '/' on core.app (also done by the
# package conftest; the import is idempotent).
import web.main as _web_main  # noqa: E402, F401
import web.atlas_assets as aa
import web.discovery_assets as da
from nicegui import core, ui
from nicegui.context import context as _nicegui_context
from nicegui.testing.general import prepare_simulation
from nicegui.testing.user import User
from nicegui.ui_run import set_storage_secret

from tests.render_smoke._bounded_run import run_user_driver


def _link_target(element) -> str:
    """The address a home page entry links to. Each entry is an anchor the browser follows
    itself (new tab, keyboard, the context menu): no click handler, so no server round trip
    before the next page starts."""
    assert isinstance(element, ui.link), f'a home page entry is a link, not a <{element.tag}> with a handler'
    own = [listener.type for listener in element._event_listeners.values()
           if listener.element_id == element.id]
    assert not own, f'a home page entry navigates by its href alone, not by handlers: {own}'
    return element.props.get('href', '')


def _link_targets_under(root) -> list[str]:
    """The href of every anchor under ``root``, in no particular order."""
    found, stack, seen = [], [root], set()
    while stack:
        el = stack.pop()
        if id(el) in seen:
            continue
        seen.add(id(el))
        if isinstance(el, ui.link) and el.props.get('href'):
            found.append(el.props['href'])
        for slot in getattr(el, 'slots', {}).values():
            stack.extend(slot.children)
    return found

def _set_atlas_predicate(monkeypatch, *, flag_on: bool, ready: bool) -> None:
    """Drive the REAL atlas_preview_available() predicate (flag AND loaded
    asset) via the underlying module state -- not a return_value mock -- the
    predicate the page, the menu link and the data routes use."""
    monkeypatch.setattr(aa, 'ATLAS_PREVIEW_ENABLED', flag_on)
    monkeypatch.setattr(aa, '_state', aa._AtlasState(ready=ready))


def _set_discovery_predicate(monkeypatch, *, flag_on: bool, ready: bool) -> None:
    """Drive the shared discovery flag+loaded-asset predicate."""
    monkeypatch.setattr(da, 'DISCOVERY_ENABLED', flag_on)
    monkeypatch.setattr(da, '_state', da._DiscoveryState(ready=ready))


# ---------------------------------------------------------------------------
# Homepage-specific user context: engine init skipped, UI language forced.
# ---------------------------------------------------------------------------

@asynccontextmanager
async def _home_user_context(lang: str = 'he'):
    """Yield a ready NiceGUI User for '/'.

    - ``core.app._startup_handlers`` cleared so ``initialize_engine`` never
      runs (the homepage degrades gracefully with state.searcher/meta_mgr/
      lists_mgr/lab_engine all None -- see web/state.py).
    - ``web.main._resolve_ui_language`` -> ``lang`` so create_layout sets the
      UI language (HE default; EN when requested), driving direction + tr().
    """
    saved_handlers = list(core.app._startup_handlers)
    core.app._startup_handlers.clear()
    try:
        prepare_simulation()
        set_storage_secret('home-teaser-render-smoke-secret', {})
        with patch('web.main._resolve_ui_language', return_value=lang):
            os.environ['NICEGUI_USER_SIMULATION'] = 'true'
            try:
                async with core.app.router.lifespan_context(core.app):
                    async with httpx.AsyncClient(
                        transport=httpx.ASGITransport(core.app),
                        base_url='http://test',
                    ) as client:
                        user = User(client)
                        yield user
            finally:
                os.environ.pop('NICEGUI_USER_SIMULATION', None)
    finally:
        core.app._startup_handlers.clear()
        core.app._startup_handlers.extend(saved_handlers)


def _run_home_smoke(driver: Callable[[User], 'asyncio.Future'], lang: str = 'he') -> None:
    """Synchronous helper: run an async driver against '/', restoring the
    NiceGUI global slot_stack afterward (test isolation)."""
    saved_slot_stack = list(_nicegui_context.slot_stack)

    try:
        # Bounded teardown: a failed driver fails promptly (PR #410 hang).
        run_user_driver(lambda: _home_user_context(lang=lang), driver)
    finally:
        _nicegui_context.slot_stack.clear()
        _nicegui_context.slot_stack.extend(saved_slot_stack)


# ---------------------------------------------------------------------------
# Render-tree helpers
# ---------------------------------------------------------------------------

def _all_elements(user):
    with user._client:
        return list(user._client.elements.values())


def _marked_element(user, marker: str):
    for el in _all_elements(user):
        if marker in getattr(el, '_markers', []):
            return el
    return None


_TAG_RE = re.compile(r'<[^>]+>')


def _descendant_texts(root) -> list[str]:
    """Collect .text / .content strings from root and every nested slot child
    (NiceGUI containers expose children via element.slots[name].children).

    ``.content`` on a ui.html-based element (e.g. the h3 SemanticHeading
    wrapper -- web/components/typography.py) is raw markup ("<h3 ...>...
    </h3>"); tags are stripped so a claim-free/digit scan of the visible text
    doesn't false-positive on a digit inside a TAG NAME (e.g. the '3' in
    '<h3>') rather than the actual displayed content.
    """
    out: list[str] = []
    stack = [root]
    seen = set()
    while stack:
        el = stack.pop()
        if id(el) in seen:
            continue
        seen.add(id(el))
        text = getattr(el, 'text', None)
        if isinstance(text, str) and text:
            out.append(text)
        content = getattr(el, 'content', None)
        if isinstance(content, str) and content:
            stripped = _TAG_RE.sub('', content).strip()
            if stripped:
                out.append(stripped)
        for slot in getattr(el, 'slots', {}).values():
            stack.extend(slot.children)
    return out


def _click_element(user, element) -> None:
    """Fire the click event on a specific element (bypasses UserInteraction find)."""
    from nicegui import events
    with user._client:
        for listener in element._event_listeners.values():
            if listener.element_id != element.id:
                continue
            ea = events.GenericEventArguments(sender=element, client=user._client, args=None)
            events.handle_event(listener.handler, ea)


# ---------------------------------------------------------------------------
# Tests: the tools that are served only while their data is loaded
# ---------------------------------------------------------------------------

#: Served only while their data is loaded (flag AND asset). The side menu and the home page's
#: More tools card list each on its route's predicate.
_GATED = ['/computed-identifications', '/atlas']
#: The markers of the line of names the page had under its cards, and of its gated entries.
_FORMER_MARKERS = ('home-more-tools', 'computed-tool-card', 'joins-lab-tool-card', 'atlas-teaser-card')


def _cards(user) -> list[str]:
    """The cards' own links: each card's address, the Text Search and AI cards' names; not the
    More tools card's links, nor Text Search's modes, nor the assistants' listings on the AI card
    (they leave the site)."""
    tools = _marked_element(user, 'home-tools')
    others = set(_link_targets_under(_marked_element(user, 'home-more-card')))
    others |= set(_link_targets_under(_marked_element(user, 'home-search-modes')))
    return [href for href in _link_targets_under(tools)
            if href not in others and not href.startswith('http')]


def _modes_in_order(user) -> list[tuple[str, str]]:
    """Text Search's mode links, (label, address), in the order the page draws them."""
    row = _marked_element(user, 'home-search-modes')
    return [(el.text, _link_target(el)) for el in row.default_slot.children if isinstance(el, ui.link)]


def _more_in_order(user) -> list[str]:
    """The More tools card's links, in the order the page draws them (its list's items)."""
    card = _marked_element(user, 'home-more-card')
    (listing,) = [el for el in card.default_slot.children if el.tag == 'ul']
    return [_link_target(item.default_slot.children[0]) for item in listing.default_slot.children]


def _menu_tools(user) -> list[str]:
    """The side menu's rows, by address, in its order (a row is an <a>, web/main.py::_nav_row)."""
    rows = [el for el in _all_elements(user)
            if el.tag == 'a' and 'nav-item' in (getattr(el, '_classes', None) or [])]
    return [el.props.get('href', '').split('?')[0] for el in rows]


@pytest.mark.parametrize('lang', ['en', 'he'])
@pytest.mark.parametrize('flag_on, ready', [(False, True), (True, False), (True, True)],
                         ids=['off', 'asset_missing', 'ready'])
def test_the_home_page_offers_a_tool_served_only_while_its_data_is_loaded_only_then(
        monkeypatch, flag_on, ready, lang):
    """Flag off, flag on with the asset missing, flag on with the asset loaded: in each the
    page renders, and links to Computed Identifications and the Atlas in its More tools card
    only in the last, nowhere else. A flag-ON/asset-missing window can therefore offer no broken
    link from this page."""
    _set_atlas_predicate(monkeypatch, flag_on=flag_on, ready=ready)
    _set_discovery_predicate(monkeypatch, flag_on=flag_on, ready=ready)
    assert aa.atlas_preview_available() is (flag_on and ready)
    assert da.discovery_available() is (flag_on and ready)

    async def driver(user):
        await user.open('/')
        page = _marked_element(user, 'home-page')
        assert page is not None, "'/' did not render its page column"
        offered = [route for route in _link_targets_under(page) if route in _GATED]
        in_the_card = [route for route in _link_targets_under(_marked_element(user, 'home-more-card'))
                       if route in _GATED]
        assert sorted(offered) == sorted(in_the_card), (offered, in_the_card)
        expected = _GATED if (flag_on and ready) else []
        assert sorted(offered) == sorted(expected), (
            f'the home page links to {offered} with flag_on={flag_on}, ready={ready}: it must draw '
            'each on its route\'s predicate -- atlas_preview_available() / discovery_available(): '
            'the flag AND the loaded asset, never the bare flag')
        for marker in _FORMER_MARKERS:
            assert _marked_element(user, marker) is None, marker

    _run_home_smoke(driver, lang=lang)


#: The cards, by the address each links to, in the page's order.
_TOOLS = ['/search', '/search?mode=Catalog', '/browse', '/catalog-browse', '/parallels', '/ai']
#: The menu's rows that are no tool, or a tool with a card: More tools lists the menu's others.
_NOT_IN_MORE = {'/', '/search', '/browse', '/catalog-browse', '/parallels', '/start', '/about', '/ai',
                '/help', '/whats-new', '/download', '/settings'}
#: Never on the home page: the side menu offers them.
_IN_THE_MENU_ONLY = ['/download']
#: Text Search's three main modes, in the card's order.
_MODES = ['/search?mode=exact', '/search?mode=variants', '/search?mode=responsa']


@pytest.mark.parametrize('ready', [False, True], ids=['gated_off', 'gated_on'])
@pytest.mark.parametrize('puzzle', [False, True], ids=['no_puzzle', 'puzzle'])
def test_more_tools_lists_the_side_menus_other_tools_in_its_order(monkeypatch, ready, puzzle):
    """The More tools card is the side menu's tools that have no card, in the menu's order and
    on its gates: what the menu shows, the card shows, in each state of the gated tools and of
    the puzzle's switch. A tool added to the menu and not to the card, or gated differently,
    fails here."""
    import web.main as main
    import web.pages.home as home
    _set_atlas_predicate(monkeypatch, flag_on=True, ready=ready)
    _set_discovery_predicate(monkeypatch, flag_on=True, ready=ready)
    monkeypatch.setattr(main, 'WEB_PUZZLE_ENABLED', puzzle)
    monkeypatch.setattr(home, 'WEB_PUZZLE_ENABLED', puzzle)
    seen = {}

    async def driver(user):
        await user.open('/')
        seen['menu'] = [href for href in _menu_tools(user) if href not in _NOT_IN_MORE]
        seen['card'] = _more_in_order(user)

    _run_home_smoke(driver, lang='en')
    assert seen['menu'] and seen['card'] == seen['menu'], seen
    assert ('/puzzle' in seen['menu']) is puzzle, seen
    assert ('/atlas' in seen['menu']) is ready and ('/computed-identifications' in seen['menu']) is ready, seen


def test_each_tool_is_offered_once_on_the_home_page(monkeypatch):
    """The page once offered every destination up to four times (a cloud of chips, a rotating
    carousel, a grid of cards and a row of cards that repeated the menu). Its tools are now its
    cards: one each for the main six, and More tools for the menu's others. A second way to one
    of them on this page fails here."""
    import web.pages.home as home
    _set_atlas_predicate(monkeypatch, flag_on=True, ready=True)
    _set_discovery_predicate(monkeypatch, flag_on=True, ready=True)
    monkeypatch.setattr(home, 'catalog_available', lambda: True)

    async def driver(user):
        await user.open('/')
        assert sorted(_cards(user)) == sorted(_TOOLS), _cards(user)
        more = _link_targets_under(_marked_element(user, 'home-more-card'))
        assert more, 'the More tools card lists nothing'

        # Once each on the whole page, the hero and the reference sections included.
        everywhere = _link_targets_under(_marked_element(user, 'home-page'))
        repeated = {route: everywhere.count(route) for route in _TOOLS + more + _MODES
                    if everywhere.count(route) != 1}
        assert not repeated, f'a tool is offered more than once on the home page: {repeated}'
        listed = [route for route in _IN_THE_MENU_ONLY if route in everywhere]
        assert not listed, f'the home page lists what only the side menu offers: {listed}'

        # The surfaces that repeated them are gone.
        for marker in ('home-chip-computed', 'home-chip-atlas',
                       'home-carousel-computed', 'home-carousel-atlas') + _FORMER_MARKERS:
            assert _marked_element(user, marker) is None, marker

    _run_home_smoke(driver, lang='en')


@pytest.mark.parametrize('lang, labels', [('en', ['Exact', 'Variants', 'Advanced']),
                                           ('he', ['מדויק', 'וריאנטים', 'מתקדם'])])
def test_text_search_offers_its_three_main_modes(lang, labels):
    """Under Text Search's line: Exact, Variants and Advanced, in that order, each a link that
    opens the search page in that mode. The dot between two is drawn by the style sheet in the gap
    before a word, so a wrapped line neither ends nor starts with one: the row holds the three
    links and nothing else. The mode names are the search page's
    (web/search_bootstrap.py::VALID_SEARCH_MODES), so a renamed mode fails here, not on a visitor's
    click; the card's name still leads to the search page as it was."""
    from web.search_bootstrap import VALID_SEARCH_MODES
    seen = {}

    async def driver(user):
        await user.open('/')
        card = _marked_element(user, 'home-search-card')
        seen['in_card'] = _marked_element(user, 'home-search-modes').parent_slot.parent is card
        seen['modes'] = _modes_in_order(user)
        seen['name'] = [_link_target(el) for el in card.default_slot.children
                        if isinstance(el, ui.link)]
        seen['others'] = [el.tag for el in _marked_element(user, 'home-search-modes').default_slot.children
                          if not isinstance(el, ui.link)]

    _run_home_smoke(driver, lang=lang)
    assert seen['in_card'], 'the modes are not in the Text Search card'
    assert seen['modes'] == list(zip(labels, _MODES)), seen['modes']
    assert seen['name'] == ['/search'], seen['name']
    assert seen['others'] == [], seen['others']
    assert {href.split('mode=')[1] for href in _MODES} <= VALID_SEARCH_MODES


def test_the_corpus_numbers_are_the_heros_last_line():
    """Five figures, each over its label, at the end of the hero: under the box they are
    searched with. They were a line under the cards; there is one line of them, and it is here."""
    from web.pages.home import CORPUS_NUMBERS
    from web.stats_service import get_corpus_stats
    stats = get_corpus_stats()

    async def driver(user):
        await user.open('/')
        lines = [el for el in _all_elements(user) if 'home-stats' in getattr(el, '_markers', [])]
        assert len(lines) == 1, len(lines)
        hero = _marked_element(user, 'home-hero')
        assert lines[0].parent_slot.parent is hero
        assert hero.default_slot.children[-1] is lines[0], 'the numbers are not the hero\'s last line'
        figures = [el.content for el in lines[0].default_slot.children]
        assert figures == [f'<b>{stats[key]:,}</b> <span>{label}</span>' for key, label in CORPUS_NUMBERS], figures

    _run_home_smoke(driver, lang='en')


def test_the_two_boxes_under_the_search_block_answer_a_visitor_with_no_query():
    """What the site has (the Start page, then the video tour) and what the Genizah is (the About
    page, then the page's own questions): two boxes after the hero, each a heading and two
    links. The hero itself keeps the search box and nothing that competes with its button."""
    from web import video_tour

    async def driver(user):
        await user.open('/')
        doors = _marked_element(user, 'home-doors')
        assert doors is not None
        assert sorted(_link_targets_under(doors)) == sorted(
            ['/start', video_tour.TOUR_PATH, '/about', '#home-faq'])
        # A heading's text is markup (web/components/typography.py), so its apostrophe is escaped.
        texts = html.unescape(' '.join(_descendant_texts(doors)))
        assert "What's on this website?" in texts and 'What is the Cairo Genizah?' in texts
        # The arrow stays on the label's last line: a no-break space before it.
        assert 'Start here to explore the Cairo Genizah\u00a0\u2192' in texts
        assert 'About the Genizah\u00a0\u2192' in texts
        hero = _link_targets_under(_marked_element(user, 'home-hero'))
        assert '/start' not in hero and video_tour.TOUR_PATH not in hero, hero

    _run_home_smoke(driver, lang='en')


def test_search_the_catalogue_is_offered_only_where_that_search_is_served(monkeypatch):
    """The quiet button beside "Search the text" and the Catalogue Search card open /search in
    its Catalog mode, so both are drawn on the same predicate as the mode
    (web/catalog_assets.py::catalog_available). Without it the main cards are five, not six."""
    import web.pages.home as home
    seen = {}

    async def driver(user):
        await user.open('/')
        button = _marked_element(user, 'home-catalogue-search')
        seen['drawn'] = button is not None
        seen['label'] = button.text if button is not None else None
        seen['search'] = [e.text for e in _all_elements(user)
                          if 'gs-home-search-btn' in getattr(e, '_classes', [])]
        card = _marked_element(user, 'home-catalogue-card')
        seen['card'] = card.props.get('href') if card is not None else None
        seen['cards'] = len(_cards(user))

    monkeypatch.setattr(home, 'catalog_available', lambda: True)
    _run_home_smoke(driver, lang='en')
    assert seen == {'drawn': True, 'label': 'Search the catalogue', 'search': ['Search the text'],
                    'card': '/search?mode=Catalog', 'cards': 6}, seen
    monkeypatch.setattr(home, 'catalog_available', lambda: False)
    _run_home_smoke(driver, lang='en')
    assert seen == {'drawn': False, 'label': None, 'search': ['Search the text'],
                    'card': None, 'cards': 5}, seen


def test_nothing_sits_beside_the_hero_title_so_it_cannot_be_squeezed_on_a_phone():
    """A REGRESSION GUARD, re-pointed when the hero was rebuilt.

    The hero was once a `flex-wrap` row: the title/subtitle column beside inline
    stats. While that column carried `flex-1 min-w-0` it was allowed to shrink
    to NOTHING, so the row never wrapped on a phone and the Hebrew title broke
    one word per line down a tall, mostly-empty card. The fix then was a
    min-width floor on the column.

    The hero is now one column (the stats are a line further down the page), so
    there is nothing beside the title to squeeze it and the floor is gone with
    the row. What this guards is the thing that made the defect possible: a
    sibling beside the title, or the title's column inside a row. Asserted on the
    render tree because a headless render exposes no geometry.
    """
    async def driver(user):
        await user.open('/')
        column = _marked_element(user, 'home-hero-text')
        assert column is not None, (
            'the hero text column lost its marker; if the hero was '
            'restructured, re-point this guard rather than deleting it'
        )
        hero = _marked_element(user, 'home-hero')
        assert hero is not None and column.parent_slot.parent is hero, (
            'the title is no longer a direct child of the hero: if it now sits in a row '
            'beside something, it needs a width floor again (min-width with `min()`)'
        )
        hero_classes = getattr(hero, '_classes', None) or []
        assert not {'row', 'flex-row', 'flex-wrap'} & set(hero_classes), (
            f'the hero became a row ({hero_classes}): the title can be squeezed on a phone again'
        )
        assert 'min-w-0' not in (getattr(column, '_classes', None) or [])
        # The hero stacks its children (HOME_STYLES): a column, each child the full width.
        from web.pages.home import HOME_STYLES
        rule = HOME_STYLES.split('.gs-home-hero {', 1)[1].split('}', 1)[0]
        assert 'flex-direction: column' in rule, rule

    _run_home_smoke(driver, lang='he')
