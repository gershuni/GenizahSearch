# -*- coding: utf-8 -*-
"""Render-smoke: the information pages (About, Download, Accessibility) in their shared look
(``web/components/info_page.py``), drawn by the live server-render path.

- Each draws one ``h1``, in its top block (the Start page's ground), in both languages.
- The About page's tools are every tool the side menu lists, on the menu's own gates, each as
  the home page's card: a tool added to the menu and not to About fails here.

Harness: the homepage User context of ``test_home_teaser_render_smoke.py``.
"""
from __future__ import annotations

import pytest

import web.atlas_assets as aa
import web.discovery_assets as da
from tests.render_smoke.test_home_teaser_render_smoke import (
    _all_elements,
    _marked_element,
    _menu_tools,
    _run_home_smoke,
)

#: The menu's rows that are no tool of the site: the pages that explain it, and its settings.
_NOT_TOOLS = {'/', '/start', '/about', '/help', '/whats-new', '/settings'}


@pytest.mark.parametrize('lang', ['en', 'he'])
@pytest.mark.parametrize('path, marker', [('/about', 'about-page'), ('/download', 'download-page'),
                                          ('/accessibility', 'accessibility-page')])
def test_each_page_has_one_h1_in_its_top_block(path, marker, lang):
    seen = {}

    async def driver(user):
        await user.open(path)
        page = _marked_element(user, marker)
        seen['page'] = page is not None
        heroes = [el for el in _all_elements(user) if 'gs-info-hero' in (getattr(el, '_classes', None) or [])]
        seen['heroes'] = len(heroes)
        headings = [el for el in _all_elements(user) if getattr(el, 'tag_name', None) == 'h1']
        seen['h1'] = len(headings)
        seen['h1_in_hero'] = bool(heroes) and all(h.parent_slot.parent is heroes[0] for h in headings)

    _run_home_smoke(driver, lang=lang)
    assert seen == {'page': True, 'heroes': 1, 'h1': 1, 'h1_in_hero': True}, seen


@pytest.mark.parametrize('ready', [False, True], ids=['gated_off', 'gated_on'])
@pytest.mark.parametrize('puzzle', [False, True], ids=['no_puzzle', 'puzzle'])
def test_the_about_page_lists_every_tool_the_side_menu_lists(monkeypatch, ready, puzzle):
    """What the menu offers as a tool, the About page's list offers, as a card, in every state
    of the gated tools and the puzzle's switch; and nothing the menu does not offer, but the
    public API (a part of the Help page) and Catalogue Search (a mode of the search page)."""
    import web.main as main
    import web.pages.about as about
    monkeypatch.setattr(aa, 'ATLAS_PREVIEW_ENABLED', True)
    monkeypatch.setattr(aa, '_state', aa._AtlasState(ready=ready))
    monkeypatch.setattr(da, 'DISCOVERY_ENABLED', True)
    monkeypatch.setattr(da, '_state', da._DiscoveryState(ready=ready))
    monkeypatch.setattr(main, 'WEB_PUZZLE_ENABLED', puzzle)
    monkeypatch.setattr(about, 'WEB_PUZZLE_ENABLED', puzzle)
    seen = {}

    async def driver(user):
        await user.open('/about')
        tools = _marked_element(user, 'about-tools')
        cards, stack = [], [tools]
        while stack:
            el = stack.pop()
            if 'gs-home-tool' in (getattr(el, '_classes', None) or []):
                cards.append(el.props.get('href', ''))
            for slot in el.slots.values():
                stack.extend(slot.children)
        seen['cards'] = cards
        seen['menu'] = [href for href in _menu_tools(user) if href not in _NOT_TOOLS]

    _run_home_smoke(driver, lang='en')
    paths = {href.split('?')[0].split('#')[0] for href in seen['cards']}
    assert len(seen['cards']) == len(set(seen['cards'])), seen['cards']
    assert set(seen['menu']) <= paths, (seen['menu'], seen['cards'])
    assert paths - set(seen['menu']) <= {'/help', '/help/api'}, (seen['menu'], seen['cards'])
    assert ('/puzzle' in paths) is puzzle
    assert ('/atlas' in paths) is ready and ('/computed-identifications' in paths) is ready
