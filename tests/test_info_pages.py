# -*- coding: utf-8 -*-
"""The information pages (About, Download, Accessibility) share one look:
``web/components/info_page.py``.

They were each in a style of their own (a photograph under a dark banner, a purple disc, cards with
green headings, emoji for icons) while the home and Start pages moved to the site's present one.
These tests hold them to it: the top block is the Start page's ground, the look is theme variables
only, each page is drawn in it, and the About page's tools are the home page's card.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
PAGES = ('web/pages/about.py', 'web/pages/download.py', 'web/pages/accessibility.py')


def _rule(css: str, selector: str) -> str:
    body = css.split(selector + ' {', 1)[1].split('}', 1)[0]
    return ' '.join(re.sub(r'/\*.*?\*/', ' ', body, flags=re.S).split())


def _declaration(body: str, name: str) -> str:
    return re.search(rf'(?:^|; ){name}: ([^;]+);', body).group(1)


def test_the_top_block_is_the_start_pages_ground():
    """The same two gradients (a soft light from the corner over the theme's two surfaces),
    border, rounding and shadow as the Start page's top block and the home page's search block."""
    from web.components.info_page import INFO_STYLES
    info = _rule(INFO_STYLES, '.gs-info-hero')
    start = _rule((ROOT / 'web/pages/start.py').read_text(encoding='utf-8'), '.start-hero')
    for name in ('background', 'border-radius', 'box-shadow', 'border'):
        assert _declaration(info, name) == _declaration(start, name), name
    assert 'url(' not in info


def test_the_look_is_theme_variables_only():
    """No colour of its own: the three themes follow the variables, so no page is out of step in
    one of them (the About page's notes once had a dark brown fallback in every theme)."""
    from web.components.info_page import INFO_STYLES
    from web.components.tool_card import TOOL_CARD_STYLES
    for css in (INFO_STYLES, TOOL_CARD_STYLES):
        assert not re.search(r'#[0-9a-fA-F]{3,8}\b', css)
        assert 'rgb(' not in css and 'url(' not in css


@pytest.mark.parametrize('page', PAGES)
def test_each_page_is_drawn_in_the_shared_look(page):
    source = (ROOT / page).read_text(encoding='utf-8')
    assert 'with info_page(' in source and 'info_hero(' in source, page
    # The old looks: a photograph under a banner, a purple disc, cards, emoji for icons.
    for old in ('about-hero', 'about-tool"', 'linear-gradient(135deg, #6366f1', 'ui.card()',
                'about-disclaimer', 'about-stats'):
        assert old not in source, (page, old)
    assert not re.search('[\U0001F300-\U0001FAFF]', source), page


def test_the_about_pages_tools_are_the_home_pages_card():
    """One card for the site's tools, wherever they are offered: the home page's and the About
    page's are web/components/tool_card.py's, and the home page no longer carries rules of its
    own for it."""
    from web.pages.home import HOME_STYLES
    about = (ROOT / 'web/pages/about.py').read_text(encoding='utf-8')
    home = (ROOT / 'web/pages/home.py').read_text(encoding='utf-8')
    assert 'tool_card(href, icon, name, line)' in about
    assert 'ui.add_css(TOOL_CARD_STYLES)' in home
    for selector in ('.gs-home-tool {', '.gs-home-tool-icon {', '.gs-home-tool-name {', 'a.gs-home-tool-link {'):
        assert not re.search(rf'(?m)^{re.escape(selector)}', HOME_STYLES), selector


def _routes(groups):
    return [href for _heading, tools in groups for href, _icon, _name, _line in tools]


@pytest.mark.parametrize('ready', [False, True], ids=['gated_off', 'gated_on'])
def test_the_about_tools_follow_the_menus_gates(monkeypatch, ready):
    """Each gated tool is listed exactly while the side menu shows it: Computed Identifications
    and the Atlas on their routes' predicates, the Puzzle on its switch, Catalogue Search where
    the catalogue search is served. The rest are always there, once each."""
    import web.pages.about as about
    monkeypatch.setattr(about, 'discovery_available', lambda: ready)
    monkeypatch.setattr(about, 'atlas_preview_available', lambda: ready)
    monkeypatch.setattr(about, 'WEB_PUZZLE_ENABLED', ready)
    monkeypatch.setattr(about, 'catalog_available', lambda: ready)
    monkeypatch.setattr(about, 'tr', lambda text: text)
    for is_hebrew in (False, True):
        routes = _routes(about.about_tool_groups(is_hebrew=is_hebrew))
        assert len(routes) == len(set(routes)), routes
        gated = {'/computed-identifications', '/atlas', '/puzzle', '/search?mode=Catalog'}
        assert (gated & set(routes)) == (gated if ready else set()), routes
        assert {'/search', '/parallels', '/browse', '/catalog-browse', '/joins-lab', '/lists',
                '/discoveries', '/ai', '/download', '/help#help-api'} <= set(routes), routes
