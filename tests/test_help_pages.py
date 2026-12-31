# -*- coding: utf-8 -*-
"""The website's Help tells of what this site has, by the same checks as the tools themselves, and its addresses."""
from __future__ import annotations

import re
from pathlib import Path
from unittest.mock import patch

import pytest

from shared import help_source, option_help
from web.components import help_address
from web.pages import help as help_pages

ROOT = Path(__file__).resolve().parents[1]
#: Each switch, and what decides it. None: an environment switch, or a name read at start.
_ASKS = {
    'atlas': 'web.pages.help.atlas_preview_available', 'catalog': 'web.catalog_assets.catalog_available',
    'discovery': 'web.pages.help.discovery_available', 'passage': 'web.pages.help.passage_available',
    'puzzle': None, 'shelf': 'web.shelfmark_tree_assets.shelf_tree_available',
    'witnesses': 'web.pages.help.passage_multi_witness_available',
    'editions': 'web.pages.help._editions_served', 'readings': 'web.pages.help._readings_served',
    'word_places': 'web.pages.help._word_places_served',
    'reading_differences': 'web.pages.help._word_places_served',
    'gap_tool': 'shared.gap_tool.gap_tool_enabled', 'image_scale': 'shared.image_scale.image_scale_enabled',
}


def test_each_switch_asks_what_the_tool_itself_asks(monkeypatch):
    monkeypatch.setenv('WORD_POSITIONS_ENABLED', '1')
    monkeypatch.setenv('READING_DIFFERENCES_ENABLED', '1')          # beside the file it asks for
    assert set(_ASKS) == set(help_source.SWITCHES)
    for name, asked in _ASKS.items():
        for on in (True, False):
            with patch(asked or 'web.pages.help.WEB_PUZZLE_ENABLED', **({'return_value': on} if asked else {'new': on})):
                assert help_pages._on(name) is on, name


def test_catalog_is_among_the_search_modes_only_where_it_is_served():
    with patch.object(help_pages, '_catalog_served', return_value=True):
        assert help_pages._offered('search_tab_mode') is None
    with patch.object(help_pages, '_catalog_served', return_value=False):
        left = help_pages._offered('search_tab_mode')
    assert left and set(option_help.entry('search_tab_mode').values()) - set(left) == {'Catalog'}


def test_the_addresses_of_help():
    assert help_address.help_url('search') == '/help/search'
    assert help_address.help_url('regex') == '/help/search#help-regex'
    assert help_address.help_url('nothing-like-it') == '/help'
    assert help_address.page_help('/browse?sys_id=1') == help_address.help_url('browse')
    assert help_address.page_help('/') == help_address.page_help('/no-such-page') == '/help'


def test_every_page_that_has_help_leads_to_a_section_that_is_there():
    known = help_source.where('web')
    assert set(help_address._PAGES.values()) <= set(known)
    routes = set(re.findall(r"@ui\.page\('(/[\w-]+)", (ROOT / 'web/main.py').read_text(encoding='utf-8')))
    assert set(help_address._PAGES) <= routes


@pytest.mark.parametrize('name', ['web/pages/parallels.py', 'web/pages/catalog_browse.py', 'web/pages/community.py',
                                  'web/pages/atlas.py', 'web/pages/lists.py', 'web/pages/joins_ways.py'])
def test_the_tools_titles_have_a_question_mark_to_a_section_that_is_there(name):
    asked = re.findall(r"help_link\('([\w-]+)'\)", (ROOT / name).read_text(encoding='utf-8'))
    assert asked and set(asked) <= set(help_source.where('web'))


def test_links_from_when_help_was_one_page_go_to_the_sections_page():
    script = help_address.old_addresses_js()
    assert '"regex": "search"' in script and "location.hash" in script and "location.replace('/help/'" in script
    main = (ROOT / 'web/main.py').read_text(encoding='utf-8')
    page = main[main.index("@ui.page('/help', "):]
    assert page.index('old_addresses_js()') < page.index('create_help_page')
