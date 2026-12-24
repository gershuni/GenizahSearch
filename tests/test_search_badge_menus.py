# -*- coding: utf-8 -*-
"""What the menus on a search result's badges offer, and what each choice asks of the filters
(web/pages/search_badge_menus.py), and the /catalog-browse addresses they open."""
from __future__ import annotations

import asyncio
import re
from pathlib import Path

import pytest

from web.pages import search_badge_menus as menus
from web.pages.catalog_browse import availability_from_address, availability_to_query, criteria_from_address
from web.pages.search_state import SearchUIState

_HIERARCHY = {
    'Bible': {'children': [{'domain': 'Texts', 'children': [{'domain': 'Targum'}]},
                           {'domain': 'Other', 'children': []}]},
    'Liturgy': {'children': [{'domain': 'Piyyut', 'children': []}, {'domain': 'Other', 'children': []}]},
    'Letters': {'children': []},
}
_DOMAINS = {'1': ['Piyyut', 'Letters'], '2': ['Piyyut'], '3': ['Targum'], '4': ['Other (Bible)']}


def _row(sys_id):
    return {'uid': f'{sys_id}_1', 'display': {'id': sys_id, 'library_code': 'CUL'}}


ROWS = [_row(s) for s in ('1', '2', '3', '4', '5')]   # 5 has no domain


def _state(**values):
    state = SearchUIState()
    state.results = ROWS
    state.all_result_domains = dict(_DOMAINS)
    state.domain_hierarchy = _HIERARCHY
    state.scholarly_checked = True
    state.scholarly_page_uids = {'1_1'}
    for name, value in values.items():
        setattr(state, name, value)
    return state


class _Asked(list):
    """The page's setters, keeping what they were asked."""

    def filters(self):
        def keep(kind):
            async def set_filter(*value):
                self.append((kind,) + value)
            return set_filter
        return menus.BadgeFilters(**{k: keep(k) for k in ('printed', 'pgp', 'scholarly', 'library', 'domains')})


def _choose(entries, icon):
    entry = next(e for e in entries if e.icon == icon)
    asyncio.run(entry.choose())
    return entry


def _icons(entries):
    return [e.icon for e in entries]


ONLY, HIDE, CLEAR = 'filter_alt', 'visibility_off', 'filter_alt_off'


def _shown(state):
    return [row['display']['id'] for row in menus.split_by_domains(state, ROWS)[0]]


def test_only_this_domain_shows_every_result_that_has_it_and_no_other():
    state = _state()
    state.domain_exclusions = menus.only_domain(state, 'Piyyut')
    assert _shown(state) == ['1', '2']      # 1 has another domain too; 5, with none, is hidden
    assert menus.shown_domain(state) == 'Piyyut'


def test_only_a_domain_shows_the_ones_under_it_too():
    state = _state()
    state.domain_exclusions = menus.only_domain(state, 'Bible')
    assert _shown(state) == ['3', '4']      # a grandchild, and Bible's own "Other"
    assert menus.shown_domain(state) == 'Bible'
    state.domain_exclusions = menus.only_domain(state, 'Other (Bible)')
    assert _shown(state) == ['4']


def test_only_this_domain_holds_for_the_next_search():
    """The filter stays from one search to the next, whose results have other domains."""
    state = _state(all_result_domains={'2': ['Piyyut']})
    state.domain_exclusions = menus.only_domain(state, 'Piyyut')
    state.all_result_domains = dict(_DOMAINS)
    assert _shown(state) == ['1', '2']


def test_hiding_a_domain_keeps_the_results_that_have_another_and_says_so():
    state, asked = _state(), _Asked()
    entry = _choose(menus.domain_entries(state, asked.filters(), 'Piyyut', '1'), HIDE)
    state.domain_exclusions = asked[-1][1]
    assert _shown(state) == ['1', '3', '4', '5']
    assert entry.toast
    # A result with that domain alone goes: nothing to explain.
    assert not _choose(menus.domain_entries(_state(), asked.filters(), 'Piyyut', '2'), HIDE).toast


def test_hiding_a_domain_adds_to_the_hidden_ones_with_those_under_it():
    state, asked = _state(domain_exclusions={'Letters'}), _Asked()
    _choose(menus.domain_entries(state, asked.filters(), 'Bible', '3'), HIDE)
    assert asked == [('domains', {'Letters', 'Bible', 'Texts', 'Targum', 'Other (Bible)'})]


def test_the_domain_menu_offers_only_what_would_change_something():
    asked = _Asked()
    assert _icons(menus.domain_entries(_state(), asked.filters(), 'Piyyut', '1')) == [ONLY, HIDE]
    only = _state()
    only.domain_exclusions = menus.only_domain(only, 'Piyyut')
    assert _icons(menus.domain_entries(only, asked.filters(), 'Piyyut', '1')) == [CLEAR]
    # The same result's other domain is hidden already.
    assert _icons(menus.domain_entries(only, asked.filters(), 'Letters', '1')) == [ONLY, CLEAR]
    _choose(menus.domain_entries(only, asked.filters(), 'Piyyut', '1'), CLEAR)
    assert asked == [('domains', set())]


def test_the_domain_filter_says_which_domain_it_shows_and_else_how_many_it_hides():
    state = _state()
    state.domain_exclusions = menus.only_domain(state, 'Piyyut')
    assert menus.domain_display_name(state, 'Piyyut') in menus.domain_filter_text(state) and str(len(state.domain_exclusions)) not in \
        menus.domain_filter_text(state)
    state.domain_exclusions = {'Piyyut', 'Letters'}
    assert menus.shown_domain(state) is None
    assert menus.domain_filter_text(state).startswith('2 ')
    # Everything hidden but the results without a domain: no domain is shown.
    state.domain_exclusions = menus.only_domain(state, 'Piyyut') | {'Piyyut'}
    assert menus.shown_domain(state) is None


@pytest.mark.parametrize('mode, codes, icon, asked_for', [
    ('hide', [], ONLY, ('show_only', ['CUL'])),
    ('hide', [], HIDE, ('hide', ['CUL'])),
    ('hide', ['JTS'], HIDE, ('hide', ['JTS', 'CUL'])),
    ('hide', ['JTS'], CLEAR, ('hide', [])),
    ('show_only', ['CUL', 'JTS'], HIDE, ('show_only', ['JTS'])),
    ('show_only', ['CUL', 'JTS'], ONLY, ('show_only', ['CUL'])),
    ('show_only', ['CUL'], CLEAR, ('hide', [])),
])
def test_the_library_menu(mode, codes, icon, asked_for):
    state, asked = _state(library_mode=mode, library_filter=codes), _Asked()
    _choose(menus.library_entries(state, asked.filters(), 'CUL'), icon)
    assert asked == [('library',) + asked_for]
    assert state.library_filter == codes    # the page's setter changes it, not the menu


def test_the_only_library_shown_offers_the_way_back_alone():
    state = _state(library_mode='show_only', library_filter=['CUL'])
    assert _icons(menus.library_entries(state, _Asked().filters(), 'CUL')) == [CLEAR]


@pytest.mark.parametrize('entries, attribute, only, hide', [
    (menus.printed_entries, 'printed_filter', 'only_printed', 'hide_printed'),
    (menus.pgp_entries, 'pgp_filter', 'only_pgp', 'hide_pgp'),
    (lambda s, f: menus.scholarly_entries(s, f, '1_1'), 'scholarly_filter', 'only_scholarly', 'hide_scholarly'),
])
def test_the_three_way_filters(entries, attribute, only, hide):
    state, asked = _state(), _Asked()
    offered = entries(state, asked.filters())
    assert _icons(offered) == [ONLY, HIDE]
    _choose(offered, ONLY), _choose(offered, HIDE)
    setattr(state, attribute, only)
    _choose(entries(state, asked.filters()), CLEAR)
    kind = attribute.split('_')[0]
    assert asked == [(kind, only), (kind, hide), (kind, 'all')]


def test_the_scholarly_filter_is_offered_only_where_the_results_own_page_has_a_transcription():
    """The icon marks a manuscript, the filter asks about the page: "only" on a result whose page
    has none would hide the very result clicked."""
    state, filters = _state(), _Asked().filters()
    assert menus.scholarly_entries(state, filters, '1_1') and not menus.page_without_transcription(state, '1_1')
    assert menus.scholarly_entries(state, filters, '2_1') == [] and menus.page_without_transcription(state, '2_1')
    # Not every page checked yet: neither the filter nor a word about the page.
    state.scholarly_checked = False
    assert menus.scholarly_entries(state, filters, '1_1') == []
    assert not menus.page_without_transcription(state, '2_1')


def test_no_filter_is_offered_while_the_search_still_runs():
    class Refs:
        badge_filters = object()
    assert menus._filters(_state(is_running=False), Refs) is Refs.badge_filters
    assert menus._filters(_state(is_running=True), Refs) is None


def test_what_each_badge_opens_browse_by_identification_with():
    assert menus.catalogue_address('library', 'CUL') == '/catalog-browse?library=CUL'
    assert menus.catalogue_address('domain', 'Bible: Texts & more') == \
        '/catalog-browse?domain=Bible%3A%20Texts%20%26%20more'
    # An "Other" is the one of its own domain; there is no filter for prints.
    assert menus.catalogue_address('domain', 'Other (Bible)') == '/catalog-browse?domain=Other%20%28Bible%29'
    assert menus.catalogue_address('printed') is None


@pytest.mark.parametrize('kind, value, means', [
    ('library', 'CUL', {'library': ['CUL']}), ('pgp', '', {'pgp': 'has_pgp'}),
    ('scholarly', '', {'editions': 'has_edition'}),
])
def test_the_catalogue_page_understands_the_address_a_badge_opens(kind, value, means):
    from urllib.parse import parse_qsl, urlsplit
    params = dict(parse_qsl(urlsplit(menus.catalogue_address(kind, value)).query))
    assert availability_from_address(params) == (means, [])
    assert criteria_from_address(params) == ({}, [])    # nor does the page report it as unknown


def test_an_address_the_page_cannot_read_is_named_and_sets_nothing():
    assert availability_from_address({'library': 'NOPE', 'pgp': 'maybe', 'editions': ''}) == (
        {}, ['library', 'pgp', 'editions'])
    assert availability_from_address({'library': 'CUL,NOPE'}) == ({'library': ['CUL']}, ['library'])
    assert availability_from_address({'domain': 'Piyyut'}) == ({}, [])


def test_the_address_keeps_the_filters_and_leaves_the_readers_hidden_libraries_out():
    query = availability_to_query(['CUL', 'JTS'], 'show_only', 'has_pgp', 'no_edition')
    assert query == ['library=CUL,JTS', 'pgp=yes', 'editions=no']
    assert availability_from_address(dict(q.split('=', 1) for q in query)) == (
        {'library': ['CUL', 'JTS'], 'pgp': 'has_pgp', 'editions': 'no_edition'}, [])
    assert availability_to_query(['CUL'], 'hide', 'all', 'all') == []


def test_every_badge_has_its_colours_in_the_dark_theme():
    css = (Path(__file__).resolve().parents[1] / 'web/static/common.css').read_text(encoding='utf-8')
    for kind in ('library', 'pgp', 'scholarly', 'domain', 'domain-more', 'printed'):
        assert f'\n.result-badge-{kind} {{ --badge-ground:' in css, kind
        assert f'[data-theme="dark"] .result-badge-{kind}' in css, kind


def test_badges_wider_than_the_card_wrap_in_the_compact_list():
    """Kept on one line, a long domain name ran past the screen and widened the page. The title,
    whose width starts at 0, still gives way before the badges wrap."""
    css = (Path(__file__).resolve().parents[1] / 'web/static/common.css').read_text(encoding='utf-8')
    badges = re.search(r'\.density-compact \.result-badges \{([^}]*)\}', css).group(1)
    title = re.search(r'\.density-compact \.result-title \{([^}]*)\}', css).group(1)
    assert 'nowrap' not in badges and 'flex: 0 1 auto' in badges and 'min-width: 0' in badges, badges
    assert 'flex: 1 1 0;' in title, title
