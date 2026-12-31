# -*- coding: utf-8 -*-
"""The search page's result-filter menus with their counts, and the "Matched in" chip (the
owner, 2026-11-29).

Moved out of web/pages/search.py's create_search_page, which may not grow
(tests/test_size_ratchet.py): the page builds one FilterMenus and one MatchedInChip in its
filter row and calls their methods where the results, the enrichment or a filter change.
"""
from __future__ import annotations

from nicegui import ui

from shared.editions_search import offers_matched_in
from shared.exclusion_service import compute_excluded_ids
from shared.same_manuscript import both_records
from web.pages.search_editions import matched_in_filter_chip_text, matched_in_filter_options
from web.pages.search_state import MATCHED_IN_FILTER_STATES, matched_in_filter_counts, save_post_filters_with_run
from web.translations import tr


def split_by_manuscripts(state, rows) -> tuple:
    """*rows* without the manuscripts the reader's exclusion sources leave out (lists, files, the
    shelf), and those left out, each with the names of its sources as its reason."""
    left_out = compute_excluded_ids(state.exclusion_sources)
    kept, hidden = [], []
    for row in rows:
        sys_id = row.get('display', {}).get('id')
        if sys_id and sys_id in left_out:
            sources = [s.label for s in state.exclusion_sources if sys_id in both_records(s.sys_ids)]
            hidden.append({'result': row, 'reason': ', '.join(sources)})
        else:
            kept.append(row)
    return kept, hidden


def split_by_word_search(state, rows) -> tuple:
    """*rows* without the manuscripts excluded from the word search one by one, and those."""
    kept, hidden = [], []
    for row in rows:
        sys_id = row.get('display', {}).get('id')
        if sys_id and sys_id in state.word_search_excluded_ids:
            hidden.append({'result': row, 'reason': tr('Excluded')})
        else:
            kept.append(row)
    return kept, hidden


def without_exclusions(state, rows) -> list:
    """*rows* without both, in the order the page applies them; the two lists of what is hidden,
    shown under the results, follow."""
    rows, state.manuscript_excluded_results = split_by_manuscripts(state, rows)
    rows, state.word_search_excluded_results = split_by_word_search(state, rows)
    return rows


class FilterMenus:
    """The three-way result filters' menus (Prints, PGP, Scholarly transcriptions, "Matched
    in"), each option's count appended to it: the same base the Domains and library filters
    already use (search_state.results, never the list other active filters have already
    narrowed -- the page's _compute_library_facets / _open_domain_filter_dialog), each filter's
    own counts independent of the others."""

    def __init__(self, search_state):
        self._state = search_state
        self._menus = []

    def add(self, btn, options, choose, counts_of):
        """A menu under *btn*: one item per (value, label) of *options* -- a list, or a function
        that gives one, asked again on each refresh_counts; *choose* gets the value. Each item's
        own ui.item_section (its text, settable like a label's) is kept, so its count can be
        written later without rebuilding the menu. *counts_of(search_state)* gives the counts."""
        sections = {}
        with btn:
            with ui.menu().props('auto-close'):
                for value, label in (options() if callable(options) else options):
                    with ui.menu_item(on_click=lambda v=value: choose(v)):
                        sections[value] = ui.item_section(label)
        self._menus.append((sections, options, counts_of))

    def refresh_counts(self):
        """Append " (n)" to each item whose value has a count; every other item (including
        'all', and every item while its filter's check has not answered for every row) keeps
        its bare label. Called wherever the results, the enrichment, or another result filter
        changes (the same places that already update the chips)."""
        for sections, options, counts_of in self._menus:
            labels = dict(options() if callable(options) else options)
            counts = counts_of(self._state)
            for value, section in sections.items():
                label = labels[value]
                if value in counts:
                    section.text = f"{label} ({counts[value]:,})"
                else:
                    section.text = label


class MatchedInChip:
    """The "Matched in" chip: which kind of text the result's page matched in
    (shared.editions_search.matched_in), beside the scholarly-transcription chip. Unlike it, no
    enrichment check is needed: the data it reads (sources/members) is on the row already, so
    the chip can show/hide the moment results render (reveal).

    *style_chip(btn, active)* and *set_visible(btn, shown)* are the page's chip helpers,
    *persist(key, value)* its persist_value, *rerender()* its _rerender_for_scholarly_filter."""

    def __init__(self, search_state, menus, *, style_chip, set_visible, persist, rerender):
        self._state = search_state
        self._menus = menus
        self._style_chip = style_chip
        self._set_visible = set_visible
        self._persist = persist
        self._rerender = rerender
        self.btn = ui.button(tr('Matched in')).classes('text-sm').props('data-tour=new-results')
        self.btn.tooltip(tr('Show only the results that matched in this kind of text'))
        style_chip(self.btn, False)
        menus.add(self.btn, matched_in_filter_options, self.choose, matched_in_filter_counts)
        set_visible(self.btn, False)
        if search_state.matched_in_filter != 'all':
            self.update()

    async def choose(self, value):
        self._state.matched_in_filter = value if value in MATCHED_IN_FILTER_STATES else 'all'
        self._persist('search_matched_in_filter', self._state.matched_in_filter)
        save_post_filters_with_run(self._state)
        self.update()
        self._menus.refresh_counts()
        await self._rerender()

    def update(self):
        self.btn.text = matched_in_filter_chip_text(self._state.matched_in_filter)
        self._style_chip(self.btn, self._state.matched_in_filter != 'all')

    def hide(self):
        self._set_visible(self.btn, False)

    def reveal(self, counts=True):
        """Shown over results that offer it (offers_matched_in), its text current; with
        *counts*, every menu's counts too (the caller refreshes them later itself otherwise)."""
        self._set_visible(self.btn, offers_matched_in(self._state.results))
        self.update()
        if counts:
            self._menus.refresh_counts()
