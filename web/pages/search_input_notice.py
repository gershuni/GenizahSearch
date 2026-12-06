# -*- coding: utf-8 -*-
"""The line under the search page's count: what the page did with what was typed (a
shelfmark, an English query searched in the catalogue, the near spellings it added) and what
an empty text search offers instead ("Did you mean <Hebrew>?"); and the actions of the
results area's empty state after a search that found nothing (web/pages/search_empty_state.py:
the other Transcriptions choices, the same query in Variants, Fuzzy or the catalogue, the
catalogue's count written onto its button).

Moved out of web/pages/search.py's create_search_page, which may not grow
(tests/test_size_ratchet.py): the page builds one InputNotice over its own row and hands it
the controls and actions it needs; its methods are what the page calls.
"""
from __future__ import annotations

import logging

from nicegui import run, ui

from shared.keyboard_layout import layout_suggestion
from shared.search_box_input import split_placeholder
from web.catalog_assets import CATALOG_NEAR_FORMS_SHOWN
from web.pages.search_editions import other_source_choices
from web.state import state
from web.translations import tr

logger = logging.getLogger(__name__)


def rerun_box_text(query, target):
    """What the search box is given to run *query* again in the page mode *target*: the query
    as it is, unless the page's sign parsing (``SearchEngine.parse_query_syntax``, the table
    ``shared/search_mode_signs.py::MODE_SIGNS``) would read a sign at its start -- then
    *target*'s own sign and a space before it (``? ?abc``: Variants, the query ``?abc``)."""
    from shared.search_mode_signs import MODE_SIGNS
    signs = {mode: sign for sign, mode in reversed(MODE_SIGNS)}
    reads_a_sign = any(query.startswith(sign) and (not sign.isalpha() or query[len(sign):][:1].isspace())
                       for sign, _mode in MODE_SIGNS)
    if not reads_a_sign or target not in signs:
        return query
    return f'{signs[target]} {query}'


class InputNotice:
    """One page's notice row and what it offers.

    *run_search* is the page's ``execute_search``; *search_url* its ``_search_url(query,
    mode)``; *search_with_sources* its ``_search_with_sources(value)``; *catalog_ready* and
    *catalog_switches* are asked at the moment an offer is made (the catalogue's readiness, the
    visitor's switches), *sources_offered* whether the page has the Transcriptions selector.
    *refs* (the page's SearchPageRefs): this notice becomes its ``empty_state_actions``.
    """

    def __init__(self, row, *, page_client, search_state, run_search, search_url, query_input,
                 mode_select, on_mode_change, translations_served, catalog_served, catalog_ready,
                 catalog_switches, sources_offered, search_with_sources, refs=None):
        self.row = row
        self._client = page_client
        self._search_state = search_state
        self._run_search = run_search
        self._search_url = search_url
        self._query_input = query_input
        self._mode_select = mode_select
        self._on_mode_change = on_mode_change
        self._translations_served = translations_served
        self._catalog_served = catalog_served
        self._catalog_ready = catalog_ready
        self._catalog_switches = catalog_switches
        self._sources_offered = sources_offered
        self._search_with_sources = search_with_sources
        # The empty state's catalogue button (render_empty_state_actions), which the count
        # looked up after an empty text search is written onto; None when none is shown.
        self._catalog_button = None
        self._catalog_count = None   # (search_generation, query, count): kept across a redraw
        if refs is not None:
            refs.empty_state_actions = self

    def clear(self):
        self.row.clear()
        self.row.set_visibility(False)

    @staticmethod
    def link_like(text):
        """A label that reads and works as a link (click, Enter), for an action
        that stays on this page and so has no address of its own."""
        return ui.label(text).classes('cursor-pointer underline').style(
            'color: var(--primary-600);').props('role="link" tabindex="0"')

    def _start(self):
        """A fresh notice: the row cleared and shown."""
        self.clear()
        self.row.set_visibility(True)

    def show_shelfmark_notice(self):
        """"Searched as a shelfmark", with the same query as text one click away."""
        self._start()
        with self.row:
            ui.label(tr('Searched as a shelfmark.'))
            as_text = self.link_like(tr('Search as text instead'))

        async def _run_as_text():
            await self._run_search(as_text=True)
        as_text.on('click', _run_as_text)
        as_text.on('keydown.enter', _run_as_text)

    def show_catalog_routed_notice(self):
        """A Latin-script query searched in the catalogue: said, with the
        same query as a transcription search one click away -- the translations instead, when
        they are ready: this query could have gone there too."""
        self._start()
        with self.row:
            ui.label(tr('Searched the catalogue records.'))
            as_text = self.link_like(tr('Search the translations instead') if self._translations_served
                                     else tr('Search the transcriptions instead'))

        async def _run_as_text():
            if self._translations_served:
                await self._run_search(english_choice='translations')
            else:
                await self._run_search(as_text=True)
        as_text.on('click', _run_as_text)
        as_text.on('keydown.enter', _run_as_text)

    def show_english_query_prompt(self):
        """An English (Latin-script) query the catalogue and the translations could both
        answer: the reader picks, before either runs."""
        self._start()
        with self.row:
            ui.label(tr('This search is in English. Search the catalogue records or the translations?'))
            catalog_link = self.link_like(tr('Search the catalogue records'))
            ui.label('·')
            translations_link = self.link_like(tr('Search the translations'))

        async def _run_catalog():
            await self._run_search(english_choice='catalog')

        async def _run_translations():
            await self._run_search(english_choice='translations')
        catalog_link.on('click', _run_catalog)
        catalog_link.on('keydown.enter', _run_catalog)
        translations_link.on('click', _run_translations)
        translations_link.on('keydown.enter', _run_translations)

    def show_near_forms(self, forms):
        """The near spellings a catalogue search added, the commonest
        first: the reader sees what was searched besides the words as typed."""
        if not forms:
            return
        shown = forms[:CATALOG_NEAR_FORMS_SHOWN]
        text = ', '.join(shown) + (' …' if len(forms) > len(shown) else '')
        self.row.set_visibility(True)
        with self.row:
            ui.label(tr('Also searched: {forms}').format(forms=text)).props('dir="auto"')

    def _show_catalog_offer(self, clean_query, count, *, intro=True):
        """Under a text search that found nothing: how many manuscripts' catalogue records
        hold the words, as a link to that search here (PostHog
        search_suggestion, kind=catalogue, shown and taken). *intro*=False:
        the choices offer below already said there were no matches and cleared the row --
        this adds only the count link, to the same notice."""
        from web.analytics import posthog_capture
        if intro:
            self._start()
        with self.row:
            if intro:
                ui.label(tr('No matches in the transcriptions.'))
            link = self.link_like(tr('{count} manuscripts whose catalogue records mention {query}').format(
                count=f'{count:,}', query=clean_query))

        async def _take():
            posthog_capture('search_suggestion', {'kind': 'catalogue', 'taken': True}, client=self._client)
            self._query_input.value = clean_query
            self._mode_select.value = 'Catalog'
            self._on_mode_change()
            await self._run_search()
        link.on('click', _take)
        link.on('keydown.enter', _take)
        posthog_capture('search_suggestion', {'kind': 'catalogue', 'taken': False}, client=self._client)

    async def _offer_catalog_search(self, clean_query, generation, *, intro=True):
        """The catalogue offer under an empty text search: one count, off the loop, with
        the visitor's switches; nothing when the catalogue finds nothing either, or the
        reader started another search meanwhile."""
        if not self._catalog_ready():
            return
        from shared.catalog_text_service import get_catalog_text_service
        opts = dict(self._catalog_switches(), limit=0)
        try:
            result = await run.io_bound(lambda: get_catalog_text_service().search(clean_query, **opts))
        except Exception:
            logger.debug('Catalogue offer failed for %r', clean_query, exc_info=True)
            return
        if self._search_state.search_generation != generation or self._search_state.is_running:
            return
        button = self._catalog_button
        if button is not None:
            # The empty state's own catalogue button: its count, or gone when the catalogue
            # holds nothing either (that search would find nothing).
            count = result.total if result is not None else 0
            self._catalog_count = (generation, clean_query, count)
            self._show_catalog_count_on(button, clean_query, count)
            return
        if result is None or not result.total:
            return
        self._show_catalog_offer(clean_query, result.total, intro=intro)

    def _show_catalog_count_on(self, button, clean_query, count, counted=True):
        """The catalogue count written onto the empty state's catalogue button (PostHog
        search_suggestion, kind=catalogue, shown -- once: *counted* False on a redraw);
        hidden for a count of 0."""
        from web.analytics import posthog_capture
        try:
            if not count:
                button.set_visibility(False)
                return
            button.text = tr('{count} manuscripts whose catalogue records mention {query}').format(
                count=f'{count:,}', query=clean_query)
        except Exception:
            logger.debug('The empty state was redrawn before the catalogue count arrived', exc_info=True)
            return
        if counted:
            posthog_capture('search_suggestion', {'kind': 'catalogue', 'taken': False},
                            client=self._client)

    async def offer_after_empty_text_search(self, clean_query, mode, generation):
        """What follows a text search that found nothing: "Did you mean <Hebrew>?" on this
        notice first; only when that is not shown, the catalogue's count -- onto the empty
        state's catalogue button when it shows one (render_empty_state_actions), else as this
        notice's own offer. The other Transcriptions choices are the empty state's
        (one empty state, not two)."""
        await self.offer_layout_suggestion(clean_query, mode, generation)
        if self.row.visible or not self._catalog_served:
            return
        await self._offer_catalog_search(clean_query, generation)

    # --- the results area's empty state (web/pages/search_empty_state.py) ---------------

    def render_empty_state_actions(self, query, mode):
        """Under "No results for <query> in <mode>.": the other Transcriptions choices when the
        search read fewer than all, then the same query in Variants, Fuzzy and the catalogue
        (search_empty_state.retry_modes). Rendered in the caller's container."""
        from web.pages.search_empty_state import MODE_NAMES, retry_modes
        self._catalog_button = None
        last_run = self._search_state.last_run
        shown_run = last_run if isinstance(last_run, dict) else {}
        choices = (other_source_choices(mode, shown_run.get('sources'), self._translations_served)
                   if self._sources_offered() else [])
        if choices:
            with ui.row().classes('items-center justify-center gap-2 flex-wrap'):
                ui.label(tr('No matches with this choice of transcriptions.'))
                ui.label(tr('Try:'))
                for value, label in choices:
                    link = self.link_like(tr(label))

                    async def _take_sources(value=value):
                        await self._search_with_sources(value)
                    link.on('click', _take_sources)
                    link.on('keydown.enter', _take_sources)
        targets = retry_modes(mode, query, catalog_offered=bool(self._catalog_served) and self._catalog_ready())
        if not targets:
            return
        with ui.row().classes('items-center justify-center gap-2 flex-wrap'):
            ui.label(tr('Search again in:'))
            for target in targets:
                button = ui.button(tr(MODE_NAMES[target]),
                                   on_click=lambda _e=None, t=target: self._rerun_in(t, query)
                                   ).props('flat dense no-caps').classes('search-empty-retry')
                if target == 'Catalog':
                    self._catalog_button = button
                    known = self._catalog_count
                    if known and known[:2] == (self._search_state.search_generation, query):
                        self._show_catalog_count_on(button, query, known[2], counted=False)

    async def _rerun_in(self, target, query):
        """The same query run again in the page mode *target*; every other control (filters,
        sources, Text Position) as it is.

        *query* is the search's own (its mode sign already removed), never newly typed input:
        it runs as text (``as_text``, what the notices' own "search as text instead" pass), so
        a shelfmark-shaped or an English query is not routed to Shelfmark, the catalogue or the
        English-query prompt; and one that begins with a sign character (``?abc``, the query
        of ``=?abc``) is given *target*'s own sign and a space first, so the page's sign
        parsing reads the mode from that and keeps the query whole (``rerun_box_text``)."""
        from web.analytics import posthog_capture
        kind = 'catalogue' if target == 'Catalog' else 'retry_mode'
        posthog_capture('search_suggestion', {'kind': kind, 'mode': target, 'taken': True},
                        client=self._client)
        self._query_input.value = rerun_box_text(query, target)
        self._mode_select.value = target
        self._on_mode_change()
        await self._run_search(as_text=True)

    def _show_layout_suggestion(self, hebrew, mode):
        """"Did you mean <Hebrew>?": the Hebrew as a link to the same search in the
        page's mode. The click runs it here (the address is for a new tab); shown
        and taken are both counted (PostHog search_suggestion, kind=layout)."""
        from web.analytics import posthog_capture
        self._start()
        before, after = split_placeholder(tr('Did you mean {query}?'))
        with self.row:
            # One run of text: the Hebrew sits inside the sentence (its article
            # letter is glued to it in Hebrew), so no gap between the pieces.
            with ui.row().classes('items-center gap-0'):
                if before:
                    ui.label(before).style('white-space: pre;')
                link = ui.link(hebrew, self._search_url(hebrew, mode)).style('color: var(--primary-600);')
                if after:
                    ui.label(after).style('white-space: pre;')

        async def _take():
            posthog_capture('search_suggestion', {'kind': 'layout', 'taken': True}, client=self._client)
            self._query_input.value = hebrew
            await self._run_search()
        link.on('click.prevent', _take)
        posthog_capture('search_suggestion', {'kind': 'layout', 'taken': False}, client=self._client)

    async def offer_layout_suggestion(self, clean_query, mode, generation):
        """Under a text search that found nothing: the Hebrew a Latin-script query
        spells on the Hebrew keyboard layout, when the corpus holds those words
        (``SearchEngine.words_occur``: one count query in this process, off the
        loop). Nothing when the reader has started another search meanwhile."""
        hebrew = layout_suggestion(clean_query)
        if not hebrew:
            return
        occurs = getattr(state.searcher, 'words_occur', None)
        if occurs is None:
            return  # an engine without the check (a test stub): no suggestion
        try:
            found = await run.io_bound(occurs, hebrew)
        except Exception:
            logger.debug('Layout suggestion check failed for %r', clean_query, exc_info=True)
            return
        if (not found or self._search_state.search_generation != generation
                or self._search_state.is_running):
            return
        self._show_layout_suggestion(hebrew, mode)
