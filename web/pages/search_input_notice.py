# -*- coding: utf-8 -*-
"""The line under the search page's count: what the page did with what was typed (a
shelfmark, an English query searched in the catalogue, the near spellings it added) and what
an empty text search offers instead ("Did you mean <Hebrew>?", the other Transcriptions
choices, the catalogue's count).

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


class InputNotice:
    """One page's notice row and what it offers.

    *run_search* is the page's ``execute_search``; *search_url* its ``_search_url(query,
    mode)``; *search_with_sources* its ``_search_with_sources(value)``; *catalog_ready* and
    *catalog_switches* are asked at the moment an offer is made (the catalogue's readiness, the
    visitor's switches), *sources_offered* whether the page has the Transcriptions selector.
    """

    def __init__(self, row, *, page_client, search_state, run_search, search_url, query_input,
                 mode_select, on_mode_change, translations_served, catalog_served, catalog_ready,
                 catalog_switches, sources_offered, search_with_sources):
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
        """A Latin-script query searched in the catalogue (catalogue plan D6): said, with the
        same query as a transcription search one click away -- the translations instead, when
        they are ready (the owner, 2026-11-29): this query could have gone there too."""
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
        answer (the owner, 2026-11-29): the reader picks, before either runs."""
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
        """The near spellings a catalogue search added (catalogue plan §4.7), the commonest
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
        hold the words, as a link to that search here (catalogue plan §4.4; PostHog
        search_suggestion, kind=catalogue, shown and taken). *intro*=False (owner, 2026-11-29):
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
        if (result is None or not result.total or self._search_state.search_generation != generation
                or self._search_state.is_running):
            return
        self._show_catalog_offer(clean_query, result.total, intro=intro)

    def _show_sources_choice_offer(self, mode):
        """Under a narrowed text search (search_state.last_run['sources'] not 'all', in a mode
        that reads transcriptions) that found nothing (the owner, 2026-11-29): "No matches with
        this choice of transcriptions." then "Try:" and one link per other choice the reader is
        offered (search_editions.other_source_choices; All first), each re-running this search
        with it (the page's _search_with_sources, as the sources notice's own button does).
        Returns whether it showed, so the catalogue offer below knows to add to the same notice
        instead of starting its own."""
        if not self._sources_offered():
            return False
        last_run = self._search_state.last_run
        shown_run = last_run if isinstance(last_run, dict) else {}
        choices = other_source_choices(mode, shown_run.get('sources'), self._translations_served)
        if not choices:
            return False
        self._start()
        with self.row:
            ui.label(tr('No matches with this choice of transcriptions.'))
            ui.label(tr('Try:'))
            for value, label in choices:
                link = self.link_like(tr(label))

                async def _take(value=value):
                    await self._search_with_sources(value)
                link.on('click', _take)
                link.on('keydown.enter', _take)
        return True

    async def offer_after_empty_text_search(self, clean_query, mode, generation):
        """What follows a text search that found nothing: "Did you mean <Hebrew>?" first; only
        when that is not shown, the other-transcriptions choices (a narrowed run); then, always
        after it (same notice, its own line), the catalogue offer."""
        await self.offer_layout_suggestion(clean_query, mode, generation)
        if self.row.visible:
            return
        showed_choices = self._show_sources_choice_offer(mode)
        if not self._catalog_served:
            return
        await self._offer_catalog_search(clean_query, generation, intro=not showed_choices)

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
