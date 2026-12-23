# -*- coding: utf-8 -*-
"""The line under the search page's count: what the page did with what was typed (a
shelfmark, the near spellings it added) and what
an empty text search offers instead ("Did you mean <Hebrew>?"); and the actions of the
results area's empty state after a search that found nothing (web/pages/search_empty_state.py:
the other Transcriptions choices, the same query in Variants, Fuzzy or the catalogue, a link
to Parallels Search for a pasted passage, the catalogue's count written onto its button).

The offers are counted (PostHog ``search_suggestion``) once per search when shown
(``taken: false``) and when taken, with ``kind``, ``mode``, ``position``, ``words`` and
``script`` -- never the query.

Moved out of web/pages/search.py's create_search_page, which may not grow
(tests/test_size_ratchet.py): the page builds one InputNotice over its own row and hands it
the controls and actions it needs; its methods are what the page calls.
"""
from __future__ import annotations

import logging

from nicegui import run, ui

from shared.empty_search_offers import rerun_box_text  # noqa: F401  (the re-runs' box text; tests import it here)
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
        # The offers counted as shown, per search: (search_generation, {target, ...}).
        self._shown_counted = (None, set())
        # The empty state's offers in the order drawn: (search_generation, query, targets).
        self._offers = (None, '', ())
        if refs is not None:
            refs.empty_state_actions = self

    def clear(self):
        self.row.clear()
        self.row.set_visibility(False)

    def _box_slot(self):
        """Where an offer runs its search from: the search box's place, as Enter in the box.
        NiceGUI runs a click's handler in its element's slot, and the search clears the offers
        (this row, the results area's empty state) as it starts; once the element is freed, the
        message the search ends with (``ui.notify``) finds no client there and raises, and the
        page stays "running" with every new search refused."""
        return self._query_input.parent_slot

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
            with self._box_slot():
                await self._run_search(as_text=True)
        as_text.on('click', _run_as_text)
        as_text.on('keydown.enter', _run_as_text)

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
            link = self.link_like(tr('{count} shelfmarks whose catalogue records mention {query}').format(
                count=f'{count:,}', query=clean_query))

        props = self._offer_props('Catalog', clean_query)

        async def _take():
            # As _rerun_in: run as text, with Catalog's sign before a query the page would
            # otherwise read a sign from (``?abc`` of ``=?abc``).
            posthog_capture('search_suggestion', dict(props, taken=True), client=self._client)
            self._query_input.value = rerun_box_text(clean_query, 'Catalog')
            self._set_target('Catalog')
            with self._box_slot():
                await self._run_search(as_text=True)
        link.on('click', _take)
        link.on('keydown.enter', _take)
        self._count_shown('Catalog', clean_query)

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
            if self._catalog_button is not None:
                self._settle_offers(clean_query)   # the button stays, without a count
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

    def _show_catalog_count_on(self, button, clean_query, count):
        """The catalogue count written onto the empty state's catalogue button, or the button
        hidden for a count of 0; then the empty state's offers are counted as shown, as they
        now stand (``_settle_offers``)."""
        try:
            if not count:
                button.set_visibility(False)
            else:
                button.text = tr('{count} shelfmarks whose catalogue records mention {query}').format(
                    count=f'{count:,}', query=clean_query)
        except Exception:
            logger.debug('The empty state was redrawn before the catalogue count arrived', exc_info=True)
            return
        self._settle_offers(clean_query, catalogue_shown=bool(count))

    # --- counting the offers (PostHog search_suggestion; never the query) ------------------

    def _offer_props(self, target, query):
        """An offer's properties: ``kind`` (retry_mode, catalogue, parallels), ``mode`` (the
        target), ``position`` (1-based, in the order the empty state shows; where it shows
        none, the place ``offer_order`` gives the target), ``words`` and ``script``. Never the
        query."""
        from shared.empty_search_offers import CATALOG, PARALLELS, offer_order, query_script, word_count
        from web.pages.search_empty_state import run_query_and_mode
        kind = {CATALOG: 'catalogue', PARALLELS: 'parallels'}.get(target, 'retry_mode')
        from web.passage_assets import passage_available
        generation, shown_query, targets = self._offers
        if (generation, shown_query) != (self._search_state.search_generation, query) or target not in targets:
            _query, mode = run_query_and_mode(self._search_state.last_run)
            targets = offer_order(mode, query, catalog_offered=True, parallels_offered=passage_available())
        position = targets.index(target) + 1 if target in targets else 1
        return {'kind': kind, 'mode': target, 'position': position,
                'words': word_count(query), 'script': query_script(query)}

    def _settle_offers(self, query, *, catalogue_shown=True):
        """Count the empty state's offers as shown, once the ones on the page are known: a
        catalogue button waits for its count, and one hidden at 0 is neither counted nor
        given a position (the offers after it are numbered as they appear)."""
        from shared.empty_search_offers import CATALOG
        generation, shown_query, targets = self._offers
        if (generation, shown_query) != (self._search_state.search_generation, query):
            return
        if not catalogue_shown:
            targets = tuple(target for target in targets if target != CATALOG)
            self._offers = (generation, shown_query, targets)
        for target in targets:
            self._count_shown(target, query)

    def _count_shown(self, target, query):
        """Send *target*'s shown event (``taken: false``) once per search: a redraw of the
        results area, or the catalogue offer standing on the notice and on the empty state's
        button, does not count it again."""
        from web.analytics import posthog_capture
        generation = self._search_state.search_generation
        if self._shown_counted[0] != generation:
            self._shown_counted = (generation, set())
        if target in self._shown_counted[1]:
            return
        self._shown_counted[1].add(target)
        posthog_capture('search_suggestion', dict(self._offer_props(target, query), taken=False),
                        client=self._client)

    async def offer_after_empty_text_search(self, clean_query, mode, generation):
        """What follows a text search that found nothing: "Did you mean <Hebrew>?" on this
        notice first; only when that is not shown, the catalogue's count -- onto the empty
        state's catalogue button when it shows one (render_empty_state_actions), else as this
        notice's own offer. The other Transcriptions choices are the empty state's
        (one empty state, not two)."""
        await self.offer_layout_suggestion(clean_query, mode, generation)
        if self.row.visible or not self._catalog_served:
            if self._catalog_button is not None:
                self._settle_offers(clean_query)   # no count is looked up: the button stays
            return
        await self._offer_catalog_search(clean_query, generation)

    # --- the catalogue beside a short text search that found something ------------------

    def _catalogue_also_wanted(self, clean_query, mode):
        """Whether a text search that found rows is followed by the catalogue's count: a
        text mode, 1-3 words, the catalogue served and ready, outside a Search-within chain,
        and nothing narrowing the rows (pre-search filters, exclusions, the result filters,
        NOT words, a text position) -- the comparison with the rows' shelfmarks would be
        wrong there."""
        from shared.empty_search_offers import word_count
        from shared.search_box_input import TEXT_MODES
        from web.components.filter_panel import has_active_filters
        from web.pages.search_state import preview_shows_final_rows
        s = self._search_state
        if mode not in TEXT_MODES or not 1 <= word_count(clean_query) <= 3:
            return False
        if not self._catalog_served or s.refinement_chain or s.result_count_capped:
            return False
        last_run = s.last_run if isinstance(s.last_run, dict) else {}
        if (has_active_filters(s) or not preview_shows_final_rows(s)
                or last_run.get('exclude_words') or last_run.get('text_position')):
            return False
        return bool(self._catalog_ready())

    async def offer_catalogue_also(self, clean_query, mode, text_shelfmarks, generation):
        """After the rows of a short text search: "Also: N shelfmarks whose catalogue records
        mention <query>", added to this notice, when the catalogue counts at least as many
        shelfmarks as the results header (*text_shelfmarks*). Common words occur in many
        catalogue records, so the catalogue answers many short texts; the threshold keeps
        names and leaves most common phrases out. One count, off the loop, after the rows are
        drawn; nothing if it fails or the reader started another search meanwhile. Counted
        (PostHog search_suggestion, kind=catalogue_also) once per search when shown and when
        taken; never the query."""
        if not self._catalogue_also_wanted(clean_query, mode):
            return
        from shared.catalog_text_service import get_catalog_text_service
        opts = dict(self._catalog_switches(), limit=0)
        try:
            result = await run.io_bound(lambda: get_catalog_text_service().search(clean_query, **opts))
        except Exception:
            logger.debug('Catalogue count failed for %r', clean_query, exc_info=True)
            return
        s = self._search_state
        if s.search_generation != generation or s.is_running or s.result_count_capped:
            return
        count = result.total if result is not None else 0
        if not count or count < text_shelfmarks:
            return
        self._show_catalogue_also(clean_query, count, text_shelfmarks)

    def _show_catalogue_also(self, clean_query, count, text_shelfmarks):
        """The line itself, added to the row as it stands (the row is shown, nothing on it
        cleared): a link that runs the same text in Catalog."""
        from shared.empty_search_offers import query_script, word_count
        from web.analytics import posthog_capture
        props = {'kind': 'catalogue_also', 'mode': 'Catalog', 'words': word_count(clean_query),
                 'script': query_script(clean_query), 'catalogue_count': count,
                 'text_shelfmarks': text_shelfmarks}
        self.row.set_visibility(True)
        with self.row:
            link = self.link_like(tr('Also: {count} shelfmarks whose catalogue records mention {query}').format(
                count=f'{count:,}', query=clean_query)).props('dir="auto"')

        async def _take():
            # As _rerun_in: the search's own text, run as text, with Catalog's sign before a
            # query the page would otherwise read a sign from (``?abc`` of ``=?abc``).
            posthog_capture('search_suggestion', dict(props, taken=True), client=self._client)
            self._query_input.value = rerun_box_text(clean_query, 'Catalog')
            self._set_target('Catalog')
            with self._box_slot():
                await self._run_search(as_text=True)
        link.on('click', _take)
        link.on('keydown.enter', _take)
        generation = self._search_state.search_generation
        if self._shown_counted[0] != generation:
            self._shown_counted = (generation, set())
        if 'catalogue_also' not in self._shown_counted[1]:
            self._shown_counted[1].add('catalogue_also')
            posthog_capture('search_suggestion', dict(props, taken=False), client=self._client)

    # --- the results area's empty state (web/pages/search_empty_state.py) ---------------

    def render_empty_state_actions(self, query, mode):
        """Under "No results for <query> in <mode>.": the other Transcriptions choices when the
        search read fewer than all, then the same query in Variants, Fuzzy and the catalogue,
        and the link to Parallels Search, in the query's order (search_empty_state.retry_modes).
        Rendered in the caller's container. The offers are counted as shown here, or, with a
        catalogue button whose count is not known yet, when it is (``_settle_offers``)."""
        from shared.empty_search_offers import CATALOG, PARALLELS
        from web.pages.search_empty_state import MODE_NAMES, retry_modes
        from web.passage_assets import passage_available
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
                        with self._box_slot():
                            await self._search_with_sources(value)
                    link.on('click', _take_sources)
                    link.on('keydown.enter', _take_sources)
        targets = retry_modes(mode, query, catalog_offered=bool(self._catalog_served) and self._catalog_ready(),
                              parallels_offered=passage_available())
        generation = self._search_state.search_generation
        self._offers = (generation, query, targets)
        if not targets:
            return
        with ui.row().classes('items-center justify-center gap-2 flex-wrap'):
            ui.label(tr('Search again in:'))
            for target in targets:
                if target == PARALLELS:
                    self._parallels_link(query)
                    continue
                button = ui.button(self._offer_label(target, query, MODE_NAMES),
                                   on_click=lambda _e=None, t=target: self._rerun_in(t, query)
                                   ).props('flat dense no-caps').classes('search-empty-retry')
                if target == CATALOG:
                    self._catalog_button = button
        known = self._catalog_count
        if CATALOG not in targets:
            self._settle_offers(query)
        elif known and known[:2] == (generation, query):
            self._show_catalog_count_on(self._catalog_button, query, known[2])

    @staticmethod
    def _offer_label(target, query, mode_names):
        """A re-run button's text: the mode's name; for Advanced also what it runs
        (``Advanced: #שלום``, the first word only), with a right-to-left mark before the sign so
        it stays beside its Hebrew word in an English sentence."""
        from shared.empty_search_offers import ADVANCED
        name = tr(mode_names[target])
        if target != ADVANCED:
            return name
        words = query.split()
        shown = words[0] + (' …' if len(words) > 1 else '')
        return f'{name}: \u200f#{shown}'

    def _parallels_link(self, query):
        """"Search as a passage in Parallels Search": /parallels with the query filled in. It runs
        nothing there: the reader presses that page's run button. The address is for a new tab,
        with the query cut to what an address can hold (``shared/edition_target.py::parallels_url``).
        A click is counted, then hands the whole query over in this browser's storage
        (web/parallels_handoff.py): a long pasted passage made an address nginx refused."""
        from shared.edition_target import parallels_url
        from web.analytics import posthog_capture
        from web.parallels_handoff import open_parallels
        url = parallels_url(query)
        link = ui.link(tr('Search as a passage in Parallels Search'), url).classes(
            'search-empty-parallels').style('color: var(--primary-600);')

        def _take():
            posthog_capture('search_suggestion', dict(self._offer_props('parallels', query), taken=True),
                            client=self._client)
            open_parallels(query)
        link.on('click.prevent', _take)

    def _set_target(self, target):
        """Set the page's controls for an offer's *target* (``'variants'``, ``'fuzzy'``,
        ``'Catalog'``): the one place an empty-search offer sets them, through the mode list's
        value. Fuzzy is a choice inside Variants since 12.0, and ``'fuzzy'`` a hidden value of the
        list, which the Variants row shows as Variants with Fuzzy chosen
        (web/pages/search_variant_choice.py)."""
        self._mode_select.value = target
        self._on_mode_change()

    async def _rerun_in(self, target, query):
        """The same query run again in the page mode *target*; every other control (filters,
        sources, Text Position) as it is.

        *query* is the search's own (its mode sign already removed), never newly typed input:
        it runs as text (``as_text``, what the notices' own "search as text instead" pass), so
        a shelfmark-shaped query is not routed to Shelfmark; Advanced runs it with ``#`` before
        its first word (``advanced_query``); and one that begins with a sign character (``?abc``, the query
        of ``=?abc``) is given *target*'s own sign and a space first, so the page's sign
        parsing reads the mode from that and keeps the query whole (``rerun_box_text``)."""
        from shared.empty_search_offers import ADVANCED, advanced_query
        from web.analytics import posthog_capture
        posthog_capture('search_suggestion', dict(self._offer_props(target, query), taken=True),
                        client=self._client)
        run_query = advanced_query(query) if target == ADVANCED else query
        self._query_input.value = rerun_box_text(run_query, target)
        self._set_target(target)
        with self._box_slot():
            await self._run_search(as_text=True)

    async def run_example(self, query):
        """An example search taken from the results area before a search
        (web/pages/search_empty_state.py::render_idle_state): typed into the box and run as Enter
        there, in the mode chosen. Counted (PostHog search_suggestion, kind=example)."""
        from web.analytics import posthog_capture
        posthog_capture('search_suggestion', {'kind': 'example', 'mode': self._mode_select.value,
                                              'taken': True}, client=self._client)
        self._query_input.value = query
        with self._box_slot():
            await self._run_search()

    def choose_catalogue(self):
        """The catalogue's mode chosen, from the results area before a search; the box takes the
        typing."""
        self._set_target('Catalog')
        self._query_input.run_method('focus')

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
            with self._box_slot():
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
