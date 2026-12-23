# -*- coding: utf-8 -*-
"""What the search page's results area shows when it has no rows to show (GS-104 (a)).

It said "Ready to search." both before any search and after a search that found nothing,
while the count above it said "0 Results". Four states are told apart now
(``empty_state_kind``, pure):

* ``IDLE`` -- no search has finished on this page (or it was cleared, or the last one was
  refused or never ran), and when the page opens with no search to run (``render_idle_state``,
  called by ``web/pages/search.py``): what to type in the mode chosen, four example searches of
  that mode a click runs (``shared/search_mode_examples.py::mode_examples``, the box's own
  examples), and other ways to start: Tabular Search, the catalogue, Pick from the shelf
  (``IdleStarts``). It changes with the mode (``refill_idle_state``). The results bar above it
  is hidden while it shows (common.css, ``search-idle-state``).
* ``ZERO_IN_SCOPE`` -- a search within results found nothing: "0 results within current
  scope" and "Back to previous step", as before; only while a refinement chain exists, so a
  flag left over from an earlier chain never comes back on a plain search.
* ``HIDDEN`` -- the search found rows and the post-search filters hide every one of them.
* ``NO_RESULTS`` -- the search finished and found nothing: the query (bidi-isolated) and
  the mode it ran in, the other Transcriptions choices when it read fewer than all (moved
  here from the notice under the count, so there is one empty state), and one-click
  re-runs of the same query in Variants, in Fuzzy and in the catalogue, and a link to
  Parallels Search for a pasted passage (``retry_modes``; the order depends on the query:
  ``shared/empty_search_offers.py``; the catalogue only where it is served and ready). The re-runs keep the
  page's other controls (Text Position, filters, sources) as they are. The catalogue's
  count, which the notice already looked up after an empty text search, is written onto
  its button (``web/pages/search_input_notice.py``); no other count is probed.

The page's actions come from its ``InputNotice`` (``refs.empty_state_actions``), which
holds the controls a re-run sets. Tests: ``tests/test_search_empty_state.py``.

Each state also sets the small note under the search box (``refs.midrash_note``,
``web/components/midrash_link.py::search_note``), apart from it: MiDRASH's search of full
manuscripts, on its own site -- under ``HIDDEN`` and ``NO_RESULTS`` the same search there (not
once Search within has narrowed it), under the others the site's own page.
"""
from __future__ import annotations

import html
from dataclasses import dataclass
from typing import Any, Awaitable, Callable, Optional, Tuple

from shared.empty_search_offers import offer_order
from shared.search_box_input import split_placeholder
from shared.search_mode_examples import mode_examples, mode_lead
from web.verbatim import ATTR as VERBATIM_ATTR
from web.verbatim import PROPS as VERBATIM_PROPS

IDLE = 'idle'
ZERO_IN_SCOPE = 'zero_in_scope'
HIDDEN = 'hidden'
NO_RESULTS = 'no_results'

#: The page modes' names, as the mode selector says them (keys of shared/genizah_translations.py).
MODE_NAMES = {
    'exact': 'Exact', 'literal': 'Exact',
    'variants': 'Variants', 'variants_extended': 'Variants Extended',
    'variants_maximum': 'Variants Maximum', 'fuzzy': 'Fuzzy',
    'responsa': 'Advanced', 'Regex': 'Regex', 'Title': 'Title', 'Shelfmark': 'Shelfmark',
    'Catalog': 'Catalog', 'pgp_tags': 'PGP Tags',
}



def run_query_and_mode(last_run) -> Tuple[str, Optional[str]]:
    """The query (without its mode sign) and the page mode of *last_run* (search_state.last_run):
    its ``page_mode``, else the engine mode as the page names it (``literal`` is Exact). A run
    saved before ``page_mode`` was recorded still names its mode."""
    if not isinstance(last_run, dict):
        return '', None
    query = last_run.get('query') or ''
    mode = last_run.get('page_mode') or last_run.get('mode')
    if mode == 'literal':
        mode = 'exact'
    return (query if isinstance(query, str) else ''), mode


def empty_state_kind(*, last_run, search_finished: bool, raw_count: int,
                     zero_result_refine: bool, chain_length: int) -> str:
    """Which empty state the results area shows when it has no rows to show.

    *search_finished*: the page's last search ran to its end (completed or stopped), so
    *last_run* is the search the area shows -- False while none has, or after one that was
    refused or never started. *raw_count*: the rows that search returned, before the
    post-search filters (``search_state.results``)."""
    if zero_result_refine and chain_length:
        return ZERO_IN_SCOPE
    if not search_finished or not isinstance(last_run, dict):
        return IDLE
    if raw_count:
        return HIDDEN
    return NO_RESULTS


def retry_modes(mode: Optional[str], query: str, *, catalog_offered: bool,
                parallels_offered: bool = False) -> Tuple[str, ...]:
    """The offers a search that found nothing shows, in order: the page modes to run the same
    query in (``'variants'``, ``'fuzzy'``, ``'Catalog'``) and ``'parallels'``, the link to
    Parallels Search. The order is ``shared/empty_search_offers.py::offer_order``'s."""
    return offer_order(mode, query, catalog_offered=catalog_offered,
                       parallels_offered=parallels_offered)


def bidi_query_html(sentence: str, query: str) -> str:
    """*sentence* (translated, with ``{query}`` in it) as HTML with the query in a
    ``<bdi dir="auto">``, so a Hebrew query inside an English sentence (or the reverse) keeps
    its own direction; every part escaped. The query alone is ``translate="no"``: a browser
    translating the page translates the sentence and leaves what the reader typed as typed
    (web/verbatim.py)."""
    before, after = split_placeholder(sentence)
    safe = html.escape
    return (f'{safe(before)}<bdi dir="auto" {VERBATIM_ATTR} style="unicode-bidi: isolate; font-weight: 600;">'
            f'{safe(query)}</bdi>{safe(after)}')


#: The modes that search the transcriptions: their idle state says so in one sentence of its own.
TEXT_MODES = frozenset({'exact', 'variants', 'variants_extended', 'variants_maximum', 'fuzzy',
                        'responsa', 'Regex'})
IDLE_TEXT_LEAD = 'Type words or a phrase to search the transcriptions'
IDLE_EXAMPLES_LEAD = 'Or try an example search ({mode}):'
IDLE_MORE_WAYS = 'More ways to start:'


@dataclass
class IdleStarts:
    """What the results area offers before a search, from the page (web/pages/search.py).

    *mode*: the mode chosen. *run_example(query)*: the query typed into the box and run as Enter
    there (``InputNotice.run_example``). *tabular*: opens Tabular Search, as the form's button.
    *catalogue*: the catalogue's mode chosen, or None where the catalogue is not served or not
    ready (asked at each drawing). *shelf_button*: builds Pick from the shelf where it is called,
    None where the shelf tree is not served. *box*: the idle state shown, which a change of mode
    draws again (``refill_idle_state``)."""
    mode: Callable[[], str]
    run_example: Callable[[str], Awaitable[Any]]
    tabular: Optional[Callable[[], Any]] = None
    catalogue: Optional[Callable[[], Optional[Callable[[], Any]]]] = None
    shelf_button: Optional[Callable[[], Any]] = None
    box: Any = None


def idle_lead(mode: Optional[str], tr) -> str:
    """The idle state's first line in *mode*: what to type."""
    if mode in TEXT_MODES or not mode:
        return tr(IDLE_TEXT_LEAD)
    if mode == 'pgp_tags':
        return tr("Ready to search.")
    return mode_lead(mode, tr)


def render_idle_state(starts: Optional[IdleStarts] = None) -> None:
    """Before a search, in the results area (the caller's container): what to type in the mode
    chosen, its example searches and the other ways to start (``starts``); without ``starts``,
    the first line alone."""
    from nicegui import ui

    box = ui.column().classes('w-full items-center gap-3 search-idle-state').mark('search-idle-state')
    _fill_idle_state(box, starts)
    if starts is not None:
        starts.box = box


def refill_idle_state(starts: Optional[IdleStarts]) -> None:
    """Draw the idle state again where it is shown (the mode changed); nothing where it is not."""
    box = getattr(starts, 'box', None)
    if box is None or box.is_deleted:
        return
    box.clear()
    _fill_idle_state(box, starts)


def _fill_idle_state(box, starts: Optional[IdleStarts]) -> None:
    from nicegui import ui

    from web.translations import tr

    muted = 'color: var(--text-muted);'
    mode = starts.mode() if starts is not None else None
    with box:
        ui.icon('search').classes('text-5xl').style(muted)
        ui.label(idle_lead(mode, tr)).classes('text-center search-idle-lead').style('color: var(--text-secondary);')
        if starts is None:
            return
        examples = mode_examples(mode) if mode != 'pgp_tags' else ()
        if examples:
            mode_name = tr(MODE_NAMES.get(mode, mode or ''))
            ui.label(tr(IDLE_EXAMPLES_LEAD).replace('{mode}', mode_name)).classes(
                'text-sm text-center').style(muted)
            with ui.row().classes('items-center justify-center gap-2 search-idle-examples'):
                for example in examples:
                    async def _run(query=example):
                        await starts.run_example(query)
                    ui.button(example, icon='search', on_click=_run).props(
                        f'outline rounded no-caps dense color=primary {VERBATIM_PROPS}').classes(
                        'search-idle-example')
        take_catalogue = starts.catalogue() if (starts.catalogue is not None and mode != 'Catalog') else None
        if starts.tabular is None and take_catalogue is None and starts.shelf_button is None:
            return
        with ui.row().classes('items-center justify-center gap-1 search-idle-more'):
            ui.label(tr(IDLE_MORE_WAYS)).classes('text-sm').style(muted)
            if starts.tabular is not None:
                ui.button(tr('Tabular Search'), icon='grid_view', on_click=starts.tabular).props(
                    'flat dense no-caps color=primary').classes('text-sm')
            if take_catalogue is not None:
                ui.button(tr('Search the catalogue'), icon='library_books', on_click=take_catalogue).props(
                    'flat dense no-caps color=primary').classes('text-sm')
            if starts.shelf_button is not None:
                starts.shelf_button()


def render_empty_state(search_state, refs) -> None:
    """The results area's empty state (inside ``refs.results_container``, already cleared)."""
    from nicegui import ui

    from web.components import midrash_link
    from web.translations import tr

    actions = getattr(refs, 'empty_state_actions', None)
    query, mode = run_query_and_mode(search_state.last_run)
    kind = empty_state_kind(
        last_run=search_state.last_run,
        search_finished=bool(getattr(search_state, 'search_finished', lambda: False)()),
        raw_count=len(search_state.results or []),
        zero_result_refine=bool(getattr(search_state, '_zero_result_refine', False)),
        chain_length=len(search_state.refinement_chain or []))
    muted = 'color: var(--text-muted);'
    # Not once Search within has narrowed the search, as under the results (run_on_screen).
    midrash_link.search_note(getattr(refs, 'midrash_note', None),
                             midrash_link.run_on_screen(search_state) if kind in (HIDDEN, NO_RESULTS)
                             else None,
                             where='search_results' if kind == HIDDEN else 'search_empty')
    with refs.results_container:
        if kind == ZERO_IN_SCOPE:
            with ui.column().classes('w-full h-64 items-center justify-center'):
                ui.label(tr('0 results within current scope')).classes('text-lg py-4 text-center w-full')
                ui.button(tr('Back to previous step'), icon='undo',
                          on_click=lambda: refs.undo_zero_result_refine()).classes('mx-auto')
            return
        if kind == IDLE:
            render_idle_state(getattr(refs, 'idle_starts', None))
            return
        if kind == HIDDEN:
            with ui.column().classes('w-full h-64 items-center justify-center'):
                ui.icon('filter_alt_off').classes('text-5xl').style(muted)
                ui.label(tr('The filters hide all {count} results.').format(
                    count=f'{len(search_state.results):,}')).classes('mt-4 text-center').style(muted)
            return
        with ui.column().classes('w-full min-h-64 items-center justify-center gap-3 py-8 search-empty-state'):
            ui.icon('search_off').classes('text-5xl').style(muted)
            mode_name = tr(MODE_NAMES.get(mode, mode or ''))
            sentence = tr('No results for {query} in {mode}.').replace('{mode}', mode_name)
            ui.html(bidi_query_html(sentence, query), sanitize=False).classes('text-lg text-center')
            if actions is not None:
                actions.render_empty_state_actions(query, mode)
