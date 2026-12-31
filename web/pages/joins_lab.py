# -*- coding: utf-8 -*-
"""Joins Lab page — /joins-lab (spine + full builders).

Extends the vertical spine with:
  - _merge_globals_web: re-injects flex_spacing + bidirectional into
    compose()-produced ``ro`` dicts on BOTH the anchor side and the other side.
  - create_joins_builder: replaces the textarea with the
    row-based line-builder widget (Text Position + Exact/Variants/Fuzzy mode).
  - Other-side builder: second create_joins_builder inside Advanced
    search options; drives apply_cross_side over the web page contract (p_num
    not internal_index, total_pages=0→None, multi-IE volume_ie) off the loop.
  - Known-joins group: fetch_connected_fragments(confirmed_only=True)
    dispatched via run.io_bound from load_anchor; renders via
    render_known_joins_group below the transcription in the sticky pane.
  - Auto-collapse summary bar: on non-empty Run Search, the builder
    collapses to a summary bar; Edit button re-expands it.

SECURITY & MULTITENANT INVARIANTS
-----------------------------------
- Zero raw ``app.storage.user`` access — all per-user state through
  ``web.joins_lab_storage`` helpers (CI guard, allowlist ``[]``).
- All image fetches through existing per-provider proxy endpoints +
  NLI circuit breaker — never a direct IIIF URL.
- Off-loop: ``executor.execute_search`` ONLY inside the sync
  ``run_search_core`` closure and ``apply_cross_side`` ONLY inside the sync
  ``run_cross_side_core`` closure, both dispatched via ``run.io_bound``
  (``tests/test_joins_lab_off_loop.py`` enforces this
  statically).
- ``asyncio.wait_for`` timeout bounds each search.
- Latest-wins cancellation: a new Run Search click cancels the in-flight
  asyncio.Task so rapid re-runs show only the latest result.
- Stale-generation discard: ``_should_apply_results`` ensures a
  cooperatively-cancelled run's partial results never update the UI.
- Cooperative worker cancellation: the per-generation ``_make_progress_cb``
  raises ``InterruptedError`` when superseded, aborting the core scan loop
  early (MEDIUM, mirroring search.py:4055-4058 and parallels.py:2143).

NOTE — "Choose from my lists" login gate
-----------------------------------------------------------------
An anonymous web visitor's ``UserListsManager.data`` USED to fall back to
the local ``ListsManager`` that ``web/main.py`` wires process-wide
(``state._local_lists_mgr``).  That local store is a SINGLE process-global
server-side pkl shared across ALL anonymous sessions — not per-user, not
per-session.  Improvement sweep C2 removed the fallback everywhere: the
manager is now Supabase-only and anonymous visitors have no lists.
Surfacing that store as "My Lists" would mix data across users (the very
reason per-user state moved to Supabase / safe_storage).
This locked decision therefore gates "Choose from my lists" on
login: "my lists" routes ONLY to the per-user Supabase lists.  An explicit
login-prompt dialog is shown for anonymous visitors — NOT a silent failure,
NOT the shared local store.
"""
from __future__ import annotations

import asyncio
import csv
import dataclasses
import io
import json
import logging
from datetime import datetime, timezone
from typing import Optional

from nicegui import run, ui

from shared.catalog_criteria import criteria_token
from shared.export_dossier import build_image_url_for_row, credits_lines, sheet_titles
from shared.fjms_service import get_fjms_service
from shared.fragment_details import fetch_fragment_details
from shared.indexer import in_edge_lines
from shared.responsa_match import ResponsaQueryRefused
from shared.joins_lab import (
    BuilderRow, Candidate, SideQuery, apply_cross_side, compose, dedup_candidates,
    detect_self_match, domain_hebrew_names, merge_candidates, normalize_order,
    primary_domain,
)
from shared.shown_shelfmark import former_of
from shared.sys_id_patterns import CORPUS_SYS_ID_RE
from shared.visual_similarity_service import get_vs_service
from shared.export_utils import GENIZAHSEARCH_URL
from web import io_bound_result
from web.clipboard import copy_text_to_clipboard
from web.joins_lab_link import (
    MAX_LINK_MARKS, LinkTooLong, build_share_url, clean_share_state, decode_share_state,
    same_inputs, share_inputs_from_full_state,
)
from web.auth_state import GlobalAuthState, create_login_dialog
from web.components import image_scale, line_guides
from web.components.anchor_viewer import AnchorViewer, inject_viewer_assets
from web.components.candidate_grid import (
    ResultsLook, TriageState, build_thumbnail_url, candidates_toolbar, compute_filtered,
    create_candidate_grid, create_candidate_table, look_alike_box, normalize_card_size, open_filter_dialog,
    suggestions_note,
)
from web.components.compare_modal import create_compare_modal
from web.components.shelf_pick import shelf_pick_button
from web.components.shelfmark_picker import items_from_manuscripts, open_shelfmark_picker
from web.components.candidate_cards import fits_of, found_reading, found_spans
from web.components.joins_builder import Choice, create_joins_builder
from web.components.joins_live import LiveSearch
from web.components.joins_simple import SimpleForm, lines_state, simple_sentence
from web.components.joins_fragment_panel import FragmentPanel
from web.components.joins_panel import fetch_connected_fragments, show_add_join_form
from web.components.known_joins_group import render_known_joins_group
from web.components.line_spacing import LineSpacings, add_line_spacings
from web.joins_executor import WebSearchExecutor
from web.pages.joins_fill import FillForm, FillOptions, fill_sentence
from web.pages.joins_sentence import hit_lines, search_sentence
from web.pages.joins_start import render_joins_start
from web.pages.joins_ways import BUILD, FILL, LOOK, TEXT, Ways
from web.joins_lab_storage import (
    clean_hits,
    clean_fits,
    clean_way,
    clear_results_snapshot,
    persist_results_snapshot,
    read_anchor,
    read_full_state,
    read_results_snapshot,
    write_anchor,
    write_full_state,
)
from web.safe_storage import opened_by_tour, safe_user_get, safe_user_pop, safe_user_set
from web.pages.search_state import engine_mode
from web.services import get_service
from web.tool_icons import tool_icon
from web.state import state
from web.supabase_client import (
    add_list_item, create_fragment_join, delete_fragment_join,
    get_list_item_counts, get_list_items, get_recent_items, get_user_lists,
)
from web.translations import is_rtl, tr
from web.user_lists import localize_list_name

logger = logging.getLogger(__name__)


def _is_recent_system_list(lst: dict) -> bool:
    """True when a get_user_lists() row is the "Recently Viewed" system list.

    The recent list's items live in the recent_items table, NOT list_items, so
    a get_list_items(id) read returns empty. Detect it by is_system + the
    canonical DB name 'Recently Viewed' (name_en is the stable key)."""
    if not lst or not lst.get('is_system'):
        return False
    return 'Recently Viewed' in (lst.get('name_en'), lst.get('name'))

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

_SEARCH_TIMEOUT_SECONDS = 120
"""Per-search asyncio.wait_for budget (seconds).

Matches the interactive search tier.  Tune via this constant; it can be
exposed as an env knob if needed.
"""

_CARD_SIZE_STORAGE_KEY = 'joins_lab_card_size'   # the visitor's grid card size (S/M/L)
_ANCHOR_STRIP_HEAD = '<script src="/static/js/joins_lab_anchor_strip.js" defer></script>'
_PENDING_ACTION_TTL_SECONDS = 900  # 15 minutes — pending Add-as-Join expires after this
"""TTL for the 'joins_lab_pending' add-as-join descriptor stored before login.

Descriptors older than this are cleared without replaying
(prevents a stale descriptor from executing against a different anchor).
"""

_EXPORT_CANDIDATE_CAP = 500
"""Maximum number of candidates exported (matches SEARCH_API_FUZZY_MAX_LIMIT).

Aligns with the search API's fuzzy result-cap ceiling so a researcher can always
export the full visible candidate pool in one pass.
"""

_EXPORT_TEXT_CAP = 4000
"""Per-cell transcription text cap in characters (SEARCH_API_BROWSE_TEXT_CAP).

Prevents single-cell text from bloating the export file.  4000 chars ≈ one page
of dense manuscript transcription.
"""

_EXPORT_BATCH_SIZE = 10
"""Number of candidates fetched per off-loop batch during export text fetch.

Small batches keep the per-batch I/O latency manageable and give the cancel check
a chance to fire between batches.
"""

_VS_LIMIT = 200
"""Look-alikes asked for per fragment: all the file keeps for one."""

_PREFETCH_SLOTS = 5
"""Max concurrent image prefetch tasks.

Mirrors desktop join_workbench.py _pump_images 5-slot bounded pool.
"""


# ---------------------------------------------------------------------------
# Pure module-level helpers (importable without NiceGUI — tested headlessly)
# ---------------------------------------------------------------------------


def _merge_globals_web(ro: dict, global_opts: dict) -> dict:
    """Re-inject flex_spacing + bidirectional into a compose()-produced ro, and keep
    the search to one page at a time (one_page).

    compose() at shared/joins_lab.py:741-749 hardcodes ja/flex_spacing/
    bidirectional=False. This step pulls the actual UI-toggle state back in
    (parity with desktop/join_workbench.py:2475-2489).

    ja intentionally excluded — stays False (user decision to drop JA).
    variants flows via SideQuery.variants and is NOT touched here.

    Applied to BOTH the anchor ro (after compose(anchor_side)) and the other-side
    b_ro (inside run_cross_side_core after compose(other_side)). Mirrors the
    desktop pattern: desktop/join_workbench.py:2519 (anchor) and :2580 (other-side).
    """
    ro['flex_spacing'] = global_opts.get('flex_spacing', False)
    ro['bidirectional'] = global_opts.get('bidirectional', False)
    # A join is looked for on one page: lines that run on to the next page are not it, and
    # reading whole manuscripts for them took most of a two-line search's time.
    ro['one_page'] = True
    return ro


def _built_query(q: dict, place: str, global_opts: dict) -> tuple:
    """The line-by-line search as ``execute_search`` takes it, (query, mode, options, text position), from the
    form's own query *q* (``build_query``) and its *place* (``get_text_position``).

    Raises ValueError with what to tell the reader when there is nothing to run."""
    if q['kind'] != 'responsa':
        # One text: no options, as the main search bar. Exact is the website's whole-word Exact, the
        # engine's 'literal'; the lines of words below keep 'exact'. Fuzzy is a real edit distance.
        if not q['query']:
            raise ValueError('Enter a search query to run')
        return (q['query'], engine_mode(q['mode']), None, place if place != 'anywhere' else None)
    side = q['side']
    if side is None or not side.rows:
        raise ValueError('Enter at least one search line to run')
    try:
        query, options, page_position = compose(side)
    except ValueError:      # a place on the page with no words in its line
        raise ValueError('Text Position requires content on that line. '
                         'Add a word to the first/last line or set Text Position to Anywhere.') from None
    if not query:
        raise ValueError('Enter at least one search line to run')
    _merge_globals_web(options, global_opts)        # compose() leaves the page's own options out
    return (query, 'variants' if side.variants else 'exact', options,
            place if place in ('line_start', 'line_end') or in_edge_lines(place) else page_position)


def _coerce_combine_mode(v) -> str:
    """Normalize a Combine-mode value to 'AND' or 'OR'.

    Same Quasar dict-options ``q-select`` hazard as Text Position: the raw
    ``update:model-value`` payload is the option OBJECT ``{'label','value'}``, a
    dict, not the bare key. A dict here silently mis-routes ``apply_cross_side``
    (neither 'AND' nor 'OR'). Coerce defensively; unknown -> 'AND' (narrow default).
    """
    if isinstance(v, dict):
        v = v.get('value', 'AND')
    return v if v in ('AND', 'OR') else 'AND'


def decide_initial_anchor(
    initial_sys_id: Optional[str],
    initial_shelfmark: Optional[str],
    stored: Optional[dict],
) -> Optional[dict]:
    """Decide which anchor to load on page entry (URL wins over storage).

    Args:
        initial_sys_id:    sys_id URL param (wins over everything else).
        initial_shelfmark: shelfmark URL param (used only when sys_id absent).
        stored:            dict from ``read_anchor()`` (may be None).

    Returns a dict with at least ``{'source': ..., 'sys_id': ...}`` or None.

    Priority:
      1. URL ``sys_id`` param — wins immediately.
      2. URL ``shelfmark`` param — needs async resolution (caller handles).
      3. Stored anchor (``stored['anchor_sys_id']``) from safe_storage.
      4. None — cold start, show empty state.
    """
    if initial_sys_id:
        return {'source': 'url_sys_id', 'sys_id': initial_sys_id}
    if initial_shelfmark:
        return {'source': 'url_shelfmark', 'shelfmark': initial_shelfmark}
    if stored and stored.get('anchor_sys_id'):
        return {
            'source': 'stored',
            'sys_id': stored['anchor_sys_id'],
            'fl_id': stored.get('anchor_fl_id'),
            'volume_ie': stored.get('anchor_volume_ie'),
        }
    return None


def lines_to_side_query(text: str) -> SideQuery:
    """Map a multi-line textarea string to a SideQuery (spine builder).

    Each non-empty stripped line becomes a BuilderRow(term=<line>).  Blank
    lines are dropped.  Spine defaults: ``variants=False``, ``line_start=False``,
    ``line_end=False``, ``gap_to_next=0``, ``page_position=None``.

    Returns a SideQuery (may have zero rows if all lines are blank).

    Kept for import-compat with tests/test_joins_lab_page.py that may import it.
    The builder replaces its usage in execute_joins_search.
    """
    rows = tuple(
        BuilderRow(term=line.strip())
        for line in text.splitlines()
        if line.strip()
    )
    return SideQuery(rows=rows, variants=False, page_position=None)


def _should_apply_results(my_gen: int, gen_ref: dict) -> bool:
    """Return True iff *my_gen* is still the current search generation.

    Pure helper — module-level so tests can assert the discard decision
    headlessly without instantiating the page.

    Args:
        my_gen:  The generation counter captured when this search started.
        gen_ref: The page's ``_search_generation`` mutable dict (``{'value': N}``).

    This is the PRIMARY discard mechanism for a cooperatively-cancelled run:
    the search core catches the ``InterruptedError`` raised by the progress_cb
    (genizah_core.py:9000) and returns PARTIAL results — it does NOT re-raise.
    ``run_search_core`` therefore returns normally with a partial list.  This
    guard is what prevents that partial list from updating the UI.
    """
    return my_gen == gen_ref['value']


def _make_progress_cb(my_gen: int, gen_ref: dict, stop_ref: Optional[dict] = None, tell=None):
    """Return a progress callback that cooperatively cancels superseded searches.

    The returned ``progress_cb(arg1, arg2=None)`` is called by the search core
    on every chunk.  When the page has started a newer search (``_search_generation``
    bumped above ``my_gen``), the callback raises ``InterruptedError`` — which the
    core CATCHES internally (genizah_core.py:9000 ``except InterruptedError:
    was_interrupted=True``), aborts the scan loop early (frees the run.io_bound
    worker thread), and returns the partial deduped results gathered so far
    (genizah_core.py:9005/:9071).  The caller's stale-generation guard
    (``_should_apply_results``) then discards those partial results.

    Stop-with-partials: when ``stop_ref`` is provided and its ``value`` is
    True, raises ``InterruptedError('joins-lab search stopped by user')`` BEFORE
    the generation check.  Because the generation is NOT bumped on a user Stop,
    ``_should_apply_results(my_gen, gen_ref)`` returns True after the await —
    so the partial results ARE applied to the UI.

    NOTE: ``.cancel()`` on the asyncio.Task only cancels the asyncio.wait_for
    wrapper coroutine.  It does NOT stop the already-running run.io_bound
    worker THREAD (Python threads cannot be force-killed).  True worker
    cancellation is achieved HERE via the per-generation InterruptedError raise.

    Also implements the dual-protocol guard from parallels.py:2140-2154 to
    prevent a TypeError: if arg1 is a string status
    message, the callback returns silently (not superseded logic).

    *tell*: called with (current, total), for the progress bar.

    Module-level for testability.
    """
    def progress_cb(arg1, arg2=None):
        # STOP-WITH-PARTIALS: check the user Stop flag FIRST, before the
        # generation check.  stop_ref is NOT bumped on user Stop, so
        # _should_apply_results(my_gen, gen_ref) will still return True →
        # partial results are applied (not discarded) after the InterruptedError.
        if stop_ref is not None and stop_ref['value']:
            raise InterruptedError('joins-lab search stopped by user')
        # COOPERATIVE CANCEL CHECK (MEDIUM): fires second — if a newer search
        # has started, abort the old scan loop early to free the worker thread.
        if my_gen != gen_ref['value']:
            raise InterruptedError('joins-lab search superseded')
        # DUAL-PROTOCOL GUARD: core may call cb('Scanning...')
        # as a single-string status; ignore to prevent TypeError.
        if isinstance(arg1, str):
            return
        if tell is not None and arg2 is not None:
            tell(arg1, arg2)

    return progress_cb


# ---------------------------------------------------------------------------
# VS adapter, enrichment batch, conditional merge (pure + off-loop)
# ---------------------------------------------------------------------------


def _map_vs_suggestions_to_candidates(raw: list) -> list:
    """Map raw get_suggestions output to Candidate objects.

    Each ``{'alma_id': str, 'svm_score': float, 'rank': int}`` dict is the PARTNER
    sys_id (alma_id_b from the DB query ``SELECT alma_id_b WHERE alma_id_a = ?``).
    The partner IS the candidate — Candidate(sys_id=alma_id).

    Critical field mapping (Pitfall 4 — do NOT transpose):
      svm_score → vs_score  (float 0–1, NOT rank)
      rank      → vs_rank   (int 1-indexed, NOT svm_score)

    Returns a list of Candidate objects with via_vs=True.
    Module-level and pure so tests can import directly.
    """
    candidates = []
    for r in raw:
        c = Candidate(
            sys_id=r['alma_id'],
            page=None,                        # VS-only: no specific folio page
            uid=f"{r['alma_id']}|vs",
            via_vs=True,
            vs_rank=r['rank'],
            vs_score=r['svm_score'],          # NOT swapped (Pitfall 4)
        )
        candidates.append(c)
    return candidates


def _apply_vs_merge(
    text_candidates: list,
    vs_candidates: list,
    vs_on: bool,
    builder_has_query: bool,
) -> list:
    """Apply the conditional VS merge model.

    Conditional model (desktop parity join_workbench.py:2788-2802):
      ON + builder has query  → INTERSECTION: keep only (via_text AND via_vs)
      ON + empty builder      → UNION: pure VS browse = merge_candidates([], vs)
      OFF                     → text-only; tier0+tier1; VS-only (tier2) excluded
                                BUT look-alikes among text hits keep via_vs=True badge

    Pure function — headlessly testable.
    """
    if vs_on:
        if builder_has_query:
            # INTERSECTION: tier0 candidates have both via_text AND via_vs after merge
            merged = merge_candidates(text_candidates, vs_candidates)
            return [c for c in merged if c.via_text and c.via_vs]
        else:
            # UNION: pure VS browse — merge_candidates([], vs) gives tier2 only
            return merge_candidates([], vs_candidates)
    else:
        # OFF: text-only but look-alikes among text hits carry 👁 badge
        # merge_candidates annotates shared sys_ids with via_vs=True;
        # filter keeps via_text (tier0 + tier1), excludes VS-only (tier2).
        merged = merge_candidates(text_candidates, vs_candidates)
        return [c for c in merged if c.via_text]


def _get_enrichment_sys_ids(candidates: list) -> list:
    """Extract unique sys_ids from a candidate list for the enrichment batch.

    Covers the FULL filtered set (not just the current page) so material/dims
    filter predicates evaluate correctly for candidates on later pages.
    Module-level and pure so tests can import directly.
    """
    seen = set()
    result = []
    for c in candidates:
        sid = c.sys_id
        if sid and sid not in seen:
            seen.add(sid)
            result.append(sid)
    return result


def _check_vs_service_available() -> bool:
    """F-VSavail: probe VS availability OFF the event loop (sync, blocking I/O).

    get_vs_service(thread_safe=True).__init__ opens a LOCAL SQLite connection.
    This function is meant to be dispatched via run.io_bound — never called
    directly on the NiceGUI event loop. Returns True when the DB is available.
    """
    try:
        return get_vs_service(thread_safe=True).is_available()
    except Exception:
        return False


async def _fetch_vs_candidates(anchor_sid: str) -> list:
    """Fetch VS look-alikes for *anchor_sid* off the event loop.

    Dispatches via run.io_bound — LOCAL visual_similarity.db SQLite read.
    No NLI circuit breaker (only thumbnail image fetches need the breaker).

    CI guard (tests/test_joins_lab_off_loop.py): the sync closure named EXACTLY
    ``run_vs_core`` MUST be the first positional arg to run.io_bound.

    Returns [] when the VS service is unavailable or on any exception (graceful).
    """
    def run_vs_core():
        vs_svc = get_vs_service(thread_safe=True)
        if not vs_svc.is_available():
            return []
        return vs_svc.get_suggestions(anchor_sid, _VS_LIMIT)

    try:
        raw = await run.io_bound(run_vs_core)
        return _map_vs_suggestions_to_candidates(raw or [])
    except Exception:
        logger.debug('VS lookup failed for anchor %s', anchor_sid, exc_info=True)
        return []


def _metadata_prefetcher_sync(sys_id: str) -> dict:
    """Sync fetcher for per-pane Compare metadata (catalog + bibliography).

    Called via run.io_bound by compare_modal's _on_show show-handler so it
    executes off the event loop.  Returns a dict with:
        'fjms_bib'       — list[dict] from get_bibliography(sys_id)
        'catalog_detail' — dict|None from get_catalog_detail(sys_id)
        'source_names'   — list[str] from get_source_names(sys_id)

    ``source_names`` is the catalog-presence signal mirroring the Browse
    enrichment path (browse_enrichment.py:97/551): get_catalog_detail() does
    NOT carry a 'source_names' key, so the Compare info-button "has catalog"
    gate MUST use this separately-fetched list (without it the
    FJMS Catalog button never rendered because catalog_detail.get('source_names')
    was always empty).
    """
    svc = get_fjms_service(thread_safe=True)
    try:
        fjms_bib = svc.get_bibliography(sys_id)
    except Exception:
        fjms_bib = []
    try:
        catalog_detail = svc.get_catalog_detail(sys_id)
    except Exception:
        catalog_detail = None
    try:
        source_names = svc.get_source_names(sys_id)
    except Exception:
        source_names = []
    return {
        'fjms_bib': fjms_bib,
        'catalog_detail': catalog_detail,
        'source_names': source_names,
    }


class CatalogueUnavailable(Exception):
    """The catalogue data (the FJMS sidecar) could not be read for the enrichment."""


async def _enrich_candidates(sys_ids: list) -> dict:
    """Batch-enrich candidates with material/dimensions data off the event loop.

    Dispatches via run.io_bound — LOCAL fjms_enrichment.db SQLite read.
    No NLI circuit breaker (only thumbnail image fetches need the breaker).

    CI guard (tests/test_joins_lab_off_loop.py): the sync closure named EXACTLY
    ``run_enrich_core`` MUST be the first positional arg to run.io_bound.

    Returns {} for empty input. Raises CatalogueUnavailable when the FJMS service
    is unavailable or the batch fails: an empty enrichment would read as "no
    candidate has a domain" and hide them all under the Domain filter (rule 9).
    """
    if not sys_ids:
        return {}

    def run_enrich_core():
        fjms_svc = get_fjms_service(thread_safe=True)
        if not fjms_svc.is_available():
            raise CatalogueUnavailable('the FJMS catalog sidecar is not available')
        out = fjms_svc.get_measurement_summaries_batch(sys_ids) or {}
        # The domain for the Library/Domain filter and order: the first of each
        # fragment's domains, as the Visual Similarity window shows it, with its
        # place in the domain tree (named in Hebrew from the cached hierarchy).
        hebrew_names = domain_hebrew_names(fjms_svc.get_domain_hierarchy())
        for sid, domains in (fjms_svc.get_domains_for_sys_ids(sys_ids) or {}).items():
            primary = primary_domain(domains, hebrew_names)
            if primary:
                out.setdefault(sid, {}).update(primary)
        add_line_spacings(out, sys_ids, fjms_svc)
        return out

    try:
        return await run.io_bound(run_enrich_core)
    except CatalogueUnavailable:
        raise
    except Exception as e:
        logger.debug('Enrichment batch failed', exc_info=True)
        raise CatalogueUnavailable('the enrichment batch failed') from e


def _candidates_csv(headers: list, rows: list) -> bytes:
    """The candidates as CSV, the credits after them. The pages' texts are MiDRASH's."""
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(headers)
    writer.writerows(rows)
    writer.writerow([])
    writer.writerows([line] for line in credits_lines('he' if is_rtl() else 'en'))
    return buf.getvalue().encode('utf-8-sig')


def _candidates_xlsx(headers: list, rows: list) -> bytes:
    """The candidates as a workbook, with the credits on a sheet of their own."""
    import openpyxl  # noqa: PLC0415 (late import, avoids optional-dep cost at module load)
    from web.export_service import link_cell  # noqa: PLC0415
    lang = 'he' if is_rtl() else 'en'
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = tr('Candidates')
    ws.append(headers)
    for at, row in enumerate(rows, 2):
        ws.append(row)
        link_cell(ws.cell(at, len(row)), str(row[-1]))      # the last column: the image's address
    credits = wb.create_sheet(sheet_titles(lang)['credits_info'])
    for line in credits_lines(lang):
        credits.append([line])
    buf = io.BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _criteria_universe(candidates) -> frozenset:
    """The manuscripts of *candidates* the features are checked over:
    corpus ones only -- a LOCAL id has no catalogue data, and as "not
    recorded" it would pass every "all except"."""
    return frozenset(c.sys_id for c in candidates
                     if c.sys_id and CORPUS_SYS_ID_RE.fullmatch(c.sys_id))


# ---------------------------------------------------------------------------
# Main page factory
# ---------------------------------------------------------------------------


def create_joins_lab_page(
    initial_sys_id: Optional[str] = None,
    initial_shelfmark: Optional[str] = None,
    initial_fl_id: Optional[str] = None,
    initial_page: Optional[int] = None,
    initial_volume_ie: Optional[str] = None,
    initial_share_state: Optional[str] = None,
) -> None:
    """Render the /joins-lab page inside the existing create_layout() shell.

    ``initial_share_state`` is the ``state`` URL parameter of a shared link
    (``web/joins_lab_link.py``): with an anchor in the URL, the page opens that
    screen -- inputs, Visual Similarity, filter, view, grid page, the Compare pair
    and, when the sender included them, the sender's marks for this visit only.

    Entry points:
      - ``?sys_id=<N>``      — deep-link to a known anchor (URL wins).
      - ``?shelfmark=<S>``   — cold-start by shelfmark (URL wins when sys_id absent).
      - bare ``/joins-lab``  — restore last anchor from safe_storage, or
                               show empty state when no anchor is stored.

    Invariant: zero raw ``app.storage.user`` — all per-user state
    through ``web.joins_lab_storage`` helpers.
    """
    # Inject the manuscriptViewer JS/CSS at PAGE-BUILD time (initial render) so
    # the <script> actually executes. AnchorViewer is constructed dynamically on
    # "Load Anchor", and scripts injected into a live SPA page do not run — so
    # the viewer MUST be created here, before any anchor loads (zoom/pan fix).
    inject_viewer_assets()
    # The narrow-screen anchor strip's script (web/static/js/joins_lab_anchor_strip.js)
    # goes into the head here for the same reason; it waits for the elements.
    ui.add_head_html(_ANCHOR_STRIP_HEAD)
    # The scale of the images, and Compare's two at one scale: '' while IMAGE_SCALE_ENABLED is off.
    if scale_head := image_scale.head_html() + line_guides.head_html():
        ui.add_head_html(scale_head)

    # -----------------------------------------------------------------------
    # Per-render transient state (mutable-dict containers — NOT safe_storage;
    # these are per-render closures, not per-user persisted values)
    # -----------------------------------------------------------------------
    _anchor_state: dict = {
        'sys_id': None, 'fl_id': None, 'volume_ie': None,
        'page': None,   # A1: anchor's resolved folio (set in load_anchor)
        'shelfmark': '', # A1: anchor's resolved shelfmark (set in load_anchor)
        'of_tour': False,   # a tour's page opened it by itself
    }
    _search_generation: dict = {'value': 0}
    # Bumped on every anchor swap so a slow known-joins fetch for a prior anchor
    # cannot render under a newer one (MED, CR fire-and-forget guard).
    is_tours_load = opened_by_tour()
    _anchor_generation: dict = {'value': 0}
    _is_running: dict = {'value': False}
    _current_task: dict = {'task': None}  # in-flight asyncio.Task (for cancel)
    # Stop-with-partials: set True on explicit Stop click (does NOT bump
    # _search_generation so _should_apply_results returns True → partials applied).
    # Reset to False at the start of every new search.
    _stop_requested: dict = {'value': False}

    # Global options toggles — shared between both sides
    # Mutable dict so closures see current values.
    _global_opts: dict = {'flex_spacing': False, 'bidirectional': False}

    # Other-side state
    _other_side: dict = {'enabled': False, 'builder': None, 'combine': 'AND'}

    # -----------------------------------------------------------------------
    # Candidate surface state (in-memory page state — NOT safe_storage)
    # MUST NEVER be written to app.storage.user (invariant).
    # -----------------------------------------------------------------------
    _triage: dict = {}            # sys_id → 'yes'|'maybe'|'no'
    _selected: set = set()        # table multi-select sys_ids

    _enrichment: dict = {}        # sys_id → {width_cm, height_cm, material,...}
    _spacings = LineSpacings(_enrichment, lambda: _anchor_state.get('sys_id'), lambda: (
        _current_page.update(value=0), _re_render_candidates_surface(), _persist_state()))

    def _no_filters() -> dict:
        return {
            'criteria': {},               # Manuscript features (shared.catalog_criteria)
            'triage_states': [],
            'text_q': '',
            'libraries': [],              # library codes (empty = all)
            'libraries_mode': 'show_only',  # 'show_only' | 'hide' those libraries
            'domains': [],                # English domains (empty = all)
            'domains_mode': 'show_only',  # 'show_only' | 'hide' those domains
            'order': 'rank',              # 'rank' | 'library' | 'domain' | 'spacing' (the Sort control)
            **_spacings.no_filter(),      # hide_spacing: leave out another line spacing
        }
    _filter_state: dict = _spacings.keep_in(_no_filters())   # the filters line and the More filters dialog
    _enrichment_ready: dict = {'value': False}
    # The catalogue data could not be read: the filters that read the enrichment
    # are not applied (compute_filtered's catalogue_ok), and the page says so.
    _catalogue_failed: dict = {'value': False}
    _enrich_gen: dict = {'value': 0}   # bumped per enrichment batch and per new anchor
    # The Manuscript features' answer for the candidates now shown: which of their
    # manuscripts the features keep (FjmsService.match_result_criteria), for
    # 'key' = (criteria token, those manuscripts). 'state': 'idle' (no feature
    # chosen) | 'pending' | 'ready' | 'failed'; 'gen' drops a superseded answer.
    _criteria_match: dict = {'key': None, 'ids': None, 'state': 'idle', 'gen': 0}
    _view_mode: dict = {'value': 'grid'}      # 'grid' | 'table'
    # The visitor's card size in the grid: Small / Medium /
    # Large, remembered per visitor (candidate_grid.CARD_SIZES; Medium by default).
    _card_size: dict = {'value': normalize_card_size(safe_user_get(_CARD_SIZE_STORAGE_KEY))}
    _current_page: dict = {'value': 0}        # 0-indexed page for pagination
    _raw_text_candidates: list = []           # G2: RAW text+cross-side baseline BEFORE any VS merge
    _all_candidates: list = []                # current DISPLAY set (post-merge, derived)
    _filtered_candidates: list = []           # after compute_filtered

    # The way to look for the other piece (web/pages/joins_ways.py). 'value': the one on
    # show, None while the page finds out whether the fragment has look-alikes; 'chosen':
    # the reader chose it, so another fragment pinned from here keeps it; 'ran': the way
    # the text results were asked for in, with 'hits' or 'fits', what is marked in them
    # (joins_sentence.hit_lines, candidate_cards.fits_of); 'search': the half of the text
    # search last open, simple or line by line.
    _way: dict = {'value': None, 'chosen': False, 'ran': None, 'hits': [], 'fits': {}, 'search': TEXT}

    # Look-alikes (visual similarity) — MUST NEVER be written to storage
    _vs_on: dict = {'value': False}           # a search's results: only those that look alike
    _vs_known: list = []                      # the anchor's look-alikes by number alone: they mark and narrow a search
    _vs_candidates: list = []                 # the same with their names and text, for the first way
    _vs_anchor_sid: dict = {'value': None}    # anchor sid used for _vs_candidates
    _vs_loading: dict = {'value': None}       # the fragment whose look-alikes are being read, the latest asked for

    # SELECTION-scoped bulk-action toolbar (Add-to-List / Add-to-Puzzle).
    # Shown next to Export when ≥1 candidate is selected; works in grid + table.
    _bulk_bar_ref: dict = {'bar': None, 'label': None}
    # Restoring indicator (shown during auto-restore re-run)
    _restore_indicator_ref: dict = {'el': None}

    # Enter-to-search: the builders are created before execute_joins_search is
    # defined, so wire the word-box Enter key through a mutable ref set later.
    _submit_ref: dict = {'fn': None}

    # Export state.
    # _export_ref: late-bound ref to _export_candidates coroutine (set after definition).
    # _export_cancel_ref: set True to cancel an in-flight export text-fetch loop.
    # _export_progress_ref: reference to the inline progress card element.
    _export_ref: dict = {'fn': None}
    _export_cancel_ref: dict = {'value': False}
    _export_progress_ref: dict = {'el': None}

    # Compare image prefetch — silent bounded 5-slot pool.
    # _prefetch_cache: {sys_id → img_url} — resolved proxy URL per candidate.
    # _prefetch_running: {sys_id} — currently in-flight prefetch tasks.
    # _prefetch_anchor_gen: generation token — bumped on re-anchor so stale
    #   prefetch results (for the old anchor's candidate set) are discarded.
    _prefetch_cache: dict = {}
    _prefetch_running: set = set()
    _prefetch_anchor_gen: dict = {'value': 0}

    # Shared link (web/joins_lab_link.py).
    # _link_state: the decoded `state` URL parameter (None: absent or unreadable).
    # _link_marks: the marks a link brought -- shown for this visit, never saved:
    #   _own_marks() leaves them out of what _persist_state writes.
    # _compare_open: the (sys_id, page) the Compare window shows, for the URL.
    # _link_replay: True while a link, or the last session, is being opened: the
    #   address bar keeps the link (marks included), and no way to search is opened,
    #   until the screen is rebuilt.
    _link_state: Optional[dict] = (
        decode_share_state(initial_share_state) if initial_share_state else None
    )
    _link_marks: dict = {}
    _compare_open: dict = {'key': None}
    _link_replay: dict = {'active': False}
    _address_bar: dict = {'url': ''}
    # The address bar is also updated from background tasks (an anchor load,
    # an enrichment pass), which have no page of their own: go through this
    # page's client, not ui.run_javascript.
    _address_bar_client = ui.context.client
    _include_marks_ref: dict = {'el': None}
    _link_marks_note_ref: dict = {'el': None}

    # Per-tab results-snapshot bridge.  Keeps the candidate result
    # set INTACT across an in-tab Browse / Add-to-Puzzle round-trip (the page is
    # destroyed + rebuilt on navigation), mirroring how /search restores results
    # from app.storage.tab (persist_search_active_snapshot).  The snapshot itself
    # lives in web/joins_lab_storage; these closures bridge it to page state.
    _CANDIDATE_FIELDS = {f.name for f in dataclasses.fields(Candidate)}

    def _candidate_from_dict(d: dict) -> Candidate:
        """Reconstruct a frozen Candidate from a snapshot dict (tolerant of schema drift)."""
        return Candidate(**{k: v for k, v in d.items() if k in _CANDIDATE_FIELDS})

    # True from a refused search until a search's results are shown or New Search:
    # the page then holds no result set, and a restore must search again (and say
    # why) rather than show the previous query's candidates, or none, under the
    # refused query.
    _refused: dict = {'value': False}

    def _persist_results_snapshot() -> None:
        """Persist the current candidate result set to per-tab storage (best-effort).

        Called from every point where the underlying result data changes: search
        completion, enrichment update, and VS fetch/toggle.  NEVER inside
        run.io_bound (Pitfall 4) — all call sites run on the event loop.
        After a refusal it drops the snapshot instead: the previous search's
        enrichment, landing later, must not save one again.
        """
        if _refused['value']:
            clear_results_snapshot()
            return
        if _anchor_state['of_tour'] and not _way['ran']:
            return      # what looks like the tour's own fragment is not kept in place of the reader's results
        persist_results_snapshot(
            anchor_sys_id=_anchor_state.get('sys_id') or '',
            raw_text_candidates=_raw_text_candidates,
            vs_candidates=_vs_candidates,
            vs_on=_vs_on['value'],
            vs_anchor_sid=_vs_anchor_sid['value'],
            enrichment=_enrichment,
            ran=_way['ran'],
            hits=_way['hits'],
            fits=[[*key, fit] for key, fit in _way['fits'].items()],
        )

    # SELECTION bulk-action toolbar helpers.  _selected is fed by BOTH
    # the grid per-card checkboxes and the table multi-select; both call
    # _refresh_bulk_toolbar() so the bar (next to Export) shows/hides + counts.
    def _refresh_bulk_toolbar() -> None:
        """Show/hide + re-count the selection bulk-action bar from _selected."""
        bar = _bulk_bar_ref.get('bar')
        if bar is None:
            return  # toolbar not built yet (early restore) — no-op
        n = len(_selected)
        label = _bulk_bar_ref.get('label')
        if label is not None:
            label.set_text(tr('N selected').replace('N', str(n)))
        bar.style('display:flex;' if n > 0 else 'display:none;')

    def _clear_selection() -> None:
        """Clear the selection set, hide the bulk bar, and re-render so the grid
        checkboxes / table selection reflect the cleared state."""
        _selected.clear()
        _refresh_bulk_toolbar()
        _re_render_candidates_surface()

    async def _trigger_search() -> None:
        if _submit_ref['fn'] is not None:
            await _submit_ref['fn']()

    def _cancel_current_search() -> None:
        """Supersede any in-flight search.

        Bumps the generation counter (so a still-running run's results are
        discarded by ``_should_apply_results``), cancels the in-flight task, and
        clears the loading affordance. Called from New Search, Change anchor, and
        every anchor swap so a search started for a PRIOR builder/anchor state can
        never repopulate the candidate grid after a reset. ``search_btn`` is
        late-bound — this only ever runs after the full page is built.
        """
        _search_generation['value'] += 1
        task = _current_task.get('task')
        if task is not None and not task.done():
            task.cancel()
        _current_task['task'] = None
        if _is_running['value']:
            _is_running['value'] = False
            # Also restore the Stop/Find swap if Stop was showing.
            stop_btn.set_visibility(False)
            stop_btn.props(remove='loading disabled')
            stop_btn.set_text(tr('Stop'))
            search_btn.set_visibility(True)
            live.stop()
            search_status.style('display: none;')
            _stop_requested['value'] = False

    # -----------------------------------------------------------------------
    # Candidate surface helpers (close over page state)
    # All state is in-memory — NEVER written to app.storage.user.
    # -----------------------------------------------------------------------

    def _on_compare_verdict(sys_id: str, verdict: str) -> None:
        """Compare verdict callback — writes shared triage + restyle."""
        _triage[sys_id] = verdict
        ts = _triage_state_ref.get('obj')
        if ts is not None:
            try:
                ts.set(sys_id, verdict)
            except Exception:
                pass
        # Restyle the card grid so the verdict border updates behind the modal.
        rf = _triage_state_ref.get('restyle')
        if rf is not None:
            try:
                rf(sys_id, _triage)
            except Exception:
                pass
        # Persist triage change
        _persist_state()

    # Late-bound reference to the TriageState object + the results' own "show this
    # manuscript's mark again" (candidate_cards.MarkBook), set by each render.
    _triage_state_ref: dict = {'obj': None, 'restyle': None}

    def _shows_text_results() -> bool:
        """Whether the results at hand are the open way's own."""
        return _way['ran'] is not None and _way['value'] == _way['ran']

    def _asked_sentence() -> str:
        """The open way's search in words, for the line its form folds into."""
        if _way['value'] == FILL:
            return fill_sentence(fill.places(), fill.edges())
        if _way['value'] == TEXT:
            return simple_sentence(simple.state(), bool(variants_cb.value))
        return search_sentence(
            anchor_builder['get_state'](),
            other_builder['get_state']() if _other_side['enabled'] else None,
            _other_side['combine'])

    def _fold(on: bool) -> None:
        """The form as one line, what was asked for, so the results stand under it in sight; or whole."""
        if on:
            live.fold(_asked_sentence())
        else:
            live.unfold()
        form_area.set_visibility(not on)

    def _show_way(way: Optional[str]) -> None:
        """Open a way to look for the other piece: its form, its options, its results.
        None: the page is still finding out whether there are look-alikes."""
        _way['value'] = way
        if way in (TEXT, BUILD):
            _way['search'] = way
        ways.show(way)
        fill.box.set_visibility(way == FILL)
        search_form.set_visibility(way in (TEXT, BUILD))
        kind_of_search.show(_way['search'])
        simple.box.set_visibility(way == TEXT)
        build_form.set_visibility(way == BUILD)
        find_area.set_visibility(way in (FILL, TEXT, BUILD))
        _fold(_is_running['value'] or bool(_shows_text_results() and _raw_text_candidates))
        _show_options()
        _show_sentence()
        _show_results()

    def _on_choose_way(way: str) -> None:
        _way['chosen'] = True
        _show_way(way)
        _persist_state()

    def _settle_way(replayed: bool = False) -> None:
        """Open this fragment's way: the reader's own choice, else its look-alikes when it
        has any, else the missing words. Called when a fragment loads and again once its
        look-alikes are counted; a link or a restored session calls it when it is done."""
        if _link_replay['active'] and not replayed:
            return
        way, count = _way['value'], ways.lookalikes
        if count is not None and (way is None or (way == LOOK and not count)):
            way = LOOK if count else FILL
        _show_way(way)

    def _show_options() -> None:
        """The options of the open way, and only those that do something in it."""
        way, kind = _way['value'], anchor_builder['get_search_type']()
        lines = way == BUILD and kind not in ('fuzzy', 'regex')
        fill_options.row.set_visibility(way == FILL)
        variants_cb.set_visibility((way == BUILD and kind == 'responsa') or (way == TEXT and simple.kind == 'responsa'))
        flex_cb.set_visibility(lines)
        bidir_cb.set_visibility(lines)
        other_side_cb.set_visibility(way == BUILD or (way == FILL and fill.can_turn()))

    def _show_sentence() -> None:
        """What the built search will find, in words (web/pages/joins_sentence.py)."""
        text = search_sentence(
            anchor_builder['get_state'](),
            other_builder['get_state']() if _other_side['enabled'] else None,
            _other_side['combine'])
        sentence.set_content(text)
        sentence.set_visibility(bool(text))

    def _show_results() -> None:
        """The open way's results from their first page. The look-alikes are read first
        when they are needed and not at hand (_do_vs_fetch_and_update shows them)."""
        _current_page['value'] = 0
        sid = _anchor_state.get('sys_id')
        if sid and _way['value'] == LOOK and _vs_anchor_sid['value'] != sid and _vs_loading['value'] != sid:
            asyncio.ensure_future(_do_vs_fetch_and_update(sid))
        _re_render_candidates_surface()

    def _only_alike() -> bool:
        """Whether a search's results are narrowed to look-alikes: asked for, and the fragment has some."""
        return bool(_vs_on['value'] and ways.lookalikes)

    def _compute_display_candidates() -> list:
        """G2: Single source of truth for the current display candidate list.

        The way on show decides: the look-alikes, or the text results (all, or only those
        that look alike too). Always from the RAW text baseline (_raw_text_candidates),
        never from an already-merged set, so switching genuinely changes the candidates.
        """
        if _way['value'] == LOOK:
            return _apply_vs_merge([], _vs_candidates, vs_on=True, builder_has_query=False)
        if not _shows_text_results():
            return []
        found = _apply_vs_merge(
            _raw_text_candidates, _vs_known, vs_on=_only_alike(), builder_has_query=True)
        # The missing words: the closest fit first, whether or not it looks alike too.
        return sorted(found, key=lambda c: -(c.score or 0)) if _way['ran'] == FILL else found

    def _on_set_as_anchor(sys_id: str) -> None:
        """Re-anchor the workbench to the chosen candidate (no confirm dialog).

        Calls the existing load_anchor() re-anchor flow (which clears _triage).
        Dispatched as fire-and-forget via asyncio.ensure_future
        so it can be used as a sync callback from the candidate grid.
        """
        asyncio.ensure_future(load_anchor(sys_id))

    def _details_fetcher_sync(sys_id: str, page: Optional[int]) -> dict:
        """Compare pane details (library, title, domains, date, links), off-loop.

        Local reads only (shared.fragment_details); compare_modal calls it via
        run.io_bound on open and on every candidate flip.
        """
        return fetch_fragment_details(sys_id, page, meta_mgr=state.meta_mgr)

    def _prefetch_image_sync(sys_id: str) -> Optional[str]:
        """Sync image resolver for off-loop prefetch via run.io_bound.

        Uses the RICH resolver path AnchorViewer uses:
          service.get_browse_page() + resolve_external_images() + resolve_image_url()
        Returns the resolved proxy img_url string, or None on failure.

        DO NOT use executor.get_browse_page() — that narrow text dict does NOT
        enrich images (joins_executor.py:87-94, M3 note).
        All image traffic routes through proxy + NLI circuit breaker.
        """
        from web.components.image_resolution import resolve_external_images, resolve_image_url
        try:
            svc = get_service()
            page = svc.get_browse_page(sys_id, p_num=1)
            if page is None:
                return None
            ext = resolve_external_images(page.sys_id)
            cambridge_images = ext.get('cambridge_images') or page.cambridge_images
            external_provider = ext.get('external_provider') or page.external_provider
            cambridge_alignment = (
                ext['cambridge_alignment']
                if ext.get('cambridge_alignment') is not None
                else page.cambridge_alignment
            )
            resolved = resolve_image_url(
                sys_id=page.sys_id,
                p_num=page.p_num,
                fl_id=getattr(page, 'fl_id', None),
                catalogue_folios=(ext.get('folio_images') or []) if getattr(page, 'metadata_only', False) else None,
                is_oxford=page.is_oxford,
                shelfmark=page.shelfmark,
                volume_suffix=page.volume_suffix,
                cambridge_images=cambridge_images,
                external_provider=external_provider,
                cambridge_alignment=cambridge_alignment,
                volumes=page.volumes,
                total_pages=page.total_pages,
            )
            return resolved.get('img_url') if isinstance(resolved, dict) else None
        except Exception:
            return None

    # Client captured when a Compare flip schedules prefetch, so
    # _prefetch_one can warm the BROWSER image cache from its fire-and-forget task.
    _prefetch_client_ref: dict = {'client': None}

    async def _prefetch_one(sys_id: str, my_gen: int) -> None:
        """Fire-and-forget prefetch coroutine for a single candidate image.

        Guarded (entire body) + generation-guarded (stale results
        from before a re-anchor are discarded).

        Root cause: resolving the proxy URL alone did nothing —
        the candidate-pane AnchorViewer re-resolves its own URL and renders
        ``<img src=...>``, so the only thing that makes a flip feel instant is the
        BROWSER's HTTP cache for that proxy URL.  After resolving the URL we now
        issue ``new Image().src = <url>`` in the captured client context so the
        browser actually downloads + caches the bytes; when the user flips to that
        candidate the AnchorViewer's identical ``<img src>`` is served from cache.
        """
        try:
            if _prefetch_anchor_gen['value'] != my_gen:
                return
            img_url = await run.io_bound(_prefetch_image_sync, sys_id)
            # Generation re-check after the await (may have changed during I/O)
            if _prefetch_anchor_gen['value'] != my_gen:
                return
            if img_url:
                _prefetch_cache[sys_id] = img_url
                # Warm the browser image cache so the eventual <img src> is instant.
                client = _prefetch_client_ref.get('client')
                if client is not None:
                    try:
                        with client:
                            ui.run_javascript(
                                f'{{ const _i = new Image(); _i.src = {json.dumps(img_url)}; }}'
                            )
                    except Exception:
                        pass  # JS warm-up is best-effort; never crash the flip
        except RuntimeError:
            return  # NiceGUI client disconnected
        finally:
            _prefetch_running.discard(sys_id)

    def _schedule_image_prefetch(center_idx: int) -> None:
        """Schedule prefetch of adjacent candidates around center_idx.

        Fires fire-and-forget coroutines for offsets -2,-1,+1,+2 relative
        to center_idx, bounded to _PREFETCH_SLOTS concurrent tasks.
        Already-cached or in-flight candidates are skipped.

        Captures the live client here (this runs in the click /
        flip handler context) so _prefetch_one can warm the browser image cache.
        """
        candidates = _filtered_candidates
        if not candidates:
            return
        try:
            _prefetch_client_ref['client'] = ui.context.client
        except Exception:
            pass
        gen = _prefetch_anchor_gen['value']
        for offset in (-2, -1, 1, 2):
            idx = center_idx + offset
            if idx < 0 or idx >= len(candidates):
                continue
            cand = candidates[idx]
            sid = cand.sys_id
            if sid in _prefetch_cache or sid in _prefetch_running:
                continue
            if len(_prefetch_running) >= _PREFETCH_SLOTS:
                break
            _prefetch_running.add(sid)
            asyncio.ensure_future(_prefetch_one(sid, gen))

    def _open_compare(cand, among: Optional[list] = None) -> None:
        """Open the Compare modal for a clicked candidate.

        Receives the FULL candidate object (not sys_id alone — same sys_id can
        appear on multiple folios, Candidate.key == (sys_id, page), Pitfall 6).
        Passes the full candidate list (filtered) so flip-through works correctly;
        *among*: another list to flip through (a known join's own).

        Schedules image prefetch for adjacent candidates on open, and wires
        on_candidate_change so flips also trigger prefetch.
        """
        anchor_sid = _anchor_state.get('sys_id') or ''
        anchor_fl_id = _anchor_state.get('fl_id')
        anchor_vol = _anchor_state.get('volume_ie')
        # A1: use the RESOLVED anchor page/shelfmark stored during load_anchor.
        # Fall back to 1 / '' only when load_anchor hasn't resolved them yet.
        anchor_page_num = _anchor_state.get('page') or 1
        anchor_shelfmark = _anchor_state.get('shelfmark') or ''
        # Candidate has no fl_id field — it's an anchor-pane concept stored
        # in _anchor_state. The AnchorViewer inside create_compare_modal resolves
        # the folio independently from sys_id + page. Remove the spurious kwarg.
        anchor_cand = Candidate(
            sys_id=anchor_sid,
            page=anchor_page_num,
            shelfmark=anchor_shelfmark,
            uid=f'{anchor_sid}|anchor',
            volume_ie=anchor_vol,
            is_anchor_self=True,
        )
        # Schedule prefetch of adjacent candidates for the initial candidate.
        cands_at_open = list(_filtered_candidates if among is None else among)
        try:
            initial_idx = cands_at_open.index(cand)
        except (ValueError, AttributeError):
            initial_idx = 0
        _schedule_image_prefetch(initial_idx)

        # The URL names the pair Compare shows (shared link): set on open,
        # follow every flip, cleared on close.
        _compare_open['key'] = (cand.sys_id, cand.page)
        _sync_address_bar()

        def _on_compare_candidate_change(idx: int) -> None:
            _schedule_image_prefetch(idx)
            if 0 <= idx < len(cands_at_open):
                shown = cands_at_open[idx]
                _compare_open['key'] = (shown.sys_id, shown.page)
                _sync_address_bar()

        def _on_compare_close() -> None:
            _compare_open['key'] = None
            _sync_address_bar()

        modal = create_compare_modal(
            anchor_cand=anchor_cand,
            initial_candidate=cand,
            filtered_candidates=cands_at_open,
            triage=_triage,
            on_verdict=_on_compare_verdict,
            enrichment=_enrichment,
            metadata_prefetcher=_metadata_prefetcher_sync,
            on_candidate_change=_on_compare_candidate_change,
            on_close=_on_compare_close,
            on_add_as_join=_on_add_as_join_click,
            # Add-to-Puzzle (anchor + current candidate) in header
            on_add_to_puzzle=_on_add_candidate_to_puzzle_click,
            on_copy_link=_copy_share_link,
            details_fetcher=_details_fetcher_sync,
            draw_spacing=_spacings.draw,
            reading_of=lambda shown, text, page: found_reading(
                text, shown, _way['hits'], _way['fits'].get(shown.key),
                getattr(state.searcher, 'get_page_readings', None))
            if page == (shown.page or 1) else (text, found_spans(text, shown, _way['hits'])),
        )
        modal.open()

    def _enrich_all() -> None:
        """The catalogue data of every candidate at hand, whichever way is on show: one
        batch, so that of the look-alikes and that of a search do not drop each other."""
        asyncio.ensure_future(_do_enrich_and_update(list(_raw_text_candidates) + list(_vs_candidates)))

    async def _do_enrich_and_update(candidates_snap: list) -> None:
        """Fetch enrichment off-loop for all candidates (before filtering), then re-render.

        Fires after Step-9 renders the surface (Pitfall 7 — enrichment is async;
        material/dims columns populate once this completes). Updates _enrichment +
        _enrichment_ready and refreshes the current surface with the new data.

        A3: includes the anchor sys_id in the batch so _enrichment[anchor_sid]
        is populated: Compare shows the anchor's catalogue details from it.

        The WHOLE body is wrapped in ``try/except RuntimeError``
        so a client-deleted teardown does not propagate out of the task.

        Only the newest batch lands (_enrich_gen): an older one -- a search run
        again, or a new anchor, before it finished -- neither overwrites the newer
        candidates' enrichment nor, failing late, marks their catalogue data
        unreadable.
        """
        try:
            if not candidates_snap:
                return
            _enrich_gen['value'] += 1
            my_gen = _enrich_gen['value']
            sys_ids = list(_get_enrichment_sys_ids(candidates_snap))
            # A3: include anchor sys_id in the enrichment batch (deduped)
            anchor_sid = _anchor_state.get('sys_id')
            if anchor_sid and anchor_sid not in sys_ids:
                sys_ids.append(anchor_sid)
            _catalogue_failed['value'] = False  # this batch decides it afresh
            try:
                enrichment = await _enrich_candidates(sys_ids)
            except CatalogueUnavailable:
                if my_gen != _enrich_gen['value']:
                    return   # superseded: the newer batch decides
                # Every candidate stays, and the page names the filters not applied.
                _catalogue_failed['value'] = True
                _re_render_candidates_surface()
                return
            if my_gen != _enrich_gen['value']:
                return   # superseded: the newer batch's enrichment stands
            if enrichment is None:
                return  # cancelled or app stopping (run.io_bound returned None)
            # Store in the page-level dict (shared with filter dialog + table cells)
            _enrichment.clear()
            _enrichment.update(enrichment)
            _enrichment_ready['value'] = True
            _catalogue_failed['value'] = False
            # Re-render the surface so material/dims populate (same render path)
            _re_render_candidates_surface()
            # Re-persist now that enrichment is populated, so a
            # back-navigation restores the FULL result set (incl. dims/material).
            _persist_results_snapshot()
        except RuntimeError:
            return  # client/tab deleted mid-fetch — benign teardown

    def _criteria_matched_for(candidates) -> Optional[set]:
        """Which of *candidates*' manuscripts the Manuscript features keep, or None:
        no feature chosen, or the answer not known yet (a check is started, and
        re-renders when it lands) or failed -- the candidates then show unfiltered,
        with a notice (_filter_notices), never as an empty list (rule 9)."""
        criteria = _filter_state.get('criteria') or {}
        if not criteria:
            _criteria_match.update(key=None, ids=None, state='idle')
            return None
        universe = _criteria_universe(candidates)
        key = (criteria_token(criteria), universe)
        if _criteria_match['key'] != key:
            _criteria_match['gen'] += 1
            if universe:
                _criteria_match.update(key=key, ids=None, state='pending')
                asyncio.ensure_future(
                    _run_criteria_match(_criteria_match['gen'], criteria, universe))
            else:
                _criteria_match.update(key=key, ids=set(), state='ready')
        return _criteria_match['ids'] if _criteria_match['state'] == 'ready' else None

    async def _run_criteria_match(gen: int, criteria: dict, universe: frozenset) -> None:
        """The features' check off the event loop, then a re-render -- unless the
        criteria or the candidates changed meanwhile (a newer check runs then)."""
        def run_criteria_core():
            return get_fjms_service(thread_safe=True).match_result_criteria(criteria, universe)

        try:
            ids = await run.io_bound(run_criteria_core)
            state = 'ready' if ids is not None else 'failed'
        except Exception:
            logger.info('joins-lab: the manuscript features could not be checked', exc_info=True)
            ids, state = None, 'failed'
        if gen != _criteria_match['gen']:
            return
        _criteria_match.update(ids=set(ids or ()), state=state)
        try:
            _re_render_candidates_surface()
        except RuntimeError:
            return  # the tab is gone

    def _filtered(candidates, filter_state: Optional[dict] = None) -> list:
        """compute_filtered with the features' answer and the catalogue data's state."""
        return compute_filtered(
            candidates, filter_state or _filter_state, _enrichment, _triage,
            criteria_matched=_criteria_matched_for(candidates),
            catalogue_ok=not _catalogue_failed['value'],
            spacing_of=_spacings.of,
        )

    def _filter_notices() -> tuple:
        """What the toolbar says about filters not applied yet, or that could not be."""
        notices = []
        if _criteria_match['state'] == 'pending':
            notices.append(tr('Checking manuscript features…'))
        elif _criteria_match['state'] == 'failed':
            notices.append(tr('The manuscript features could not be applied to these results.'))
        if _catalogue_failed['value'] and _filter_state.get('domains'):
            notices.append(tr('The catalogue data could not be read: the filters that '
                              'need it are not applied.'))
        notices += _spacings.notices(
            _filter_state, ready=_enrichment_ready['value'], failed=_catalogue_failed['value'],
            count=lambda filters: len(_filtered(_all_candidates, filters)))
        return tuple(dict.fromkeys(notices))

    def _re_render_candidates_surface() -> None:
        """Re-render the candidate grid/table into candidates_container in-place.

        Called after enrichment completes (Pitfall 7) or filter/page change.
        Preserves _triage and _current_page across re-renders.

        G2 fix: recomputes the display list from the RAW baseline via
        _compute_display_candidates() before passing to compute_filtered — so
        toggling VS on/off, filtering, and pagination all reflect the correct
        intersection/union/text-only state.
        """
        # G2: recompute display from RAW baseline first, THEN compute_filtered
        display = _compute_display_candidates()
        _all_candidates.clear()
        _all_candidates.extend(display)
        filtered = _filtered(_all_candidates)
        _filtered_candidates.clear()
        _filtered_candidates.extend(filtered)

        candidates_container.clear()
        with candidates_container:
            _render_candidates_surface()
        _sync_address_bar()   # grid page, filter, VS and view all land here

    def _results_look() -> ResultsLook:
        """How the results are shown, and what their bar's own controls do."""
        look_alikes = _way['value'] == LOOK
        known = {c.sys_id for c in _vs_known}
        return ResultsLook(
            rows=not look_alikes, table=_view_mode['value'] == 'table', size=_card_size['value'],
            count_text=tr('The first results') if _is_running['value'] and not look_alikes else '',
            hits=_way['hits'], fits=_way['fits'],
            own_order='Most similar' if look_alikes else 'Closest fit' if _way['value'] == FILL else 'Rank',
            on_table=_on_view_change, on_size=_on_card_size_change,
            # Counted among the results the filters keep, as Library and Domain are.
            alike=sum(c.sys_id in known for c in _filtered_candidates) if known and not look_alikes else None,
            alike_on=_only_alike(), on_alike=_on_only_alike, spacing=_spacings.of, own_spacing=_spacings.own)

    async def _search_again(drop) -> None:
        drop()
        await _trigger_search()

    def _say_none_found() -> None:
        """What stands in the results' place when there are none."""
        if _way['value'] == LOOK:
            if _vs_loading['value'] or _vs_anchor_sid['value'] != _anchor_state.get('sys_id'):
                with ui.row().classes('items-center gap-2'):
                    ui.spinner(size='sm').style('color: var(--text-muted);')
                    ui.label(tr('Loading visual similarity…')).classes('jl-none')
            else:
                ui.label(tr('No visual similarity data for this fragment')).classes('jl-none')
            return
        if not _shows_text_results():
            return      # nothing was asked yet
        if _is_running['value']:
            return      # the progress line says so
        ways: list = []
        if _raw_text_candidates:
            text = tr('None of the fragments found is among the visual similarity suggestions.')
        elif _way['ran'] == FILL:
            text, ways = fill.none_found()
        else:
            text = tr('No fragment has these words. Try fewer or other words.')
        with ui.element('div').classes('jl-bar'):
            ui.label(text).classes('jl-bar-count').mark('joins-none-found')
            if _raw_text_candidates:
                look_alike_box(_results_look())     # to see them all again
            for label, drop in ways:
                ui.button(label, on_click=lambda d=drop: _search_again(d)).props('flat dense no-caps').mark(
                    'joins-without-marks')
        if _raw_text_candidates:
            ui.label(suggestions_note()).classes('jl-none').mark('joins-suggestions-note')

    def _render_candidates_surface() -> None:
        """Render the results for the current page into candidates_container.

        Uses compute_filtered result already stored in _filtered_candidates.
        Always called inside a `with candidates_container:` block.

        A2 fix: branches on _view_mode['value'] — calls create_candidate_table when
        'table', create_candidate_grid when 'grid'. Both share the same _triage dict
        and _open_compare handler (triage is never reset on view switch).
        """
        # When the filters leave none, the grid and the table still show the toolbar,
        # so they can be undone.
        if not _all_candidates:
            _say_none_found()
            return

        # The TriageState over _triage itself, so a verdict set through either is seen
        # through the other at once.
        triage_obj = TriageState(backing=_triage)
        _triage_state_ref.update(obj=triage_obj, restyle=None)

        def _on_restyle_ready(restyle_fn) -> None:
            """Store the render-scoped restyle fn so Compare verdicts can update cards."""
            _triage_state_ref['restyle'] = restyle_fn

        look = _results_look()
        # The missing words stay by the closest fit, narrowed to look-alikes or not (_compute_display_candidates).
        sort_mode = 'vs_rank' if _way['value'] == LOOK or (look.alike_on and _way['ran'] != FILL) else 'score'
        if normalize_order(_filter_state.get('order')) != 'rank':
            sort_mode = 'given'   # grouped by library/domain in compute_filtered

        # The toolbar's counts and notices, in both views (the features' answer as
        # _filtered read it).
        criteria_matched = (_criteria_match['ids']
                            if _criteria_match['state'] == 'ready' else None)
        catalogue_ok = not _catalogue_failed['value']
        notices = _filter_notices()

        # A2: branch on _view_mode to reach the table (not just the grid)
        if _view_mode['value'] == 'table':
            # Wire table selection to the page _selected set so
            # SELECTION-scoped bulk actions (Add-to-Puzzle / Add-to-List) see it.
            def _on_table_selection_change(sids: list) -> None:
                _selected.clear()
                _selected.update(sids)
                # Reflect selection in the Export-adjacent bulk bar.
                _refresh_bulk_toolbar()

            # The same toolbar as the grid's (it had none)
            candidates_toolbar(
                len(_filtered_candidates), all_candidates=_all_candidates,
                filter_state=_filter_state, enrichment=_enrichment,
                enrichment_ready=_enrichment_ready['value'], triage=_triage,
                order=_filter_state.get('order', 'rank'), on_order_change=_on_order_change,
                on_filter_change=_on_toolbar_filter_change, on_filter_open=_on_filter_open,
                criteria_matched=criteria_matched, catalogue_ok=catalogue_ok, notices=notices,
                look=look,
            )
            if not _filtered_candidates:
                ui.label(tr('No candidates match these filters.')).classes('text-sm').style(
                    'color: var(--text-secondary);'
                ).mark('joins-no-filter-match')
                return
            create_candidate_table(
                _filtered_candidates,
                triage=_triage,
                enrichment=_enrichment,
                sort_mode=sort_mode,
                on_compare=_open_compare,
                on_selection_change=_on_table_selection_change,
                on_add_to_puzzle=_on_add_to_puzzle_click,
                on_add_to_list=_on_add_to_list_click,
                on_add_as_join=_on_add_as_join_click,
                fits=_way['fits'], spacing_of=look.spacing,
                # Persist triage verdicts so they survive a session restore
                # (the table mutates _triage locally; this is the persist hook).
                on_triage_change=lambda *_a: _persist_state(),
            )
        else:
            # Render the grid surface
            # Per-card selection toggles the shared page-level
            # _selected set (same set the table feeds), so SELECTION-scoped bulk
            # actions (Add-to-Puzzle / Add-to-List) work from the grid too.
            def _on_card_select(sys_id: str, is_selected: bool) -> None:
                if is_selected:
                    _selected.add(sys_id)
                else:
                    _selected.discard(sys_id)
                # Reflect selection in the Export-adjacent bulk bar.
                _refresh_bulk_toolbar()

            create_candidate_grid(
                _filtered_candidates,
                triage=_triage,
                page=_current_page['value'],
                look=look,
                on_compare=_open_compare,
                enrichment=_enrichment,
                enrichment_ready=_enrichment_ready['value'],
                filter_state=_filter_state,
                on_page_change=_on_page_change,
                on_filter_open=_on_filter_open,
                on_restyle_ready=_on_restyle_ready,
                on_set_as_anchor=_on_set_as_anchor,
                on_add_as_join=_on_add_as_join_click,
                # Per-card Add-to-Puzzle (anchor + this candidate)
                on_add_to_puzzle=_on_add_candidate_to_puzzle_click,
                # Per-card selection → shared _selected set
                on_card_select=_on_card_select,
                selected_sys_ids=_selected,
                # Persist triage verdicts so they survive a session restore
                # (the grid mutates _triage locally; this is the persist hook).
                on_triage_change=lambda *_a: _persist_state(),
                order=_filter_state.get('order', 'rank'),
                on_order_change=_on_order_change,
                all_candidates=_all_candidates,
                on_filter_change=_on_toolbar_filter_change,
                criteria_matched=criteria_matched,
                catalogue_ok=catalogue_ok,
                notices=notices,
            )

    def _on_view_change(table: bool) -> None:
        """The images or the table, WITHOUT resetting the marks or the page."""
        _view_mode['value'] = 'table' if table else 'grid'
        _re_render_candidates_surface()
        _persist_state()

    def _on_card_size_change(size: str) -> None:
        """Larger or smaller images; remembered per visitor."""
        _card_size['value'] = normalize_card_size(size)
        safe_user_set(_CARD_SIZE_STORAGE_KEY, _card_size['value'])
        _re_render_candidates_surface()

    def _on_toolbar_filter_change() -> None:
        """The toolbar's Library, Domain or line spacing filter changed _filter_state in place."""
        _current_page['value'] = 0
        _re_render_candidates_surface()
        _persist_state()

    def _on_order_change(order: str) -> None:
        """The grid's Sort control: group by library or domain, or the search's order.
        Kept with the filter state, so the table and a restored session follow it."""
        if order == normalize_order(_filter_state.get('order')):
            return
        _filter_state['order'] = order
        _current_page['value'] = 0
        _re_render_candidates_surface()
        _persist_state()

    def _on_page_change(page: int) -> None:
        """Page nav callback — changes page WITHOUT resetting triage."""
        _current_page['value'] = page
        _re_render_candidates_surface()

    def _on_filter_open() -> None:
        """Open the More filters… dialog (Library, Domain and the line spacing are in the toolbar)."""
        # The on_apply contract is no-arg (filter_state is mutated in place by
        # the dialog's _do_apply before calling on_apply()).

        def _on_filter_apply() -> None:
            # filter_state was already mutated in place by the dialog.
            if _criteria_match['state'] == 'failed':
                _criteria_match['key'] = None   # applied again: checked again
            _current_page['value'] = 0  # reset to page 0 on filter change
            _re_render_candidates_surface()
            # Persist filter change (on event loop; filter dialog runs synchronously)
            _persist_state()

        def _on_filter_reset() -> None:
            # filter_state was already reset to defaults by the dialog.
            _current_page['value'] = 0
            _re_render_candidates_surface()
            # Persist filter reset
            _persist_state()

        from web.components.filter_panel import corpus_universe
        # In a host the re-renders never clear: built in the toolbar, the dialog
        # (and the features window inside it) would vanish when a late answer
        # re-renders the candidates.
        with filter_dialog_host:
            open_filter_dialog(
                filter_state=_filter_state,
                on_apply=_on_filter_apply,
                on_reset=_on_filter_reset,
                fjms=lambda: get_fjms_service(thread_safe=True),
                corpus=corpus_universe,
                within=lambda: _criteria_universe(_all_candidates),
            )

    # One WebSearchExecutor per page render (used for SEARCH only —
    # NOT for anchor image data; AnchorViewer resolves its own rich BrowsePage).
    # It carries this visitor's variant settings (Basic level).
    from web import variant_preferences
    executor = WebSearchExecutor(variant_settings=variant_preferences.for_search('variants'))

    # -----------------------------------------------------------------------
    # UI containers (defined up-front so callbacks close over them)
    # -----------------------------------------------------------------------
    page_container = ui.column().classes('w-full flex-grow min-h-0')

    with page_container:
        # Outer two-column flex: the fragment first, on the right in Hebrew (the
        # document's own direction turns the row). Under 1024px the three
        # joins-lab-* classes stack it (common.css, "Joins Lab"): the anchor
        # pane above the work column, each at the full width, the pane no
        # longer sticky. The inline styles below are the desktop layout.
        with ui.element('div').classes(
            'flex flex-row w-full min-h-0 flex-grow joins-lab-layout gs-joins'
        ).style('align-items: flex-start;') as two_col:
            # -- Anchor pane (sticky, 400 px wide): the fragment, its text, its joins --
            anchor_pane = ui.column().classes('gap-2 joins-lab-anchor').style(
                'width: 400px; flex-shrink: 0; position: sticky; top: 76px;'
                ' max-height: calc(100vh - 88px); overflow-y: auto;'
            )

            # -- Work column (flex: 1, min-width: 0) --
            # Plain ui.column with NO hardcoded child structure so later
            # changes can insert panels (known-joins, other-side builder, table)
            # without forcing a re-layout.
            work_column = ui.column().classes('gap-3 joins-lab-work').style(
                'flex: 1; min-width: 0;'
            )

        # The narrow-screen anchor strip. Under 1024px the
        # anchor pane stacks above the work column and scrolls away with the
        # candidates; once it has left the screen this strip holds the anchor's
        # thumbnail and shelfmark under the header, and a tap scrolls back up.
        # web/static/js/joins_lab_anchor_strip.js shows it (is-visible) from an
        # IntersectionObserver on the pane and copies the pane's image into the
        # thumbnail; the stylesheet keeps it off every wider screen, where the
        # pane itself is sticky. Hidden until an anchor loads (load_anchor), and
        # again when the picker returns (_reset_to_picker).
        anchor_strip = ui.row(wrap=False).classes(
            'items-center gap-2 joins-lab-anchor-strip'
        ).mark('joins-anchor-strip')
        with anchor_strip:
            ui.element('img').classes('joins-lab-anchor-strip-thumb').props('alt=""')
            with ui.column().classes('gap-0 min-w-0 flex-grow'):
                ui.label(tr('Your fragment')).classes('text-xs font-bold uppercase').style(
                    'color: var(--text-muted);'
                )
                anchor_strip_shelfmark = ui.label('').classes(
                    'text-sm font-semibold truncate'
                ).style('color: var(--primary-700);')
            ui.button(icon='arrow_upward').props(
                f'flat dense round aria-label="{tr("Back to the anchor")}"'
            ).tooltip(tr('Back to the anchor'))
        anchor_strip.on(
            'click', js_handler='() => window.scrollTo({top: 0, behavior: "smooth"})'
        )
        anchor_strip.set_visibility(False)

    # -----------------------------------------------------------------------
    # Empty-state panel (shown until an anchor is loaded)
    # -----------------------------------------------------------------------
    with work_column:
        empty_state = ui.column().classes('items-center justify-center gap-4 py-12 w-full joins-lab-empty')
        with empty_state:
            ui.icon(tool_icon('joins')).classes('text-4xl').style(
                'color: var(--primary-400);'
            )
            ui.label(tr('Pin an Anchor Fragment')).classes('text-xl font-semibold').style(
                'color: var(--text-primary);'
            )
            ui.label(
                tr('Enter a shelfmark or fragment ID to begin hunting for physical joins.')
            ).classes('text-sm text-center').style(
                'color: var(--text-secondary); max-width: 400px;'
            )

            # Smart box: accepts shelfmark or raw sys_id
            anchor_input = ui.input(
                placeholder=tr('Shelfmark or fragment ID (e.g. T-S 12.123)')
            ).classes('w-full').style('max-width: 400px;')

            error_label = ui.label('').classes('text-sm').style(
                'color: var(--q-negative); display: none;'
            )

            with ui.row().classes('gap-2'):
                load_btn = ui.button(tr('Load Anchor')).props('color=primary unelevated')

                # "Choose from my lists" — login-gated for anonymous web visitors.
                # See module-level NOTE for the full rationale.
                lists_btn = ui.button(tr('Choose from my lists')).props('flat').tooltip(
                    tr('Sign in to access your saved research lists')
                )

                # Pick from the shelf: the anchor is set as Load Anchor
                # sets it, by its sys_id (not looked up again). Not unelevated: Load Anchor is.
                shelf_pick_button(lambda selection: load_anchor(selection['sys_id']),
                                  props='flat no-caps', confirm_label=tr('Load Anchor'),
                                  testid='joins-lab-shelf-pick')
            show_recent = render_joins_start(anchor_input, lambda: _on_load_btn_click(), lambda sid: load_anchor(sid))
        # The three ways to search and the open way's form (hidden until an anchor loads)
        builder_area = ui.column().classes('w-full gap-3 jl-work')
        builder_area.set_visibility(False)

        # Export progress indicator (hidden by default).
        # Shown below the toolbar while the text-fetch batch runs; hidden on complete/cancel.
        # Must be created here so the element exists when the export handler runs.
        export_progress_container = ui.column().classes('w-full gap-2')
        export_progress_container.set_visibility(False)
        _export_progress_ref['el'] = export_progress_container

        # Candidates section (below builder)
        candidates_container = ui.column().classes('w-full gap-2 jl-work')
        # The More filters… dialog's parent: never cleared by a re-render
        filter_dialog_host = ui.element('div')

    # -----------------------------------------------------------------------
    # The fragment: its image (AnchorViewer), its text and its known joins, in tabs
    # (populated when an anchor loads)
    # -----------------------------------------------------------------------
    with anchor_pane:
        panel = FragmentPanel(on_change=lambda: _on_change_anchor(), on_write=lambda: _on_comment_or_ask())
        anchor_viewer_container = panel.image_host.classes('anchor-viewer-container')
        known_joins_container = panel.joins_host

    # The narrow-screen anchor strip was never built as designed: its label
    # rendered empty below the page, then the sys_id in monospace once an anchor
    # loaded. Narrow screens now stack the real pane (see two_col above) and
    # keep the anchor in anchor_strip once the pane has scrolled off.

    # -----------------------------------------------------------------------
    # The three ways to look for the other piece, the form of the open one, and one
    # row for both forms: Find, the options, Start over.
    # Built inside builder_area (shown once an anchor loads).
    # -----------------------------------------------------------------------
    async def _fragment_text(page: int) -> str:
        """The transcription of the anchor's *page*-th page: the leaf's other side."""
        sid, volume = _anchor_state.get('sys_id'), _anchor_state.get('volume_ie')

        def run_page_text():
            found = executor.get_browse_page(sid, absolute_index=page - 1, volume_ie=volume)
            return (found or {}).get('text') or ''
        return (await run.io_bound(run_page_text)) or ''

    with builder_area:
        # The handlers are coroutines, not lambdas round ensure_future: NiceGUI awaits a
        # coroutine inside the page's slot, where the export's progress card and its
        # download can reach the page; a detached task had neither.
        async def _on_export_csv() -> None:
            if _export_ref['fn'] is not None:
                await _export_ref['fn']('csv')

        async def _on_export_xlsx() -> None:
            if _export_ref['fn'] is not None:
                await _export_ref['fn']('xlsx')

        # Shared link: copies a link that reopens this screen. Marks go
        # in only when "Include my marks" is ticked (off by default).
        async def _on_copy_link_click() -> None:
            await _copy_share_link()

        ways = Ways(on_choose=lambda way: _on_choose_way(_way['search'] if way == TEXT else way), on_csv=_on_export_csv, on_xlsx=_on_export_xlsx,
                    on_copy_link=_on_copy_link_click)
        _include_marks_ref['el'] = ways.include_marks

        # Restoring indicator — shown during auto-restore re-run.
        # Hidden by default (cold start); shown in _bootstrap_anchor when a persisted
        # anchor is restored; hidden again once the first search results render.
        _restore_indicator = ui.row().classes('items-center gap-2 px-2 py-1 rounded').style(
            'background: var(--bg-tertiary); display: none;'
        )
        _restore_indicator_ref['el'] = _restore_indicator
        with _restore_indicator:
            ui.spinner(size='xs').style('color: var(--text-secondary);')
            ui.label(tr('Restoring your search…')).classes('text-sm').style(
                'color: var(--text-secondary);'
            )
            _restore_indicator_ref['sub'] = ui.label(tr('(from last session)')).classes(
                'text-xs'
            ).style('color: var(--text-tertiary);')

        # What was asked for, how far the search is, and Stop: in the form's place once it runs.
        live = LiveSearch(on_change=lambda: _fold(False), on_start_over=lambda: _reset_search())
        with live.progress_box:
            stop_btn = ui.button(tr('Stop'), icon='stop_circle', color=None).props('flat dense no-caps').classes(
                'jl-link jl-stop').mark('stop_search_btn').tooltip(tr('Stop search and show partial results'))
            stop_btn.set_visibility(False)

        form_area = ui.column().classes('w-full gap-3').mark('joins-form')

        def _on_form_change() -> None:
            """Something was typed or chosen in a form: its options, its sentence, the session."""
            _show_options()
            _show_sentence()
            _persist_state()

        with form_area:
            # Fill in the missing words (web/pages/joins_fill.py)
            fill = FillForm(on_submit=_trigger_search, on_change=lambda: _persist_state(),
                            fetch_text=_fragment_text)

            # A search of the texts: one box (web/components/joins_simple.py), or line by line: the
            # lines of words, the leaf's other side, and what it will find
            with ui.column().classes('w-full gap-3') as search_form:
                kind_of_search = Choice(((TEXT, 'Simple search'), (BUILD, 'Line by line')), TEXT, _on_choose_way,
                                        label=tr('Search the texts'), marker='joins-search-kind')
                simple = SimpleForm(on_submit=_trigger_search, on_change=lambda: _on_form_change())
                build_form = ui.column().classes('w-full gap-3')
            with build_form:
                anchor_builder = create_joins_builder(allow_page_position=True, on_submit=_trigger_search)

                # Other-side controls container (shown/hidden by checkbox)
                other_side_controls = ui.column().classes('gap-2 w-full')
                other_side_controls.set_visibility(False)
                with other_side_controls:
                    # Combine mode: Narrow (AND) / Widen (OR), default AND
                    with ui.row().classes('items-center gap-2'):
                        ui.label(tr('The other side of the leaf')).classes('jl-question-label')
                        combine_select = ui.select(
                            options={
                                'AND': tr('Narrow (AND)'),
                                'OR': tr('Widen (OR)'),
                            },
                            value='AND',
                        ).props(f'outlined dense aria-label="{tr("Combine mode")}"').classes('w-36')

                        # Store the element's normalized `.value` (the option KEY) via
                        # on_value_change — NOT the raw `update:model-value` payload,
                        # which for a dict-options select is the Quasar option object
                        # {'label','value'} (a dict) and silently mis-routes
                        # apply_cross_side. _coerce_combine_mode is belt-and-braces.
                        def _on_combine_change():
                            _other_side.update(combine=_coerce_combine_mode(combine_select.value))
                            _on_form_change()

                        combine_select.on_value_change(_on_combine_change)

                    # Other-side builder: its OWN place on the page, independent of the
                    # anchor side. Lines of words with signs only — show_search_type=False.
                    other_builder = create_joins_builder(
                        allow_page_position=True,
                        on_submit=_trigger_search,
                        show_search_type=False,
                    )
                    _other_side['builder'] = other_builder

                sentence = ui.html('', sanitize=False).classes('jl-sentence').mark('joins-sentence')

            with ui.element('div').classes('w-full') as find_area:
                with ui.element('div').classes('jl-find-row'):
                    search_btn = ui.button(tr('Find'), icon='search').props(
                        'color=primary unelevated no-caps').classes('jl-find').mark('joins-find')
                    fill_options = FillOptions(lambda: _persist_state())     # the missing words' own
                    # Advanced's (Exact and Variants say it themselves). Drives BOTH forms.
                    variants_cb = ui.checkbox(tr('Spelling may differ'), value=False)

                    def _on_variants_change() -> None:
                        on = bool(variants_cb.value)
                        anchor_builder['set_variants'](on)
                        other_builder['set_variants'](on)
                        _on_form_change()   # a value the forms had already fires no change of theirs

                    variants_cb.on_value_change(_on_variants_change)

                    flex_cb = ui.checkbox(tr('Flexible spacing'), value=_global_opts['flex_spacing'])

                    def _on_flex_change(e) -> None:
                        _global_opts.update({'flex_spacing': bool(e.args)})
                        _persist_state()

                    flex_cb.on('update:model-value', _on_flex_change)

                    bidir_cb = ui.checkbox(tr('Bidirectional'), value=_global_opts['bidirectional'])

                    def _on_bidir_change(e) -> None:
                        _global_opts.update({'bidirectional': bool(e.args)})
                        _persist_state()

                    bidir_cb.on('update:model-value', _on_bidir_change)

                    other_side_cb = ui.checkbox(tr('The other side of the leaf too'), value=False).mark(
                        'joins-other-side')

                    def _on_other_side_toggle() -> None:
                        # Read the checkbox's own .value (reliable bool) via on_value_change
                        # — hides the other-side module again when unchecked.
                        enabled = bool(other_side_cb.value)
                        _other_side['enabled'] = enabled
                        other_side_controls.set_visibility(enabled)
                        fill.set_both(enabled)
                        _on_form_change()

                    other_side_cb.on_value_change(_on_other_side_toggle)

                    # Start over: the words, the options, the results and the filters go; the
                    # fragment and the marks stay ("Change" switches fragments). Wired below.
                    new_search_btn = ui.button(tr('Start over'), icon='restart_alt').props(
                        'flat dense no-caps').classes('jl-link jl-start-over').mark('joins-start-over').tooltip(
                        tr('Clear the words, the options and the results. The fragment and your marks stay.'))

        search_status = ui.label('').classes('jl-status').style('display: none;')

        _link_marks_note_ref['el'] = ui.label('').classes('text-xs').mark(
            'joins-link-marks-note'
        ).style('color: var(--text-secondary); display: none;')

        # SELECTION-scoped bulk actions — appear over the results when
        # ≥1 candidate is selected (grid checkboxes OR table multi-select feed
        # the shared _selected set).  Works in BOTH the images and the table.
        # _on_add_to_list_click / _on_add_to_puzzle_click are defined below;
        # the lambdas resolve them at click time (late binding).
        _bulk_actions_bar = ui.row().classes('gap-1 items-center jl-selection').style(
            'display:none;'
        )
        _bulk_bar_ref['bar'] = _bulk_actions_bar
        with _bulk_actions_bar:
            _bulk_count_label = ui.label('').classes('text-sm').style(
                'color: var(--text-secondary);'
            )
            _bulk_bar_ref['label'] = _bulk_count_label
            ui.button(
                tr('Add to List'), icon='playlist_add',
                on_click=lambda: _on_add_to_list_click(),
            ).props('flat dense no-caps icon-right=lock').tooltip(
                tr('Sign in to add candidates to a list')
            )
            ui.button(
                tr('Add to Puzzle'), icon=tool_icon('puzzle'),
                on_click=lambda: _on_add_to_puzzle_click(),
            ).props('flat dense no-caps').mark('bulk_add_to_puzzle').tooltip(
                tr('Add anchor + selected candidates to the Fragment Puzzle')
            )
            ui.button(
                icon='clear', on_click=lambda: _clear_selection(),
            ).props('flat dense round').tooltip(tr('Clear selection'))

    # -----------------------------------------------------------------------
    # Async helpers
    # -----------------------------------------------------------------------

    async def resolve_anchor_candidates(query: str):
        """Every record a shelfmark or sys_id string names, as picker items.

        Fast path: if query looks like a sys_id (all digits, starts with '99'),
        it is the one candidate (mirrors browse.py:729). Otherwise
        service.search_by_shelfmark runs off the event loop. Returns a list (empty
        when not found), or ``io_bound_result.INTERRUPTED`` when the lookup gave no
        answer (cancelled, or the app is stopping) -- which is not "not found".
        """
        query = query.strip()
        if not query:
            return []
        # sys_id fast path
        if query.isdigit() and query.startswith('99'):
            return [{'sys_id': query, 'shelfmark': query, 'title': '', 'library_code': ''}]
        # Shelfmark resolution (I/O-bound SQLite — off the event loop)
        found = await io_bound_result.io_bound(
            lambda: get_service().search_by_shelfmark(query, limit=50)
        )
        if found is io_bound_result.INTERRUPTED:
            return found
        results, _ = found
        return items_from_manuscripts(results)

    async def resolve_anchor_input(query: str) -> Optional[str]:
        """Resolve a shelfmark or sys_id string to ONE sys_id (the first candidate).

        Kept for the `/joins-lab?shelfmark=` deep link, which loads the first match
        as before. Returns None when
        not found, and ``io_bound_result.INTERRUPTED`` (falsy) when the lookup gave
        no answer -- which is not "not found".
        """
        found = await resolve_anchor_candidates(query)
        if found is io_bound_result.INTERRUPTED:
            return found
        return found[0]['sys_id'] if found else None

    # -----------------------------------------------------------------------
    # Add-as-Join login gate + pending-action replay
    # -----------------------------------------------------------------------

    def _on_add_as_join_click(candidate_sys_id: str, candidate_shelfmark: str) -> None:
        """Handle "Add as Join" click on a candidate card/row.

        Logged-in: show confirm dialog → create_fragment_join (no status kwarg) off-loop
          → force-refresh known-joins so proposed join appears immediately.
        Anonymous: persist pending descriptor to safe_storage and open login dialog (H4).
          After login, the page reloads and _bootstrap_anchor replays the pending action.
        """
        anchor_sys_id = _anchor_state.get('sys_id') or ''
        anchor_shelfmark = _anchor_state.get('shelfmark') or ''

        if not GlobalAuthState.is_logged_in():
            # H4: page reloads on successful login — must persist before opening dialog.
            # R2-M2: include schema_version + created_at + expected_anchor_sys_id.
            descriptor = {
                'schema_version': 1,
                'action': 'add_as_join',
                'created_at': datetime.now(tz=timezone.utc).isoformat(),
                'expected_anchor_sys_id': anchor_sys_id,
                'anchor_sys_id': anchor_sys_id,
                'anchor_shelfmark': anchor_shelfmark,
                'candidate_sys_id': candidate_sys_id,
                'candidate_shelfmark': candidate_shelfmark,
            }
            safe_user_set('joins_lab_pending', descriptor)
            create_login_dialog().open()
            return

        # Logged-in: show confirm dialog
        user = GlobalAuthState.get_user()
        user_id = user['id'] if user else None
        if not user_id:
            return

        confirm_body = tr(
            'This records a scholarly claim that {a} and {b} physically join. '
            'It will be immediately visible to all users.'
        ).replace('{a}', anchor_shelfmark or anchor_sys_id).replace(
            '{b}', candidate_shelfmark or candidate_sys_id
        )

        with ui.dialog() as confirm_dialog, ui.card().classes('p-4 gap-3').style(
            'background: var(--bg-card); color: var(--text-primary);'
        ):
            ui.label(tr('Add as Join')).classes('text-base font-semibold')
            ui.label(confirm_body).classes('text-sm').style(
                'color: var(--text-secondary); max-width: 360px;'
            )

            # Match the "regular" join dialog (joins_panel.py) —
            # offer a relationship/join-type radio + a free-text notes box, and pass
            # both to create_fragment_join.  The radio VALUE maps to join_type
            # ('' → 'uncertain', else the option key); notes are passed verbatim.
            ui.label(tr('Relationship (optional)')).classes('text-sm font-medium').style(
                'color: var(--text-secondary);'
            )
            relationship_select = ui.radio(
                {
                    '': tr('Not sure / just related'),
                    'physical_join': tr('Physical join'),
                    'same_composition': tr('Same composition'),
                },
                value='',
            ).props('dense')

            notes_input = ui.textarea(
                label=tr('Notes (optional)'),
                placeholder=tr('Add notes about this join...'),
            ).classes('w-full').props('outlined rows=2')

            with ui.row().classes('gap-2 justify-end'):
                ui.button(tr('Cancel'), on_click=confirm_dialog.close).props('flat')

                async def _do_add_join(
                    _uid=user_id, _asid=anchor_sys_id, _asm=anchor_shelfmark,
                    _csid=candidate_sys_id, _csm=candidate_shelfmark
                ) -> None:
                    """Off-loop Supabase write; force-refresh known-joins on success."""
                    try:
                        # Read join-type + notes BEFORE closing the
                        # dialog (the elements are torn down on close).
                        _join_type = relationship_select.value or 'uncertain'
                        _notes = (notes_input.value or '').strip()
                        confirm_dialog.close()

                        def _run_create(_jt=_join_type, _nt=_notes):
                            return create_fragment_join(
                                user_id=_uid,
                                fragment_a_sys_id=_asid,
                                fragment_a_shelfmark=_asm,
                                fragment_b_sys_id=_csid,
                                fragment_b_shelfmark=_csm,
                                join_type=_jt,
                                notes=_nt,
                                # NO status kwarg — stays 'proposed'
                            )

                        # Authenticated write — MUST run on the event loop, NOT
                        # via run.io_bound: app.storage.user auth context is
                        # contextvar-scoped and does not reach thread-pool
                        # workers, so an off-loop write hits RLS as the anon
                        # client and is denied.
                        result = _run_create()
                        if result.get('success'):
                            # Force-refresh so proposed join shows immediately
                            await _load_known_joins(
                                _asid, _asm,
                                anchor_gen=_anchor_generation['value'],
                                force_refresh=True,
                            )
                            ui.notify(tr('Add as Join'), type='positive', timeout=3000)
                        else:
                            err = result.get('error', '')
                            ui.notify(
                                tr('Could not add join. Check your connection.'),
                                type='negative', timeout=8000,
                            )
                            logger.warning('create_fragment_join error: %s', err)
                    except RuntimeError:
                        return  # client/tab deleted mid-fetch

                ui.button(tr('Add as Join'), on_click=_do_add_join).props('color=primary unelevated')

        confirm_dialog.open()

    # -----------------------------------------------------------------------
    # Remove-my-join — self-scoped delete on own joins only
    # -----------------------------------------------------------------------

    def _on_remove_join_click(join_id: int) -> None:
        """Handle remove-join click on own join row.

        Opens confirm dialog → delete_fragment_join off-loop → force-refresh
        known-joins to remove the row. RLS enforces self-scope on the server.
        """
        anchor_sys_id = _anchor_state.get('sys_id') or ''
        anchor_shelfmark = _anchor_state.get('shelfmark') or ''

        with ui.dialog() as remove_dialog, ui.card().classes('p-4 gap-3').style(
            'background: var(--bg-card); color: var(--text-primary);'
        ):
            ui.label(tr('Remove Join')).classes('text-base font-semibold')
            body_text = tr(
                'Remove the join between {a} and {b}? This cannot be undone.'
            ).replace('{a}', anchor_shelfmark or anchor_sys_id).replace('{b}', '…')
            ui.label(body_text).classes('text-sm').style(
                'color: var(--text-secondary); max-width: 360px;'
            )
            with ui.row().classes('gap-2 justify-end'):
                ui.button(tr('Cancel'), on_click=remove_dialog.close).props('flat')

                async def _do_remove(
                    _jid=join_id, _asid=anchor_sys_id, _asm=anchor_shelfmark
                ) -> None:
                    """Off-loop Supabase delete; force-refresh known-joins on success."""
                    try:
                        remove_dialog.close()

                        def _run_delete():
                            return delete_fragment_join(_jid)

                        # Authenticated delete — on the event loop, NOT
                        # run.io_bound (off-loop loses the user's auth context;
                        # RLS would deny as anon). .
                        result = _run_delete()
                        if result.get('success'):
                            # Force-refresh so the removed join disappears immediately
                            await _load_known_joins(
                                _asid, _asm,
                                anchor_gen=_anchor_generation['value'],
                                force_refresh=True,
                            )
                        else:
                            err = result.get('error', '')
                            if result.get('no_rows'):
                                # RLS let nothing change: not a connection problem.
                                msg = tr('Nothing was changed. You may not have permission.')
                            else:
                                msg = tr('Could not remove join. Check your connection.')
                            ui.notify(msg, type='negative', timeout=8000)
                            logger.warning('delete_fragment_join error: %s', err)
                    except RuntimeError:
                        return  # client/tab deleted mid-fetch

                ui.button(tr('Remove'), on_click=_do_remove).props('color=negative unelevated')

        remove_dialog.open()

    # -----------------------------------------------------------------------
    # Bulk Add-to-Puzzle — anchor + selected candidates
    # -----------------------------------------------------------------------

    def _on_add_to_puzzle_click() -> None:
        """Handle "Add to Puzzle" click in the bulk action bar (TABLE view, ≥1 selected).

        R2-H2: the bulk bar appears only on ≥1 table selection, so ``_selected``
        is always non-empty here.  The anchor is ALWAYS included as fragments[0]
        IN ADDITION to the selected candidates.

        Builds a ``puzzle_staging`` payload (schema_version=1, capped at
        anchor + 20 candidates), writes it via ``safe_user_set`` (the
        chokepoint — never raw app.storage.user), then navigates to /puzzle.
        The puzzle page pops + validates the key one-shot on load and
        schedules deferred sequential adds via auto_add_bulk.
        """
        anchor_sys_id = _anchor_state.get('sys_id') or ''
        if not anchor_sys_id:
            ui.notify(tr('No anchor loaded'), type='warning', timeout=3000)
            return

        selected_list = list(_selected)
        MAX_CANDIDATES = 20

        if len(selected_list) > MAX_CANDIDATES:
            ui.notify(
                tr('Only the first 20 selected candidates will be added to the Puzzle.'),
                type='info', timeout=5000,
            )

        capped = selected_list[:MAX_CANDIDATES]
        fragments = [anchor_sys_id] + capped

        safe_user_set('puzzle_staging', {
            'schema_version': 1,
            'fragments': fragments,
            'source': 'joins_lab',
            'created_at': datetime.now(tz=timezone.utc).isoformat(),
        })
        ui.navigate.to('/puzzle')

    def _on_comment_or_ask() -> None:
        """A comment on the fragment, or a question about it with the fragments marked as fitting."""
        from web.components.comment_dialog import create_comment_dialog
        from web.pages.community_parts import describe
        anchor_sys_id = _anchor_state.get('sys_id') or ''
        if not anchor_sys_id:
            return
        fitting = [sid for sid, verdict in _triage.items() if verdict == 'yes']
        create_comment_dialog(
            anchor_sys_id, _anchor_state.get('page'), _anchor_state.get('shelfmark') or anchor_sys_id,
            others=[(sid, describe(sid)[0] or sid) for sid in fitting]).open()

    def _on_add_candidate_to_puzzle_click(candidate_sys_id: str) -> None:
        """Stage ANCHOR + this ONE candidate into the puzzle.

        Per-card / Compare-header action (acts on a single candidate, not the
        selection set).  Mirrors the bulk handler but the fragments payload is
        exactly ``[anchor, candidate]``.  Writes a ``puzzle_staging`` descriptor
        via ``safe_user_set`` (the chokepoint) and navigates to /puzzle, which
        pops + validates the key one-shot on load and adds the fragments.
        """
        anchor_sys_id = _anchor_state.get('sys_id') or ''
        if not anchor_sys_id:
            ui.notify(tr('No anchor loaded'), type='warning', timeout=3000)
            return
        if not candidate_sys_id:
            return

        fragments = [anchor_sys_id, candidate_sys_id]
        safe_user_set('puzzle_staging', {
            'schema_version': 1,
            'fragments': fragments,
            'source': 'joins_lab',
            'created_at': datetime.now(tz=timezone.utc).isoformat(),
        })
        ui.navigate.to('/puzzle')

    # -----------------------------------------------------------------------
    # Add-to-List — login-gated cloud write (selection-scoped)
    # -----------------------------------------------------------------------

    def _on_add_to_list_click() -> None:
        """Handle "Add to List" click in the bulk action bar (TABLE view, ≥1 selected).

        Login-gated: anonymous users get the standard login dialog (no pending-replay
        for Add-to-List per the plan — the user re-clicks after sign-in since the
        action is selection-dependent and a page reload clears the selection anyway).
        Logged-in: opens a single-level list-picker sub-dialog; on list pick all
        selected candidates are written via add_list_item off-loop.

        The whole coroutine body is wrapped in ``except RuntimeError``
        so a client teardown at any point does not propagate out of the task.
        """
        if not GlobalAuthState.is_logged_in():
            # Not logged in: show login gate (no pending replay — user re-clicks)
            with ui.dialog().props('persistent') as login_dlg:
                with ui.card().classes('gap-4 p-4'):
                    ui.label(tr('Sign in to add candidates to a list')).classes(
                        'text-base font-semibold'
                    )
                    with ui.row().classes('gap-2 justify-end'):
                        ui.button(tr('Cancel'), on_click=login_dlg.close).props('flat')
                        ui.button(
                            tr('Sign in'),
                            on_click=lambda: (login_dlg.close(), create_login_dialog().open()),
                        ).props('color=primary unelevated')
            login_dlg.open()
            return

        # Logged in — open list-picker sub-dialog
        selected_list = list(_selected)
        if not selected_list:
            ui.notify(tr('No candidates selected'), type='warning', timeout=3000)
            return

        def _open_list_picker() -> None:
            """Open the list-picker sub-dialog and handle list selection.

            SYNCHRONOUS + called directly (NOT via asyncio.ensure_future): the
            authenticated fetches now run on the event loop, so there is no await
            before the dialog is built. Building the dialog inside the live click
            handler's slot context (like confirm_dialog / remove_dialog above) is
            what makes it actually mount and open — an ensure_future task runs on a
            later tick after the slot context is gone, so its dialog mounts nowhere
            and .open() silently no-ops (the picker hit exactly this).
            """
            try:
                user = GlobalAuthState.get_user()
                if not user:
                    return
                user_id = user['id']

                # Fetch lists + counts ON THE EVENT LOOP. Authenticated Supabase
                # reads MUST NOT run via run.io_bound: app.storage.user is
                # contextvar-scoped and does not propagate to the thread-pool
                # worker, so get_user_client() would fall back to the anon client
                # and RLS would return 0 rows ("no lists found"). counts are
                # best-effort (the get_list_item_counts_for_user RPC may be
                # denied -> Postgres 42501). .
                user_lists = get_user_lists(user_id)
                try:
                    counts = get_list_item_counts()
                except Exception as _counts_err:
                    logger.warning(
                        "Add-to-list picker: item counts unavailable: %s",
                        _counts_err,
                    )
                    counts = {}
                if counts is None:
                    counts = {}

                # W3: overlay the recent system list's real count (recent_items),
                # since the batched RPC never counts it (its items aren't in
                # list_items) and it would otherwise read "(0)".
                for _lst in user_lists:
                    if _is_recent_system_list(_lst):
                        try:
                            counts[_lst.get('id')] = len(get_recent_items(user_id))
                        except Exception as _rc_err:
                            logger.warning(
                                "Add-to-list picker: recent count unavailable: %s",
                                _rc_err,
                            )
                        break

                # NOT persistent: Esc / click-outside should dismiss the picker
                # cleanly. A persistent dialog only "shakes" (flickers) on Esc.
                with ui.dialog() as picker_dlg:
                    with ui.card().classes('gap-2 p-4').style('min-width:320px'):
                        ui.label(
                            tr('Add N candidates to list:').replace('N', str(len(selected_list)))
                        ).classes('text-base font-semibold')

                        picker_status = ui.label('').classes('text-sm').style(
                            'color:var(--error); display:none;'
                        )

                        if not user_lists:
                            ui.label(tr('No lists found. Create a list first.')).classes(
                                'text-sm'
                            ).style('color:var(--text-muted);')
                        else:
                            for lst in user_lists:
                                list_id = lst.get('id')
                                # W4: localize app-managed names (system + default).
                                list_name = localize_list_name(lst)
                                item_count = counts.get(list_id, 0) if list_id else 0

                                async def _pick_list(
                                    _lid=list_id, _lname=list_name, _dlg=picker_dlg,
                                    _status=picker_status,
                                ) -> None:
                                    """Dispatch add_list_item for each selected candidate."""
                                    try:
                                        errors = []
                                        for c in _filtered_candidates:
                                            if c.sys_id not in selected_list:
                                                continue
                                            # Authenticated write — on the event
                                            # loop, NOT run.io_bound (off-loop ->
                                            # anon -> RLS denies). .
                                            result = add_list_item(
                                                _lid,
                                                c.sys_id,
                                                shelfmark=getattr(c, 'shelfmark', None),
                                                title=getattr(c, 'title', None),
                                            )
                                            if isinstance(result, dict) and result.get('error'):
                                                errors.append(result['error'])

                                        if errors:
                                            _status.set_text(tr('Could not add to list. Check your connection.'))
                                            _status.style('display:block;')
                                        else:
                                            _dlg.close()
                                            ui.notify(
                                                tr('{N} candidates added to "{list_name}"').replace(
                                                    '{N}', str(len(selected_list))
                                                ).replace('{list_name}', _lname),
                                                type='positive',
                                                timeout=4000,
                                            )
                                    except RuntimeError:
                                        return

                                with ui.row().classes(
                                    'w-full items-center justify-between gap-2 cursor-pointer'
                                ).style(
                                    'padding:8px 0; border-bottom:1px solid var(--border-light);'
                                ).on('click', lambda lst_pick=_pick_list: lst_pick()):
                                    ui.label(list_name).classes('text-sm font-semibold')
                                    ui.label(f'({item_count})').classes('text-xs').style(
                                        'color:var(--text-muted);'
                                    )

                        with ui.row().classes('gap-2 justify-end mt-2'):
                            ui.button(tr('Cancel'), on_click=picker_dlg.close).props('flat')

                picker_dlg.open()

            except RuntimeError:
                return

        _open_list_picker()

    # -----------------------------------------------------------------------
    # Export — flat CSV/XLSX with off-loop batched text fetch
    # -----------------------------------------------------------------------

    async def _export_candidates(fmt: str) -> None:
        """Export the FULL filtered/sorted candidate set (≤500) as CSV or XLSX.

        R2-H2: Export operates on ``_filtered_candidates`` (the full current filtered
        set), NOT on ``_selected`` (the table selection).  This is a PERSISTENT action
        available in both Grid and Table view regardless of selection state.

        Off-loop discipline: transcription text is fetched via
        ``run.io_bound(fetch_text_batch, batch)`` (never a blocking loop on the event
        loop).  A cancel flag is checked between batches so the user can abort.

        The whole body is wrapped in ``except RuntimeError: return``
        so a client teardown at any point does not crash the server.
        """
        try:
            # Snapshot the filtered set (not _selected) at click time
            candidates_snapshot = list(_filtered_candidates)
            if not candidates_snapshot:
                ui.notify(tr('No candidates to export'), type='info', timeout=3000)
                return

            # Cap at 500 (_EXPORT_CANDIDATE_CAP)
            show_cap_notice = len(candidates_snapshot) > _EXPORT_CANDIDATE_CAP
            candidates_snapshot = candidates_snapshot[:_EXPORT_CANDIDATE_CAP]
            total = len(candidates_snapshot)

            if show_cap_notice:
                ui.notify(tr('Exporting the first 500 candidates.'), type='info', timeout=5000)

            # Reset cancel flag
            _export_cancel_ref['value'] = False

            # Build the progress card
            progress_el = _export_progress_ref.get('el')
            progress_card = None
            progress_bar = None
            progress_label = None

            if progress_el is not None:
                progress_el.clear()
                progress_el.set_visibility(True)
                with progress_el:
                    with ui.card().classes('w-full p-3 gap-2') as progress_card:
                        with ui.row().classes('items-center gap-2 w-full'):
                            ui.spinner(size='sm').style('color:var(--primary-700);')
                            progress_label = ui.label(
                                tr('Preparing export…') + ' 0 / ' + str(total) + ' ' + tr('results fetched')
                            ).classes('text-sm flex-1')
                            ui.button(
                                tr('Cancel'),
                                on_click=lambda: _export_cancel_ref.update({'value': True}),
                            ).props('flat dense')
                        progress_bar = ui.linear_progress(value=0.0).props('color=primary')

            # Fetch text in batches off-loop.
            # Each iteration creates a fresh fetch_export_text_batch closure that
            # captures the current `batch` list. The closure is passed DIRECTLY to
            # run.io_bound so the AST guard (test_joins_lab_off_loop.py) sees:
            #   run.io_bound(fetch_export_text_batch, ...)
            # and confirms the sync function is dispatched off the event loop.
            texts: dict = {}  # sys_id → str | None
            fetched = 0

            def fetch_export_text_batch(batch_items):
                """Sync I/O closure: fetch get_browse_page text for a batch of candidates.

                Passed directly to run.io_bound — never called on the event loop.
                Returns dict[sys_id → capped_text_str].
                """
                results = {}
                for cand in batch_items:
                    try:
                        page_data = executor.get_browse_page(
                            cand.sys_id,
                            p_num=cand.page,  # None → first text page (A1 assumption)
                        )
                        if page_data and isinstance(page_data, dict):
                            text = page_data.get('text') or ''
                            results[cand.sys_id] = text[:_EXPORT_TEXT_CAP]
                        else:
                            results[cand.sys_id] = ''
                    except Exception:
                        results[cand.sys_id] = ''
                return results

            try:
                for batch_start in range(0, total, _EXPORT_BATCH_SIZE):
                    if _export_cancel_ref['value']:
                        break
                    batch = candidates_snapshot[batch_start:batch_start + _EXPORT_BATCH_SIZE]
                    batch_texts = await run.io_bound(fetch_export_text_batch, batch)
                    texts.update(batch_texts)
                    fetched += len(batch)

                    # Update progress UI
                    if progress_bar is not None:
                        progress_bar.set_value(fetched / total)
                    if progress_label is not None:
                        progress_label.set_text(
                            tr('Preparing export…') + f' {fetched} / {total} ' + tr('results fetched')
                        )

            except RuntimeError:
                # Client disconnected mid-fetch
                return
            except Exception as exc:
                logger.error('Export text fetch failed: %s', exc)
                # Show error in the progress card area
                if progress_el is not None:
                    progress_el.clear()
                    with progress_el:
                        with ui.card().classes('w-full p-3 gap-2'):
                            with ui.row().classes('items-center gap-2'):
                                ui.label(tr('Export failed. Check your connection and try again.')).classes(
                                    'text-sm flex-1'
                                ).style('color:var(--error);')
                                ui.button(
                                    tr('Retry'),
                                    # The coroutine itself, not ensure_future: see _on_export_csv.
                                    on_click=lambda: _export_candidates(fmt),
                                ).props('flat dense')
                                ui.button(
                                    tr('Cancel'),
                                    on_click=lambda: (
                                        progress_el.clear(),
                                        progress_el.set_visibility(False),
                                    ),
                                ).props('flat dense')
                return

            if _export_cancel_ref['value']:
                # User cancelled — hide progress card, no download
                if progress_el is not None:
                    progress_el.clear()
                    progress_el.set_visibility(False)
                return

            # Build the flat export (10 columns per UI-SPEC §7)
            headers = [
                tr('Shelfmark'), tr('Library'), tr('Title'), tr('Triage'), tr('Score'),
                tr('Material'), tr('Dimensions'), tr('Page'),
                tr('Transcription (page)'), tr('Image URL'),
            ]

            def _triage_display(sys_id: str) -> str:
                verdict = _triage.get(sys_id)
                if verdict == 'yes':
                    return 'Y'
                if verdict == 'maybe':
                    return '?'
                if verdict == 'no':
                    return 'N'
                return '—'

            def _build_rows() -> list:
                rows = []
                for c in candidates_snapshot:
                    enrich = _enrichment.get(c.sys_id, {})
                    w = enrich.get('width_cm')
                    h = enrich.get('height_cm')
                    dims = f'{w:.1f}×{h:.1f}cm' if (w and h) else ''
                    library_code = getattr(c, 'library_code', '') or getattr(c, 'library', '') or ''
                    img_url = build_image_url_for_row(c.sys_id, library_code=library_code, img_page=c.page)
                    rows.append([
                        getattr(c, 'shelfmark', '') or '',
                        library_code,
                        getattr(c, 'title', '') or '',
                        _triage_display(c.sys_id),
                        f'{(getattr(c, "score", 0.0) or 0.0):.2f}',
                        enrich.get('material') or '',
                        dims,
                        str(c.page) if c.page is not None else '',
                        texts.get(c.sys_id) or '',
                        img_url,
                    ])
                return rows

            data_rows = _build_rows()

            # Produce the download bytes
            filename_base = f'joins_lab_candidates_{datetime.now().strftime("%Y%m%d_%H%M%S")}'

            if fmt == 'csv':
                content = _candidates_csv(headers, data_rows)
                filename = filename_base + '.csv'
                media_type = 'text/csv'
            else:
                content = _candidates_xlsx(headers, data_rows)
                filename = filename_base + '.xlsx'
                media_type = 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'

            # Hide the progress card before triggering download
            if progress_el is not None:
                progress_el.clear()
                progress_el.set_visibility(False)

            # Trigger the file download (NiceGUI download pattern)
            ui.download(content, filename=filename, media_type=media_type)

        except RuntimeError:
            # Client teardown at any point — swallow silently
            return
        except Exception as exc:
            # Any OTHER failure must NOT vanish as an unretrieved task exception
            # (which is what made a broken export look like "nothing happens").
            # Surface it so the user — and the logs — see the failure.
            logger.exception('Joins Lab export failed: %s', exc)
            try:
                ui.notify(
                    tr('Export failed. Check your connection and try again.'),
                    type='negative', timeout=6000,
                )
            except Exception:
                pass
            return

    # Wire _on_export_click into the toolbar button's menu items (late-bind)
    _export_ref['fn'] = _export_candidates

    async def _load_known_joins(
        sys_id: str, shelfmark: str, pgpid: Optional[int] = None,
        anchor_gen: int = 0, force_refresh: bool = False
    ) -> None:
        """Fetch all community joins (proposed + confirmed) for the anchor; render
        in known_joins_container.

        Override: uses confirmed_only=False so both proposed
        and confirmed community joins appear in the Lab (parity with /browse).
        Pass force_refresh=True after an insert/delete so the new join appears
        immediately (bypasses the ~30s cache).

        The fetch is I/O-bound (Supabase + SQLite) so it MUST be dispatched
        via run.io_bound.

        MED (CR): this is fire-and-forget; ``anchor_gen`` is the anchor generation
        captured at dispatch. Every UI mutation below is guarded so a slow fetch for
        a PRIOR anchor cannot clear/render under a newer one.

        Re-anchor callback: calls load_anchor (does NOT reset builder state).
        Open-in-browse callback: navigates to /browse?shelfmark=... (same tab).

        The WHOLE coroutine body is wrapped in ``try/except
        RuntimeError`` so a client-deleted teardown at ANY point (including the PRE-await
        spinner clear/render at the top of this function) does not propagate out of the
        task.  M4 requires the ``try`` to open BEFORE the first UI mutation — the spinner
        clear at ``known_joins_container.clear()`` below runs before the first ``await``
        and can raise RuntimeError if the tab was torn down before this task ran.
        """
        try:
            if anchor_gen != _anchor_generation['value']:
                return
            known_joins_container.clear()
            with known_joins_container:
                ui.spinner(size='sm').style('color: var(--text-muted);')

            try:
                data = await run.io_bound(
                    fetch_connected_fragments,
                    shelfmark=shelfmark,
                    document_id=sys_id,
                    pgpid=pgpid,
                    confirmed_only=False,  # Show proposed + confirmed
                    force_refresh=force_refresh,
                )
                members = [d.get('document_id') for d in (data or {}).get('fragment_details') or []]

                def _their_libraries() -> dict:     # which library's images each one's come from
                    return {sid: executor.get_library_for_id(sid) or '' for sid in members if sid}
                libraries = await run.io_bound(_their_libraries) or {}
            except Exception:
                if anchor_gen != _anchor_generation['value']:
                    return
                known_joins_container.clear()
                with known_joins_container:
                    ui.label(tr('Could not load joins. Check your connection.')).classes(
                        'text-xs'
                    ).style('color: var(--text-muted);')
                return

            # A newer anchor superseded this fetch while it was in flight — discard.
            if anchor_gen != _anchor_generation['value']:
                return
            if data is None:
                # Cancelled or app stopping: no answer -- say so, as for a failed fetch.
                known_joins_container.clear()
                with known_joins_container:
                    ui.label(tr('Could not load joins. Check your connection.')).classes(
                        'text-xs'
                    ).style('color: var(--text-muted);')
                return

            def _on_reanchor(member_sys_id: str, member_shelfmark: str) -> None:
                """Re-anchor to a known-join member (does NOT clear builder state)."""
                asyncio.ensure_future(load_anchor(member_sys_id, show_restored_toast=False))

            # Get current user_id for own-join detection.
            # None when anonymous — no remove button rendered.
            _user = GlobalAuthState.get_user() if GlobalAuthState.is_logged_in() else None
            _current_uid = _user['id'] if _user else None

            def _on_compare_join(member_sys_id: str, member_shelfmark: str) -> None:
                known = Candidate(sys_id=member_sys_id, page=None, uid=f'{member_sys_id}|known',
                                  shelfmark=member_shelfmark)
                _open_compare(known, among=[known])

            def _read_joins_again() -> None:       # the form calls it plainly, awaiting nothing
                asyncio.ensure_future(
                    _load_known_joins(sys_id, shelfmark, pgpid, anchor_gen=anchor_gen, force_refresh=True))

            def _on_add_join() -> None:
                show_add_join_form(shelfmark or sys_id, sys_id, on_refresh=_read_joins_again)

            known_joins_container.clear()
            with known_joins_container:
                panel.set_joins_count(render_known_joins_group(
                    data,
                    current_shelfmark=shelfmark,
                    current_sys_id=sys_id,
                    on_reanchor=_on_reanchor,
                    on_remove_join=_on_remove_join_click,
                    current_user_id=_current_uid,
                    on_compare=_on_compare_join,
                    on_add_to_puzzle=_on_add_candidate_to_puzzle_click,
                    on_add_join=_on_add_join,
                    thumbnail=lambda sid, name: build_thumbnail_url(
                        sid, None, name, libraries.get(sid, '')),
                ))
        except RuntimeError:
            return  # client/tab deleted mid-fetch — benign teardown

    async def load_anchor(
        sys_id: str,
        fl_id: Optional[str] = None,
        page: Optional[int] = None,
        volume_ie: Optional[str] = None,
        show_restored_toast: bool = False,
    ) -> None:
        """Set sys_id as the current anchor, swap UI, and persist.

        Instantiates AnchorViewer inside anchor_viewer_container, awaits
        update_content() (it is async — new-HIGH; resolves the rich BrowsePage
        via service.get_browse_page() + resolve_external_images() off-loop).

        AnchorViewer resolves its own rich BrowsePage via
        service.get_browse_page() — do NOT pass executor or image data here.

        After building the AnchorViewer, fetches and renders the
        confirmed-only known-joins group (via _load_known_joins).
        """
        # Defensive guard — never re-anchor to an empty sys_id. A
        # community known-join member that could not be resolved to a sys_id
        # would otherwise set _anchor_state['sys_id']='', build an
        # AnchorViewer(sys_id=''), and persist write_anchor('') — corrupting the
        # stored anchor. The known-joins pin is also hidden in that case
        # (known_joins_group._render_member_row), so this is belt-and-braces.
        if not sys_id:
            return
        # What a tour's page opens by itself is not the reader's, also if they act while it opens.
        of_tour = _anchor_state['of_tour'] = is_tours_load()
        # An anchor swap supersedes any search in flight for the old
        # anchor (the candidate grid is cleared below; without this a slow prior
        # search could repopulate it under the new anchor).
        _cancel_current_search()
        # MED (CR): new anchor generation — supersedes any in-flight known-joins
        # fetch for the previous anchor (see _load_known_joins guard).
        _anchor_generation['value'] += 1
        _my_anchor_gen = _anchor_generation['value']
        _anchor_state['sys_id'] = sys_id
        _anchor_state['fl_id'] = fl_id
        _anchor_state['volume_ie'] = volume_ie
        # A1: the page and (below) the shelfmark, so Compare can pass the REAL folio and
        # shelfmark to the anchor pane (not hardcoded 1/''). None: the first page.
        _anchor_state['page'] = page

        # Swap empty state → anchor + builder
        empty_state.set_visibility(False)
        builder_area.set_visibility(True)

        # On every anchor swap (including the known-joins re-anchor pin),
        # clear the candidates of the PREVIOUS anchor. The built search's TYPED lines
        # stay; the missing words go, since they stood at the other fragment's tear.
        candidates_container.clear()
        search_status.style('display: none;')

        # Triage resets on re-anchor; VS invalidates
        _triage.clear()
        _link_marks.clear()   # a shared link's marks belong to the screen it opened
        _compare_open['key'] = None   # a new anchor: no Compare pair in the URL
        _raw_text_candidates.clear()  # G2: clear RAW baseline on re-anchor
        # Bump prefetch generation + clear stale cache on re-anchor.
        # Any in-flight _prefetch_one coroutines will see the new generation
        # and discard their results without writing to _prefetch_cache.
        _prefetch_anchor_gen['value'] += 1
        _prefetch_cache.clear()
        _prefetch_running.clear()
        _all_candidates.clear()
        _filtered_candidates.clear()
        _enrichment.clear()
        _enrichment_ready['value'] = False
        _catalogue_failed['value'] = False
        _enrich_gen['value'] += 1   # a batch for the old anchor lands nowhere
        _current_page['value'] = 0

        # VS invalidate on re-anchor — the look-alikes are counted for the NEW anchor
        # while its image loads, and the way to search opens once they are.
        _vs_known.clear()
        _vs_candidates.clear()
        _vs_anchor_sid['value'] = None
        _way.update(value=_way['value'] if _way['chosen'] else None, ran=None)
        ways.set_lookalikes(None)
        panel.new_fragment()
        fill.new_fragment()
        _settle_way()
        look_alikes_counted = asyncio.ensure_future(_count_look_alikes(sys_id, _my_anchor_gen))

        first_page = {'value': True}

        def _on_fragment_page(p_num: int) -> None:
            """The viewer has drawn a page: its names and text are the panel's and the form's."""
            if _my_anchor_gen != _anchor_generation['value']:
                return
            panel.show_page(viewer)
            fill.show_page(viewer.folio or p_num, viewer.folios, viewer.page_text)
            _show_options()
            if not first_page['value']:   # the reader turned the page: Compare, links and the session follow
                _anchor_state['page'] = p_num
                _persist_state()
            first_page['value'] = False

        # Build AnchorViewer in the panel's Image tab, its transcription in the Text tab
        anchor_viewer_container.clear()
        with anchor_viewer_container:
            viewer = AnchorViewer(
                sys_id=sys_id,
                fl_id=fl_id,
                p_num=page,
                volume_ie=volume_ie,
                on_page_loaded=_on_fragment_page,
                text_host=panel.text_host,
                suppress_shelfmark_header=True,   # the panel's head names the fragment
                # NO executor= / browse-dict image arg — AnchorViewer
                # self-resolves the rich BrowsePage via service.get_browse_page()
            )
            viewer.set_text_size(panel.text_size())
            # update_content() is async — must be awaited (new-HIGH; I/O runs
            # off the event loop via run.io_bound inside AnchorViewer)
            await viewer.update_content(p_num=page)
        if _my_anchor_gen != _anchor_generation['value']:
            return      # another fragment was chosen while this one opened: the names and the session are its own

        # Persist the anchor — only identity fields, no blobs
        if not of_tour:
            write_anchor(sys_id, anchor_fl_id=fl_id, anchor_volume_ie=volume_ie)

        if show_restored_toast:
            ui.notify(tr('Restored your last anchor'), timeout=4000, type='info')

        # Resolve the shelfmark for known-joins (best-effort)
        # Prefer whatever AnchorViewer may have surfaced; fall back to executor.
        shelfmark: str = ''
        try:
            # get_meta_for_id is blocking I/O — must be called inside run.io_bound.
            # A4 F-A4-guard: use a NAMED sync closure (not lambda) so the AST off-loop
            # guard can verify this call is correctly dispatched via run.io_bound.
            # CORRECT await precedence: await the coroutine FIRST, THEN unpack
            # the (shelfmark, meta) tuple (do NOT write `await run.io_bound(...)[0]`
            # which subscripts the coroutine before awaiting it).
            def run_get_meta_for_anchor():
                return executor.get_meta_for_id(sys_id)
            meta_result = await run.io_bound(run_get_meta_for_anchor)
            shelfmark, _ = meta_result
        except Exception:
            shelfmark = ''
        if _my_anchor_gen != _anchor_generation['value']:
            return

        _anchor_state['shelfmark'] = shelfmark

        # The narrow-screen strip names the anchor; its script copies the image.
        anchor_strip_shelfmark.set_text(shelfmark or sys_id)
        anchor_strip.set_visibility(True)

        # Fire-and-forget the known-joins load (non-blocking for the anchor swap).
        # Pass the captured anchor generation so a slow fetch for THIS anchor is
        # discarded if a newer anchor is loaded before it returns (MED, CR).
        asyncio.ensure_future(_load_known_joins(sys_id, shelfmark, anchor_gen=_my_anchor_gen))

        if _link_replay['active']:
            await look_alikes_counted   # what is being opened may be the look-alikes

        _sync_address_bar()

    # -----------------------------------------------------------------------
    # Look-alikes (visual similarity)
    # -----------------------------------------------------------------------

    async def _count_look_alikes(anchor_sid: str, my_anchor_gen: int) -> None:
        """Say on the first way's card how many fragments look like the anchor, and open
        the anchor's way (_settle_way).

        Off-loop discipline: `get_suggestions` is a METHOD on the service instance (a
        local SQLite read); it runs via run.io_bound. "Not available" (no data file, or
        the read failed) is told apart from a fragment with no look-alikes.
        Generation guard: a count for an anchor since replaced is dropped.
        """
        def run_vs_probe():
            if not _check_vs_service_available():
                return None
            return get_vs_service(thread_safe=True).get_suggestions(anchor_sid, _VS_LIMIT)

        try:
            try:
                found = await run.io_bound(run_vs_probe)
            except Exception:
                logger.info('joins-lab: the look-alikes could not be counted', exc_info=True)
                found = None
            if my_anchor_gen != _anchor_generation['value']:
                return
            _vs_known[:] = _map_vs_suggestions_to_candidates(found or [])
            ways.set_lookalikes(None if found is None else len(_vs_known), available=found is not None)
            _settle_way()
        except RuntimeError:
            return  # client/tab deleted meanwhile

    async def _do_vs_fetch_and_update(anchor_sid: str) -> None:
        """Fetch the look-alikes with their names off-loop, for the first way.

        The WHOLE body is wrapped in ``try/except RuntimeError``
        so a client-deleted teardown (tab closed mid-fetch) does not propagate out.
        """
        try:
            _vs_loading['value'] = anchor_sid
            try:
                vs_cands = await _fetch_vs_candidates(anchor_sid)
            except Exception:
                vs_cands = []

            # Check the anchor hasn't changed while we were fetching
            if _anchor_state.get('sys_id') != anchor_sid:
                return  # stale fetch — discard

            # A4: enrich VS-only candidates with shelfmark/title/library_code off-loop.
            # Also fetch the transcription BEGINNING (first ~200 chars via get_browse_page)
            # so VS-only card snippet is non-blank instead of empty.
            # VS suggestions carry only sys_id/rank/score (page=None, page-agnostic by design
            # — F-A4-api). Resolve metadata via the PAGE-LOCAL executor (F-A4-scope: the
            # executor is a page-local closure; _fetch_vs_candidates is module-level and
            # cannot see it — resolve here inside _do_vs_fetch_and_update which CAN).
            # The I/O runs via run.io_bound (F-A4-guard) naming get_meta_for_id /
            # get_library_for_id / get_browse_page.
            if vs_cands:
                def run_vs_meta_core():
                    import dataclasses
                    _TRANSCRIPTION_PREFIX_LEN = 200  # Show the beginning, not the full text
                    meta_by_sid = {}
                    for c in vs_cands:
                        try:
                            shelfmark_v, title_v = executor.get_meta_for_id(c.sys_id)
                        except Exception:
                            shelfmark_v, title_v = '', ''
                        try:
                            library_code_v = executor.get_library_for_id(c.sys_id)
                        except Exception:
                            library_code_v = ''
                        # Fetch transcription beginning (dict key "text")
                        # get_browse_page returns a DICT (or None) — read via .get()
                        # NOT .text (it's not a BrowsePage object here, just a narrow dict).
                        transcription_prefix = ''
                        try:
                            page_data = executor.get_browse_page(c.sys_id)
                            if page_data:
                                raw_text = page_data.get('text', '') or ''
                                transcription_prefix = raw_text[:_TRANSCRIPTION_PREFIX_LEN]
                        except Exception:
                            pass  # graceful: card stays blank (no crash)
                        meta_by_sid[c.sys_id] = {
                            'shelfmark': shelfmark_v or '',
                            'title': title_v or '',
                            'library_code': library_code_v or '',
                            'full_text': transcription_prefix,
                        }
                    # Apply metadata via dataclasses.replace (Candidate is frozen=True)
                    # page stays None — VS suggestions are page-agnostic (F-A4-api)
                    enriched = []
                    for c in vs_cands:
                        m = meta_by_sid.get(c.sys_id, {})
                        replacements = {}
                        if m.get('shelfmark'):
                            replacements['shelfmark'] = m['shelfmark']
                        if m.get('title'):
                            replacements['title'] = m['title']
                        if m.get('library_code'):
                            replacements['library_code'] = m['library_code']
                        if m.get('full_text'):
                            replacements['full_text'] = m['full_text']
                        enriched.append(dataclasses.replace(c, **replacements) if replacements else c)
                    return enriched

                try:
                    enriched_cands = await run.io_bound(run_vs_meta_core)
                    # None (cancelled or app stopping): keep vs_cands as they are,
                    # as when the enrichment fails -- usable, without metadata.
                    if enriched_cands is not None:
                        vs_cands = enriched_cands
                except Exception:
                    logger.debug('VS metadata enrichment failed', exc_info=True)
                    # vs_cands stays as-is (no metadata, but still usable)

                if _anchor_state.get('sys_id') != anchor_sid:
                    return  # changed while their names were read

            _vs_loading['value'] = None
            _vs_candidates.clear()
            _vs_candidates.extend(vs_cands)
            _vs_anchor_sid['value'] = anchor_sid
            # VS look-alikes changed — refresh the tab snapshot.
            _persist_results_snapshot()

            if _way['value'] == LOOK:
                _show_results()
            _enrich_all()
        except RuntimeError:
            return  # client/tab deleted mid-fetch — benign teardown
        finally:
            if _vs_loading['value'] == anchor_sid:      # another fragment's reading goes on
                _vs_loading['value'] = None

    def _on_only_alike(on: bool) -> None:
        """"Only visual similarity suggestions": narrows a search's results, or not."""
        _vs_on['value'] = on
        _show_results()
        _persist_results_snapshot()

    async def _on_load_btn_click() -> None:
        """Handle the Load Anchor button / Enter key in the smart box."""
        query = anchor_input.value or ''
        if not query.strip():
            return
        error_label.style('display: none;')
        load_btn.props('loading=true disabled=true')
        try:
            candidates = await resolve_anchor_candidates(query)
            if candidates is io_bound_result.INTERRUPTED:
                return  # no answer (cancelled, or the app is stopping): not "not found"
            if len(candidates) > 1:
                # Several records (a catalogue form naming a Mosseri unit and its parts,
                # or an ambiguous shelfmark): ask -- this used to load the first.
                open_shelfmark_picker(page_container, candidates,
                                      lambda item: load_anchor(item['sys_id']), query.strip())
            elif candidates:
                await load_anchor(candidates[0]['sys_id'])
            else:
                error_label.set_text(
                    tr('Fragment not found. Check the shelfmark and try again.')
                )
                error_label.style('display: block;')
        finally:
            load_btn.props(remove='loading disabled')

    def _on_lists_btn_click() -> None:
        """Anonymous users see a login-prompt dialog; logged-in users
        get a two-level drill-down picker (lists → fragments) that loads the chosen
        fragment as the anchor.

        "My lists" routes ONLY to the per-user Supabase lists (login required).
        See the module-level NOTE for the full rationale.

        The two-level picker replaces the old "Go to Lists" placeholder.
        Level 1 = list selection (filterable); Level 2 = fragment selection within
        the chosen list (filterable, back-button preserves Level-1 filter).
        On fragment click: close dialog + call load_anchor(sys_id).

        Off-loop fetches inside fire-and-forget are wrapped in
        ``except RuntimeError: return`` so client-deleted teardowns are benign.
        """
        if not GlobalAuthState.is_logged_in():
            # Anonymous visitor — open the canonical in-page login overlay.
            # Replaced the old custom dialog (which lost Lab state by routing
            # the user away) with create_login_dialog().open() — an in-page overlay.
            create_login_dialog().open()
            return

        # Logged-in path — open the two-level drill-down picker.
        def _open_picker() -> None:
            """Build + open the choose-from-lists picker dialog.

            Level 1: user's lists. Level 2: fragments in the chosen list.
            Fragment click → load_anchor(sys_id) + close dialog.

            Client-context rule: the dialog is built
            SYNCHRONOUSLY here so it mounts in the live NiceGUI client slot, and
            the off-loop lists/counts fetch runs in the async ``_on_show`` handler
            wired via ``picker_dialog.on('show', ...)`` below — NOT in a naked
            background coroutine that awaits BEFORE creating the dialog. Awaiting
            first detaches the slot, so ``ui.dialog()`` mounts nowhere and
            ``.open()`` silently does nothing (this is the compare_modal pattern).

            The async loaders below are wrapped in ``except RuntimeError: return``.
            """
            try:
                user = GlobalAuthState.get_user()
                if not user:
                    return
                user_id = user['id']

                # Picker data populated asynchronously by _on_show (off-loop).
                # counts are BEST-EFFORT (the get_list_item_counts_for_user RPC may
                # be denied -> Postgres 42501); counts_available gates the per-list
                # count badge so we never render a misleading "(0)".
                pdata: dict = {'lists': [], 'counts': {}, 'counts_available': False}

                # --- Build dialog with reactive state ---
                # level_state tracks which level is shown and the chosen list.
                level_state: dict = {
                    'level': 1,
                    'list_id': None,
                    'list_name': '',
                    'list_filter': '',   # Level-1 filter text (preserved on Back)
                    'frag_filter': '',   # Level-2 filter text
                }

                # NOT persistent: Esc / click-outside should dismiss the picker
                # cleanly. A persistent dialog only "shakes" (flickers) on Esc.
                with ui.dialog() as picker_dialog:
                    with ui.card().classes('p-4 gap-2').style(
                        'min-width:360px; max-width:540px; '
                        'max-height:calc(100vh - 128px); overflow-y:auto; '
                        'background:var(--bg-card); color:var(--text-primary);'
                    ):
                        # Dynamic heading label (updated on drill-down / back)
                        heading_label = ui.label(tr('Choose a List')).classes(
                            'text-base font-semibold'
                        )

                        # Filter input (shared; placeholder changes per level)
                        filter_input = ui.input(
                            placeholder=tr('Filter lists…'),
                        ).classes('w-full')

                        # Scrollable list container (Level 1 or Level 2)
                        list_container = ui.column().classes('w-full gap-1')

                        # Bottom row: back + cancel
                        with ui.row().classes('gap-2 justify-end mt-2 w-full'):
                            back_btn = ui.button(
                                tr('Back'),
                                icon='arrow_back',
                                on_click=lambda: None,   # wired below
                            ).props('flat').tooltip(tr('Back to lists'))
                            back_btn.set_visibility(False)
                            ui.button(tr('Cancel'), on_click=picker_dialog.close).props('flat')

                    def _render_level1() -> None:
                        """Render Level-1: list rows filtered by level_state['list_filter']."""
                        filter_val = level_state['list_filter'].lower()
                        list_container.clear()
                        heading_label.set_text(tr('Choose a List'))
                        filter_input.props(f'placeholder="{tr("Filter lists…")}"')
                        back_btn.set_visibility(False)

                        all_lists = pdata['lists']
                        visible = [
                            lst for lst in all_lists
                            if filter_val in (lst.get('name') or '').lower()
                        ] if filter_val else all_lists

                        if not visible:
                            with list_container:
                                ui.label(tr('No lists found.')).classes('text-sm').style(
                                    'color:var(--text-muted);'
                                )
                            return

                        for lst in visible:
                            list_id = lst.get('id')
                            is_recent = _is_recent_system_list(lst)
                            # App-managed list names (system lists like "Recently
                            # Viewed" AND the default "General") are stored verbatim
                            # in the DB — localize at render (W1/W4). User-created
                            # names are never translated.
                            list_name = localize_list_name(lst)
                            item_count = pdata['counts'].get(list_id, 0) if list_id is not None else 0

                            def _make_list_click(lid=list_id, lname=list_name, recent=is_recent):
                                def _on_click() -> None:
                                    level_state['list_id'] = lid
                                    level_state['list_name'] = lname
                                    level_state['is_recent'] = recent
                                    level_state['frag_filter'] = ''
                                    filter_input.value = ''
                                    asyncio.ensure_future(_load_level2(lid, lname, recent))
                                return _on_click

                            with list_container:
                                with ui.row().classes(
                                    'w-full items-center justify-between gap-2 cursor-pointer '
                                    'px-4 py-2 rounded gs-joins-row'
                                ).style(
                                    'border-bottom:1px solid var(--border-light);'
                                ).on('click', _make_list_click()):
                                    ui.label(list_name).classes('text-sm font-semibold flex-1')
                                    with ui.row().classes('items-center gap-1'):
                                        # Show the count badge when the batched
                                        # counts loaded; a "(0)" on every list when
                                        # the RPC is denied is misleading. EXCEPTION
                                        # (W3): the recent list has an authoritative
                                        # count from recent_items overlaid into
                                        # counts, independent of the batched RPC, so
                                        # show it even when counts_available is False.
                                        if pdata['counts_available'] or (
                                            is_recent and pdata.get('recent_count') is not None
                                        ):
                                            ui.label(f'({item_count})').classes(
                                                'text-xs'
                                            ).style('color:var(--text-muted);')
                                        ui.icon('chevron_right').classes('text-base').style(
                                            'color:var(--text-muted);'
                                        )

                    def _enrich_list_items(raw_items: list) -> list:
                        """Resolve shelfmark/title/library_code from sys_id when a
                        list_items row lacks them (they're OPTIONAL at add_list_item
                        time, so items can carry only a sys_id — the picker would
                        otherwise display the raw sys_id). Mirrors the /lists page
                        enrichment via state.meta_mgr (local lookup, safe on-loop).
                        """
                        out = []
                        for it in raw_items or []:
                            sid = it.get('sys_id') or ''
                            sm = it.get('shelfmark') or ''
                            ti = it.get('title') or ''
                            lib = it.get('library_code') or ''
                            if state.meta_mgr and sid and (not sm or not ti or not lib):
                                try:
                                    if not sm or not ti:
                                        shelf_temp, title_temp = state.meta_mgr.get_meta_for_id(sid)
                                        sm = sm or shelf_temp or ''
                                        ti = ti or title_temp or ''
                                    if not lib:
                                        lib = state.meta_mgr.get_library_for_id(sid) or ''
                                except Exception:
                                    pass
                            out.append({
                                'sys_id': sid,
                                'shelfmark': sm or sid,
                                'title': ti,
                                'library_code': lib,
                            })
                        return out

                    async def _load_level2(list_id: int, list_name: str, is_recent: bool = False) -> None:
                        """Fetch fragments for list_id (authed read, on-loop), enrich
                        their display metadata, cache, then render Level 2.

                        The "Recently Viewed" system list reads from recent_items, not
                        list_items (W2) — get_list_items(id) would be empty.

                        Wrapped in ``except RuntimeError: return``.
                        """
                        try:
                            list_container.clear()
                            with list_container:
                                ui.spinner(size='sm').style('color:var(--primary-700);')

                            # authed read: on-loop, not run.io_bound
                            items = (
                                get_recent_items(user_id) if is_recent
                                else get_list_items(list_id)
                            )
                            # Enrich display metadata OFF-loop: meta_mgr lookups are
                            # LOCAL + NON-authenticated (libraries data, no
                            # app.storage.user), and the joins_lab off-loop guard
                            # (F-A4) requires get_meta_for_id/get_library_for_id to
                            # run inside a run.io_bound worker.
                            items = await run.io_bound(_enrich_list_items, items)
                            # Cache enriched items so Level-2 filtering is in-memory
                            # (no Supabase re-fetch per filter keystroke).
                            level_state['items_cache'] = items

                            level_state['level'] = 2
                            heading_label.set_text(f'← {list_name}')
                            filter_input.props(f'placeholder="{tr("Filter fragments…")}"')
                            back_btn.set_visibility(True)
                            level_state['frag_filter'] = ''

                            _render_level2_items(items, list_name)
                        except RuntimeError:
                            return  # client/tab deleted mid-fetch

                    def _render_level2_items(items: list, list_name: str) -> None:
                        """Render Level-2 fragment rows (filtered by level_state['frag_filter'])."""
                        filter_val = level_state['frag_filter'].lower()
                        list_container.clear()

                        if not items:
                            with list_container:
                                ui.label(tr('No fragments in this list.')).classes(
                                    'text-sm'
                                ).style('color:var(--text-muted);')
                            return

                        visible = [
                            it for it in items
                            if filter_val in (it.get('shelfmark') or '').lower()
                               or filter_val in former_of(it.get('sys_id')).lower()
                               or filter_val in (it.get('title') or '').lower()
                        ] if filter_val else items

                        if not visible:
                            with list_container:
                                ui.label(tr('No matches.')).classes('text-sm').style(
                                    'color:var(--text-muted);'
                                )
                            return

                        for item in visible:
                            sys_id = item.get('sys_id') or ''
                            shelfmark = item.get('shelfmark') or sys_id
                            title = item.get('title') or ''
                            library = item.get('library_code') or ''

                            def _make_frag_click(sid=sys_id):
                                async def _on_frag_click() -> None:
                                    try:
                                        picker_dialog.close()
                                        await load_anchor(sid)
                                    except RuntimeError:
                                        return  # client/tab deleted
                                return _on_frag_click

                            with list_container:
                                with ui.row().classes(
                                    'w-full items-center gap-2 cursor-pointer '
                                    'px-4 py-2 rounded gs-joins-row'
                                ).style(
                                    'border-bottom:1px solid var(--border-light); '
                                    'min-height:44px;'
                                ).on('click', lambda fn=_make_frag_click(): fn()):  # the coroutine: NiceGUI runs it in this page
                                    if library:
                                        ui.badge(library).classes(
                                            'text-xs'
                                        ).props('color=primary outline')
                                    with ui.column().classes('flex-1 gap-0'):
                                        ui.label(shelfmark).classes('text-sm font-semibold')
                                        if title:
                                            ui.label(title).classes('text-xs').style(
                                                'color:var(--text-muted); '
                                                'direction:rtl; text-align:right;'
                                            )

                    # Wire Back button
                    def _on_back() -> None:
                        level_state['level'] = 1
                        filter_input.value = level_state['list_filter']
                        _render_level1()

                    back_btn.on('click', _on_back)

                    # Wire filter input
                    def _on_filter_change(e) -> None:
                        val = e.value if hasattr(e, 'value') else (e.args if isinstance(e.args, str) else '')
                        if level_state['level'] == 1:
                            level_state['list_filter'] = val
                            _render_level1()
                        else:
                            level_state['frag_filter'] = val
                            # Re-render level 2 with the current cached items
                            # (trigger a fresh re-render from in-memory state)
                            list_id = level_state.get('list_id')
                            list_name_cur = level_state.get('list_name', '')
                            if list_id is not None:
                                asyncio.ensure_future(_reload_level2_filter(list_id, list_name_cur))

                    async def _reload_level2_filter(list_id: int, list_name: str) -> None:
                        """Re-render Level-2 with the current filter from the cached,
                        already-enriched items (no Supabase re-fetch per keystroke)."""
                        try:
                            items = level_state.get('items_cache') or []
                            _render_level2_items(items, list_name)
                        except RuntimeError:
                            return  # client/tab deleted

                    filter_input.on('update:model-value', _on_filter_change)

                    # Initial loading spinner — replaced once _on_show populates
                    # pdata and calls _render_level1() (avoids a "No lists" flash).
                    with list_container:
                        ui.spinner(size='sm').style('color:var(--primary-700);')

                # Fetch lists+counts off-loop when the dialog mounts in
                # the LIVE client context (via on('show')) — never before the
                # dialog exists. Counts are best-effort (get_list_item_counts()
                # re-raises on a denied RPC), so isolate exceptions and degrade.
                async def _on_show(_evt: object = None) -> None:
                    try:
                        list_container.clear()
                        with list_container:
                            ui.spinner(size='sm').style(
                                'color:var(--primary-700);'
                            )
                        # Authenticated reads run ON THE EVENT LOOP here (this
                        # on('show') handler runs in the live client context).
                        # They must NOT use run.io_bound: app.storage.user is
                        # contextvar-scoped and does not reach thread-pool
                        # workers, so off-loop get_user_client() would fall back
                        # to the anon client and RLS would return 0 rows ("no
                        # lists found").
                        try:
                            user_lists = get_user_lists(user_id)
                        except Exception as _lists_err:
                            # Lists are essential — show a non-fatal notice in-dialog.
                            logger.warning(
                                "Choose-from-lists picker: get_user_lists failed: %s",
                                _lists_err,
                            )
                            list_container.clear()
                            with list_container:
                                ui.label(
                                    tr('Could not load your lists. Please try again.')
                                ).classes('text-sm').style(
                                    'color:var(--text-muted);'
                                )
                            return
                        # counts are best-effort (the get_list_item_counts_for_user
                        # RPC may be denied -> Postgres 42501). The count badge is
                        # hidden (see _render_level1) rather than rendering a
                        # misleading "(0)" on every list.
                        try:
                            counts = get_list_item_counts()
                            counts_available = isinstance(counts, dict)
                            if not counts_available:
                                counts = {}
                        except Exception as _counts_err:
                            logger.warning(
                                "Choose-from-lists picker: item counts unavailable "
                                "(showing lists without counts): %s",
                                _counts_err,
                            )
                            counts = {}
                            counts_available = False
                        # W3: the recent system list is never counted by the
                        # batched RPC (its items live in recent_items, not
                        # list_items), so it would always read "(0)". Overlay its
                        # real count from recent_items, keyed by the row id used in
                        # _render_level1. This is independent of counts_available —
                        # we have an authoritative count for the recent list.
                        recent_count = None
                        for _lst in user_lists:
                            if _is_recent_system_list(_lst):
                                try:
                                    recent_count = len(get_recent_items(user_id))
                                except Exception as _rc_err:
                                    logger.warning(
                                        "Choose-from-lists picker: recent count "
                                        "unavailable: %s", _rc_err,
                                    )
                                else:
                                    counts[_lst.get('id')] = recent_count
                                break
                        pdata['lists'] = user_lists
                        pdata['counts'] = counts
                        pdata['counts_available'] = counts_available
                        pdata['recent_count'] = recent_count
                        _render_level1()
                    except RuntimeError:
                        return  # client/tab deleted mid-fetch

                picker_dialog.on('show', _on_show)
                picker_dialog.open()

            except RuntimeError:
                return  # client/tab deleted before dialog could open

        _open_picker()

    # Wire button handlers
    def _on_change_anchor() -> None:
        """Return to the cold-start picker so the user can load a DIFFERENT anchor.

        Re-shows the empty-state smart box and hides the builder/candidates.
        Does NOT clear the persisted anchor — picking a new one overwrites
        it via load_anchor. Full clear/reset is separate.
        """
        # Cancel any in-flight search before tearing down the builder.
        _cancel_current_search()
        anchor_input.value = ''
        error_label.style('display: none;')
        anchor_viewer_container.clear()
        known_joins_container.clear()
        candidates_container.clear()
        anchor_strip.set_visibility(False)
        _way.update(value=None, chosen=False)   # the next fragment opens at its own first way
        builder_area.set_visibility(False)
        empty_state.set_visibility(True)
        show_recent()

    def _reset_search() -> None:
        """Start over: clear the words of both forms, their options, the results and
        the filters — but KEEP the loaded anchor, its look-alikes and the marks, which
        are about the fragments and not about one search. "Change" switches fragments.
        """
        # Supersede any in-flight search so its results cannot land in
        # the freshly-cleared grid.
        _cancel_current_search()

        # A New Search supersedes any auto-restore — clear the "restoring last
        # session" indicator (it otherwise lingered).
        _ri = _restore_indicator_ref.get('el')
        if _ri is not None:
            _ri.style('display: none;')

        # Both forms back to clean defaults
        fill.clear_words()
        fill_options.restore({})
        simple.reset()
        anchor_builder['reset']()

        # Other side: uncheck + hide + reset combine + clear its builder.
        # Programmatic .value set fires on_value_change (hides the controls via
        # _on_other_side_toggle / updates _other_side['combine']) but NOT the raw
        # .on('update:model-value') handlers — so set explicit state too.
        _other_side['enabled'] = False
        _other_side['combine'] = 'AND'
        other_side_cb.value = False
        combine_select.value = 'AND'
        other_side_controls.set_visibility(False)
        _ob = _other_side.get('builder')
        if _ob is not None:
            _ob['reset']()

        # Responsa options (Variants / flex / bidi). variants_cb.on_value_change
        # fires on programmatic set → resets both builders' variants; flex/bidir use
        # raw .on() so update their state manually.
        variants_cb.value = False
        _global_opts['flex_spacing'] = False
        _global_opts['bidirectional'] = False
        flex_cb.value = False
        bidir_cb.value = False

        # Start over wipes the results — drop the per-tab snapshot
        # (same anchor, so the restore anchor-match guard would NOT catch it) and
        # clear the selection + bulk toolbar.
        clear_results_snapshot()
        _refused['value'] = False
        _raw_text_candidates.clear()
        _way['ran'] = None
        _vs_on['value'] = False
        _filter_state.update(_no_filters())
        _selected.clear()
        _refresh_bulk_toolbar()
        search_status.set_text('')
        search_status.style('display: none;')
        _show_way(_way['value'])
        _persist_state()

    def _on_stop_click() -> None:
        """Stop-with-partials: request cooperative search abort.

        Sets ``_stop_requested['value'] = True`` (checked by the progress_cb
        inside run.io_bound) WITHOUT bumping ``_search_generation``.  Because
        the generation is unchanged, ``_should_apply_results(my_gen,
        _search_generation)`` returns True in ``execute_joins_search`` after the
        await — so the partial results ARE rendered (not discarded).

        The UI immediately transitions to the "Stopping…" affordance so the user
        knows the stop was registered. The actual UI switch back to Find
        happens in execute_joins_search's outer ``finally`` block, which
        fires once the run.io_bound worker thread has been cooperatively aborted.

        NOT called during auto-restore re-run (stop_btn is never shown during
        ``_bootstrap_anchor`` — see execute_joins_search for the guard).
        """
        if not _is_running['value']:
            return  # idempotent — ignore if no search is running
        _stop_requested['value'] = True
        # Transition to "Stopping…" affordance (spinner on stop_btn label)
        stop_btn.set_text(tr('Stopping…'))
        stop_btn.props('loading=true disabled=true')

    load_btn.on('click', _on_load_btn_click)
    new_search_btn.on('click', _reset_search)
    anchor_input.on('keydown.enter', _on_load_btn_click).props('enterkeyhint=go')
    lists_btn.on('click', _on_lists_btn_click)
    stop_btn.on('click', _on_stop_click)

    # -----------------------------------------------------------------------
    # Off-loop search with timeout + cancellation + latest-wins + stale-gen
    # -----------------------------------------------------------------------

    def _take_results(way: str, candidates: list, hits: list, rows: list) -> None:
        """A search's results, the first or all, as the page's own; the marks stay, whatever found them."""
        _way.update(ran=way, hits=hits, fits=fits_of(rows))
        _raw_text_candidates.clear()
        _raw_text_candidates.extend(candidates)

    async def execute_joins_search() -> None:
        """Run the open form's search off the event loop. The form folds into one line, and the
        first results show under it while the rest are read (web/components/joins_live.py).

        Implementation (all three legs):
          1. TIMEOUT: asyncio.wait_for(..., timeout=_SEARCH_TIMEOUT_SECONDS)
          2. CANCELLATION / LATEST-WINS: prev task is cancelled before the new
             one starts; a new click supersedes in-flight search.
          3. STALE-GENERATION: _should_apply_results() discards a cancelled
             run's partial results AFTER the await returns normally (the core
             catches InterruptedError internally and returns partial results,
             not an exception — genizah_core.py:9000/:9071).

        MEDIUM cooperative worker cancel: the per-generation progress_cb raises
        InterruptedError when superseded, aborting the core scan loop early and
        freeing the run.io_bound worker THREAD (not just the asyncio wrapper).

        Addition (cross-side block):
          - Other-side builder drives apply_cross_side via run_cross_side_core
            dispatched via run.io_bound (CI guard; literal function name)
          - _merge_globals_web applied to b_ro inside run_cross_side_core too
        """
        # An early return here (nothing typed, no engine) must not supersede a running
        # search, whose own finally clears the page's loading state: so all that can fail
        # comes before the generation is bumped.

        # Step 1: Validate inputs
        way = _way['value'] if _way['value'] in (FILL, TEXT) else BUILD
        if way == FILL:
            await fill.ready()
        if way == FILL and fill.is_empty():
            ui.notify(tr('Write a word or two that stood at the tear'), type='warning')
            return
        if way == TEXT and simple.is_empty():
            ui.notify(tr('Write a word or a phrase to look for'), type='warning')
            return
        if way == BUILD and anchor_builder['is_empty']():
            ui.notify(tr('Enter at least one search line to run'), type='warning')
            return

        if not state.is_ready():
            ui.notify(tr('Engine not ready.'), type='warning')
            return

        # Flexible spacing and Bidirectional are the lines' own: a plain line then runs as one.
        places, hits, gap = fill.places(), [], 0
        query_str, mode_str, ro, direct_text_position = '', '', None, None
        if way != FILL:
            if way == TEXT:
                misspelt, gap = bool(variants_cb.value), simple.between()
                asked = simple.query(misspelt), simple.place(), {}
                hits = hit_lines(lines_state(simple.state(), misspelt))
            else:
                asked = anchor_builder['build_query'](
                    plain=not (_global_opts['flex_spacing'] or _global_opts['bidirectional'])
                ), anchor_builder['get_text_position'](), _global_opts
                hits = hit_lines({**anchor_builder['get_state'](), **_global_opts})
            try:
                query_str, mode_str, ro, direct_text_position = _built_query(*asked)
            except ValueError as exc:
                ui.notify(tr(str(exc)), type='warning')
                return

        # Step 2: a real search WILL start — NOW supersede any in-flight
        # run (latest-wins). prev.cancel() cancels the asyncio.wait_for wrapper only;
        # the already-running run.io_bound worker thread is aborted cooperatively via
        # the bumped _search_generation making the OLD search's progress_cb raise
        # InterruptedError (see _make_progress_cb).
        # Reset the user Stop flag so a prior Stop cannot bleed into the new search.
        _stop_requested['value'] = False
        _search_generation['value'] += 1
        my_gen = _search_generation['value']
        prev = _current_task['task']
        if prev and not prev.done():
            prev.cancel()

        # Step 4: UI — loading state. The previous search's candidates go now: a filter
        # or a late answer would otherwise draw them again under "Searching...".
        # Swap Find → Stop (user-initiated search; NOT auto-restore path).
        _raw_text_candidates.clear()
        _way['ran'] = None
        _is_running['value'] = True
        search_btn.set_visibility(False)
        stop_btn.set_text(tr('Stop'))
        stop_btn.props(remove='loading disabled')
        stop_btn.set_visibility(True)
        candidates_container.clear()
        search_status.style('display: none;')
        _current_page['value'] = 0
        _fold(True)
        anchor_now = _anchor_state.get('sys_id') or ''

        async def _draw_early(rows: list) -> None:
            """The first results, while the search runs."""
            _take_results(way, dedup_candidates(rows, anchor_now)[0], hits, rows)
            _re_render_candidates_surface()

        live_run = live.start()
        asyncio.ensure_future(live.follow(live_run, _draw_early))

        # A SINGLE outer try/finally wraps BOTH the anchor leg and the
        # cross-side leg so the loading affordance (button + _is_running) is held
        # for the full duration of the search and is restored on every exit path
        # (return / exception). Previously the button was re-enabled in the inner
        # finally after the FIRST await, leaving it clickable for up to
        # _SEARCH_TIMEOUT_SECONDS while the cross-side leg still ran.
        try:
            # Step 5: Build the sync closure (execute_search appears ONLY
            # here, inside the synchronous function that is passed to run.io_bound).
            # CI guard (tests/test_joins_lab_off_loop.py): the LITERAL name
            # "run_search_core" MUST be the first positional arg to run.io_bound.
            # Pass stop_ref so user-clicked Stop raises InterruptedError
            # BEFORE the generation check — partials are applied (not discarded).
            told = {'progress_callback': _make_progress_cb(
                my_gen, _search_generation, stop_ref=_stop_requested,
                tell=lambda now, in_all: live.progress(now, in_all, live_run)),
                'preview_callback': lambda rows: live.found(rows, live_run)}
            words_as, timed_out = fill_options.asked(), False
            alike = [c.sys_id for c in _vs_known]       # they rank low, but may be what is looked for

            def run_search_core():
                if way == FILL:
                    return executor.search_torn_lines(
                        places, exclude_sys_id=anchor_now, also=alike, **words_as, **told)
                return executor.execute_search(
                    query_str,
                    mode=mode_str,
                    gap=gap,
                    responsa_options=ro,
                    text_position=direct_text_position,
                    corpus_scope='genizah',
                    **told,
                )

            # Step 6: TIMEOUT wrap + LATEST-WINS task reference.
            search_coro = run.io_bound(run_search_core)
            _current_task['task'] = asyncio.ensure_future(
                asyncio.wait_for(search_coro, timeout=_SEARCH_TIMEOUT_SECONDS)
            )

            try:
                raw_results = await _current_task['task']
                if raw_results is None:
                    # wait_for hands back what the cancelled coroutine returned, and
                    # run.io_bound swallows the timeout's cancel and returns None: the
                    # time limit (or the app stopping), never an answer. A newer
                    # search owns the status line, so a superseded one stays quiet.
                    if not _should_apply_results(my_gen, _search_generation):
                        return
                    raise asyncio.TimeoutError

            except asyncio.TimeoutError:
                raw_results, timed_out = live.latest(), True
                search_status.set_text(
                    tr('Search timed out. Try fewer or shorter lines.')
                )
                search_status.style('display: block;')
                if not raw_results:
                    return

            except asyncio.CancelledError:
                # The asyncio.wait_for wrapper was cancelled by a newer search click
                # (latest-wins path).  The newer run owns the UI — return quietly.
                return

            except ResponsaQueryRefused as exc:
                # A newer search owns the page: a refusal that lost the race to the
                # cancel stays quiet, as a superseded result does.
                if not _should_apply_results(my_gen, _search_generation):
                    return
                # A query shape the engine does not search yet: say so, never show it
                # as no results (shared/responsa_match.py). The previous search's
                # candidates go: its enrichment, landing later, or a filter change
                # re-renders from them, under this message.
                # So does the saved snapshot, which a back-navigation or a reload
                # would restore under the refused query.
                _refused['value'] = True
                clear_results_snapshot()
                _raw_text_candidates.clear()
                _all_candidates.clear()
                _filtered_candidates.clear()
                _selected.clear()
                _refresh_bulk_toolbar()
                search_status.set_text(tr(str(exc)))
                search_status.style('display: block;')
                return

            except Exception as exc:
                logger.exception('Joins Lab search error: %s', exc)
                search_status.set_text(
                    tr('Search failed. Check your connection and try again.')
                )
                search_status.style('display: block;')
                return

            finally:
                # Clean up the task reference if this is still the current task.
                # (The button/_is_running restore now lives in the OUTER finally so
                # it also covers the cross-side leg.)
                if _current_task['task'] is not None and _current_task['task'].done():
                    _current_task['task'] = None

            # Step 7: STALE-GENERATION discard — the PRIMARY guard for a
            # cooperatively-cancelled run (core returns partial results normally;
            # _should_apply_results is what prevents them reaching the UI).
            if not _should_apply_results(my_gen, _search_generation):
                return

            # A stopped worker hands back nothing: what it had found by then stays.
            if _stop_requested['value'] and not raw_results:
                raw_results = live.latest()

            # Step 8: Dedup anchor results
            anchor_sid = _anchor_state.get('sys_id') or ''
            base_candidates, anchor_matched = dedup_candidates(raw_results, anchor_sid)

            # ---------------------------------------------------------------
            # Cross-side block — if other-side builder is enabled and
            # has content, run apply_cross_side via run_cross_side_core off the
            # event loop (CI guard: literal name "run_cross_side_core" MUST be
            # the first positional arg to run.io_bound).
            # ---------------------------------------------------------------
            final_candidates = base_candidates  # default: no cross-side filtering

            if way == BUILD and _other_side['enabled'] and _other_side['builder'] is not None:
                other_side_sq = _other_side['builder']['build_side_query']()
                if other_side_sq is not None and other_side_sq.rows:
                    # Snapshot inputs that are safe to read on the event loop
                    _combine_mode_snap = _coerce_combine_mode(_other_side['combine'])
                    _other_sq_snap = other_side_sq   # SideQuery is immutable (frozen dataclass)
                    _base_snapshot = list(base_candidates)
                    _global_opts_snap = dict(_global_opts)
                    # Other side's OWN Text Position (independent of the anchor side).
                    # line_start/line_end go directly to execute_search(text_position=);
                    # start/end live in the SideQuery's page_position (set below).
                    _other_tp_snap = _other_side['builder']['get_text_position']()

                    # CI guard (tests/test_joins_lab_off_loop.py): the sync closure
                    # named EXACTLY "run_cross_side_core" MUST be the first positional
                    # arg to run.io_bound.  apply_cross_side is I/O-bound (calls
                    # execute_search internally) and must NOT run on the event loop.
                    # Per the plan, compose + _merge_globals_web both run INSIDE this
                    # closure so the full b_ro lifecycle is off the event loop.
                    def run_cross_side_core():
                        b_query, b_ro, b_page_position = compose(_other_sq_snap)
                        # compose() returns (None, None, None) when all other-side
                        # rows have whitespace-only terms.  _merge_globals_web(None, ...)
                        # would raise TypeError.  Guard: treat as "no other-side query"
                        # and return the base snapshot unchanged.
                        if b_query is None:
                            from shared.joins_lab import MergeResult
                            return MergeResult(
                                candidates=tuple(_base_snapshot),
                                note='b_query empty — all other-side rows were whitespace',
                            )
                        # Re-inject flex_spacing + bidirectional into b_ro
                        # (Pitfall 2 — compose() hardcodes flex/bidir=False on b_ro also)
                        _merge_globals_web(b_ro, _global_opts_snap)
                        # Other-side Text Position: line_start/line_end go direct;
                        # start/end come from compose()'s page_position.
                        b_text_position = (
                            _other_tp_snap
                            if _other_tp_snap in ('line_start', 'line_end')
                            else b_page_position
                        )
                        return apply_cross_side(
                            executor,
                            _base_snapshot,
                            b_query,
                            b_ro,
                            _combine_mode_snap,
                            # Make the query-B scan cooperatively
                            # cancellable when a newer search supersedes this run.
                            # Also pass stop_ref so user-clicked Stop propagates
                            # through the cross-side leg too.
                            progress_callback=_make_progress_cb(
                                my_gen, _search_generation, stop_ref=_stop_requested
                            ),
                            text_position=b_text_position,
                        )

                    cross_coro = run.io_bound(run_cross_side_core)
                    cross_task = asyncio.ensure_future(
                        asyncio.wait_for(cross_coro, timeout=_SEARCH_TIMEOUT_SECONDS)
                    )
                    # Update _current_task so a cancellation also covers the cross-side leg
                    _current_task['task'] = cross_task

                    try:
                        merge_result = await cross_task
                        # Re-check stale generation after the second await
                        if not _should_apply_results(my_gen, _search_generation):
                            return
                        if merge_result is None:
                            raise asyncio.TimeoutError  # see raw_results above
                        final_candidates = list(merge_result.candidates)
                    except asyncio.TimeoutError:
                        if not _should_apply_results(my_gen, _search_generation):
                            return   # a newer search owns the page
                        # MED (CR): the final render hides search_status immediately,
                        # so surface the other-side timeout as a persistent notify
                        # instead (otherwise the user sees base candidates with no clue
                        # the other-side leg failed).
                        ui.notify(
                            tr('Other-side search timed out — showing this-side results only.'),
                            type='warning',
                        )
                        final_candidates = list(base_candidates)
                    except asyncio.CancelledError:
                        return
                    except ResponsaQueryRefused as exc:
                        if not _should_apply_results(my_gen, _search_generation):
                            return   # a newer search owns the page
                        # The other side's query is refused: this side's results, and why.
                        ui.notify(tr(str(exc)), type='warning', close_button=True)
                        final_candidates = list(base_candidates)
                    except Exception as exc:
                        logger.exception('Joins Lab cross-side error: %s', exc)
                        if not _should_apply_results(my_gen, _search_generation):
                            return   # a newer search owns the page
                        ui.notify(
                            tr('Could not resolve the other side of this leaf. '
                               'Try navigating to a specific folio first.'),
                            type='warning',
                        )
                        final_candidates = list(base_candidates)

            # Step 9: Store RAW text baseline, apply VS merge, render surface
            # G2 fix: _raw_text_candidates is the RAW text+cross-side result BEFORE
            # any VS merge. _compute_display_candidates() derives the display list
            # from this raw baseline on demand so toggling VS later is always clean.
            anchor_sid_step9 = _anchor_state.get('sys_id') or ''

            # Store the RAW text baseline (never the merged/display set)
            _take_results(way, final_candidates, hits, raw_results)

            # Derive the display set via the single helper (G2: one source of truth)
            display_candidates = _compute_display_candidates()

            # Store the derived display set
            _all_candidates.clear()
            _all_candidates.extend(display_candidates)

            # The marks stay: they say which manuscripts were looked at, whatever found them.
            # A fresh result set invalidates the prior selection — clear
            # it (and the bulk bar) so stale sys_ids don't linger in _selected.
            _selected.clear()
            _refresh_bulk_toolbar()
            _self_matched = detect_self_match(raw_results, anchor_sid_step9)
            # Self-match is detected but not surfaced in the UI.  Captured to prevent
            # accidental removal as "dead code" — the call has observability value
            # for future callers.
            _ = _self_matched  # noqa: F841

            # Compute initial filtered list and reset pagination
            filtered = _filtered(_all_candidates)
            _filtered_candidates.clear()
            _filtered_candidates.extend(filtered)
            _current_page['value'] = 0

            # Render the candidate surface; with nothing found the form comes back, to change it
            _is_running['value'] = False
            live.stop()
            if not timed_out:
                search_status.style('display: none;')
            candidates_container.clear()
            with candidates_container:
                _render_candidates_surface()
            _fold(bool(_raw_text_candidates))
            live.bring_into_view()
            _show_options()

            # Persist the fresh result set immediately (enrichment
            # is still in flight — _do_enrich_and_update re-persists with dims once
            # it lands).  A back-navigation now restores candidates without a
            # slow fuzzy/variants re-run.
            _refused['value'] = False
            _persist_results_snapshot()

            # Fire enrichment off-loop for ALL candidates -- not
            # the filtered set: a Domain or Material filter carried over from the
            # session would drop every not-yet-enriched candidate, and they would
            # never be enriched (or shown, or offered in the Filter dialog).
            _enrich_all()

        finally:
            # Always clear the "restoring last session" indicator once ANY search
            # run finishes (the auto-restore re-run OR a user-initiated search) —
            # even if the run raised. Otherwise it lingers forever.
            _ri = _restore_indicator_ref.get('el')
            if _ri is not None:
                _ri.style('display: none;')
            # Restore the loading affordance for the WHOLE search (both the
            # anchor leg AND the cross-side leg), only if this run is still the
            # current generation. A superseding run owns the UI and must not have
            # its loading state cleared by an older run's finally.
            if my_gen == _search_generation['value']:
                if not _raw_text_candidates:
                    _fold(False)        # timed out, refused or failed: the form, to change it
                _is_running['value'] = False
                live.stop()
                # Swap Stop → Find and reset the stop flag.
                stop_btn.set_visibility(False)
                stop_btn.props(remove='loading disabled')
                stop_btn.set_text(tr('Stop'))  # reset label from 'Stopping…' if set
                search_btn.set_visibility(True)
                _stop_requested['value'] = False  # clean up for next search

    _submit_ref['fn'] = execute_joins_search  # enables Enter-to-search in word boxes
    search_btn.on('click', execute_joins_search)

    # -----------------------------------------------------------------------
    # Persistence — save full state on every input/triage/
    # filter/view change.  All calls to _persist_state are on the event loop
    # (never inside run.io_bound — Pitfall 4).
    # -----------------------------------------------------------------------

    # -----------------------------------------------------------------------
    # Shared link: the screen as a URL (web/joins_lab_link.py)
    # -----------------------------------------------------------------------

    def _own_marks() -> dict:
        """The visitor's own marks. A mark a shared link brought, still unchanged,
        is the sender's: shown for this visit, never saved or passed on."""
        return {sid: v for sid, v in _triage.items() if _link_marks.get(sid) != v}

    def _fill_state() -> dict:
        """The words at the tear, for a link and for the session."""
        return fill.state(fill_options.state())

    def _share_state(include_marks: bool = False) -> dict:
        """The current screen in the link's shape (inputs, never results)."""
        ab = anchor_builder['get_state']()
        state: dict = {
            'b': {
                'rows': ab.get('lines_state', []),
                'type': ab.get('search_type', 'responsa'),
                'var': ab.get('variants_on', False),
                'text': ab.get('single_text', ''),
                'pos': anchor_builder['get_text_position'](),
            },
            'g': {'flex': _global_opts['flex_spacing'], 'bidir': _global_opts['bidirectional']},
            'way': _way['value'],
            'fill': _fill_state(),
            't': simple.state(),
            'vs': _vs_on['value'],
            'f': dict(_filter_state),
            'view': _view_mode['value'],
            'gp': _current_page['value'],
        }
        ob = _other_side.get('builder')
        if _other_side['enabled'] and ob is not None:
            state['o'] = {
                'on': True,
                'rows': ob['get_state']().get('lines_state', []),
                'combine': _other_side.get('combine', 'AND'),
                # The other side's OWN position: the cross-side search uses it.
                'pos': ob['get_text_position'](),
            }
        if _compare_open['key'] is not None:
            state['cmp'] = list(_compare_open['key'])
        if include_marks:
            mine = _own_marks()
            # Decided marks first, so a cap drops "maybe" before "yes"/"no".
            ordered = ([kv for kv in mine.items() if kv[1] != 'maybe']
                       + [kv for kv in mine.items() if kv[1] == 'maybe'])
            state['m'] = dict(ordered[:MAX_LINK_MARKS])
        return state

    def _share_url(include_marks: bool = False, *, with_state: bool = True) -> str:
        """The relative /joins-lab link for the current screen ('' with no anchor).

        Raises LinkTooLong when the screen does not fit in a link; with_state=False
        gives the anchor-only link, which always fits.
        """
        sid = _anchor_state.get('sys_id') or ''
        if not sid:
            return ''
        return build_share_url(
            sid,
            page=_anchor_state.get('page'),
            fl_id=_anchor_state.get('fl_id'),
            volume_ie=_anchor_state.get('volume_ie'),
            state=_share_state(include_marks) if with_state else None,
        )

    def _sync_address_bar() -> None:
        """Keep the address bar on the current screen, marks left out, with
        history.replaceState, so working in the Lab adds no history entries."""
        if _link_replay['active']:
            return  # a shared link is still being opened: keep its URL until then
        try:
            url = _share_url()
        except LinkTooLong:
            # Too long for a link: the bare path, so a reload restores this
            # visitor's saved session as it always did (not an unreadable link).
            url = '/joins-lab'
        except Exception:
            logger.debug('joins-lab: could not build the screen URL', exc_info=True)
            return
        if not url or url == _address_bar['url']:
            return
        try:
            _address_bar_client.run_javascript(
                f'history.replaceState(history.state, "", {json.dumps(url)})')
        except Exception:
            return  # the tab is gone; a later sync of the same URL must not be skipped
        _address_bar['url'] = url

    async def _copy_share_link() -> None:
        """Copy a link to this screen; the sender's marks only when the box is ticked."""
        cb = _include_marks_ref.get('el')
        want_marks = bool(cb is not None and cb.value)
        warning = None
        try:
            rel = _share_url(include_marks=want_marks)
        except LinkTooLong:
            rel = None
            if want_marks:
                try:
                    rel = _share_url(include_marks=False)
                    warning = tr('Too many marks for a link: the link leaves them out')
                except LinkTooLong:
                    rel = None
            if rel is None:
                rel = _share_url(with_state=False)
                warning = tr('This search is too long for a link: the link opens the fragment only')
        if not rel:
            ui.notify(tr('Load an anchor first'), type='warning')
            return
        client = ui.context.client
        try:
            origin = await client.run_javascript('window.location.origin', timeout=3)
        except Exception:
            origin = None
        if not isinstance(origin, str) or not origin.startswith('http'):
            origin = GENIZAHSEARCH_URL
        with client:
            await copy_text_to_clipboard(origin + rel, success_message=tr('Link copied!'))
            if warning:
                ui.notify(warning, type='warning', timeout=8000)

    def _apply_inputs(inp: dict) -> None:
        """Set the builders, options, filter and view from a cleaned share-shaped
        dict -- the stored session (share_inputs_from_full_state) or a link."""
        b = inp.get('b') or {}
        ab_state = {
            'lines_state': b.get('rows', []),
            'search_type': b.get('type', 'responsa'),
            'variants_on': bool(b.get('var', False)),
            'single_text': b.get('text', ''),
            'text_position': b.get('pos', 'anywhere'),
        }
        anchor_builder['set_state'](ab_state)

        g = inp.get('g') or {}
        flex_val = bool(g.get('flex', False))
        bidir_val = bool(g.get('bidir', False))
        _global_opts['flex_spacing'] = flex_val
        _global_opts['bidirectional'] = bidir_val
        flex_cb.value = flex_val
        bidir_cb.value = bidir_val

        # The missing words, and the way. With no way (a session or a link from before
        # there were three): words typed are a built search; without any, the fragment
        # opens as a new one does (_settle_way).
        fill_options.restore(fill.restore(inp.get('fill')))
        simple.restore(inp.get('t'))
        way = clean_way(inp.get('way'))
        if way is None and anchor_builder['is_empty']():
            anchor_builder['set_state']({'search_type': 'exact'})     # nothing was asked: the form as new
        elif way is None:
            way = BUILD
        _way.update(value=way, chosen=way is not None)

        variants_val = ab_state['variants_on']
        variants_cb.value = variants_val
        anchor_builder['set_variants'](variants_val)

        o = inp.get('o') or {}
        if o.get('on'):
            _other_side['enabled'] = True
            other_side_cb.value = True
            other_side_controls.set_visibility(True)
            combine_val = o.get('combine', 'AND')
            combine_select.value = combine_val
            _other_side['combine'] = _coerce_combine_mode(combine_val)
            _ob = _other_side.get('builder')
            if _ob is not None:
                _ob['set_state']({
                    'lines_state': o.get('rows', []),
                    'search_type': 'responsa',
                    'variants_on': variants_val,
                    'single_text': '',
                    # Its own position; a session saved before that was stored
                    # has none, and the side then takes the anchor's, as before.
                    'text_position': o.get('pos', ab_state['text_position']),
                })
                _ob['set_variants'](variants_val)

        f = inp.get('f')
        if f and isinstance(f, dict):
            _filter_state.update(f)
            # A feature the open catalogue file is KNOWN not to answer (a 5.0.0
            # file) is dropped, with the one notice for it (rule 9); one it
            # merely failed to read stays, and its check says so.
            if _filter_state.get('criteria'):
                from web.components.filter_panel import (
                    drop_unsupported_criteria, notify_dropped_filters,
                )
                kept, dropped = drop_unsupported_criteria(_filter_state['criteria'])
                _filter_state['criteria'] = kept
                if dropped:
                    notify_dropped_filters()

        view = inp.get('view', 'grid')
        _view_mode['value'] = view if view in ('grid', 'table') else 'grid'

    async def _run_restored_search() -> None:
        """Search again for a link or a session whose results are not at hand."""
        empty = {FILL: fill.is_empty, TEXT: simple.is_empty, BUILD: anchor_builder['is_empty']}.get(_way['value'])
        if empty is not None and not empty():
            await execute_joins_search()

    def _persist_state() -> None:
        """Gather the full joins_lab blob and write it via write_full_state.

        Persists INPUTS + TRIAGE only — never candidate lists, full_text, or
        images (avoids the search-history payload-bloat bug class).

        Called from:
          - anchor_builder on_change (builder word/mode/gap/anchor mutations)
          - other_builder on_change
          - global toggle changes (variants, flex_spacing, bidirectional)
          - other-side toggle + combine changes
          - triage verdict change
          - filter apply / reset
          - view-mode switch
        """
        anchor_sys_id = _anchor_state.get('sys_id') or ''
        anchor_fl_id = _anchor_state.get('fl_id') or ''
        if not anchor_sys_id:
            return  # cold start — nothing to persist yet

        # Anchor builder snapshot (rows + mode + text_position)
        ab_state = anchor_builder['get_state']()

        # Other-side builder snapshot (only when enabled)
        ob = _other_side.get('builder')
        ob_state = ob['get_state']() if (ob is not None and _other_side['enabled']) else None

        write_full_state(
            # Anchor identity
            anchor_sys_id=anchor_sys_id,
            anchor_fl_id=anchor_fl_id,
            # Builder inputs: rows, search-TYPE, variants, single text, position.
            # builder_mode persists the UI SEARCH TYPE ('responsa'|'exact'|'variants'|
            # 'fuzzy'|'regex') — NOT get_mode() (the engine mode), which collapses
            # Responsa→'exact'/'variants' and so restored a Responsa search as Exact.
            builder_rows=ab_state.get('lines_state', []),
            builder_mode=ab_state.get('search_type', 'responsa'),
            variants_on=ab_state.get('variants_on', False),
            single_text=ab_state.get('single_text', ''),
            text_position=anchor_builder['get_text_position'](),
            # Global options
            flex_spacing=_global_opts['flex_spacing'],
            bidirectional=_global_opts['bidirectional'],
            # Other side
            other_side_enabled=_other_side['enabled'],
            other_side_rows=ob_state.get('lines_state', []) if ob_state else [],
            other_side_combine=_other_side.get('combine', 'AND'),
            other_side_text_position=(ob['get_text_position']() if ob_state else 'anywhere'),
            # Triage (sys_id keyed verdicts — no result blobs or images).
            # Only the visitor's own: marks a shared link brought are not saved.
            triage=_own_marks(),
            # Filter + view
            active_filter=dict(_filter_state),
            view_mode=_view_mode['value'],
            anchor_page=_anchor_state.get('page'),
            way=_way['value'],
            fill=_fill_state(),
            text_search=simple.state(),
        )
        ways.set_marks(len(_own_marks()))
        _show_link_marks_note()
        _sync_address_bar()

    # Both sides of the built search: its options, its sentence and the session follow
    anchor_builder['on_change'](_on_form_change)
    other_builder['on_change'](_on_form_change)

    # -----------------------------------------------------------------------
    # Initial anchor resolution / restore (URL wins over storage)
    # -----------------------------------------------------------------------

    def _restore_from_snapshot(snapshot: Optional[dict], anchor_sid: str,
                               triage_to_attach: dict) -> bool:
        """Restore the candidate set from the per-tab snapshot (instant, no re-run).

        True when the snapshot was for *anchor_sid* and restored; False otherwise
        (the caller then re-runs the search: also when there were more results than
        are kept). *triage_to_attach* goes on before
        the first render so verdict borders appear at once.
        """
        if not snapshot or snapshot.get('anchor_sys_id') != anchor_sid:
            return False
        if snapshot.get('too_many'):
            _vs_on['value'] = bool(snapshot.get('vs_on'))
            return False
        try:
            _raw_text_candidates.clear()
            _raw_text_candidates.extend(
                _candidate_from_dict(d)
                for d in (snapshot.get('raw_text_candidates') or [])
                if isinstance(d, dict)
            )
            _vs_candidates.clear()
            _vs_candidates.extend(
                _candidate_from_dict(d)
                for d in (snapshot.get('vs_candidates') or [])
                if isinstance(d, dict)
            )
            _way['ran'] = clean_way(snapshot.get('ran')) or (BUILD if _raw_text_candidates else None)
            _way['hits'] = clean_hits(snapshot.get('hits'))
            _way['fits'] = {(sid, page): fit for sid, page, fit in clean_fits(snapshot.get('fits'))}
            _vs_on['value'] = bool(snapshot.get('vs_on', False) and _raw_text_candidates)
            _vs_anchor_sid['value'] = snapshot.get('vs_anchor_sid')
            snap_enrich = snapshot.get('enrichment')
            _enrichment.clear()
            if isinstance(snap_enrich, dict):
                _enrichment.update(snap_enrich)
            _enrichment_ready['value'] = bool(_enrichment)
            if triage_to_attach:
                _triage.update(triage_to_attach)
            _current_page['value'] = 0
            _re_render_candidates_surface()
            # If enrichment wasn't captured (navigated away before it landed),
            # fetch it now so dims/material populate.
            if not _enrichment_ready['value'] or _spacings.missing:
                _enrich_all()
            return True
        except Exception:
            logger.exception('joins-lab snapshot restore failed; re-running search')
            return False

    def _show_link_marks_note() -> None:
        """Say that some marks on screen came with the link and are not saved."""
        el = _link_marks_note_ref.get('el')
        if el is None:
            return
        shown = sum(1 for sid, v in _link_marks.items() if _triage.get(sid) == v)
        if shown:
            el.set_text(tr('Showing {n} marks from the shared link (not saved)')
                        .replace('{n}', str(shown)))
            el.style('display: inline;')
        else:
            el.style('display: none;')

    async def _open_from_link(sys_id: str, link: dict) -> None:
        """Open the screen a shared link describes.

        Inputs are applied, then the search runs again -- unless this tab's
        snapshot already holds the results of the same search for the same anchor
        (a reload, or Back from the puzzle), which restores instantly as before.
        Then Visual Similarity, the grid page and the Compare pair. The visitor's
        own marks for this anchor stay theirs and win; the link's marks fill the
        rest, for this visit only.
        """
        full_state = read_full_state()
        snapshot = read_results_snapshot()
        own_triage: dict = {}
        stored_inputs: dict = {}
        if full_state and full_state.get('anchor_sys_id') == sys_id:
            own_triage = dict(full_state.get('triage') or {})
            stored_inputs = share_inputs_from_full_state(full_state)
            stored_inputs['vs'] = bool((snapshot or {}).get('vs_on', False)) or None
            stored_inputs = clean_share_state(stored_inputs)

        _link_replay['active'] = True
        ind_el = _restore_indicator_ref.get('el')
        sub_el = _restore_indicator_ref.get('sub')
        if sub_el is not None:
            sub_el.set_text(tr('(from a shared link)'))
        if ind_el is not None:
            ind_el.style('display: flex;')
        try:
            await load_anchor(
                sys_id,
                fl_id=initial_fl_id,
                page=initial_page,
                volume_ie=initial_volume_ie,
            )
            _apply_inputs(link)

            reuse = bool(stored_inputs) and same_inputs(link, stored_inputs)
            restored = reuse and _restore_from_snapshot(snapshot, sys_id, own_triage)
            if not restored:
                await _run_restored_search()
                if ways.lookalikes and _way['value'] in (None, LOOK):
                    await _do_vs_fetch_and_update(sys_id)
                if link.get('vs'):
                    _on_only_alike(True)
                _triage.update(own_triage)

            # The link's marks fill in where the visitor has none of their own.
            for sid, verdict in (link.get('m') or {}).items():
                if sid not in _triage:
                    _triage[sid] = verdict
                    _link_marks[sid] = verdict

            _settle_way(replayed=True)
            _current_page['value'] = int(link.get('gp') or 0)
            _re_render_candidates_surface()
            _show_link_marks_note()
        finally:
            _link_replay['active'] = False
            if ind_el is not None:
                ind_el.style('display: none;')
            if sub_el is not None:
                sub_el.set_text(tr('(from last session)'))

        _persist_state()          # the visitor's own state from here on (no link marks)
        _sync_address_bar()

        cmp_key = link.get('cmp')
        if cmp_key:
            # The same fragment and page; else the fragment's first row here (a
            # look-alike row has no page, and a re-run may list other pages).
            same_sid = [c for c in _filtered_candidates if c.sys_id == cmp_key[0]]
            target = next((c for c in same_sid if c.page == cmp_key[1]),
                          same_sid[0] if same_sid else None)
            if target is not None:
                _open_compare(target)
            else:
                ui.notify(tr('The Compare candidate from the link is not in these results'),
                          type='info', timeout=6000)

    async def _bootstrap_anchor() -> None:
        """Resolve and load the initial anchor (deferred off the page handler).

        Extension: when the source is 'stored', read the
        full persisted blob (read_full_state) and perform a full state restore:
          1. Show restoring indicator (slim bar).
          2. Load anchor + restore builder via set_state.
          3. Restore global toggles + other-side.
          4. Restore filter + view_mode.
          5. Auto-run search (Stop NOT shown — auto-restore path).
          6. Re-attach triage by sys_id AFTER execute_joins_search clears it.
          7. Re-render candidates surface with restored triage.
          8. Hide restoring indicator.
        """
        stored = read_anchor()
        decision = decide_initial_anchor(initial_sys_id, initial_shelfmark, stored)

        if decision is None:
            show_recent()   # cold start: the empty state is in sight already
            return

        if initial_share_state and _link_state is None:
            # A link whose screen cannot be read still opens its fragment.
            ui.notify(tr('The link could not be read in full: opening its fragment only'),
                      type='warning', timeout=8000)

        if decision['source'] == 'url_sys_id':
            if _link_state:
                await _open_from_link(decision['sys_id'], _link_state)
            else:
                await load_anchor(
                    decision['sys_id'],
                    fl_id=initial_fl_id,
                    page=initial_page,
                    volume_ie=initial_volume_ie,
                )
            # Replay pending add-as-join if present (url-anchor path)
            await _replay_pending_action()

        elif decision['source'] == 'url_shelfmark':
            # Shelfmark needs async resolution
            resolved = await resolve_anchor_input(decision['shelfmark'])
            if resolved and _link_state:
                await _open_from_link(resolved, _link_state)
                await _replay_pending_action()
            elif resolved:
                await load_anchor(
                    resolved,
                    fl_id=initial_fl_id,
                    page=initial_page,
                    volume_ie=initial_volume_ie,
                )
                # Replay pending add-as-join if present (url-shelfmark path)
                await _replay_pending_action()
            else:   # the start block again, with the link's shelfmark in its box and what became of it
                _on_change_anchor()
                anchor_input.value = decision['shelfmark']
                await _on_load_btn_click()

        elif decision['source'] == 'stored':
            # --- full restore flow ---
            full_state = read_full_state()  # returns dict or None
            # Read the per-tab results snapshot UP-FRONT (before
            # load_anchor) so we can restore candidates instantly without a re-run.
            snapshot = read_results_snapshot()

            # Show restoring indicator
            ind_el = _restore_indicator_ref.get('el')
            if ind_el is not None:
                ind_el.style('display: flex;')

            # Step 1: load anchor
            _link_replay['active'] = True
            await load_anchor(
                decision['sys_id'],
                fl_id=decision.get('fl_id'),
                page=(full_state or {}).get('anchor_page'),
                volume_ie=decision.get('volume_ie'),
                show_restored_toast=False,  # we show our own restoring indicator
            )

            if full_state:
                # Steps 2-6: builders, global toggles, other side, filter and view --
                # one routine for a stored session and a shared link (_apply_inputs).
                _apply_inputs(share_inputs_from_full_state(full_state))

                # Step 7: capture persisted triage for re-attachment AFTER execute
                stored_triage = dict(full_state.get('triage') or {})
            else:
                stored_triage = {}

            # Step 8: restore the candidate result set.  Prefer the per-tab
            # snapshot (INSTANT — no re-run); fall back to re-running the search
            # only when there is no usable snapshot (cold tab, schema/anchor
            # mismatch, or a deserialise error).  This is what lets a Browse /
            # Add-to-Puzzle round-trip return with results intact instead of
            # vanishing for a slow fuzzy/variants re-run.
            restored_from_snapshot = _restore_from_snapshot(
                snapshot, decision['sys_id'] or '', stored_triage,
            )

            if not restored_from_snapshot:
                # No usable snapshot — re-run the search (Stop NOT shown on the
                # auto-restore path).
                _triage.update(stored_triage)
                await _run_restored_search()
            _link_replay['active'] = False
            _settle_way()

            # Step 9b: RE-PERSIST the fully-restored state.  load_anchor() above
            # called write_anchor(), which overwrites the joins_lab blob with
            # ONLY the anchor identity fields — dropping the persisted
            # builder_rows / triage / filter.  We read full_state BEFORE that (so
            # this restore is correct), but the on-disk blob is now anchor-only;
            # without re-persisting, a SECOND navigation round-trip would restore
            # an empty builder + lost verdicts.  Now that _triage, the builder,
            # and _filter_state are all repopulated, persist the complete state.
            _persist_state()

            # Step 10: hide restoring indicator
            if ind_el is not None:
                ind_el.style('display: none;')

            # Replay pending add-as-join if present (stored-anchor path)
            await _replay_pending_action()

    # -----------------------------------------------------------------------
    # Pending-action replay helper (one-shot safe_user_pop)
    # -----------------------------------------------------------------------

    async def _replay_pending_action() -> None:
        """Replay a pending Add-as-Join descriptor after the post-login page reload.

        H4: create_login_dialog() reloads the page on success — in-memory pending
        actions are lost.  The anonymous path persists a compact descriptor to
        safe_storage under 'joins_lab_pending'; this function reads and pops it
        (one-shot — prevents double-fire on subsequent loads).

        R2-M2 replay guards (ALL must hold to replay):
          1. Descriptor is a dict with schema_version == 1 and action == 'add_as_join'.
          2. created_at is within _PENDING_ACTION_TTL_SECONDS of now (not expired).
          3. GlobalAuthState.is_logged_in() is True.
          4. expected_anchor_sys_id == the currently-loaded anchor sys_id.

        If ANY guard fails → descriptor is already popped; cleared without writing.
        """
        # One-shot pop: cleared whether or not we replay (no double-fire)
        descriptor = safe_user_pop('joins_lab_pending', None)
        if not descriptor or not isinstance(descriptor, dict):
            return

        # Guard 1: schema + action
        if descriptor.get('schema_version') != 1 or descriptor.get('action') != 'add_as_join':
            logger.debug('_replay_pending_action: schema/action mismatch — cleared')
            return

        # Guard 2: TTL expiry
        try:
            created_at_str = descriptor.get('created_at', '')
            created_at = datetime.fromisoformat(created_at_str)
            age_seconds = (datetime.now(tz=timezone.utc) - created_at).total_seconds()
            if age_seconds > _PENDING_ACTION_TTL_SECONDS:
                logger.debug('_replay_pending_action: descriptor expired (age=%.0fs) — cleared', age_seconds)
                return
        except Exception:
            logger.debug('_replay_pending_action: unparseable created_at — cleared')
            return

        # Guard 3: must be logged in
        if not GlobalAuthState.is_logged_in():
            logger.debug('_replay_pending_action: not logged in — cleared')
            return

        user = GlobalAuthState.get_user()
        user_id = user['id'] if user else None
        if not user_id:
            return

        # Guard 4: anchor must match
        expected_anchor = descriptor.get('expected_anchor_sys_id', '')
        current_anchor = _anchor_state.get('sys_id') or ''
        if expected_anchor != current_anchor:
            logger.debug(
                '_replay_pending_action: anchor mismatch (expected=%r, current=%r) — cleared',
                expected_anchor, current_anchor,
            )
            return

        # All guards passed — replay the create_fragment_join write
        anchor_sys_id = descriptor.get('anchor_sys_id', current_anchor)
        anchor_shelfmark = descriptor.get('anchor_shelfmark', '')
        candidate_sys_id = descriptor.get('candidate_sys_id', '')
        candidate_shelfmark = descriptor.get('candidate_shelfmark', '')

        if not candidate_sys_id:
            return

        try:
            def _run_create():
                return create_fragment_join(
                    user_id=user_id,
                    fragment_a_sys_id=anchor_sys_id,
                    fragment_a_shelfmark=anchor_shelfmark,
                    fragment_b_sys_id=candidate_sys_id,
                    fragment_b_shelfmark=candidate_shelfmark,
                    # NO status kwarg — stays 'proposed'
                )

            # Authenticated write — on the event loop, NOT run.io_bound (the
            # off-loop worker has no app.storage.user auth context -> anon ->
            # RLS denies the INSERT).
            result = _run_create()
            if result.get('success'):
                # Force-refresh so proposed join shows immediately
                await _load_known_joins(
                    anchor_sys_id, anchor_shelfmark,
                    anchor_gen=_anchor_generation['value'],
                    force_refresh=True,
                )
                ui.notify(tr('Add as Join'), type='positive', timeout=3000)
            else:
                err = result.get('error', '')
                ui.notify(
                    tr('Could not add join. Check your connection.'),
                    type='negative', timeout=8000,
                )
                logger.warning('_replay_pending_action create_fragment_join error: %s', err)
        except RuntimeError:
            return  # client/tab deleted mid-fetch

    # Pre-empt the "Pin an Anchor Fragment" FLASH.  The async bootstrap
    # (load_anchor + restore) is deferred ~0.05s + the anchor fetch, during which
    # the empty-state panel would otherwise show.  Decide synchronously at build
    # time whether an anchor will be restored (URL param or stored), and if so
    # hide the empty state up-front (+ show the restoring indicator for a stored
    # session restore).  read_anchor()/decide_initial_anchor are cheap + safe here.
    try:
        _pre_decision = decide_initial_anchor(
            initial_sys_id, initial_shelfmark, read_anchor()
        )
    except Exception:
        _pre_decision = None
    if _pre_decision is not None:
        empty_state.set_visibility(False)
        if _pre_decision.get('source') == 'stored':
            _ind0 = _restore_indicator_ref.get('el')
            if _ind0 is not None:
                _ind0.style('display: flex;')

    # Defer the initial async resolution so it runs after the page handler
    # returns (do NOT block the page handler). asyncio.call_later (NOT ui.timer):
    # if the visitor navigates away within the delay, a ui.timer fires on a
    # deleted slot and raises 'parent_slot has been deleted' in NiceGUI's timer
    # machinery; re-entering the captured client context here is slot-safe and
    # swallows the teardown race.
    _page_client = ui.context.client

    def _schedule_bootstrap() -> None:
        async def _runner() -> None:
            try:
                with _page_client:
                    try:
                        await _bootstrap_anchor()
                    finally:
                        if _link_replay['active']:   # it failed half way: a way to search all the same
                            _link_replay['active'] = False
                            _settle_way()
            except RuntimeError as exc:
                if 'slot' not in str(exc) and 'deleted' not in str(exc):
                    logger.error('joins-lab bootstrap error: %s', exc)
            except Exception:
                logger.exception('joins-lab bootstrap error')
        asyncio.ensure_future(_runner())

    asyncio.get_event_loop().call_later(0.05, _schedule_bootstrap)
