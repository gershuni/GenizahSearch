# -*- coding: utf-8 -*-
"""The Joins Lab's results: the bar above them, and the cards, rows or table under it.

What one result looks like is web/components/candidate_cards.py: a card with a large image for the
fragments that look alike, a row with the matching lines for a search. Here are the filters and their
counts, the pages (24 a page), the bar, the "More filters…" dialog and the sortable table.

Public API
----------
create_candidate_grid(candidates, *, on_compare=None, triage=None, page=0, look=None, ...) -> ui.element
candidates_toolbar(total, *, ..., look=None)
create_candidate_table(candidates, ...) -> ui.element
ResultsLook -- cards or rows, their size, the count's words
build_thumbnail_url(sys_id, page, shelfmark='', library_code='') -> str | None
build_browse_url(cand) -> str
paginate(all_candidates, page, page_size) -> (slice, current_page, total_pages)
compute_filtered(candidates, filter_state, enrichment, triage) -> list
make_triage_state() -> TriageState
get_table_columns() -> list[dict]
get_table_config() -> dict

SECURITY BOUNDARY:
  - Thumbnail URLs are proxy-only: /api/nli_image_by_sysid/... or Oxford Bodleian.
  - Never a direct iiif.nli.org.il URL.
  - Synthetic sys_ids return None → the card shows its no-image sign.
  - An image that does not come leaves that sign; no handleImageError.
  - Triage/filter state is in-memory only — zero raw app.storage.user access (CI-guarded).
  - Nested links use js_handler='(e) => e.stopPropagation()' (AST guard enforced).

MULTITENANT:
  - Zero raw app.storage.user access — CI-guarded by test_no_raw_storage_access.py.
"""
from __future__ import annotations

import functools
import json
import math
from dataclasses import dataclass
from typing import Optional, Callable

from nicegui import ui

from shared.joins_lab import (
    TRIAGE_ICONS, domain_label, domain_path_of, facet_rows, filter_passes,
    normalize_filter_mode, normalize_order, order_candidates, path_passes,
)
from shared.line_spacing import DIFFERENT_SPACING, SpacingMatch
from shared.synthetic_sys_id import is_synthetic_sys_id
from web.services import is_oxford_manuscript, get_oxford_image_src
from web.components.candidate_cards import (
    CardActions, MARK_WORDS, MarkBook, candidate_card, candidate_row, torn_lines_text,
)
from web.components.line_spacing import hide_box, page_cell, spacing_cell
from web.translations import tr, get_language


# ---------------------------------------------------------------------------
# Pure helpers (importable without a NiceGUI runtime — for headless tests)
# ---------------------------------------------------------------------------

# Derive the table triage glyphs from the single source of truth
# in shared.joins_lab.TRIAGE_ICONS instead of a hardcoded {"yes": "✓", ...} dict,
# as the cards' signs do (candidate_cards.MARK_WORDS). Keeps card icons and table glyphs
# in sync with the shared join-triage vocabulary.
_TRIAGE_GLYPHS = {k: v["glyph"] for k, v in TRIAGE_ICONS.items()}

_MAX_RENDERED_CANDIDATES = 200
"""Defensive cap — kept as a safety net but no longer the PRIMARY render bound.

Pagination (24/page) is now the rendering bound. The 200-cap
remains as a fallback defensive net only. See _PAGE_SIZE and paginate().
"""

_PAGE_SIZE = 24
"""Candidates per page. Replaces _MAX_RENDERED_CANDIDATES as the primary bound."""

# The size of the pictures, remembered per visitor by the page: the class that sets how wide a card
# is at least (common.css fits as many as the width holds), a card's image height, a row's image
# height, and the width the image is fetched at (large ones need more than 300 px).
CARD_SIZES = {
    's': ("is-s", 140, 84, 300),
    'm': ("is-m", 200, 120, 300),
    'l': ("is-l", 280, 180, 600),
    'xl': ("is-xl", 460, 280, 800),
}


@dataclass(frozen=True)
class ResultsLook:
    """How the results are shown, and what the bar's own controls do.

    rows: a search's pages, with their matching lines (else cards). table: the table is on show.
    count_text: the results in words ("12 pages where a line ends with …"); without it, their number.
    own_order: what the results' own order is called in Sort.
    hits: which of the matched lines' words were searched for (joins_sentence.hit_lines).
    fits: how the pages found from the missing words stand at the tear (candidate_cards.fits_of).
    on_table(bool), on_size(key): the view switch and the picture size; without them, no controls.
    alike: how many of a search's results look like the fragment too; None: nothing is known of that, so
    no box to show only them. alike_on: only they are on show. on_alike(bool): the box.
    spacing(sys_id): how that manuscript's line spacing stands to the fragment's (None: nothing is known of
    it); without it the results have no line spacing, no such order and no such filter.
    own_spacing: the fragment's own; [] when it was not measured, None while that is not known.
    """
    rows: bool = False
    table: bool = False
    size: str = 'm'
    count_text: str = ''
    own_order: str = 'Rank'
    hits: tuple = ()
    fits: Optional[dict] = None
    on_table: Optional[Callable[[bool], None]] = None
    on_size: Optional[Callable[[str], None]] = None
    alike: Optional[int] = None
    alike_on: bool = False
    on_alike: Optional[Callable[[bool], None]] = None
    spacing: Optional[Callable[[str], Optional[SpacingMatch]]] = None
    own_spacing: Optional[list] = None


def normalize_card_size(value) -> str:
    """'s', 'm', 'l' or 'xl'; anything else is Medium (the default)."""
    return value if isinstance(value, str) and value in CARD_SIZES else 'm'


# ---------------------------------------------------------------------------
# Pagination (replaces _MAX_RENDERED_CANDIDATES as the primary bound)
# ---------------------------------------------------------------------------

def paginate(
    all_candidates: list,
    page: int,
    page_size: int = _PAGE_SIZE,
) -> tuple:
    """Paginate a list of candidates.

    Pure function — headlessly testable.

    Args:
        all_candidates: The full (filtered) candidate list.
        page:           0-indexed page number. Clamped into [0, total_pages-1].
        page_size:      Items per page (default: _PAGE_SIZE = 24).

    Returns:
        (page_slice, clamped_page, total_pages)
        - page_slice:    The candidates for this page.
        - clamped_page:  The clamped page index (in case page was out of bounds).
        - total_pages:   Total number of pages (always >= 1).
    """
    total = len(all_candidates)
    if total == 0:
        return [], 0, 1
    total_pages = max(1, math.ceil(total / page_size))
    clamped = max(0, min(page, total_pages - 1))
    start = clamped * page_size
    return all_candidates[start:start + page_size], clamped, total_pages


# Keep the private alias for internal use
def _paginate(filtered: list, page: int = 0) -> tuple:
    """Internal alias for paginate() using the module-level _PAGE_SIZE."""
    return paginate(filtered, page, _PAGE_SIZE)


# ---------------------------------------------------------------------------
# Triage state container (in-memory, never written to safe_storage)
# ---------------------------------------------------------------------------

_VALID_VERDICTS = frozenset(("yes", "maybe", "no"))


class TriageState:
    """In-memory triage state keyed by sys_id.

    Values are 'yes' | 'maybe' | 'no'.  Never written to safe_storage
    (CI-guarded by test_no_raw_storage_access.py).
    The page persists verdicts separately via safe_storage.

    Accepts an optional ``backing`` dict so the page's ``_triage``
    dict and the TriageState share the SAME dict object — no copy, no drift.
    ``TriageState()`` with no args still works (existing tests call it that way).
    """

    def __init__(self, backing: dict | None = None) -> None:
        # Share the caller's dict directly when provided; otherwise create a new one.
        # This makes _triage (page-level) and TriageState._data the SAME object,
        # so verdicts set via either path are immediately visible to the other.
        self._data: dict = backing if backing is not None else {}

    def set(self, sys_id: str, verdict: str) -> None:
        """Set verdict for a sys_id. Raises ValueError for invalid verdicts."""
        if verdict not in _VALID_VERDICTS:
            raise ValueError(
                f"Invalid triage verdict {verdict!r}; must be one of {sorted(_VALID_VERDICTS)}"
            )
        self._data[sys_id] = verdict

    def set_bulk(self, sys_ids: list, verdict: str) -> None:
        """Set the same verdict for multiple sys_ids. Raises ValueError for invalid verdicts."""
        if verdict not in _VALID_VERDICTS:
            raise ValueError(
                f"Invalid triage verdict {verdict!r}; must be one of {sorted(_VALID_VERDICTS)}"
            )
        for sid in sys_ids:
            self._data[sid] = verdict

    def get(self, sys_id: str) -> Optional[str]:
        """Return the verdict for sys_id, or None if not triaged."""
        return self._data.get(sys_id)

    def pop(self, sys_id: str, default: Optional[str] = None) -> Optional[str]:
        """Take the verdict off sys_id and return it (*default* when there was none)."""
        return self._data.pop(sys_id, default)

    def reset(self) -> None:
        """Clear all triage verdicts (another fragment, or Start over)."""
        self._data.clear()

    def __len__(self) -> int:
        return len(self._data)

    def __contains__(self, sys_id: str) -> bool:
        return sys_id in self._data


def make_triage_state() -> TriageState:
    """Factory for a fresh in-memory triage state object."""
    return TriageState()


# ---------------------------------------------------------------------------
# Filter predicates (applied before pagination)
# ---------------------------------------------------------------------------

def compute_filtered(
    all_candidates: list,
    filter_state: dict,
    enrichment: dict,
    triage: dict,
    hebrew: Optional[bool] = None,
    *,
    criteria_matched: Optional[set] = None,
    catalogue_ok: bool = True,
    spacing_of: Optional[Callable] = None,
) -> list:
    """Apply filter_state predicates to all_candidates and return the filtered list.

    Pure function — no closures over module globals; headlessly testable (pass
    *hebrew*; None reads the visitor's UI language, used only to order by domain).

    Args:
        all_candidates: Full list of Candidate objects.
        filter_state:   Dict with keys:
                          - criteria: the Manuscript features (shared.catalog_criteria
                            shape); applied through *criteria_matched*
                          - triage_states: list[str] — 'All'/'Not triaged'/'Yes'/'Maybe'/'No'
                          - text_q: str — case-insensitive substring on shelfmark+title
                          - libraries: list[str] — library codes (empty=all)
                          - domains: list[str] — domain keys (empty=all); a
                            parent takes in its branch (domain_path)
                          - libraries_mode / domains_mode: 'show_only' (the
                            default) shows only those; 'hide' leaves them out
                          - order: 'rank' | 'library' | 'domain' | 'spacing' — see below
                          - hide_spacing: leaves out the manuscripts whose line
                            spacing is different (*spacing_of*), never one that
                            was not measured
        enrichment:     dict[sys_id → {width_cm, height_cm, material, domain, ...}]
        triage:         dict[sys_id → 'yes'|'maybe'|'no'] (or TriageState)
        criteria_matched: the manuscripts the features keep (FjmsService.
                          match_result_criteria over the candidates); None when no
                          feature is chosen, or their answer is not known (still
                          checking, or failed: the page says so) -- nothing is
                          filtered by them then, never everything (rule 9)
        catalogue_ok:   False when the catalogue data could not be read: the
                          Domain and line spacing filters, which read it, are not
                          applied then, rather than hiding every candidate (the page says so)
        spacing_of:     sys_id → line_spacing.SpacingMatch, or None while nothing
                          is known of it; without it there is no line spacing

    Returns:
        Filtered list of Candidate objects: in the order of all_candidates, or
        grouped by library, by domain or by line spacing (shared.joins_lab.order_candidates; each
        group keeps that order) when filter_state['order'] asks for it.
    """
    library_ok, domain_ok, rest_ok = _filter_parts(
        filter_state, enrichment, triage, criteria_matched, catalogue_ok, spacing_of)
    out = [c for c in all_candidates if rest_ok(c) and library_ok(c) and domain_ok(c)]

    order = normalize_order(filter_state.get("order"))
    if order != "rank":
        if hebrew is None:
            hebrew = get_language() == "he"
        out = order_candidates(out, order, lambda c: candidate_domain_label(c, enrichment, hebrew), spacing_of)
    return out


def _filter_parts(filter_state: dict, enrichment: dict, triage,
                  criteria_matched: Optional[set] = None, catalogue_ok: bool = True,
                  spacing_of: Optional[Callable] = None):
    """compute_filtered's filters as three predicates on a candidate: Library,
    Domain, and the rest (the Manuscript features among them). Apart, so each
    of Library and Domain can be counted among the candidates the other
    filters keep (facet_options)."""
    text_q = (filter_state.get("text_q") or "").strip().lower()
    triage_states = set(filter_state.get("triage_states") or [])
    libraries = set(filter_state.get("libraries") or [])
    libraries_mode = filter_state.get("libraries_mode")
    # Domain reads the catalogue data (the enrichment), so it stands down when that
    # could not be read: an empty enrichment would hide every candidate.
    domains = set(filter_state.get("domains") or []) if catalogue_ok else set()
    domains_mode = filter_state.get("domains_mode")
    hide_spacing = spacing_of is not None and catalogue_ok and bool(filter_state.get("hide_spacing"))

    def library_ok(c) -> bool:
        # Shown only, or hidden
        return filter_passes(c.library_code, libraries, libraries_mode)

    def domain_ok(c) -> bool:
        # The fragment's first domain, as shown on its card, and the branch it
        # sits in: a chosen parent takes in its whole branch
        return path_passes(domain_path_of(enrichment.get(c.sys_id)), domains, domains_mode)

    def rest_ok(c) -> bool:
        # Text filter (case-insensitive substring on shelfmark + title)
        if text_q:
            shelfmark_l = (getattr(c, "shelfmark", None) or "").lower()
            title_l = (getattr(c, "title", None) or "").lower()
            if text_q not in shelfmark_l and text_q not in title_l:
                return False

        # Manuscript features: checked per manuscript, so every candidate page
        # of a manuscript they keep stays
        if criteria_matched is not None and c.sys_id not in criteria_matched:
            return False

        # Triage-state filter (simplified from three-branch form); both
        # TriageState objects and plain dicts have .get
        if triage_states and "All" not in triage_states:
            verdict = triage.get(c.sys_id)
            verdict_key = verdict.capitalize() if verdict else "Not triaged"
            if verdict_key not in triage_states:
                return False

        # Another line spacing: checked per manuscript, by its closest page
        if hide_spacing:
            match = spacing_of(c.sys_id)
            if match is not None and match.verdict == DIFFERENT_SPACING:
                return False
        return True

    return library_ok, domain_ok, rest_ok


def candidate_domain_label(cand, enrichment: dict, hebrew: bool) -> str:
    """The candidate's domain as the visitor reads it ('' when it has none)."""
    m = enrichment.get(cand.sys_id) or {}
    return domain_label(m.get("domain"), m.get("domain_heb"), hebrew)


def facet_options(all_candidates: list, filter_state: dict, enrichment: dict,
                  triage, hebrew: bool, *,
                  criteria_matched: Optional[set] = None, catalogue_ok: bool = True,
                  spacing_of: Optional[Callable] = None) -> tuple:
    """The Library and Domain filter options, each [(value, label, count, depth)].

    Every library and domain in the results keeps its row; each counts the
    candidates the OTHER filters keep (the features among them: *criteria_matched*,
    *catalogue_ok* and *spacing_of* as for compute_filtered), so choosing domains updates the
    library counts and the other way round. Libraries in code order; domains as a
    tree (shared.joins_lab.domain_tree_options), a parent counting its branch.
    """
    library_ok, domain_ok, rest_ok = _filter_parts(
        filter_state, enrichment, triage, criteria_matched, catalogue_ok, spacing_of)
    return facet_rows(all_candidates, library_ok, domain_ok, rest_ok,
                      lambda c: domain_path_of(enrichment.get(c.sys_id)), hebrew)


def different_spacing_count(all_candidates: list, filter_state: dict, enrichment: dict, triage, *,
                            criteria_matched: Optional[set] = None, spacing_of: Callable) -> int:
    """How many of the results the other filters keep have another line spacing than the fragment: what that
    filter hides, or would."""
    kept = _filter_parts({**filter_state, "hide_spacing": False}, enrichment, triage, criteria_matched)
    return sum(1 for c in all_candidates if all(ok(c) for ok in kept)
               and (match := spacing_of(c.sys_id)) is not None and match.verdict == DIFFERENT_SPACING)


def more_filters_count(filter_state: dict) -> int:
    """How many of the "More filters…" dialog's filters are on.

    Library, Domain and the line spacing are in the toolbar, where the visitor sees them, so they
    do not count. Each Manuscript feature counts as one filter."""
    triage_states = set(filter_state.get("triage_states") or [])
    return len(filter_state.get("criteria") or {}) + sum((
        bool(triage_states) and "All" not in triage_states,
        bool((filter_state.get("text_q") or "").strip()),
    ))


# ---------------------------------------------------------------------------
# Table configuration
# ---------------------------------------------------------------------------

def get_table_columns(text_results: bool = True, spacing: bool = False) -> list:
    """The table's columns, after the box that selects a row. *text_results*: a search's pages, which
    have a matched text, a page and a score; fragments that look alike have none of these. *spacing*: the
    line spacing beside the fragment's.

    All but the mark and the line spacing (it has its place in the bar's Sort) sort; the rows come in the results' own order."""
    def column(name: str, label: str, sortable: bool = True) -> dict:
        return {"name": name, "label": tr(label), "field": name, "sortable": sortable, "align": "left"}

    return [
        column("shelfmark", "Shelfmark"), {**column("holds", "Contents"), "classes": "jl-table-holds"},
        *([column("snippet", "Snippet")] if text_results else []),
        column("material", "Material"), {**column("dimensions", "Dimensions"), "classes": "jl-table-size"},
        *([column("spacing", "Line spacing", sortable=False), column("book", "Same book?", sortable=False)] if spacing else []),
        *([column("page", "Page"), column("score", "Score")] if text_results else []),
        column("triage", "Your marks", sortable=False),
    ]


def get_table_config() -> dict:
    """Return table configuration dict (used by tests to assert multi-select etc.)."""
    return {
        "row_key": "uid",
        "selection": "multiple",
    }


# ---------------------------------------------------------------------------
# Table row builder
# ---------------------------------------------------------------------------

def _make_table_rows(
    candidates: list,
    triage: object,
    enrichment: dict,
    sort_mode: str = "score",
    fits: Optional[dict] = None,
    spacing_of: Optional[Callable] = None,
) -> list:
    """Build row dicts for the ui.table from a candidate list.

    Args:
        candidates:  List of Candidate objects.
        triage:      TriageState or dict[sys_id → verdict].
        enrichment:  dict[sys_id → {width_cm, height_cm, material, ...}].
        sort_mode:   'score' (default, desc), 'vs_rank' (asc when 👁 ON), or
                     'given' (keep the candidates' order: grouped by library/domain).
        fits:        candidate_cards.fits_of: a page's lines at the tear are its snippet.
        spacing_of:  ResultsLook.spacing.

    Returns:
        List of row dicts — each has every column's field plus 'uid' for row identity.
    """
    hebrew = get_language() == "he"

    def _get_verdict(sys_id: str) -> Optional[str]:
        if isinstance(triage, TriageState):
            return triage.get(sys_id)
        return triage.get(sys_id) if isinstance(triage, dict) else None

    rows = []
    for c in candidates:
        m = enrichment.get(c.sys_id, {})
        width_cm = m.get("width_cm")
        height_cm = m.get("height_cm")
        if width_cm is not None and height_cm is not None:
            dims = f"{width_cm:.1f}×{height_cm:.1f} cm"
        else:
            dims = "—"
        material = tr(m["material"]) if m.get("material") else "—"
        verdict = _get_verdict(c.sys_id)
        triage_glyph = _TRIAGE_GLYPHS.get(verdict, "")
        fit = fits.get(c.key) if fits else None
        snippet = getattr(c, "snippet", None) or (torn_lines_text(fit) if fit else "")
        if len(snippet) > 80:
            snippet = snippet[:80] + "..."

        score_val = getattr(c, "score", None)
        score_display = f"{score_val:.2f}" if score_val is not None else "—"
        vs_rank_val = getattr(c, "vs_rank", None)

        rows.append({
            "uid": c.uid,
            "sys_id": c.sys_id,
            "shelfmark": c.shelfmark or "?",
            "holds": subject_line(c, candidate_domain_label(c, enrichment, hebrew))[0],
            "shelfmark_raw": c.shelfmark or "?",
            "score": score_display,
            "score_sort": score_val if score_val is not None else 0.0,
            "snippet": snippet,
            "material": material,
            "dimensions": dims,
            **({"spacing": spacing_cell(spacing_of(c.sys_id)), "book": page_cell(spacing_of(c.sys_id))} if spacing_of else {}),
            "page": c.page if c.page is not None else "—",
            "triage": triage_glyph,
            "vs_rank": vs_rank_val if vs_rank_val is not None else 9999,
        })

    # Sort
    if sort_mode == "given":
        pass
    elif sort_mode == "vs_rank":
        rows.sort(key=lambda r: r["vs_rank"])
    else:
        # Default: score descending
        rows.sort(key=lambda r: r["score_sort"], reverse=True)

    return rows


#: A thumbnail's route while NLI's breaker is open: each library's own proxy (they resolve from
#: the local cross-reference sidecar and the library's IIIF, not NLI); any other library, NLI's.
_OUTAGE_PROXY_BY_LIBRARY = {
    'CUL': '/api/cambridge_image',
    'Manchester': '/api/manchester_image',
    'JTS': '/api/jts_image',
    'Oxford': '/api/oxford_image',
}


def build_thumbnail_url(
    sys_id: str,
    page: Optional[int],
    shelfmark: str = "",
    library_code: str = "",
    width: int = 300,
    *,
    full_size: bool = False,
) -> Optional[str]:
    """Derive a proxy thumbnail URL for a candidate.

    Mirrors search_results.py:645-681 IN FULL (includes Oxford fork).

    Returns:
        A proxy URL string, or None for synthetic sys_ids (no proxy image exists).

    Rules:
        1. Synthetic sys_ids → None (placeholder path only).
        2. Oxford manuscripts (is_oxford_manuscript) → the Bodleian's thumbnail through
           /api/bodleian_image when derivable (its full image with ``full_size``: a large
           view, whose address has no width to raise), else /api/oxford_image/{sys_id}?page=...
           NOT the NLI proxy, and never the Bodleian's own address (GS-255).
        3. Everything else → /api/nli_image_by_sysid/{sys_id}?page=...&width=300 while
           NLI is UP; when the NLI breaker is OPEN (NLI down), route by
           library_code to the provider proxy (/api/cambridge_image, etc.) so CUDL/
           Manchester/JTS thumbnails still resolve during an NLI outage.
        4. NEVER a direct iiif.nli.org.il URL.
    """
    page_idx = max(0, (page or 1) - 1)

    # Synthetic sys_ids: the proxy returns 204 (no image).  Skip URL entirely.
    if is_synthetic_sys_id(sys_id):
        return None

    # Oxford fork: the Bodleian's thumbnail through /api/bodleian_image, or /api/oxford_image.
    try:
        is_oxford = is_oxford_manuscript(shelfmark, library_code)
    except Exception:
        is_oxford = False

    if is_oxford:
        try:
            ox_url = get_oxford_image_src(shelfmark, page_idx, thumbnail=not full_size)
        except Exception:
            ox_url = ""
        if ox_url:
            return ox_url  # never the Bodleian's own address (GS-255)
        return f"/api/oxford_image/{sys_id}?page={page_idx}"

    # Non-Oxford providers (Cambridge/CUDL, Manchester, JTS):
    # When NLI's image API is DOWN (breaker OPEN) route the thumbnail to
    # the provider's OWN proxy (resolved from the local crossref sidecar + CUDL/
    # LUNA/Figgy — independent of NLI) instead of the NLI proxy that would 404. The
    # provider proxies enrich-on-demand when their cache is cold (web/api.py). When
    # NLI is UP, keep the fast crossref-resolved NLI proxy (no enrich) so the common
    # path is unchanged and provider resolution is only paid during an actual outage.
    try:
        from shared import nli_circuit_breaker
        _nli_down = nli_circuit_breaker.is_open()
    except Exception:
        _nli_down = False
    if _nli_down and library_code:
        # The library's own proxy (it was /api/browse's table until that took
        # shared/search_serializer.py::page_image_route).
        base = _OUTAGE_PROXY_BY_LIBRARY.get(library_code, '/api/nli_image_by_sysid')
        return f"{base}/{sys_id}?page={page_idx}&width={width}"
    return f"/api/nli_image_by_sysid/{sys_id}?page={page_idx}&width={width}"


def build_browse_url(cand) -> str:
    """Build the /browse deep-link URL for a candidate.

    Includes &page=N only when cand.page is set.
    """
    url = f"/browse?sys_id={cand.sys_id}"
    if cand.page is not None:
        url += f"&page={cand.page}"
    return url


def subject_line(cand, domain: str) -> tuple:
    """(what the manuscript holds in one line, the whole of it): its domain, then its title."""
    title = (cand.title or "").strip()
    parts = [part for part in (domain, title if title != domain else "") if part]
    line = " · ".join(parts)
    return line, line


def cap_candidates(
    candidates: list,
    max_rendered: int = _MAX_RENDERED_CANDIDATES,
) -> tuple:
    """Decide how many candidate cards to render (WebSocket-safety cap).

    Pure helper (headlessly testable) so the render-cap decision is not buried
    in the NiceGUI render path.

    Returns:
        (to_render, total) where ``to_render`` is the (possibly sliced) list and
        ``total`` is the full count.  ``len(to_render) < total`` signals the
        caller to show a "showing first N" truncation notice.
    """
    total = len(candidates)
    if total > max_rendered:
        return candidates[:max_rendered], total
    return candidates, total


# ---------------------------------------------------------------------------
# Filter dialog (opens as ui.dialog popover)
# ---------------------------------------------------------------------------

def open_filter_dialog(
    filter_state: dict,
    on_apply: Callable,
    on_reset: Callable,
    *,
    fjms: Optional[Callable] = None,
    corpus=None,
    within: Optional[Callable] = None,
) -> None:
    """Open the "More filters…" dialog.

    Library, Domain and the line spacing are not here: they sit in the results toolbar
    because nobody found them in the dialog, and Reset leaves them as they are.
    Material and size are Manuscript features (one place for
    each filter): the dialog's "Manuscript features" button opens their window.

    Args:
        filter_state:     Current filter state dict (mutated in place on Apply).
        on_apply:         Called after Apply closes the dialog.
        on_reset:         Called after Reset closes the dialog.
        fjms:             Returns the FJMS service; without it, no features button.
        corpus:           The corpus for the features' value lists (as
                          filter_panel.corpus_universe).
        within:           Returns the candidates' manuscripts: the features' total
                          counts among them.
    """
    # The features chosen in their window wait here until Apply.
    draft = {"criteria": dict(filter_state.get("criteria") or {})}

    with ui.dialog() as dlg, ui.card().classes("p-4 gap-4").style("min-width:360px;"):
        dlg.on("hide", lambda _: dlg.delete())
        ui.label(tr("Filters")).classes("text-base font-semibold")

        # 1. Manuscript features: material, size, script, ... (their own window)
        if fjms is not None:
            from web.components.criteria_panel import CriteriaControl
            CriteriaControl(
                get_criteria=lambda: draft["criteria"],
                on_apply=lambda criteria: draft.update(criteria=criteria),
                fjms=fjms, universe=corpus, within=within, mark="joins-criteria",
            ).build()
            ui.label(tr("Features are checked per manuscript: every candidate page of a "
                        "matching manuscript stays.")).classes("text-xs").style(
                "color: var(--text-muted); max-width: 360px; white-space: normal;")

        # 2. Triage state (multi-select)
        # Values stay the English keys the filter compares against; only the
        # labels are translated (they were shown in English to Hebrew users).
        triage_opts = {"All": tr("All"), "Not triaged": tr("Not marked"), "Yes": tr("Fits"),
                       "Maybe": tr("Maybe"), "No": tr("No")}
        tri_sel = ui.select(
            options=triage_opts,
            value=list(filter_state.get("triage_states") or []),
            label=tr("Your marks"),
            multiple=True,
        ).props("dense outlined use-chips").classes("w-full")

        # 3. Text filter
        text_inp = ui.input(
            placeholder=tr("Filter by shelfmark…"),
            value=filter_state.get("text_q", ""),
        ).props("dense outlined").classes("w-full")

        with ui.row().classes("justify-end gap-2 mt-2"):
            def _do_reset():
                filter_state.update({
                    "criteria": {},
                    "triage_states": [],
                    "text_q": "",
                })
                dlg.close()
                on_reset()

            def _do_apply():
                filter_state["criteria"] = dict(draft["criteria"])
                filter_state["triage_states"] = list(tri_sel.value or [])
                filter_state["text_q"] = text_inp.value or ""
                dlg.close()
                on_apply()

            ui.button(tr("Reset"), on_click=_do_reset).props("flat")
            ui.button(tr("Apply"), on_click=_do_apply).props("color=primary unelevated")

    dlg.open()


# ---------------------------------------------------------------------------
# Table view renderer (sortable, several rows selectable)
# ---------------------------------------------------------------------------

def create_candidate_table(
    candidates: list,
    triage: object = None,
    enrichment: dict = None,
    sort_mode: str = "score",
    on_compare: Optional[Callable] = None,
    restyle_fn: Optional[Callable] = None,
    on_selection_change: Optional[Callable] = None,
    on_add_to_puzzle: Optional[Callable] = None,
    on_add_to_list: Optional[Callable] = None,
    on_add_as_join: Optional[Callable] = None,
    on_triage_change: Optional[Callable] = None,
    fits: Optional[dict] = None,
    spacing_of: Optional[Callable] = None,
) -> ui.element:
    """Render the multi-select sortable table view of candidates.

    Args:
        fits:              How the pages found from the missing words stand at the tear
                           (candidate_cards.fits_of): their lines are the snippet.
        spacing_of:        ResultsLook.spacing: a column with it.
        candidates:        Filtered (not paginated) list of Candidate objects.
        triage:            TriageState or dict[sys_id → verdict].
        enrichment:        dict[sys_id → {material, width_cm, height_cm, ...}]
        sort_mode:         'score' (default, desc), 'vs_rank' (asc when 👁 ON), or
                           'given' (keep the candidates' order).
        on_compare:        Optional callback(cand) launched on row double-click.
        restyle_fn:        Optional callable(sys_id, triage) for cards shown elsewhere; the
                           table's own marks change at once.
        on_selection_change: Optional Callable[[list], None] — called from the selection
                           handler with the current list of selected sys_ids.  Defaults to
                           None (callers without it are unaffected — backward
                           compat).  joins_lab.py passes this to wire the
                           table selection into the page-level ``_selected`` set so
                           SELECTION-scoped bulk actions (Add-to-Puzzle / Add-to-List)
                           see the same selection.
        on_add_to_puzzle:  Optional Callable[[], None] — invoked when the user clicks
                           "Add to Puzzle" in the bulk action bar.  The caller (joins_lab.py)
                           reads its own ``_selected`` set to build the payload.  Defaults to
                           None (callers without it are unaffected).
                           The button appears in the bulk bar alongside
                           the existing triage buttons (TABLE view only).
        on_add_to_list:    Optional Callable[[], None] — invoked when the user clicks
                           "Add to List" in the bulk action bar.  The caller (joins_lab.py)
                           checks login state and opens the list-picker or login dialog.
                           Defaults to None (callers unaffected).
                           Login-gated; anonymous users see lock icon.
        on_add_as_join:    Optional Callable[[sys_id, shelfmark], None] — invoked when the
                           user clicks "Add as Join" in the bulk action bar.  Add-as-Join is
                           PAIRWISE (anchor + exactly ONE candidate), so the button is ENABLED
                           only when exactly ONE row is selected and disabled otherwise.  The
                           single selected row's sys_id + shelfmark are passed to the callback.
                           Defaults to None (callers without it are unaffected — backward compat).

    Returns:
        The outer ui.element wrapping the table and bulk-triage bar.
    """
    if triage is None:
        triage = {}
    if enrichment is None:
        enrichment = {}

    rows = _make_table_rows(candidates, triage, enrichment, sort_mode=sort_mode, fits=fits, spacing_of=spacing_of)
    columns = get_table_columns(any(row["snippet"] for row in rows), spacing=spacing_of is not None)

    with ui.column().classes("w-full gap-2") as outer:
        # Bulk-triage bar — appears when rows are selected
        bulk_bar = ui.row().classes("gap-2 items-center p-2 flex-wrap").style(
            "background:var(--bg-tertiary); border-radius:4px; display:none;"
        )
        selected_sys_ids: list = []
        # Track the selected rows (sys_id + raw shelfmark) so the single-select
        # Add-as-Join button can resolve the candidate's shelfmark without the
        # badge marker prefix (the table column's "shelfmark" field is prefixed).
        selected_rows: list = []

        with bulk_bar:
            bulk_count_label = ui.label(tr("Mark N selected as:").replace("N", "0"))
            for verdict, word in MARK_WORDS.items():
                _v = verdict

                def _make_bulk_handler(v=_v, _rf=restyle_fn, _otc=on_triage_change):
                    def _handler():
                        if isinstance(triage, TriageState):
                            triage.set_bulk(selected_sys_ids, v)
                        elif isinstance(triage, dict):
                            for sid in selected_sys_ids:
                                triage[sid] = v
                        if _rf is not None:
                            for sid in selected_sys_ids:
                                _rf(sid, triage)
                        for row in table.rows:
                            if row["sys_id"] in selected_sys_ids:
                                row["triage"] = _TRIAGE_GLYPHS[v]
                        table.update()
                        # Persist the bulk verdict change (else lost on restore).
                        if _otc is not None:
                            try:
                                _otc(None, v)
                            except Exception:
                                pass
                    return _handler

                ui.button(tr(word)).props("flat dense no-caps").classes(
                    f"jl-bulk-mark is-{verdict}").on("click", _make_bulk_handler())

            # Add as Join — PAIRWISE (anchor + exactly ONE
            # candidate).  Enabled only when exactly one row is selected; the
            # selection handler toggles its enabled state.  On click it resolves
            # the single selected row's sys_id + raw shelfmark and calls the
            # callback (which handles the anonymous/auth + confirm branching).
            #
            # NOTE: Add-to-Puzzle / Add-to-List for the SELECTION are no
            # longer rendered here.  They moved to the page-level toolbar bar
            # (next to Export) so they work identically in BOTH grid and table
            # view (the table feeds the same page-level _selected set via
            # on_selection_change).  on_add_to_puzzle / on_add_to_list remain in
            # the signature for back-compat but are intentionally unused here.
            add_join_btn = None  # late-bound; toggled by the selection handler
            if on_add_as_join is not None:
                with ui.row().classes("ml-auto items-center gap-2"):
                    def _on_add_join_bulk_click() -> None:
                        if len(selected_rows) != 1:
                            return
                        row = selected_rows[0]
                        sid = row.get("sys_id")
                        sm = row.get("shelfmark_raw") or "?"
                        if sid:
                            on_add_as_join(sid, sm)

                    add_join_btn = ui.button(
                        tr("Add as Join"),
                        icon="add_link",
                        on_click=_on_add_join_bulk_click,
                    ).props("flat color=primary disable")
                    add_join_btn.tooltip(
                        tr("Select exactly one candidate to add as a join")
                    )

        table = ui.table(
            columns=columns,
            rows=rows,
            row_key="uid",
            selection="multiple",
        ).classes("w-full joins-candidate-table")

        # A shelfmark opens Compare, and so does a double click on its row
        if on_compare:
            table.add_slot("body-cell-shelfmark", (
                '<q-td :props="props"><button type="button" class="jl-table-compare" dir="ltr" translate="no" '
                """@click="() => $parent.$emit('compare', props.row)">{{ props.value }}</button></q-td>"""))
            table.on("compare", lambda e: _compare_uid((e.args or {}).get("uid")))

            def _compare_uid(uid) -> None:
                found = next((c for c in candidates if getattr(c, "uid", None) == uid), None)
                if found is not None:
                    on_compare(found)

            def _on_row_dblclick(e):
                # Quasar's row events carry [event, row, index]
                row = e.args[1] if isinstance(e.args, list) and len(e.args) > 1 else e.args
                _compare_uid(row.get("uid") if isinstance(row, dict) else None)
            table.on("rowDblclick", _on_row_dblclick)

        # Track selection for bulk-triage bar
        def _on_selection(e):
            sel = e.args if isinstance(e.args, list) else []
            selected_sys_ids.clear()
            selected_rows.clear()
            for row in sel:
                sys_id = row.get("sys_id")
                if sys_id:
                    selected_sys_ids.append(sys_id)
                    selected_rows.append(row)
            n = len(selected_sys_ids)
            bulk_count_label.set_text(tr("Mark N selected as:").replace("N", str(n)))
            bulk_bar.style("display:flex;" if n > 0 else "display:none;")
            # Add-as-Join is PAIRWISE — enable only on exactly one
            # selected row; disable for 0 or >1 (toggle tooltip to explain the gate).
            if add_join_btn is not None:
                if n == 1:
                    add_join_btn.props(remove="disable")
                    add_join_btn.tooltip(tr("Add as Join"))
                else:
                    add_join_btn.props("disable")
                    add_join_btn.tooltip(
                        tr("Select exactly one candidate to add as a join")
                    )
            # Notify the page-level selection callback so
            # SELECTION-scoped bulk actions (Add-to-Puzzle / Add-to-List) see the
            # current selection.  Backward-compat: skipped when None.
            if on_selection_change is not None:
                try:
                    on_selection_change(list(selected_sys_ids))
                except Exception:
                    pass  # never crash the render path from a callback error

        table.on("selection", _on_selection)

    return outer


def nest_options(sel, depths: list) -> None:
    """Show a select's options as a tree: each indented by its depth (*depths*, in
    option order), the top level in medium weight. NiceGUI sends each option's
    value as its index, which picks its depth; the labels stay plain, so chips
    and the closed select show the bare names."""
    if not any(depths):
        return
    sel.props('popup-content-style="min-width: 18rem"')    # room for long, indented names
    by_index = json.dumps(list(depths))
    sel.add_slot("option", (
        '<q-item v-bind="props.itemProps">'
        '<q-item-section :style="{paddingInlineStart: (' + by_index
        + "[props.opt.value] || 0) * 1.25 + 'em'}\">"
        '<q-item-label :class="' + by_index
        + "[props.opt.value] ? '' : 'text-weight-medium'\">"
        "{{ props.opt.label }}</q-item-label></q-item-section></q-item>"))


def _facet_select(filter_state: dict, key: str, rows: list, label: str,
                  marker: str, ready: bool, on_filter_change: Callable,
                  mode_key: Optional[str] = None):
    """One toolbar filter, Library or Domain: several values, each with its count.

    *rows* are facet_options' [(value, label, count, depth)]; Domain's depths make
    a tree (nest_options). With *mode_key*, the list opens with a Show only | Hide
    switch, kept in filter_state[mode_key]: show only the chosen values, or hide
    them.

    A choice applies when the list closes, not on each click: applying re-renders
    the grid, this select included, which would shut the list after one pick. The
    clear button changes the value with the list shut, so that applies at once.
    """
    current = list(filter_state.get(key) or [])
    mode = ({"value": normalize_filter_mode(filter_state.get(mode_key))}
            if mode_key else None)
    names = {value: name for value, name, _n, _d in rows}
    options = {value: f"{name} ({n})" for value, name, n, _d in rows}
    depths = [depth for *_rest, depth in rows]
    # A value that still filters but is in none of these results (a filter kept
    # from an earlier search) stays listed with a zero count, so it can be seen
    # and cleared; dropped from the list, it would empty the grid out of sight.
    for value in current:
        if value not in options:
            names[value], options[value] = value, f"{value} (0)"
            depths.append(0)
    sel = ui.select(
        options=options, value=current, label=label, multiple=True, clearable=True,
    ).props("dense outlined options-dense").classes("jl-bar-select").mark(marker)
    nest_options(sel, depths)

    def _show(values) -> None:
        # The names alone ("CUL, JTS"), not each option's "CUL (12)". Set directly:
        # a Hebrew domain may hold a quote. Hidden ones say so in the label above
        # them ("Domain · Hiding"), which leaves the narrow field to the names.
        if values:
            sel.props["display-value"] = ", ".join(names[v] for v in values)
        else:
            sel.props.pop("display-value", None)
        if mode is not None:
            hiding = bool(values) and mode["value"] == "hide"
            sel.label = f"{label} · {tr('Hiding')}" if hiding else label

    _show(current)
    if not (ready and options):
        sel.disable()
        return sel

    is_open = {"value": False}

    def _commit() -> None:
        values = list(sel.value or [])
        changed = values != list(filter_state.get(key) or [])
        if mode is not None and mode["value"] != normalize_filter_mode(filter_state.get(mode_key)):
            filter_state[mode_key] = mode["value"]
            changed = True
        if changed:
            filter_state[key] = values
            on_filter_change()

    def _on_value_change(_e) -> None:
        _show(list(sel.value or []))
        sel.update()
        if not is_open["value"]:
            _commit()

    def _on_hide() -> None:
        is_open["value"] = False
        _commit()

    if mode is not None:
        # At the top of the open list; it applies with the picks, when the list closes.
        with sel.add_slot("before-options"):
            switch = ui.toggle(
                {"show_only": tr("Show only"), "hide": tr("Hide")}, value=mode["value"],
            ).props("dense no-caps no-wrap spread").classes("w-full q-pa-xs").mark(f"{marker}-mode")

        def _on_mode_change(e) -> None:
            mode["value"] = normalize_filter_mode(e.value)
            _on_value_change(e)

        switch.on_value_change(_on_mode_change)

    sel.on("popup-show", lambda: is_open.update(value=True))
    sel.on("popup-hide", _on_hide)
    sel.on_value_change(_on_value_change)
    return sel


def filters_on(filter_state: dict) -> int:
    """How many filters are on, the toolbar's own among them (the phone's one Filter button)."""
    return more_filters_count(filter_state) + sum(
        bool(filter_state.get(key)) for key in ("libraries", "domains", "hide_spacing"))


def results_count_text(total: int) -> str:
    """How many results there are. A search finds pages: one manuscript may be among them twice."""
    return tr("1 result") if total == 1 else tr("{count} results").format(count=total)


def _view_controls(look: ResultsLook) -> None:
    """The size of the pictures (cards and rows only), and the switch between them and the table."""
    sizes = list(CARD_SIZES)
    at = sizes.index(normalize_card_size(look.size))
    with ui.element("div").classes("jl-bar-view"):
        if look.on_size is not None and not look.table:
            for step, icon, label in ((-1, "remove", "Smaller images"), (1, "add", "Larger images")):
                to = at + step
                button = ui.button(icon=icon, color=None, on_click=lambda t=to: look.on_size(sizes[t])).props(
                    f'flat dense round aria-label="{tr(label)}"').classes("jl-icon").mark(
                    f"joins-images-{'larger' if step > 0 else 'smaller'}").tooltip(tr(label))
                button.set_enabled(0 <= to < len(sizes))
        if look.on_table is not None:
            with ui.element("div").classes("jl-seg").props(f'role=group aria-label="{tr("Display")}"'):
                shown = ("view_agenda", "Results with their images") if look.rows else (
                    "grid_view", "Results with their images")
                for table, (icon, label) in ((False, shown), (True, ("table_rows", "Results in a table"))):
                    on = table == look.table
                    ui.button(icon=icon, color=None, on_click=lambda t=table: look.on_table(t)).props(
                        f'flat dense aria-label="{tr(label)}" aria-pressed={"true" if on else "false"}'
                    ).classes("jl-seg-item" + (" is-on" if on else "")).mark(
                        f"joins-view-{'table' if table else 'cards'}").tooltip(tr(label))


def suggestions_note() -> str:
    """Where the visual similarity suggestions come from: a fragment without one may look alike too."""
    return tr('The suggestions come from a computer algorithm that went over about half of the Genizah fragments. '
              'They should not be taken as complete.')


def suggestions_tip() -> None:
    """The note as the tooltip of the element whose slot this is called in."""
    ui.tooltip(suggestions_note()).classes("jl-tip")


def look_alike_box(look: ResultsLook) -> None:
    """"Only visual similarity suggestions (3)": beside the count, since it narrows what is counted. With
    none it cannot be checked, but it can always be unchecked."""
    if look.alike is None or look.on_alike is None:
        return
    box = ui.checkbox(f"{tr('Only visual similarity suggestions')} ({look.alike})", value=look.alike_on).props(
        "dense").classes("jl-bar-alike").mark("joins-only-look-alikes")
    with box:
        suggestions_tip()
    box.set_enabled(bool(look.alike or look.alike_on))
    box.on_value_change(lambda e: look.on_alike(bool(e.value)))


def candidates_toolbar(total: int, *, all_candidates: list, filter_state: dict,
                       enrichment: dict, enrichment_ready: bool, triage, order: str,
                       on_order_change: Optional[Callable], on_filter_change: Optional[Callable],
                       on_filter_open: Optional[Callable],
                       criteria_matched: Optional[set] = None, catalogue_ok: bool = True,
                       notices: tuple = (), look: Optional[ResultsLook] = None) -> None:
    """The bar above the results, one line where it fits: how many there are, only those that look
    alike, without those of another line spacing, then Library, Domain, Sort, More filters… and the view. On a
    phone what follows the look-alikes' box waits behind one Filter button.
    Under it, *notices* (filters not applied yet, or that could not be applied): each a text, or what draws it.

    A single result has nothing to filter or sort, so it stands alone, unless a filter made it so.
    """
    look = look or ResultsLook()
    n_filters = filters_on(filter_state)
    with ui.element("div").classes("jl-bar").mark("joins-results-bar"):
        ui.label(look.count_text or results_count_text(total)).classes("jl-bar-count").mark("joins-count")
        if len(all_candidates) > 1 or look.alike_on:
            look_alike_box(look)
        if on_filter_change is not None and look.spacing is not None and (len(all_candidates) > 1 or n_filters):
            def _on_hide_spacing(on: bool) -> None:
                filter_state["hide_spacing"] = on
                on_filter_change()

            unread = not catalogue_ok or (enrichment_ready and look.own_spacing is None)
            hides = None if unread or not enrichment_ready else different_spacing_count(
                all_candidates, filter_state, enrichment, triage, criteria_matched=criteria_matched,
                spacing_of=look.spacing)
            hide_box(look.own_spacing, hides, bool(filter_state.get("hide_spacing")), _on_hide_spacing, unread=unread)
        if len(all_candidates) > 1 or n_filters:
            ui.button(tr("Filter") + (f" ({n_filters})" if n_filters else ""), icon="filter_list").props(
                "outline dense no-caps").classes("jl-bar-toggle").mark("joins-filter-toggle").on(
                "click", js_handler="(e) => e.currentTarget.closest('.jl-bar').classList.toggle('is-open')")
            with ui.element("div").classes("jl-bar-filters"):
                if on_filter_change is not None:
                    lib_opts, dom_opts = facet_options(
                        all_candidates, filter_state, enrichment, triage,
                        get_language() == "he", criteria_matched=criteria_matched,
                        catalogue_ok=catalogue_ok, spacing_of=look.spacing)
                    # Each shows only the chosen values, or hides them, and counts
                    # the candidates the other filters keep.
                    _facet_select(filter_state, "libraries", lib_opts, tr("Library"),
                                  "joins-filter-library", True, on_filter_change,
                                  mode_key="libraries_mode")
                    # Domain comes with the enrichment, so it waits for it.
                    _facet_select(filter_state, "domains", dom_opts, tr("Domain"),
                                  "joins-filter-domain", enrichment_ready, on_filter_change,
                                  mode_key="domains_mode")
                if on_order_change is not None:
                    order_sel = ui.select(
                        {"rank": tr(look.own_order), "library": tr("Library"), "domain": tr("Domain"),
                         **({"spacing": tr("Line spacing"), "book": tr("Similar page")} if look.spacing else {})},
                        value=normalize_order(order), label=tr("Sort"),
                    ).props("dense outlined options-dense").classes("jl-bar-select").mark("joins-order")
                    order_sel.on_value_change(lambda e: on_order_change(normalize_order(e.value)))
                if on_filter_open is not None:
                    n = more_filters_count(filter_state)
                    ui.button(
                        tr("More filters…") + (f" ({n})" if n else ""), on_click=on_filter_open,
                    ).props("flat dense no-caps").classes("jl-link").mark("joins-more-filters").tooltip(
                        tr("Filter candidates"))
                _view_controls(look)
    for notice in notices:
        if callable(notice):
            notice()
            continue
        ui.label(notice).classes("text-sm").style("color: var(--text-secondary);").mark(
            "joins-filter-notice")


# ---------------------------------------------------------------------------
# Public grid factory (paginated; cards or rows)
# ---------------------------------------------------------------------------

def create_candidate_grid(
    candidates: list,
    *,
    on_compare: Optional[Callable] = None,
    triage: object = None,
    page: int = 0,
    # Integration kwargs (joins_lab page wiring)
    enrichment: Optional[dict] = None,
    enrichment_ready: bool = False,
    filter_state: Optional[dict] = None,
    on_page_change: Optional[Callable] = None,
    on_filter_open: Optional[Callable] = None,
    on_restyle_ready: Optional[Callable] = None,
    # Set-as-Anchor (pivots workbench in place)
    on_set_as_anchor: Optional[Callable] = None,
    # Add-as-Join (community write, login-gated)
    on_add_as_join: Optional[Callable] = None,
    # Per-card Add-to-Puzzle (anchor + this candidate)
    on_add_to_puzzle: Optional[Callable] = None,
    # Per-card selection toggle (sys_id, is_selected) → page _selected set
    on_card_select: Optional[Callable] = None,
    selected_sys_ids: Optional[set] = None,
    # Per-card triage verdict change (sys_id, verdict or None) → page persist hook.
    # WITHOUT this the grid mutates the triage dict locally but never persists, so
    # Y/?/X verdicts are lost on a session restore.
    on_triage_change: Optional[Callable] = None,
    # The Sort control beside the Filter button: 'rank' | 'library' | 'domain' | 'spacing'.
    # The candidates arrive already in that order (compute_filtered).
    order: str = "rank",
    on_order_change: Optional[Callable] = None,
    # Cards or rows, their size, the count's words and the view switch.
    look: Optional[ResultsLook] = None,
    # The Library and Domain filters in the toolbar. all_candidates is
    # the list before filtering (their options and counts); on_filter_change() is
    # called after one of them changed filter_state in place.
    all_candidates: Optional[list] = None,
    on_filter_change: Optional[Callable] = None,
    # The Manuscript features' answer and the catalogue data's state,
    # for the toolbar's counts (as compute_filtered), and its notices.
    criteria_matched: Optional[set] = None,
    catalogue_ok: bool = True,
    notices: tuple = (),
) -> ui.element:
    """The results, 24 a page: cards for the fragments that look alike, rows with the matching
    lines for a search (``look.rows``), under the bar with the count and the filters.

    Args:
        candidates:       Full filtered list of shared.joins_lab.Candidate objects.
        on_compare:       Optional callback(cand) for the Compare button — receives the
                          FULL candidate (uid/(sys_id,page)) NOT just sys_id.
        triage:           TriageState or dict[sys_id → verdict]. Shared single source
                          of truth across grid, table, Compare.
        page:             0-indexed page number to render.
        enrichment:       dict[sys_id → {material, width_cm, height_cm, ...}].
        enrichment_ready: True once enrichment batch has completed.
        filter_state:     Current filter dialog state dict.
        on_page_change:   Callback(page: int) for Prev/Next pagination clicks.
        on_filter_open:   Callback() for the More filters… button.
        all_candidates:   The candidates before filtering. With some, a filter that
                          leaves none keeps the toolbar, so it can be undone.
        on_filter_change: Callback() after the toolbar's Library or Domain filter
                          changed filter_state; no such filters without it.
        look:             ResultsLook: cards or rows, their size, the count's words.
        order:            The order shown in the Sort control.
        on_order_change:  Callback(order) when the visitor picks another order; no
                          Sort control without it.
        criteria_matched, catalogue_ok: as for compute_filtered (the toolbar's counts).
        notices:          Lines under the toolbar (filters not applied yet, or that
                          could not be applied).
        on_restyle_ready: Optional callback(show) once the results are built: show(sys_id)
                          makes every card of that manuscript show its mark again (the page
                          calls it for a mark set in Compare).

    Returns:
        The outer ui.column() element wrapping the section header + grid + pagination.
    """
    if triage is None:
        triage = {}
    if enrichment is None:
        enrichment = {}
    if filter_state is None:
        filter_state = {}

    look = look or ResultsLook()
    book = MarkBook(triage)     # this render's own: never shared between visitors

    total = len(candidates)
    page_slice, current_page, total_pages = paginate(candidates, page)

    header = dict(
        all_candidates=list(all_candidates or []), filter_state=filter_state,
        enrichment=enrichment, enrichment_ready=enrichment_ready, triage=triage,
        order=order,
        on_order_change=on_order_change, on_filter_change=on_filter_change,
        on_filter_open=on_filter_open, criteria_matched=criteria_matched,
        catalogue_ok=catalogue_ok, notices=tuple(notices or ()), look=look,
    )

    with ui.column().classes("w-full gap-2") as outer:

        if not candidates and all_candidates:
            # The filters leave none: keep the toolbar, so they can be undone.
            candidates_toolbar(0, **header)
            ui.label(tr("No candidates match these filters.")).classes("text-sm").style(
                "color: var(--text-secondary);"
            ).mark("joins-no-filter-match")
        elif not candidates:
            # Empty state
            ui.label(
                tr("No candidates found. Try different lines or broader terms.")
            ).classes("text-sm").style("color: var(--text-secondary);")
        else:
            # Section header row: the count, the filters, Sort
            candidates_toolbar(total, **header)

            cls, card_px, row_px, width = CARD_SIZES[normalize_card_size(look.size)]
            actions = CardActions(
                on_compare=on_compare, on_set_as_anchor=on_set_as_anchor,
                on_add_as_join=on_add_as_join, on_add_to_puzzle=on_add_to_puzzle,
                on_card_select=on_card_select, on_triage_change=on_triage_change)
            chosen = selected_sys_ids if selected_sys_ids is not None else set()
            hebrew = get_language() == "he"
            draw, px = ((functools.partial(candidate_row, hits=look.hits, fits=look.fits), row_px) if look.rows
                        else (candidate_card, card_px))
            with ui.element("div").classes(f"{'jl-rows' if look.rows else 'jl-cards'} {cls}").mark(
                    "joins-candidate-grid"):
                for cand in page_slice:
                    line, tip = subject_line(cand, candidate_domain_label(cand, enrichment, hebrew))
                    draw(cand, book=book, actions=actions,
                         thumb_url=build_thumbnail_url(
                             cand.sys_id, cand.page, shelfmark=cand.shelfmark,
                             library_code=cand.library_code, width=width),
                         browse_url=build_browse_url(cand),
                         line=line, tip=tip, px=px, selected=cand.sys_id in chosen,
                         spacing=look.spacing(cand.sys_id) if look.spacing else None)

            # Pagination controls: ‹ Prev | Page N of M | Next ›
            if total_pages > 1:
                _cp = current_page  # capture for closures

                def _prev_click(_cp=_cp):
                    if on_page_change is not None and _cp > 0:
                        on_page_change(_cp - 1)

                def _next_click(_cp=_cp, _tp=total_pages):
                    if on_page_change is not None and _cp < _tp - 1:
                        on_page_change(_cp + 1)

                # The document is right to left in Hebrew, so the row turns by itself: ‹ Prev (הקודם)
                # on the right and Next › (הבא) on the left. Reversing it here turned it back.
                with ui.row().classes("w-full items-center justify-center gap-2 mt-2"):
                    ui.button(tr("‹ Prev"), on_click=_prev_click).props("flat dense").props(
                        "disable" if current_page == 0 else ""
                    )
                    ui.label(tr("Page N of M").replace("N", str(current_page + 1)).replace("M", str(total_pages))).classes("text-sm")
                    ui.button(tr("Next ›"), on_click=_next_click).props("flat dense").props(
                        "disable" if current_page >= total_pages - 1 else ""
                    )

    # Expose the render-scoped restyle fn to the caller so Compare verdicts
    # can update card borders without a full re-render.
    if on_restyle_ready is not None:
        try:
            on_restyle_ready(book.show)
        except Exception:
            pass

    return outer
