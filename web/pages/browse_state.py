# -*- coding: utf-8 -*-
"""
Browse State Classes and Helpers

Extracted from web/pages/browse.py.
Contains BrowseState class and the module-level _crossref_cache (bounded).

This module has ZERO UI (nicegui.ui) dependencies -- it only holds state
and pure logic.
"""
from __future__ import annotations

import asyncio
import logging
from typing import Any, Optional, List, Dict

from shared.synthetic_sys_id import is_synthetic_sys_id
from web.api import _TTLMemoryCache, register_runtime_cache_stats
from web.safe_storage import safe_user_get, safe_user_set, safe_user_pop
from web.services import BrowsePage, DocumentPage

logger = logging.getLogger(__name__)


# The image zoom. PostHog's 30 days to 2026-11-03 held 50 rage
# clicks by 19 readers on /browse's + button: each click added a linear 0.25
# and went through a server round-trip. Now every step is multiplicative and
# the browser applies it at once (web/static/manuscript_viewer.js carries the
# same numbers; tests/test_browse_zoom_steps.py keeps the two in step). The
# page only hears the level afterwards, through the ``browse_zoom`` event, so a
# rebuilt page (Prev/Next, Show Metadata, Edit) draws the image at the zoom the
# reader sees.
ZOOM_FACTOR = 1.5
ZOOM_MIN = 0.25
ZOOM_MAX = 8.0
DOUBLE_CLICK_ZOOM = 2.0


def clamp_zoom(level: float) -> float:
    """``level`` held to the viewer's range; a value that is not a finite number is 1.0."""
    try:
        level = float(level)
    except (TypeError, ValueError):
        return 1.0
    if level != level or level in (float('inf'), float('-inf')):
        return 1.0
    return max(ZOOM_MIN, min(ZOOM_MAX, level))


def zoom_step(level: float, direction: int) -> float:
    """The level one click from ``level``: in (``direction`` > 0) or out (< 0), by ZOOM_FACTOR, clamped."""
    factor = ZOOM_FACTOR if direction > 0 else 1.0 / ZOOM_FACTOR
    return clamp_zoom(clamp_zoom(level) * factor)


def zoom_percent(level: float) -> int:
    """The figure the toolbar shows for ``level``: 1.5 -> 150, 3.375 -> 338."""
    return int(round(clamp_zoom(level) * 100))


# Free rotation. The slider runs from -180 to 180 so a small
# tilt either way sits beside the middle, where the page is upright; the 90°
# buttons land in the same range (`normalize_rotation`).
ROTATION_MIN = -180
ROTATION_MAX = 180


def normalize_rotation(degrees) -> int:
    """``degrees`` as a whole angle in (-180, 180]: 270 -> -90, -180 -> 180, 450 -> 90.
    A value that is not a finite number is 0."""
    try:
        angle = int(round(float(degrees)))
    except (TypeError, ValueError, OverflowError):
        return 0
    angle %= 360
    return angle - 360 if angle > 180 else angle


def clamp_rotation(degrees) -> int:
    """A slider's angle held to ROTATION_MIN..ROTATION_MAX as a whole number; not a finite number -> 0.
    Unlike `normalize_rotation` it keeps -180 as -180, so a slider dragged to its end stays there."""
    try:
        angle = int(round(float(degrees)))
    except (TypeError, ValueError, OverflowError):
        return 0
    return max(ROTATION_MIN, min(ROTATION_MAX, angle))


# The image adjustments: each slider's range and its untouched value (gamma in
# hundredths, as its slider runs). manuscript_viewer.js applies them.
ADJUST_RANGES = {'brightness': (-100, 100), 'contrast': (-100, 100), 'gamma': (20, 300)}
ADJUST_DEFAULTS = {'brightness': 0, 'contrast': 0, 'gamma': 100}


def clamp_adjustment(kind: str, value) -> int:
    """A slider's value held to its range as a whole number; not a finite number -> its default."""
    low, high = ADJUST_RANGES[kind]
    try:
        number = int(round(float(value)))
    except (TypeError, ValueError, OverflowError):
        return ADJUST_DEFAULTS[kind]
    return max(low, min(high, number))


def reset_adjustments(state: 'BrowseState') -> None:
    """Brightness, contrast, gamma and invert back to untouched."""
    for kind, value in ADJUST_DEFAULTS.items():
        setattr(state, kind, value)
    state.invert = False


def reset_view(state: 'BrowseState') -> None:
    """A new image opens as a new one: the whole page, upright and unadjusted. A page turn,
    another library's photograph and another manuscript are each a new image: what the
    reader set for one is not what the next needs (decided 2026-12-13)."""
    state.zoom_level = 1.0
    state.rotation = 0
    reset_adjustments(state)


def image_key(page) -> tuple | None:
    """Which page is on screen, to tell a new image from a reload of the same page (after a
    correction or a comment), which keeps the view. None before the first page."""
    if page is None:
        return None
    return (page.sys_id, page.uid, page.p_num)


def page_has_reading_view(page) -> bool:
    """Whether the reading view offers its versions, Edit, Comment, Notes and Joins for ``page``.

    A page without an automatic transcription gets them too, its automatic text taken as empty, so an FGP or PGP
    edition of the page shows by the usual default rule. Not a synthetic catalogue-only record:
    there is no page to read or correct (corrections for those stay deferred)."""
    return page is not None and (bool(page.text) or not is_synthetic_sys_id(page.sys_id))


class BrowseState:
    """Holds the state for the browse page."""

    def __init__(self):
        self.shelfmark_query: str = ''
        self.current_page: Optional[BrowsePage] = None
        self.sys_id: Optional[str] = None
        self.is_loading: bool = False
        self.error: Optional[str] = None
        self.search_error: Optional[str] = None  # Inline error for shelfmark not found
        self.zoom_level: float = 1.0
        # The number of the last `browse_zoom` report heard (the viewer's
        # `reportSeq`), drawn on the image as `data-zoom-seq`.
        self.zoom_seq: int = 0
        self.rotation: int = 0
        # The image adjustments as the sliders show them (gamma in hundredths).
        # They are applied in the browser and heard here, so a page turn or a
        # rebuild draws the sliders where the reader left them; another
        # manuscript starts from these defaults (`reset_view`).
        self.brightness: int = 0
        self.contrast: int = 0
        self.gamma: int = 100
        self.invert: bool = False
        # The adjustment row behind `tune`, open or closed.
        self.adjust_open: bool = False
        # The image's full screen (F): kept here, not only as a class in the
        # browser, so a rebuilt page (Prev/Next, the arrow keys) stays in it.
        self.image_fullscreen: bool = False
        # The reading mode (F; web/pages/browse_reading.py), and which pane a phone shows in it:
        # the page's, so a page turn stays in it.
        self.reading_mode: bool = False
        self.reading_pane: str = 'image'
        self.highlight_terms: Optional[str] = None
        # (sys_id, p_num) the `?highlight=` phrase arrived for. The
        # `must_contain` override applies on that folio only; None until the
        # first folio claims it.
        self.highlight_scope: Optional[tuple] = None
        # A scholarly transcription's hit (?version=&span=, web/pages/browse_editions.py):
        # {'version', 'span', 'scope', 'resolved', 'stale', 'mark', 'occurrence', 'notified'};
        # the first folio rendered owns it, as highlight_scope does.
        self.edition_target: Optional[dict] = None
        # The exact stretch to mark while that edition is the text shown.
        self.exact_mark: Optional[dict] = None
        self.page_input_value: int = 1
        self.view_all: bool = False
        self.full_manuscript: List[DocumentPage] = []
        # each page's image in All pages, beside its text (web/pages/browse_all_pages.py::page_images)
        self.full_manuscript_images: List[dict] = []
        # Edit state
        self.edit_mode: bool = False
        self.edit_text: str = ""
        self.edit_notes: str = ""
        self.original_edit_text: str = ""  # Text when editing started
        self.draft_saved: bool = False
        self.draft_id: Optional[str] = None
        # The page the edit belongs to (web/pages/browse_correction_edit.py, GS-5): every
        # correction write files under it, never under the page on screen.
        self.edit_page = None
        # Edits the reader turned away from that could not be kept as drafts, by page; each reopens
        # in the editor when its page is shown again.
        self.unkept: dict = {}
        # Edits being kept as drafts right now, by page; Edit on such a page reopens the edit itself.
        self.keeping: dict = {}
        self.edit_loading: bool = False
        # One correction or draft write at a time (the write runs off the loop,
        # so a second click would otherwise start a second write: two drafts).
        self.correction_lock = asyncio.Lock()
        self.error_message: Optional[str] = None
        self.fullscreen_edit: bool = False  # Fullscreen edit mode
        # PGP transcription data
        self.pgp_transcription: Optional[Dict[str, Any]] = None
        # PGP metadata for display in metadata panel
        self.pgp_metadata: Optional[Dict[str, Any]] = None
        # Multi-source data (all editions and translations for this document)
        self.all_sources: Optional[List[Dict[str, Any]]] = None
        # Whole-manuscript HTR text for the FGP default-coverage check
        # (populated only when a whole-document FGP edition is present).
        self.fgp_full_htr_text: Optional[str] = None
        # Joined fragments view mode
        self.view_joined: bool = False
        self.joined_fragments_info: list = []  # [{shelfmark, sys_id}]
        self.joined_pgpid: Optional[int] = None
        # Reading desk entries (v3 enhanced joined view)
        self.reading_desk_entries: list = []
        # Each entry: {sys_id, shelfmark, pages: [{p_num, text, full_header, fl_id}], sources: [], pgp_doc: {}}
        self.reading_desk_selected_sources: dict = {}  # sys_id -> selected source index
        # The desk left for one of its fragments, on this page (``keep_desk_to_return``)
        self.desk_left: Optional[dict] = None
        # Volume-aware browse (multi-IE manuscripts)
        self.volume_ie: Optional[str] = None  # Active IE; None = default (all pages)
        # Source switching state: 'nli' (default), 'cambridge', 'manchester', or 'jts'
        self.active_source: str = 'nli'
        self.source_user_override: bool = False  # True when user explicitly clicked a source button
        # Pre-fetched FJMS metadata (populated in load_page, consumed in update_content)
        self.fjms_data: Optional[Dict[str, Any]] = None
        # Pre-fetched crossref metadata (populated in _load_enrichment, consumed in update_content)
        self.crossref_data: Optional[Dict[str, Any]] = None
        # Enrichment loading state (two-phase async loading)
        self.enrichment_loaded: bool = False
        self.enrichment_loading: bool = False
        # Title translation (populated in load_page)
        self.title_translation: Optional[Dict[str, str]] = None
        self.oxford_translations: Dict[str, str] = {}  # english_text -> hebrew_text


# Module-level crossref cache: keyed by sys_id, shared by every visitor. Crossref
# data is read-only public metadata, safe to share. Lives in browse_state.py (not
# browse_enrichment.py) because both browse.py and browse_enrichment.py import it
# -- shared module avoids circular imports.
#
# Bounded: it was a plain dict with one entry per manuscript browsed and no
# eviction, so a crawler walking the sitemap's ~255,000 /browse URLs grew it until
# the next restart. `_TTLMemoryCache` (web/api.py) evicts by age, entry count and
# approximate bytes, LRU first, and reports itself in /_internal/memstat
# (runtime_caches.browse_crossref). The data changes only with a new sidecar, so
# the TTL is long; the bounds are what keeps memory flat.
CROSSREF_CACHE_TTL_S = 6 * 60 * 60
CROSSREF_CACHE_MAX_ENTRIES = 5000
CROSSREF_CACHE_MAX_BYTES = 16 * 1024 * 1024
_crossref_cache = _TTLMemoryCache(
    'browse_crossref', ttl_seconds=CROSSREF_CACHE_TTL_S,
    max_entries=CROSSREF_CACHE_MAX_ENTRIES, max_bytes=CROSSREF_CACHE_MAX_BYTES,
)
register_runtime_cache_stats('browse_crossref', _crossref_cache.stats)


# ---------------------------------------------------------------------------
# Browse snapshot helpers
# ---------------------------------------------------------------------------

_BROWSE_SNAPSHOT_VERSION = 1


def restore_browse_snapshot(state: 'BrowseState') -> tuple:
    """Hydrate browse snapshot fields; return raw (position, reading_desk) dicts.

    Returns a tuple (saved_position, saved_reading_desk). The bootstrap caller
    feeds BOTH directly into resolve_browse_bootstrap() - this avoids a second
    app.storage.user.get() in the bootstrap block.

    IMPORTANT - partial restore only:
    This helper does NOT replace the live `_restore_reading_desk_state()`
    function in browse.py. The saved `reading_desk_state` only stores
    minimal `{sys_id, shelfmark}` per entry; rebuilding fully-populated
    page/source structures requires the existing `_restore_reading_desk_state()`
    local helper (which refetches pages and enrichment). This helper's role
    is strictly to:
      (a) return the raw dicts for bootstrap precedence resolution
      (b) validate version stamp and reset on mismatch
      (c) be the single-read-path so bootstrap does not double-read storage
    Caller then decides whether to invoke _restore_reading_desk_state().

    Silently discards snapshot if version stamp is missing or stale.
    Volume_ie validation is left to the caller - it requires
    querying get_volumes_for_sys_id() which is not in this module's deps.

    NOTE (tab stomping limitation): version stamp prevents
    cross-VERSION corruption, not same-version Tab-B-overwrites-Tab-A.
    True per-tab isolation is not provided.
    """
    # NiceGUI raises AssertionError "user storage for {uuid} should be created
    # before accessing it" when the session was pruned mid-flight (10s
    # prune_user_storage scheduler races with a fresh page handler). The
    # safe_user_get helper centralizes that guard — it returns the default
    # value on AssertionError instead of bubbling a 500 to the user.
    #
    # browse_position and reading_desk_state
    # are read INDEPENDENTLY via separate safe_user_get calls — one being
    # absent must NOT short-circuit the other. All 4 raw access
    # sites in this function had Class A try/except wrappers (caught only
    # storage prune AssertionError with default-fallback bodies); all 4
    # collapsed cleanly into safe_user_get / safe_user_set.
    stored_version = safe_user_get('browse_snapshot_schema_version', 0)
    if stored_version == 0:
        # Older snapshots have no version stamp. Adopt the legacy payload
        # once by stamping to the current version; otherwise returning users
        # would have their reading_desk_state / browse_position silently wiped
        # on the first post-upgrade load.
        safe_user_set('browse_snapshot_schema_version', _BROWSE_SNAPSHOT_VERSION)
    elif stored_version != _BROWSE_SNAPSHOT_VERSION:
        clear_browse_snapshot()
        return (None, None)

    # M2: read browse_position and reading_desk_state INDEPENDENTLY. Either
    # can be present without the other (e.g., single-page browse left a
    # browse_position but no reading_desk_state). A missing browse_position
    # must NOT cause reading_desk_state to be returned as None — the test
    # test_clear_snapshot_keep_position_preserves_position exercises the
    # inverse case (position present, desk absent).
    saved_position = None
    saved_desk = None
    pos = safe_user_get('browse_position')
    if pos and pos.get('sys_id'):
        saved_position = pos
    desk = safe_user_get('reading_desk_state')
    if desk and desk.get('entries'):
        saved_desk = desk

    return (saved_position, saved_desk)


def desk_data(state: 'BrowseState') -> dict:
    """The desk as it is kept: its fragments, its document and the reader's choices on it."""
    return {
        'entries': [{'sys_id': e.get('sys_id', ''), 'shelfmark': e.get('shelfmark', '')}
                    for e in state.reading_desk_entries],
        'pgpid': state.joined_pgpid,
        'selected_sources': state.reading_desk_selected_sources or {},
    }


# The desk left for one of its fragments (a click on a shelfmark in the Reading Desk
# opened it in Browse, and the desk was gone). Kept apart from ``reading_desk_state``, the desk on screen,
# which every page drawn outside the desk drops; while it is kept, Browse offers "Back to the Reading Desk".
# A desk opened or brought back takes its place (``forget_desk_to_return``). On the page (``state.desk_left``)
# always; for the next visit too only while the reader keeps their state between sessions, as the desk
# itself (``session_persistence_enabled``).
DESK_LEFT_KEY = 'reading_desk_left'


def _persisting() -> bool:
    return bool(safe_user_get('session_persistence_enabled', True))


def keep_desk_to_return(state: 'BrowseState') -> None:
    if not state.reading_desk_entries:
        return
    state.desk_left = desk_data(state)
    if _persisting():
        safe_user_set(DESK_LEFT_KEY, state.desk_left)


def desk_to_return(state: Optional['BrowseState'] = None) -> Optional[dict]:
    held = getattr(state, 'desk_left', None)
    if isinstance(held, dict) and held.get('entries'):
        return held
    if not _persisting():
        return None
    saved = safe_user_get(DESK_LEFT_KEY)
    return saved if isinstance(saved, dict) and saved.get('entries') else None


def forget_desk_to_return(state: Optional['BrowseState'] = None) -> None:
    if state is not None:
        state.desk_left = None
    safe_user_pop(DESK_LEFT_KEY, None)



def persist_browse_snapshot(state: 'BrowseState', page=None) -> None:
    """Serialize browse position and reading desk state to app.storage.user.

    Replaces the inline writes at browse.py:~777-785 (browse_position)
    and browse.py:~1056-1074 (reading desk).

    Args:
        state: BrowseState with reading desk + sys_id / volume_ie fields.
        page:  BrowsePage object (for shelfmark / p_num extraction). Optional:
               if None, only reading-desk half is persisted.
    """
    # The OUTER wrapper around session_persistence_enabled is Class A
    # (storage-only gate); collapses to safe_user_get which absorbs
    # AssertionError internally. The INNER wrapper around the multi-key
    # writes is Class B and PRESERVED — it covers dict construction
    # (`{'sys_id': state.sys_id, ...}`), conditional logic
    # (`if page is not None and state.sys_id:` /
    # `if state.view_joined and state.reading_desk_entries:`), and the
    # list-comprehension over reading_desk_entries. Each of those can raise
    # AttributeError / KeyError / TypeError on malformed state regardless
    # of session-storage health. Only the raw storage calls inside the
    # inner try are swapped for safe_user_set / safe_user_pop.
    if not safe_user_get('session_persistence_enabled', True):
        return
    try:
        safe_user_set('browse_snapshot_schema_version', _BROWSE_SNAPSHOT_VERSION)

        # Position (browse.py:777-785 analog).
        if page is not None and state.sys_id:
            safe_user_set('browse_position', {
                'sys_id': state.sys_id,
                'p_num': getattr(page, 'p_num', 1),
                'shelfmark': getattr(page, 'shelfmark', ''),
                'volume_ie': state.volume_ie,
            })

        # Reading desk (browse.py:1056-1074 analog).
        if state.view_joined and state.reading_desk_entries:
            safe_user_set('reading_desk_state', desk_data(state))
        else:
            safe_user_pop('reading_desk_state', None)
    except Exception as e:
        logger.error(f"[BrowseSnapshot] Error persisting state: {e}")


def clear_browse_snapshot(keep_position: bool = False) -> None:
    """Wipe browse snapshot keys.

    Args:
        keep_position: When True, preserve 'browse_position'. Intended for
            sites that only want to drop the reading desk (exit joined view,
            stale-desk clear on explicit ?sys_id= navigation). Default False
            preserves pre-refactor behavior for stale-version resets, which
            wipe everything including the stamp so a fresh session starts
            clean.
    """
    keys = ['reading_desk_state']
    if not keep_position:
        keys.extend(('browse_position', 'browse_snapshot_schema_version', DESK_LEFT_KEY))
    for key in keys:
        # Class A wrapper collapsed — safe_user_pop absorbs prune-race AssertionError.
        safe_user_pop(key, None)
