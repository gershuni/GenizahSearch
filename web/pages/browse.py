# -*- coding: utf-8 -*-
"""
Professional Manuscript Viewer page for GenizahSearch web application.

Features:
- Two-panel layout with image viewer and transcription
- IIIF image support with zoom controls
- Navigation controls with keyboard shortcuts hint
- RTL Hebrew text display with search term highlighting
- Metadata header with external links
"""

import json
import logging
import time

from nicegui import background_tasks, ui, run
from typing import Optional
import asyncio
import re
import weakref
import html as html_module
from web.components.bodleian_links import render_bodleian_links
from urllib.parse import quote
from shared.fgp_service import (
    number_repeated_labels, source_provider, source_relation_kind,
)
from shared.transcription_credits import resolve_transcription_credit
from shared.shelfmark_tree_limits import desk_pages_function, limit_for, refusal_message
from shared.export_utils import GENIZAHSEARCH_URL
from shared.blau_service import get_blau_service
from shared.arabic_service import get_arabic_service
from shared.friedman_service import get_friedman_service
from web.components.dictionary_lookup import DictionaryLookup
from web.analytics import posthog_capture
from web.citation_chip import browse_page_citation, retrieved_today, set_page_citation

logger = logging.getLogger(__name__)

#: Manuscripts one confirm of the shelf picker adds to the Reading Desk (handoff DX5): each loads
#: a whole manuscript; the rest stay chosen for the next.


def _lists_mgr_now():
    """The reader's lists manager, made per access (the picker's "Save as a list")."""
    from web.state import state as app_state
    return app_state.lists_mgr


def _merge_fgp_sources(sys_id: str, pgp_sources):
    """Append FGP transcription sources (when enabled) to a PGP source list.

    Used by the reading-desk fetch sites so FGP appears as a distinct, selectable
    source in the per-fragment chooser (FGP-05). Degrades to the PGP list on any
    error or when the flag/DB is off.
    """
    sources = list(pgp_sources or [])
    try:
        from web.feature_flags import web_fgp_enabled
        if web_fgp_enabled():
            from shared.fgp_service import get_fgp_sources_for_fragment
            sources += get_fgp_sources_for_fragment(sys_id) or []
    except Exception as exc:  # never let FGP break the reading desk
        logger.debug("FGP merge skipped for %s: %s", sys_id, exc)
    return sources


# Phase 117 Plan 03: promoted to web/components/typography.py (ANC-03).
# Re-export the old private name so existing call sites and tests keep working unchanged.
from web.components.typography import render_line_numbered_html as _render_line_numbered_html
from web.clipboard import copy_on_click, copy_text_to_clipboard
from web.components.text_size import current as text_size_now, head_style as text_size_head
from web.components.text_size import scaled as scaled_text, text_size_buttons

# Phase 117 Plan 03: per-provider image-URL resolution extracted to web/components/image_resolution.py.
from web.components.image_resolution import apply_cached_external_images, preview_url, resolve_image_url


from web.safe_storage import safe_user_get, safe_user_set
from web.services import (
    get_service,
    get_oxford_direct_image_url,
    is_oxford_manuscript,
)
from shared.synthetic_sys_id import is_synthetic_sys_id
from web.translations import tr, is_rtl, get_language, using_language, in_visitor_language
from web.ux_timing import ux_done, ux_settled
from web.auth_state import GlobalAuthState
from web.feature_flags import WEB_PUZZLE_ENABLED
from web.supabase_client import create_correction, update_correction, get_corrections, get_user_client
from web.components.typography import SemanticHeading, h1, h2, h3
from web.components.joins_panel import peek_connected_fragments, load_connected_fragments_into
from web.components.shelfmark_picker import items_from_manuscripts, open_shelfmark_picker
from web.components.shelfmark_tree_picker import open_shelf_picker
from web.client_guard import client_gone
from web.components.results_trail import browse_results_bar
from web.components.plain_record_link import WORDS as PLAIN_RECORD_WORDS, plain_record_link, record_href  # the green card's link to the plain record
from web.components.shelf_pick import corpus_selection, is_placement_id, shelf_pick_button
from web.reading_desk_handoff import take_reading_desk_handoff  # several from the header's or home's picker
from web.shelfmark_tree_assets import shelf_tree_service
from shared.shelfmark_tree_view import (CRUMB_SEP, crumbs as shelf_crumbs, display_name as shelf_display_name,
                                        place_of as shelf_place_of, placement_request_is_spent,
                                        position as shelf_position, step_from as shelf_step_from)
from web import io_bound_result
from web.pages.browse_state import (
    BrowseState, page_has_reading_view, persist_browse_snapshot, clear_browse_snapshot, restore_browse_snapshot,
    keep_desk_to_return, desk_to_return, forget_desk_to_return,
    clamp_zoom, zoom_percent, normalize_rotation, clamp_rotation, ROTATION_MIN, ROTATION_MAX,
)
from web.browse_bootstrap import resolve_browse_bootstrap
from web.pages.browse_editions import (link_target as _edition_link_target, mark_html,
                                      note_stale_edition as _note_stale_edition,
                                      on_target_folio, target_mark_for,
                                      target_version_for)
from web.pages.browse_desk_document import (
    DESK_CSS as _RD_DOCUMENT_CSS, VIEW_FRAGMENTS, document_desk, document_view,
    is_other_desk, render_document_text_panel,
)
from web.pages.browse_correction_edit import (
    EditedPage, done_keeping, end_edit_for, held_edit, keep_draft, reopen_kept, restore_unkept,
    submission_landed, write_correction,
)
from web.pages.browse_desk_images import (
    IMAGES_CSS as _RD_IMAGES_CSS, KEY_IMAGE_SHOWN as DESK_KEY_IMAGE_SHOWN, move_buttons as desk_move_buttons,
    KEY_PHONE_PANE as DESK_KEY_PHONE_PANE, PHONE_CSS as _RD_PHONE_CSS, phone_pane as desk_phone_pane,
    PANE_SWITCH_JS as _RD_PANE_SWITCH_JS, TO_THE_TOP_JS as _TO_THE_TOP_JS,
    move_entry as desk_move_entry,
    page_label as desk_page_label, render_image_pane, shown_text_image,
)
from web.pages.browse_enrichment import (
    BrowsePageRefs,
    discovery_panel_enabled,
    load_enrichment as _load_enrichment_fn,
    update_enrichment_sections as _update_enrichment_sections_fn,
    update_discovery_panel_section,
    populate_bib_catalog_buttons,
)


async def add_to_reading_desk_by_shelfmark(service, query, container, add_entry):
    """The reading desk's "Add by shelfmark" (catalogue-shelfmark plan, row H).

    The lookup runs off the event loop. One match calls ``add_entry(sys_id, shelfmark)``;
    several open the picker in ``container`` (this used to add the first silently), and
    ``add_entry`` runs only if the user picks one -- closing the picker adds nothing. Returns
    True when something was found, False otherwise -- including a lookup with no answer
    (cancelled, or the app is stopping), which is not "not found" and says nothing.
    """
    found = await io_bound_result.io_bound(service.search_by_shelfmark, query, 50)
    if found is io_bound_result.INTERRUPTED:
        return False
    results, _exact_match = found
    if not results:
        ui.notify(f'{tr("No manuscript found")}: {query}', type='warning')
        return False
    if len(results) == 1:
        add_entry(results[0].sys_id, results[0].shelfmark or query)
        return True
    open_shelfmark_picker(container, items_from_manuscripts(results),
                          lambda item: add_entry(item['sys_id'], item['shelfmark'] or query), query)
    return True


# ============================================================================
# Custom Styles for Manuscript Viewer
# ============================================================================

def _viewer_js_version(name: str = 'manuscript_viewer.js') -> str:
    """A stamp of /static/<name> (manuscript_viewer.js by default) for its <script> URL.

    The static route lets a browser keep a file for an hour. The zoom buttons
    below are wired to this file's viewer (``zoomIn`` tells the page through
    ``onChange``); a page built after a deploy must not run the hour-old copy,
    whose buttons would zoom without telling the page.
    """
    import hashlib
    from pathlib import Path
    try:
        data = (Path(__file__).resolve().parent.parent / 'static' / name).read_bytes()
    except OSError:
        return '0'
    return hashlib.md5(data).hexdigest()[:10]


VIEWER_STYLES = '''
<script src="/static/manuscript_viewer.js?v=__VIEWER_JS_VERSION__"></script>
<!-- the Reading Desk keeps the reader's place when it is redrawn -->
<script src="/static/reading_desk_place.js?v=__DESK_PLACE_JS_VERSION__"></script>
<!-- progressiveLoad, initProgressiveImages, fetchFlIdsFromManifest, handleImageError,
     NLI_IIIF_BASE are all in /static/manuscript_viewer.js (shared with /search) -->
<style>
    /* Image viewer container */
    .image-viewer-container {
        position: relative;
        background-color: #1a1a1a;
        border-radius: 8px;
        overflow: hidden;
        min-height: 500px;
    }

    .image-container {
        position: relative;
        width: 100%;
        height: 70vh;
        display: flex;
        align-items: center;
        justify-content: center;
        overflow: hidden; /* Hide scrollbars for custom drag */
        background: linear-gradient(45deg, #1a1a1a 25%, #222 25%, #222 50%, #1a1a1a 50%, #1a1a1a 75%, #222 75%);
        background-size: 20px 20px;
    }

    .image-container img {
        max-width: 100%;
        max-height: 100%;
        object-fit: contain;
        transition: transform 0.2s ease-out;
        cursor: grab;
    }

    .image-container img:active {
        cursor: grabbing;
    }

    /* Image controls overlay */
    .image-controls {
        position: absolute;
        bottom: 16px;
        left: 50%;
        transform: translateX(-50%);
        display: flex;
        gap: 8px;
        padding: 8px 16px;
        background: rgba(0, 0, 0, 0.75);
        border-radius: 24px;
        backdrop-filter: blur(8px);
        z-index: 10;
    }

    .image-controls button {
        color: white !important;
    }

    /* Loading placeholder */
    .image-loading {
        position: absolute;
        top: 50%;
        left: 50%;
        transform: translate(-50%, -50%);
        color: #888;
        text-align: center;
    }

    /* Transcription panel */
    .transcription-panel {
        background: linear-gradient(to bottom, #fffef5, #fff9e6);
        border: 1px solid #e8e4d4;
        border-radius: 8px;
        height: 70vh;
        display: flex;
        flex-direction: column;
    }

    .transcription-header {
        padding: 12px 16px;
        background: #f5f0e0;
        border-bottom: 1px solid #e8e4d4;
        border-radius: 8px 8px 0 0;
    }

    .transcription-content {
        flex: 1;
        overflow-y: auto;
        padding: 24px;
    }

    .transcription-text {
        white-space: pre-wrap;
        line-height: 2.4;
        font-size: 1.6rem;
        font-family: "David", "Frank Ruehl", "Noto Sans Hebrew", "SBL Hebrew", serif;
        direction: rtl;
        text-align: right;
    }

    /* Highlight search terms */
    .highlight-term {
        background-color: #fef08a;
        color: #1f2937;            /* explicit: the page text is white in dark mode */
        padding: 2px 4px;
        border-radius: 3px;
        font-weight: 600;
    }
    [data-theme="dark"] .highlight-term {
        /* same treatment as .highlight-match on the search page (common.css) */
        background: linear-gradient(120deg, #854d0e 0%, #a16207 100%);
        color: #ffffff;
    }

    /* Metadata header */
    .metadata-header {
        background: linear-gradient(135deg, #15803d 0%, #166534 50%, #14532d 100%);
        color: white;
        padding: 28px 32px;
        border-radius: 16px;
        margin-bottom: 24px;
        box-shadow: 0 6px 20px rgba(22, 101, 52, 0.3);
        position: relative;
        overflow: hidden;
    }
    .metadata-header::before {
        content: '';
        position: absolute;
        top: 0;
        left: 0;
        right: 0;
        bottom: 0;
        background: repeating-linear-gradient(
            45deg,
            transparent,
            transparent 10px,
            rgba(255,255,255,0.03) 10px,
            rgba(255,255,255,0.03) 20px
        );
        pointer-events: none;
    }

    .shelfmark-title {
        font-size: 2.2rem;
        font-weight: 800;
        margin-bottom: 12px;
        text-shadow: 0 2px 4px rgba(0, 0, 0, 0.3);
        letter-spacing: 0.5px;
        position: relative;
    }

    .metadata-row {
        display: flex;
        flex-wrap: wrap;
        gap: 20px;
        align-items: center;
        font-size: 1rem;
        opacity: 0.95;
    }

    .metadata-item {
        display: flex;
        align-items: center;
        gap: 8px;
        background: rgba(255, 255, 255, 0.15);
        padding: 6px 12px;
        border-radius: 8px;
    }

    /* Navigation bar */
    .navigation-bar {
        background: linear-gradient(to bottom, #f8fafc, #f1f5f9);
        border: 2px solid #c8e6c9;
        border-radius: 12px;
        padding: 18px 24px;
        margin-bottom: 24px;
        box-shadow: 0 3px 12px rgba(0, 0, 0, 0.08);
        transition: all 0.3s ease;
    }
    .navigation-bar:hover {
        box-shadow: 0 4px 16px rgba(0, 0, 0, 0.12);
        border-color: #4caf50;
    }

    /* Source badge styling */
    .source-badge {
        display: inline-block;
        padding: 4px 10px;
        border-radius: 12px;
        font-size: 0.75rem;
        font-weight: 600;
        text-transform: uppercase;
    }

    .source-v08 {
        background: #dcfce7;
        color: #166534;
    }

    .source-v07 {
        background: #dbeafe;
        color: #1e40af;
    }

    /* Collapsible panels for tablet */
    @media (max-width: 1024px) {
        .viewer-panels {
            flex-direction: column !important;
        }
        .image-panel, .transcription-panel-wrapper {
            width: 100% !important;
        }
        .image-container {
            height: 50vh;
        }
        .transcription-panel {
            height: auto;
            max-height: 50vh;
        }
    }

    /* Mobile-specific styles */
    @media (max-width: 768px) {
        .metadata-header {
            padding: 16px 20px;
            border-radius: 12px;
            margin-bottom: 16px;
        }
        .shelfmark-title {
            font-size: 1.5rem;
            margin-bottom: 8px;
        }
        .metadata-row {
            gap: 12px;
            font-size: 0.875rem;
        }
        .metadata-item {
            padding: 4px 8px;
            font-size: 0.8rem;
        }
        .navigation-bar {
            padding: 12px 16px;
            margin-bottom: 16px;
        }
        .image-container {
            height: 40vh;
            min-height: 250px;
        }
        .transcription-panel {
            max-height: 45vh;
        }
        .transcription-content {
            padding: 16px;
        }
        .transcription-text {
            font-size: 1.3rem;
            line-height: 2.2;
        }
        .image-controls {
            padding: 6px 12px;
            gap: 4px;
        }
        .image-controls button {
            min-width: 44px !important;
            min-height: 44px !important;
        }
    }

    /* Buttons and links with an icon beside their text (owner, 2026-10-19).
       No row may get wider on a phone, so below 600px one of the two goes:
       .browse-icon-collapse keeps the icon and hides the text (the button keeps
       its name through aria-label; Quasar's `.block` is a layered
       `display: block !important`, so the text is shrunk, not undisplayed); .browse-icon-wide keeps the text, which is
       what tells those controls apart, and hides the icon. */
    @media (max-width: 599px) {
        .browse-icon-collapse .q-btn__content > .block { font-size: 0; width: 0; overflow: hidden; }
        .browse-icon-collapse .q-btn__content > .q-icon { margin: 0; }
        .browse-icon-collapse.px-6 { padding-left: 16px !important; padding-right: 16px !important; }
        .browse-icon-wide .q-icon { display: none; }
    }
    /* Icons that point "forward" (send) face the other way in the Hebrew UI. */
    [dir="rtl"] .browse-icon-flip-rtl .q-icon { transform: scaleX(-1); }

    /* Phone layout (owner, 2026-10-22). Measured at 390x844 before this: the
       image began 958px down the page (title, lookup card, a 343px header
       card with three stacked text buttons, a 225px control bar), then 279px
       of zoom and slider rows above a 406px image letterboxed in a fixed-height
       box, and the transcription scrolled inside a 426px pane of its own.
       Nothing here applies above 640px. */
    /* At every width (owner's mockups, 2026-10-22): the page title is for
       screen readers only, the lookup is a slim row, the image panel is one
       toolbar row with the sliders behind the `tune` button. */
    .browse-page-title {
        position: absolute !important; width: 1px; height: 1px; margin: -1px; padding: 0;
        overflow: hidden; clip: rect(0 0 0 0); white-space: nowrap; border: 0;
    }
    .browse-lookup-card { padding: 6px 10px !important; margin-bottom: 8px !important; gap: 0 !important; }
    .browse-lookup-row { gap: 8px !important; flex-wrap: nowrap !important; }
    .browse-lookup-icon { display: none; }
    .browse-header-card { padding: 8px 10px !important; margin-bottom: 8px !important; }
    /* The card's own 16px padding and gap go; its row carries the padding. */
    .browse-controls-card { margin-bottom: 8px !important; padding: 0 !important; gap: 0 !important; }
    .browse-controls-card > .nicegui-row { gap: 4px 8px !important; padding: 6px 10px !important; }
    .browse-image-head { padding: 4px 8px !important; }
    .browse-image-title { display: none; }
    .browse-image-adjust { display: none !important; padding: 4px 8px !important; }
    .browse-image-adjust.is-open { display: flex !important; }
    /* Laptop and up: the lookup is a short row, the green card is one line
       WHEN IT FITS, with the title cut to the width, and the two panels get
       the height. Nothing forces the line: beside the 280px drawer a 1024px
       screen leaves 744px, and the shelfmark, links and buttons alone can
       need more (Codex on #434), so the row still wraps. The title's box has
       a zero flex basis and a 160px floor: it fills what is left of the first
       line and drops to a line of its own only when less than that is left. */
    @media (min-width: 1024px) {
        .browse-lookup-card { max-width: 560px; }
        .browse-header-center { gap: 8px !important; min-width: 0; }
        .browse-header-center > h2 { white-space: nowrap; font-size: 1.15rem !important; }
        .browse-header-title { flex: 1 1 auto; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
        .browse-header-center > *:has(> .browse-header-title) { flex: 1 1 0%; min-width: 160px; }
        .browse-header-center .q-btn { white-space: nowrap; }
    }
    /* A phone (owner, 2026-11-23): at 375x812 the image began 897px down, under a 310px green card and
       a 254px toolbar of unnamed icons. On a phone the page's controls are in two ⋮ menus (the card's,
       the toolbar's); a wider screen has room for them all. Exact complements: no 640.5px gap. */
    @media not all and (max-width: 640px) {
        .browse-phone-only { display: none !important; }
    }
    @media (max-width: 640px) {
        .browse-wide-only { display: none !important; }
        /* the page: 8px each side and above (it was 40: the page's 16, the shell's 8 and NiceGUI's 16) */
        .nicegui-content:has(.browse-root) { padding: 0 !important; }
        .browse-root { padding: 0 !important; gap: 8px !important; }
        /* the green card: the shelfmark, ⋮ beside it, then the title on a line cut with "..." (a tap
           shows it all); the library and the place on the shelf are in the ⋮ menu */
        .browse-header-card { padding: 6px 4px !important; }
        .browse-header-center { flex-wrap: wrap !important; gap: 0 4px !important; min-width: 0; }
        .browse-header-center > .browse-header-h2 { order: 1; flex: 0 1 auto; width: auto; min-width: 0; }
        .browse-header-h2 h2 { white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
        /* out of sight, not out of the heading: a screen reader still says "library, shelfmark" (Codex #107) */
        .browse-h2-lib { position: absolute; width: 1px; height: 1px; margin: -1px; padding: 0; overflow: hidden;
            clip: rect(0 0 0 0); clip-path: inset(50%); white-space: nowrap; border: 0; }
        /* an Oxford part's badge stays beside its shelfmark (the default order, 0, put it first: Codex #107) */
        .browse-header-center > .browse-header-part { order: 1; flex: none; white-space: nowrap; }
        .browse-header-center > .browse-header-more { order: 2; }
        .browse-header-center > .browse-header-tool { order: 2; flex: none; }
        .browse-header-center > .browse-header-titlebox { order: 3; flex: 1 1 100%; min-width: 0; justify-content: center; }
        .browse-header-title.is-open { white-space: normal; overflow: visible; }
        .browse-shelf-place { display: none !important; }
        /* the text's line: its tools and the version's name on one line at 375px (16px gaps put the name on a
           second line; owner, 2026-11-23) */
        .browse-text-head { gap: 2px 4px !important; }
        /* the toolbar: the joins button once its count says there are joins (it is then ringed); ⋮ on
           the page line, the computed identifications' wide entry after it */
        .browse-joins-slot:not(:has(.ring-2)) { display: none !important; }
        .browse-discovery-slot { order: 10; }
    }
    /* The top of the page (owner, 2026-11-23: too much room above the lookup): the shell's 8px, then the
       lookup; the screen-reader title takes no place in the column (it was a 16px gap of its own). */
    .nicegui-content:has(.browse-root) { padding-top: 0 !important; }
    .main-content:has(> .browse-root) { padding-top: 8px !important; }
    .browse-root { padding-top: 0 !important; }
    .browse-title-wrap { position: absolute !important; }
    /* A page's image alone, or its text alone, on paper (owner, 2026-11-23; _print_js): the masthead and the
       citation print with either */
    @media print {
        body.gs-print-image .browse-print-text-body { display: none !important; }
        body.gs-print-image .browse-print-text-credit { display: none !important; }
        body.gs-print-image .viewer-panels > .browse-image-card { display: block !important; }
        body.gs-print-text .viewer-panels > .browse-image-card { display: none !important; }
    }
    /* the image credit goes with an image that could not be shown (manuscript_viewer.js: handleImageError) */
    .browse-image-credit[hidden] { display: none !important; }
    /* the first draw's credit, until Phase B draws the right one; seen after 8s if Phase B never does */
    .browse-image-credit.is-pending { visibility: hidden; animation: gs-credit-late 0s linear 8s forwards; }
    @keyframes gs-credit-late { to { visibility: visible; } }
    /* Computed identifications: its icon alone on the toolbar, its words in the tooltip and its name
       (owner, 2026-11-23: the line took a row); "New" a gold dot on it */
    .browse-discovery-slot .gs-discovery .q-btn__content > .block { font-size: 0; width: 0; overflow: hidden; }
    .browse-discovery-slot .gs-discovery .q-btn__content > .q-icon { margin: 0; }
    .browse-discovery-slot .gs-discovery.discovery-panel-entry-new { padding-inline: 0; gap: 0; border: 0; background: none; position: relative; }
    .browse-discovery-slot .gs-discovery .discovery-panel-entry-new-badge {
        position: absolute; top: 2px; inset-inline-end: 2px; width: 9px; height: 9px; padding: 0;
        font-size: 0; line-height: 0; overflow: hidden; pointer-events: none; }
    /* The title is the whole title, cut to its line at every width (it was cut at five words). */
    .browse-header-title { min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; cursor: default; }
    .browse-header-titlebox { min-width: 0; max-width: 100%; }
    /* ... and its row may be narrower than the whole title, at every width: between a phone's 640px and a
       laptop's 1024px nothing said so, and a long title (MS heb. f.43/2's) stretched the row, the card and the
       page to its length, ~12,800px (owner, 2026-11-23, at half the screen) */
    .browse-header-center { min-width: 0; }
    .browse-page-select { min-width: 64px; }
    .browse-more-menu .browse-menu-icon { min-width: 36px; padding-inline-end: 8px; color: #15803d; }
    [data-theme="dark"] .browse-more-menu .browse-menu-icon { color: #86efac; }
    /* Transcription type by width (the owner's screen-size table). */
    /* ... times the reader's A- A+ (web/components/text_size.py; owner, 2026-11-23). */
    .viewer-panels .transcription-text { font-size: calc(17px * var(--gs-text-scale, 1)) !important; line-height: 1.8 !important; }
    @media (min-width: 641px) { .viewer-panels .transcription-text { font-size: calc(18px * var(--gs-text-scale, 1)) !important; line-height: 1.9 !important; } }
    @media (min-width: 1024px) { .viewer-panels .transcription-text { font-size: calc(19px * var(--gs-text-scale, 1)) !important; line-height: 2 !important; } }
    @media (min-width: 1440px) { .viewer-panels .transcription-text { font-size: calc(20px * var(--gs-text-scale, 1)) !important; line-height: 2 !important; max-width: calc(760px * var(--gs-text-scale, 1)); } }

    @media (max-width: 640px) {
        .browse-header-card h2 { font-size: 1.1rem !important; }
        .browse-header-center { gap: 4px 6px !important; }
        .browse-header-card .q-btn { min-height: 36px; }
        .browse-controls-card .q-btn { min-height: 36px; }
        .shortcuts-hint { display: none !important; }

        /* Image panel: one row of 34px icon buttons. The zoom figure and the
           separators go. Behind `tune`, the rotation slider has the first line
           to itself (its icon and angle beside it), for a finger. */
        .browse-image-head { padding: 4px 6px !important; }
        .browse-image-tools { gap: 2px !important; flex-wrap: nowrap !important; }
        .browse-image-tools .q-separator, .zoom-level-label { display: none !important; }
        .browse-image-adjust .browse-rotate-slider { flex: 1 1 calc(100% - 80px); }
        .browse-image-head .q-btn, .browse-image-adjust .q-btn {
            min-width: 34px !important; min-height: 34px !important; width: 34px; height: 34px; padding: 0 !important;
        }

        /* The image sets the height of its box: no dark band above or below
           it. The box's inline `height: calc(60vh - 100px)` beat every earlier
           phone rule in this file; only `!important` reaches it. Fullscreen
           keeps its full-height box. */
        .viewer-panels > .q-card { min-height: 0 !important; }
        .image-container { height: auto !important; min-height: 120px !important; max-height: 75vh !important; }
        .image-container img.zoomable-image { max-height: 75vh !important; }
        .fullscreen-mode .image-container { max-height: none !important; }
        .fullscreen-mode .image-container img.zoomable-image { max-height: 100% !important; }

        /* Transcription: the page scrolls, not a pane inside it. The same
           un-scroll as the print rules in common.css, scoped to the viewer. */
        .viewer-panels .q-scrollarea,
        .viewer-panels .q-scrollarea__container,
        .viewer-panels .q-scrollarea__content {
            height: auto !important; max-height: none !important; min-height: 0 !important;
            overflow: visible !important; position: static !important; transform: none !important;
            contain: none !important;
        }
        .viewer-panels .q-scrollarea { padding: 10px !important; }
        .viewer-panels .q-scrollarea__thumb, .viewer-panels .q-scrollarea__bar { display: none !important; }
    }

    @media (max-width: 480px) {
        .metadata-header {
            padding: 12px 16px;
            border-radius: 10px;
            margin-bottom: 12px;
        }
        .shelfmark-title {
            font-size: 1.25rem;
            margin-bottom: 6px;
        }
        .metadata-row {
            gap: 8px;
            font-size: 0.8rem;
            flex-wrap: wrap;
        }
        .metadata-item {
            padding: 3px 6px;
            font-size: 0.75rem;
        }
        .navigation-bar {
            padding: 10px 12px;
            margin-bottom: 12px;
            border-radius: 10px;
        }
        .nav-controls-row {
            flex-wrap: wrap !important;
            gap: 8px !important;
        }
        .nav-btn {
            min-width: 44px !important;
            min-height: 44px !important;
        }
        .image-container {
            height: 35vh;
            min-height: 200px;
        }
        .image-viewer-container {
            min-height: 200px;
            border-radius: 6px;
        }
        .transcription-panel {
            max-height: 40vh;
            border-radius: 6px;
        }
        .transcription-header {
            padding: 10px 12px;
        }
        .transcription-content {
            padding: 12px;
        }
        .transcription-text {
            font-size: 1.15rem;
            line-height: 2;
        }
        /* Floating zoom controls for mobile */
        .image-controls {
            bottom: 12px;
            padding: 6px 10px;
            gap: 2px;
            border-radius: 20px;
        }
        .shortcuts-hint {
            display: none !important;
        }
        /* Page input narrower */
        .page-input {
            width: 60px !important;
        }
    }

    /* Touch-friendly navigation buttons */
    .nav-btn {
        min-width: 44px;
        min-height: 44px;
    }

    /* Keyboard shortcuts hint */
    .shortcuts-hint {
        font-size: 0.75rem;
        color: #6b7280;
        padding: 8px 12px;
        background: #f9fafb;
        border-radius: 6px;
        border: 1px solid #e5e7eb;
    }

    .kbd {
        display: inline-block;
        padding: 2px 6px;
        background: #fff;
        border: 1px solid #d1d5db;
        border-radius: 4px;
        font-family: monospace;
        font-size: 0.7rem;
        box-shadow: 0 1px 2px rgba(0,0,0,0.1);
    }

    /* Fullscreen mode: the image card covers the window, its toolbar on top and
       the image fitted in the rest. The image box was 100vh under the toolbar
       and the image's max-height had nothing to resolve against (ui.html wraps
       the <img> in a div of auto height), so a tall folio ran off the bottom of
       the screen; the card also kept its white padding (2026-11-20). */
    .fullscreen-mode {
        position: fixed !important;
        inset: 0 !important;
        width: auto !important;
        height: auto !important;
        z-index: 9999 !important;
        border-radius: 0 !important;
        margin: 0 !important;
        padding: 0 !important;
        background: #000 !important;
        display: flex !important;
        flex-direction: column !important;
        transition: none !important;  /* the card's 0.2s would fade it in from white */
    }

    .fullscreen-mode .image-container {
        flex: 1 1 0 !important;
        min-height: 0 !important;
        height: auto !important;
        width: 100% !important;
    }
    .fullscreen-mode .image-container .img-loading-container > div { display: contents; }

    /* Zoomable Image Class */
    .zoomable-image {
        transform-origin: center center;
        transition: transform 0.1s ease-out;
        will-change: transform;
        max-width: 100%;
        max-height: 100%;
        object-fit: contain;
        user-select: none;
    }
</style>
<script>
    // The zoom is applied here, in the browser, and the page hears the level
    // afterwards (2026-11-03): every viewer on this page reports its scale
    // through the `browse_zoom` event, which the page's ui.on handler stores,
    // so a rebuilt page (Prev/Next, Show Metadata, Edit) draws the image at
    // the level the reader sees.
    window.browseZoomChanged = function(viewer) {
        if (typeof emitEvent === 'function') {
            emitEvent('browse_zoom', { scale: viewer.state.scale, seq: viewer.reportSeq || 0 });
        }
    };
    // Create viewer via shared factory (manuscript_viewer.js loaded with defer)
    window.manuscriptViewer = createManuscriptViewer({
        imageSelector: '.zoomable-image',
        containerSelector: '.image-container',
        zoomLabelSelector: '.zoom-level-label',
        gammaFilterId: 'gamma-main',
        onChange: window.browseZoomChanged
    });
    // The viewer the toolbar buttons drive: the fullscreen editor's while its
    // image is on the page, else the main one. Called from the buttons'
    // client-side click handlers and, through them, the + / - keys.
    window.browseActiveViewer = function() {
        var fs = window.fsEditViewer;
        if (fs && fs.el && fs.el.isConnected) return fs;
        return window.manuscriptViewer || null;
    };
    window.browseZoom = function(action) {
        var viewer = window.browseActiveViewer();
        if (!viewer) return;
        if (action === 'in') viewer.zoomIn();
        else if (action === 'out') viewer.zoomOut();
        else if (action === 'fit') viewer.fit();
    };
</script>
<svg style="position:absolute;width:0;height:0"><filter id="gamma-main"><feComponentTransfer><feFuncR type="gamma" amplitude="1" exponent="1.0"/><feFuncG type="gamma" amplitude="1" exponent="1.0"/><feFuncB type="gamma" amplitude="1" exponent="1.0"/></feComponentTransfer></filter></svg>
<svg style="position:absolute;width:0;height:0"><filter id="gamma-fs"><feComponentTransfer><feFuncR type="gamma" amplitude="1" exponent="1.0"/><feFuncG type="gamma" amplitude="1" exponent="1.0"/><feFuncB type="gamma" amplitude="1" exponent="1.0"/></feComponentTransfer></filter></svg>
'''.replace('__VIEWER_JS_VERSION__', _viewer_js_version()).replace(
    '__DESK_PLACE_JS_VERSION__', _viewer_js_version('reading_desk_place.js'))


# BrowseState and _crossref_cache imported from web.pages.browse_state (Phase 73, Plan 01)
# BrowsePageRefs imported from web.pages.browse_enrichment (Phase 73, Plan 01)


def _document_transcription_html(full_text: str) -> str:
    """HTML for the "View whole document" dialog's PGP transcription.

    The text is ESCAPED: it is rendered with ``ui.html(..., sanitize=False)``,
    and PGP editions use tag-like notation ('al-Ṣa<y>dalānī', '<upside down>')
    that a browser would otherwise parse as markup and drop. The only markup is
    this wrapper; ``white-space: pre-wrap`` keeps the line breaks.
    """
    return (
        '<div dir="rtl" style="'
        'white-space: pre-wrap; '
        "font-family: 'SBL Hebrew', 'Frank Ruehl CLM', 'Ezra SIL', serif; "
        'font-size: 1.1rem; '
        'line-height: 1.8; '
        'padding: 12px; '
        'background: var(--bg-secondary, #f9fafb); '
        'border-radius: 8px; '
        'border: 1px solid #e5e7eb; '
        'color: var(--text-primary);'
        f'">{html_module.escape(full_text or "")}</div>'
    )


class _JsClick(str):
    """A click handler in JavaScript, run in the browser (``js_handler``), as opposed to a URL."""


def _parallels_page_text(state, enrichment_refs) -> str:
    """The current page's text for Search for Parallels, as it is on screen: the version the
    chooser shows (``handle_version_change`` writes its text beside its info, the pair the
    Word export reads), or the automatic transcription when none was chosen. A translation
    sends the page's own text (shared/edition_target.py::parallels_text). In edit mode the
    editor's text is on screen, whatever version was chosen before (Codex review of #33)."""
    from shared.edition_target import parallels_text
    if getattr(state, 'edit_mode', False):
        return parallels_text(state.current_page.text, getattr(state, 'edit_text', None))
    info = enrichment_refs.get('current_version_info')
    shown = enrichment_refs.get('current_version_text') if info is not None else None
    return parallels_text(state.current_page.text, shown, info)


def _open_in_new_tab(btn, target):
    """Make ``btn`` open a library's viewer in a new tab IN THE BROWSER, with no server
    round trip. ``target``: the URL (the button becomes a link), or a :class:`_JsClick`
    (:func:`_nli_viewer_open_js`).

    These buttons used to call ``ui.run_javascript('window.open(...)')`` from the server:
    the tab opened only after a round trip to the server, and a browser blocks a
    ``window.open`` that comes that long after the click (about a second in Firefox and
    Safari, five in Chrome) -- the "NLI / CUDL button does nothing" of 2026-11-11.
    """
    if isinstance(target, _JsClick):
        btn.on('click', js_handler=str(target))
    else:
        btn.props['href'] = target
        btn.props['target'] = '_blank'
        btn.props['rel'] = 'noopener noreferrer'
    return btn


def _nli_viewer_open_js(sys_id: str, page_idx: int) -> _JsClick:
    """The click handler that opens this page in NLI's viewer (Ktiv) in a new tab.

    The tab is opened during the click itself, so no popup blocker stops it, and is sent
    to the page's own image once ``/api/fl_ids`` names it -- or to the manuscript after
    4 seconds without an answer.
    """
    base = ('https://www.nli.org.il/he/discover/manuscripts/hebrew-manuscripts/viewerpage'
            f'?vid=MANUSCRIPTS&docid=PNX_MANUSCRIPTS{sys_id}-1')
    return _JsClick(
        '() => {'
        f' const base = {json.dumps(base)}, idx = {int(page_idx)};'
        ' const w = window.open("", "_blank");'
        ' if (!w) return;'
        ' try { w.opener = null; } catch (e) {}'
        ' let done = false;'
        ' const go = (fl) => { if (done) return; done = true;'
        ' w.location.href = base + (fl ? ",FL" + fl : ""); };'
        ' setTimeout(() => go(""), 4000);'
        f' fetch({json.dumps("/api/fl_ids/" + sys_id)})'
        '.then((r) => r.ok ? r.json() : [])'
        '.then((ids) => { const list = Array.isArray(ids) ? ids : ((ids && ids.fl_ids) || []);'
        ' go(list.length > idx ? list[idx] : ""); })'
        '.catch(() => go(""));'
        ' }'
    )


def _source_chip(label: str, on_click, style: str, tooltip: str, *, opens_external: bool):
    """One viewer-source chip ("NLI", "Cambridge", ...) on the folio toolbar.

    A chip that opens the library's own viewer in a new tab carries
    ``open_in_new`` after its name, and so needs no separate icon button; its
    ``on_click`` is then the URL or the click JavaScript (:func:`_open_in_new_tab`).
    A chip that switches the images shown here carries ``image``, on wide screens
    only: the library's name is what tells the chips apart.
    """
    # No Quasar colour (color=None): its `.text-primary` is `!important` and beat the chip's own `color`, so the
    # chip shown (white on its library's colour) was the site's green on blue, unreadable (owner, 2026-11-23).
    btn = ui.button(label, on_click=None if opens_external else on_click, color=None).props(
        'flat dense size=sm no-caps'
    ).classes('text-xs px-2 py-0').style(style).tooltip(tooltip)
    if opens_external:
        btn.props('icon-right=open_in_new')
        _open_in_new_tab(btn, on_click)
    else:
        btn.props('icon=image').classes('browse-icon-wide')
    return btn


def _source_external_button(target: str, color: str, tooltip: str):
    """The icon-only "open in the library's viewer" button beside a switching chip.
    ``target``: the URL, or the click JavaScript (:func:`_open_in_new_tab`)."""
    btn = ui.button(icon='open_in_new', color=None).props(  # no Quasar colour: the chip's own (_source_chip)
        'flat round dense size=xs'
    ).style(f'min-width: 20px; min-height: 20px; color: {color}; opacity: 0.8;').tooltip(tooltip)
    btn.props['aria-label'] = tooltip  # set directly: a translation may hold a quote
    return _open_in_new_tab(btn, target)


def _external_link(text: str, url: str):
    """A link in the metadata panel's "External link" row: its text, then ``open_in_new``."""
    with ui.link(target=url, new_tab=True).classes(
        'text-sm inline-flex items-center gap-1 browse-icon-wide'
    ).style('color: var(--primary-600);') as link:
        ui.label(text)
        ui.icon('open_in_new', size='14px')
    return link


class _BrowseHeading(SemanticHeading):
    """The green card's heading: the library and the shelfmark, each in a span of its own, so a phone
    shows the shelfmark alone (owner, 2026-11-23: the card was 310px tall at 375px); ``.text`` stays
    the whole line, as the screen reader and every wider screen have it."""

    def __init__(self, library: str, shelfmark: str, classes: str = '', style: str = ''):
        self._library, self._shelfmark = library or '', shelfmark
        super().__init__('h2', f'{library}, {shelfmark}' if library else shelfmark, classes, style)

    def _build_html(self, text):
        lib = (f'<span class="browse-h2-lib">{html_module.escape(self._library)}, </span>'
               if self._library else '')
        return (f'<h2 class="{self.heading_classes}" style="{self.heading_style}">{lib}'
                f'<span class="browse-h2-sm">{html_module.escape(self._shelfmark)}</span></h2>')


def _menu_entry(text: str, icon: str, *, on_click=None, href: str = '', js: str = '', classes: str = ''):
    """One line of a ⋮ menu (owner, 2026-11-23: on a phone the page's controls are in a menu): its
    icon and its words. ``href`` opens a page in a new tab (a link, in the browser: no round trip,
    so no popup blocker); ``js`` runs in the browser (it clicks a control the phone does not show)."""
    item = ui.menu_item(on_click=on_click).classes(f'browse-menu-item {classes}'.strip())
    if href:
        item.props.update({'href': href, 'target': '_blank', 'rel': 'noopener noreferrer'})
    if js:
        item.on('click', js_handler=js)
    with item:
        with ui.item_section().props('avatar').classes('browse-menu-icon'):
            ui.icon(icon, size='20px')
        ui.item_section(text)
    return item


def _header_more_menu(page, state, on_shelf, meta_label: str, star_icon: str, *, ktiv_url, on_parallels, on_metadata,
                      on_list, on_place):
    """The green card's ⋮, a phone's only (owner, 2026-11-23): the card's links and buttons and the place
    on the shelf, which the phone does not show (the card is the shelfmark and the title alone there).
    A wider screen has them all on the card; Add to Puzzle is on the page's toolbar."""
    phone = 'browse-phone-only'
    with ui.button(icon='more_vert').props(
            f'flat round dense aria-label="{tr("More actions")}" data-testid="browse-header-more"').style(
            'color: #ffffff !important;').classes(f'browse-header-more {phone}').tooltip(
            tr('More actions')):
        with ui.menu().classes('browse-more-menu'):
            if ktiv_url:
                _menu_entry(tr('Ktiv'), 'open_in_new', href=ktiv_url, classes=phone)
            pgp_url = (state.pgp_metadata or {}).get('pgp_url') if state.enrichment_loaded else None
            if pgp_url:
                _menu_entry('PGP', 'open_in_new', href=pgp_url, classes=phone)
            lib = page.library_viewer_url or {}
            if lib.get('url') and not (page.is_oxford and page.external_url) and not (page.is_cambridge and page.external_url):
                _menu_entry(tr(lib.get('label') or 'Library'), 'open_in_new', href=lib['url'], classes=phone)
            if record_href(page.sys_id):  # the plain record, which a wider screen has in the card's corner; English
                _menu_entry(PLAIN_RECORD_WORDS, 'description', href=record_href(page.sys_id), classes=phone).props('lang=en')
            _menu_entry(tr('Search for Parallels'), 'search', on_click=on_parallels, classes=phone)
            _menu_entry(meta_label, 'info', on_click=on_metadata, classes=phone)
            _menu_entry(tr('In List') if star_icon == 'star' else tr('Add to List'), star_icon, on_click=on_list,
                        classes=phone)
            if on_shelf is not None and on_shelf['crumbs']:
                # the place on the shelf, the library first: what the card's own line shows on a wider screen
                text = f"{tr('Place on the shelf')}: " + f' {CRUMB_SEP} '.join(name for _nid, name in on_shelf['crumbs'])
                pos = on_shelf['position']
                if pos is not None:
                    text += ' · ' + tr('{index} of {total}').format(index=f'{pos.index:,}', total=f'{pos.total:,}')
                last = on_shelf['crumbs'][-1][0]
                _menu_entry(text, 'shelves', on_click=lambda: on_place(last), classes=phone)


#: The library viewers' names as the green card's button shows them (owner, 2026-11-23: short on the
#: card; the whole name in its tooltip and in the phone's menu).
_SHORT_LIBRARY_LABELS = {'Cambridge Digital Library': 'CUDL'}


#: A tap on the green card's title shows it whole on a phone (its CSS cuts it to a line), and cuts it again.
_TITLE_TAP_JS = "(e) => e.currentTarget.classList.toggle('is-open')"


def _print_js(part: str = '') -> str:
    """Print the page; ``part`` 'image' or 'text' prints that part of it alone (the body's class
    ``gs-print-<part>`` for the print rules, taken off once the print dialog closes)."""
    if not part:
        return '() => window.print()'
    cls = f'gs-print-{part}'
    return (f"() => {{ const b = document.body; b.classList.add('{cls}'); "
            f"window.addEventListener('afterprint', () => b.classList.remove('{cls}'), {{once: true}}); "
            f"window.print(); }}")


def _click_tool_js(tool: str) -> str:
    """Clicks the toolbar control marked ``data-tool=<tool>`` (hidden on a phone, where its ⋮ menu
    entry stands in for it): the control's own handler runs, nothing is done twice."""
    sel = json.dumps(f'.q-btn[data-tool="{tool}"], [data-tool="{tool}"] .q-btn')
    return f'() => {{ const b = document.querySelector({sel}); if (b) b.click(); }}'


# One Recently-Viewed write at a time per account, across all its tabs:
# add_recent_item is a delete then an insert, and two interleaved pairs leave a
# duplicate row (recent_items has no unique key). Weak values: a lock no write
# is holding or waiting on goes away with its last user.
_recents_locks: 'weakref.WeakValueDictionary[str, asyncio.Lock]' = weakref.WeakValueDictionary()


def _recents_lock_for(user_id: str) -> asyncio.Lock:
    lock = _recents_locks.get(user_id)
    if lock is None:
        lock = _recents_locks[user_id] = asyncio.Lock()
    return lock


def create_browse_page(initial_sys_id: Optional[str] = None, highlight: Optional[str] = None, initial_fl_id: Optional[str] = None, initial_page: Optional[int] = None, initial_shelfmark: Optional[str] = None, initial_volume_ie: Optional[str] = None, embedded: bool = False, open_computed: bool = False,
                       initial_version: Optional[str] = None, initial_span: Optional[str] = None,
                       initial_fp: Optional[str] = None, catalogue_search: Optional[dict] = None,
                       initial_placement: Optional[str] = None, desk_from_shelf: bool = False,
                       results_trail: Optional[tuple] = None):
    """Create the professional manuscript viewer page UI.

    results_trail (``trail=``, ``r=``): opened from a search result; the bar to that search's other
    results (web/components/results_trail.py::browse_results_bar), its parameters kept in the address.

    desk_from_shelf (``desk=shelf``): several ticked in the header's or the home page's shelf picker
    with "Open more than one" (web/reading_desk_handoff.py). The list kept for this page, when it
    begins with ``initial_sys_id``, is opened as Browse's own picker opens it (``_browse_open_chosen``:
    the first here, the others in a desk begun with it), not the desk kept from before.

    catalogue_search ({'query', 'near_spellings', 'include_translations'}): Browse opened from a
    catalogue search's result (web/components/catalog_found.py); the manuscript it opened shows
    where that search found it, under the header.

    initial_version / initial_span (editions plan section 3.4): a scholarly transcription's
    search hit -- that edition, chosen on the folio the link arrived for, its match marked
    on its own characters (web/pages/browse_editions.py).

    embedded=True (R2-1 discovery-review iframe): renders a bare viewer — the
    page-title h1 and shelfmark-search card are hidden, and browse-position
    snapshot restore/persist is disabled so an embedded candidate never stomps a
    normal /browse tab's remembered position (browse_state.py:120 tab-stomping).
    """
    state = BrowseState()
    refs = BrowsePageRefs(open_discovery_panel_requested=bool(open_computed))

    # The Blau dictionary companion (docs/plans/BLAU_DICTIONARY_PLAN.md §6.2):
    # decided ONCE per page build, fail-closed. The service is available only
    # when the sidecar passed every check at open and the kill switch is on;
    # without it the page carries no script, no popover and no marked pane,
    # and is byte-for-byte what it was before.
    blau_service = get_blau_service()
    # Lane's Lexicon (docs/plans/ARABIC_DICTIONARY_LAYER_PLAN.md phase B, D12): its own tab in the
    # same panel. The panel, the switch and the script are on the page when EITHER dictionary is
    # served; each lookup asks each service again (the kill switches are read live), and a
    # dictionary not served then has no tab.
    lane_service = get_arabic_service()
    # Friedman's dictionary (the private Friedman plan step 3): a third tab, served
    # only while FRIEDMAN_DICTIONARY_ENABLED is on (off by default: its sidecar is a candidate).
    friedman_service = get_friedman_service()
    # A dictionary whose switch is "editors" is a preview for a signed-in editor or admin before
    # release (shared/dictionary_switch.py): asked once per page, as the reader
    # is known here and not in the lookups' worker threads.
    dict_editor = GlobalAuthState.is_editor()

    # The page side (served dictionaries, the popover, the pane marks, the switch) is
    # web/components/dictionary_lookup.py, shared with the search page's Quick View. The
    # services above and the PostHog capture are this module's, the capture looked up when called.
    dictionaries = DictionaryLookup(blau_service, lane_service, friedman_service, editor=dict_editor,
                                    capture=lambda *a, **k: posthog_capture(*a, **k))
    dict_on = dictionaries.on
    dictionaries.head()
    service = get_service()

    # Where the catalogue search this page was opened from found its manuscript: shown under the
    # header while that manuscript is on screen (catalogue_search above); the lookup runs off the
    # event loop and its answer is kept (web/components/catalog_found.py).
    catalogue_found = {'sys_id': None, 'lookup': None}
    if catalogue_search and initial_sys_id:
        from web.components.catalog_found import lookup_for_browse
        catalogue_found['sys_id'] = initial_sys_id
        catalogue_found['lookup'] = lookup_for_browse(
            initial_sys_id, catalogue_search.get('query'), bool(catalogue_search.get('near_spellings')),
            bool(catalogue_search.get('include_translations', True)))

    # Track metadata panel visibility
    show_metadata = {'value': False}

    # "Print all manuscript pages" is a two-step: switch to Full Manuscript
    # View, then print. `toggle_view_all` REBUILDS the content tree, which
    # destroys the menu item that was clicked -- so the print cannot be fired
    # from the click handler after awaiting it. This flag carries the intent
    # across the rebuild; the Full Manuscript View branch fires the print once
    # it has actually rendered, and clears the flag so a later manual switch to
    # that view does not print by itself.
    print_pending = {'value': False}

    def _citation_page_url():
        """The durable locator for the folio ON SCREEN, not just the manuscript.

        A citation that names "folio 2v" and links to a URL opening at folio 1r
        sends the reader somewhere the citation does not describe. The shelfmark
        alone did exactly that, and on a multi-volume manuscript it is ambiguous
        as well.

        Same three parameters `_update_browser_url` already puts in the address
        bar -- `sys_id`, `page`, `volume_ie` -- because that IS this app's
        durable locator, and a citation must not invent a second one that drifts
        from it.
        """
        from urllib.parse import urlencode

        page = state.current_page
        if page is None:
            return None
        if not state.sys_id:
            return (f'{GENIZAHSEARCH_URL}/browse?shelfmark={quote(page.shelfmark)}'
                    if page.shelfmark else None)
        params = {'sys_id': state.sys_id}
        if page.p_num and page.p_num > 0:
            params['page'] = page.p_num
        if state.volume_ie:
            params['volume_ie'] = state.volume_ie
        return f'{GENIZAHSEARCH_URL}/browse?{urlencode(params)}'

    page_citation = {'value': None}   # the page's citation as the "How to cite" chip has it

    def _update_citation_chip(version_info=None):
        """Give the layout's "How to cite" chip this page's own citation.

        The chip lives in `create_layout`, which runs BEFORE this page body, so
        it already exists by the time we call this. It defaults to the SITE
        citation (what most readers want, per the owner); this ADDS the
        folio-specific one above it.

        Wrapped, and never fatal: a citation is the least important thing on
        this page, and `set_page_citation` is itself a no-op when the client is
        gone. This guard is for the metadata lookups below it, not for the set.
        """
        try:
            page = state.current_page
            if page is None:
                page_citation['value'] = None
                set_page_citation(None)
                return

            # A METADATA-ONLY record (a synthetic inventory id, served by
            # `get_metadata_only_browse_page`) carries `text=''`: there is an
            # image and a catalogue entry, and no transcription at all. Offering
            # a citation there credits MiDRASH for a transcription that does not
            # exist. Rejecting only `None` let those through. An edition shown on
            # a page without an automatic text is cited as that edition (or as the
            # reader's approved version shown there).
            shown_edition = (version_info or {}).get('source') in ('fgp', 'pgp', 'translation', 'user')
            if not (page.text or '').strip() and not shown_edition:
                page_citation['value'] = None
                set_page_citation(None)
                return
            _sm = page.shelfmark or ''
            # kept for the text's "Copy text", which copies it under the text (owner, 2026-11-23)
            page_citation['value'] = browse_page_citation(
                version_info,
                lang=get_language(),
                library=page.library_name,
                shelfmark=_sm or (f'ID: {page.sys_id}' if page.sys_id else None),
                folio=page.folio_label,
                page_url=_citation_page_url(),
            )
            set_page_citation(page_citation['value'])
        except Exception:                                        # noqa: BLE001
            logger.debug('citation chip update skipped', exc_info=True)

    # UI component references
    content_container = None
    metadata_panel = None
    image_element = None
    viewer_container = None
    initial_fl_id_value = initial_fl_id
    # Local aliases to BrowsePageRefs fields -- these are mutable container aliases,
    # so mutations through either name are visible to both (dict/dict/dict).
    # IMPORTANT: _load_generation MUST stay a dict (mutable container), not an int.
    # If changed to a primitive, the alias would be a copy and stale checks break silently.
    slider_refs = refs.slider_refs
    enrichment_refs = refs.enrichment_refs
    _load_generation = refs.load_generation  # dict alias -- safe, see BrowsePageRefs docstring
    refs.page_client = ui.context.client
    _page_client = refs.page_client
    _url_state = {'highlight': highlight, 'last_sys_id': initial_sys_id}  # Track across navigations
    trail_kept = {}  # the search results bar's address parameters (web/components/results_trail.py)
    # The manuscript's place on the shelf (_load_shelf_place): {'sys_id', 'info'}, and 'want', the
    # (sys_id, placement id) the reader arrived by from the shelf, for a manuscript with two places.
    shelf_info: dict = {}
    if initial_sys_id and is_placement_id(initial_placement):
        # Opened from a pick elsewhere (the home page's "Pick from the shelf", ?place=): the place
        # it was picked at, for a manuscript with two (place_of uses it only if it is one of them).
        shelf_info['want'] = (initial_sys_id, initial_placement)
    if initial_sys_id:
        state.sys_id = initial_sys_id
    if initial_volume_ie:
        state.volume_ie = initial_volume_ie
    if highlight:
        state.highlight_terms = highlight
    state.edition_target = _edition_link_target(initial_version, initial_span,
                                                placed=bool(initial_page or initial_fl_id),
                                                fp=initial_fp)


    def _search_scope_phrase(page):
        """The search phrase, but ONLY on the folio the deep link arrived for.

        `highlight_terms` drives the SEED-033 `must_contain` override. Clearing it
        on a manuscript change is not enough: paging within the SAME manuscript kept
        it, so on a structurally unalignable manuscript -- where whole-document FGP
        sources are offered on every folio -- a later folio could default to the
        edition containing the PREVIOUS folio's hit (Codex P2, 2026-09-02).

        The first folio rendered after arriving with `?highlight=` claims the phrase;
        every other folio gets None. The yellow marks are unaffected: they are a
        plain text search and stay useful while browsing.
        """
        if not state.highlight_terms or page is None:
            return None
        # volume_ie belongs in the key: multi-volume manuscripts restart p_num in
        # each volume and the volume selector loads page 1, so (sys_id, p_num) alone
        # matches another volume's page 1 (Codex P2, 2026-09-02).
        current = (getattr(page, 'sys_id', None),
                   getattr(page, 'volume_ie', None) or state.volume_ie,
                   getattr(page, 'p_num', None))
        if state.highlight_scope is None:
            state.highlight_scope = current      # this folio owns it
            return state.highlight_terms
        return state.highlight_terms if state.highlight_scope == current else None

    def _clear_search_scope_for_new_manuscript(new_sys_id):
        """Drop the search-scoped phrase once the reader leaves the matched MS.

        `highlight_terms` arrives from `/browse?highlight=` and drives BOTH the
        yellow marks and the SEED-033 `must_contain` default-source override. It
        used to survive shelfmark and adjacent-manuscript navigation, so a later
        manuscript could default to whichever transcription happened to contain the
        previous manuscript's hit (Codex P2, 2026-09-02). `_update_browser_url`
        already drops it from the URL; this drops it from the state that is read.
        """
        if new_sys_id and state.sys_id and new_sys_id != state.sys_id:
            state.highlight_terms = None
            state.highlight_scope = None
            state.edition_target = None
            state.exact_mark = None
            _url_state['highlight'] = None


    def _update_browser_url():
        """Sync the browser URL bar with the current manuscript/page for sharing.

        Uses the captured _page_client to dispatch JS even when called from
        detached asyncio.ensure_future() tasks that lack NiceGUI client context.
        Clears highlight when manuscript changes (stale highlight from search entry).
        """
        page = state.current_page
        if not page or not state.sys_id:
            return
        # Clear highlight when navigating to a different manuscript
        if _url_state['last_sys_id'] and _url_state['last_sys_id'] != state.sys_id:
            _url_state['highlight'] = None
        _url_state['last_sys_id'] = state.sys_id
        from urllib.parse import urlencode
        import json as _json
        params = {'sys_id': state.sys_id}
        if page.p_num and page.p_num > 0:
            params['page'] = page.p_num
        if state.volume_ie:
            params['volume_ie'] = state.volume_ie
        if _url_state['highlight']:
            params['highlight'] = _url_state['highlight']
        on_shelf = shelf_info.get('info') if shelf_info.get('sys_id') == state.sys_id else None
        if on_shelf and on_shelf.get('chosen'):
            params['place'] = on_shelf['leaf'].id   # checked: one of this manuscript's places
        if state.edition_target and on_target_folio(state, page):
            # A scholarly transcription's hit stays in the address on the folio it arrived for,
            # so a reload opens the same edition with the same mark; on any other folio it is
            # left out, or a reload there would claim it (Codex review of PR #18).
            params['version'] = state.edition_target['version']
            span = state.edition_target.get('span')
            if span:
                params['span'] = f'{span[0]}-{span[1]}'
                if state.edition_target.get('fp'):
                    params['fp'] = state.edition_target['fp']
        if catalogue_search and catalogue_found['sys_id'] == state.sys_id:
            # Opened from a catalogue search's result: the search stays in the address while its
            # manuscript is shown, so a reload or a copied link shows the panel again; another
            # manuscript's address leaves it out (Codex review of PR #51).
            from web.components.catalog_found import address_params
            params.update(address_params(catalogue_search))
        params.update(trail_kept)  # the bar to the search's other results, while it is shown
        qs = urlencode(params)
        new_url = f'/browse?{qs}'
        shelfmark = page.shelfmark or state.sys_id
        safe_url = _json.dumps(new_url)
        safe_title = _json.dumps(f'{shelfmark} | Dicta Genizah Search')
        js = f'try {{ history.replaceState(null, "", {safe_url}); document.title = {safe_title}; }} catch(e) {{}}'
        _page_client.run_javascript(js)

    def _run_page_javascript(js: str) -> None:
        """Run JavaScript through the captured client from detached load tasks."""
        try:
            _page_client.run_javascript(js)
        except Exception as exc:
            logger.warning("Browse page JavaScript dispatch failed: %s", exc)
    # If a shelfmark was passed via URL (not already resolved to sys_id), set it for auto-search on load
    _pending_shelfmark = initial_shelfmark

    # Add custom styles
    ui.add_head_html(VIEWER_STYLES)
    ui.add_head_html(text_size_head(text_size_now()))  # the visitor's text size (A- A+)

    def update_search_error():
        """Update the inline search error display below the search bar."""
        error_container = slider_refs.get('search_error_container')
        if error_container:
            error_container.clear()
            if state.search_error:
                with error_container:
                    ui.icon('error_outline', size='sm').classes('text-red-500')
                    ui.label(state.search_error).classes('text-red-500 text-sm ml-1')

    async def search_shelfmark():
        """Search for manuscripts by shelfmark or sys_id."""
        if not state.shelfmark_query.strip():
            return

        state.is_loading = True
        state.error = None
        state.search_error = None  # Clear inline error
        update_search_error()  # Clear the error display
        update_content()

        try:
            _query = state.shelfmark_query.strip()

            # If input looks like a sys_id (starts with 99, all digits), load directly
            if _query.isdigit() and _query.startswith('99'):
                _clear_search_scope_for_new_manuscript(_query)
                state.sys_id = _query
                state.current_page = None
                state.view_joined = False
                state.reading_desk_entries = []
                state.active_source = 'nli'
                state.source_user_override = False
                state.volume_ie = None  # Reset volume when navigating to new manuscript
                enrichment_refs.clear()
                await load_page(p_num=1)
                return

            found = await run.io_bound(
                lambda: service.search_by_shelfmark(_query, limit=20)
            )
            if found is None:
                # run.io_bound returns None when the lookup was cancelled or the
                # app is stopping: nothing to show, and not an error.
                state.is_loading = False
                update_content()
                return
            results, exact_match = found

            if not results:
                # Show inline error below search bar instead of full-page error
                state.search_error = tr('No manuscript found') + f": '{state.shelfmark_query}'"
                state.is_loading = False
                # Clear stale page so update_content shows error/welcome, not old manuscript
                state.current_page = None
                state.view_joined = False
                update_search_error()
                update_content()
                return

            # Clear any previous inline error on success
            state.search_error = None
            update_search_error()

            # If exact match or single result, load directly
            if exact_match or len(results) == 1:
                _clear_search_scope_for_new_manuscript(results[0].sys_id)
                state.sys_id = results[0].sys_id
                state.current_page = None  # Reset to avoid using old page number
                state.view_joined = False  # Exit reading desk if active
                state.reading_desk_entries = []
                state.active_source = 'nli'  # Reset image source for new manuscript
                state.source_user_override = False
                state.volume_ie = None  # Reset volume when navigating to new manuscript
                enrichment_refs.clear()  # Prevent stale ref usage
                await load_page(p_num=1)  # Always start at page 1 for new manuscript
            else:
                # Multiple results - show selection dialog
                state.is_loading = False
                update_content()
                show_shelfmark_suggestions(results)

        except Exception as e:
            state.error = str(e)
            state.is_loading = False
            update_content()

    def show_shelfmark_suggestions(results):
        """Show a dialog with shelfmark suggestions for user to select."""
        from genizah_core import get_library_display

        # Explicit slot context — this may be called from a detached ensure_future task
        with content_container:
          with ui.dialog() as dialog, ui.card().classes('p-4 min-w-96 max-w-lg'):
            # Header
            with ui.row().classes('w-full items-center justify-between mb-4'):
                h3(tr('Select Manuscript'), classes='text-lg font-semibold m-0')
                ui.button(icon='close', on_click=dialog.close).props('flat round dense')

            ui.label(
                f"{tr('Multiple matches found for')}: \"{state.shelfmark_query}\""
            ).classes('mb-4').style('color: var(--text-secondary);')

            # Results list
            with ui.column().classes('w-full gap-1 max-h-80 overflow-y-auto'):
                for result in results:
                    async def select_result(r=result):
                        _clear_search_scope_for_new_manuscript(r.sys_id)
                        state.sys_id = r.sys_id
                        state.shelfmark_query = r.shelfmark  # Update state with selected shelfmark
                        # Update the search input field if available
                        if slider_refs.get('search_input'):
                            slider_refs['search_input'].value = r.shelfmark
                        state.current_page = None
                        state.view_joined = False  # Exit reading desk if active
                        state.reading_desk_entries = []
                        state.active_source = 'nli'  # Reset image source for new manuscript
                        state.source_user_override = False
                        state.volume_ie = None  # Reset volume for new manuscript
                        enrichment_refs.clear()  # Prevent stale ref usage
                        dialog.close()
                        await load_page(p_num=1)

                    # Get library display name (short form)
                    library_short = ''
                    if result.library_code:
                        library_short = get_library_display(result.library_code, short=True)

                    with ui.card().classes(
                        'w-full p-3 cursor-pointer hover:bg-gray-100'
                    ).style(
                        'background: var(--bg-surface); border: 1px solid var(--border-subtle);'
                    ).on('click', select_result):
                        # Library and Shelfmark row
                        with ui.row().classes('items-center gap-2'):
                            # Library badge (if available)
                            if library_short:
                                ui.badge(library_short).classes(
                                    'text-xs'
                                ).style('background: var(--primary-100); color: var(--primary-700);')
                            # Shelfmark (LTR)
                            ui.label(result.shelfmark).classes('font-medium').style(
                                'color: var(--text-primary); direction: ltr; text-align: left;'
                            )
                        # Title (RTL for Hebrew)
                        if result.title:
                            ui.label(result.title).classes('text-sm').style(
                                'color: var(--text-secondary); direction: rtl; text-align: right;'
                            )

        dialog.open()

    async def load_page(direction: int = 0, p_num: Optional[int] = None, fl_id: Optional[str] = None,
                        _ux_nav: bool = False):
        """Load a page of the manuscript with async two-phase loading.

        Phase A (fast): Fetch page data via run.io_bound → render image + header immediately.
        Phase B (background): Fetch PGP + FJMS enrichment → update placeholder containers.

        ``_ux_nav``: the page's own URL started this load (web/ux_timing.py).
        """
        _ux_t0 = time.perf_counter()
        if not state.sys_id and not fl_id:
            state.error = tr('No manuscript found')
            update_content()
            return

        # Generation guard: prevent stale updates from superseded loads
        _load_generation['value'] += 1
        my_gen = _load_generation['value']
        # A placement asked for from the shelf is for the manuscript opened right after it: once the
        # reader opens another, it is spent (a load by fl_id learns its manuscript later, and drops
        # it in _ensure_shelf_place).
        if not fl_id and placement_request_is_spent(shelf_info.get('want'), state.sys_id):
            shelf_info.pop('want', None)
        _recent = None  # (sys_id, fl_id) to record in Recently Viewed after Phase A

        # Reset enrichment state
        state.enrichment_loaded = False
        state.enrichment_loading = False
        state.pgp_transcription = None
        state.pgp_metadata = None
        state.all_sources = None
        state.fjms_data = None
        state.crossref_data = None
        state.title_translation = None
        state.oxford_translations = {}

        state.is_loading = True
        state.error = None
        state.zoom_level = 1.0  # Reset zoom on page change
        # Reset image adjustments on page change (must use content_container context for async tasks)
        with content_container:
            for key in ('brightness', 'contrast'):
                if slider_refs.get(key): slider_refs[key].value = 0
            if slider_refs.get('gamma'): slider_refs['gamma'].value = 100
            # The viewer's own zoom and pan go too: the next page's image is
            # drawn at 100%, and the viewer must start from there (its scale
            # is the browser's, not pushed from here).
            _run_page_javascript('if(window.manuscriptViewer) { window.manuscriptViewer.resetAdjustments(); window.manuscriptViewer.fit(); }')
        update_content()  # Show loading spinner

        # === Phase A: Fast page fetch ===
        try:
            _sys_id = state.sys_id
            _current_p_num = state.current_page.p_num if state.current_page else None

            _volume_ie = state.volume_ie

            def _fetch_page():
                # Phase 86: synthetic sys_ids have no transcription pages in
                # Tantivy — Tantivy returns a single stub row with total_pages=0
                # which blocks Next/Prev navigation (direction=+1 can't advance
                # past page 1). Force the metadata-only fallback so the
                # direction-based _requested_p computation runs and the CUDL
                # canvas-derived total_pages takes effect.
                if _sys_id and is_synthetic_sys_id(_sys_id):
                    return None
                if fl_id:
                    _fl_page = service.get_browse_page_by_fl(fl_id, sys_id=_sys_id)
                    if _fl_page:
                        return _fl_page
                    # FL lookup came back empty. Do NOT dead-end here: the
                    # inbound URL also carries volume_ie (+ page), which
                    # addresses the same folio by a different route. Erroring
                    # out instead was strictly worse than the fallback.
                    if _sys_id:
                        return service.get_browse_page(
                            _sys_id,
                            p_num=p_num if p_num is not None else 1,
                            volume_ie=_volume_ie,
                        )
                    return None
                elif p_num is not None:
                    return service.get_browse_page(_sys_id, p_num=p_num, volume_ie=_volume_ie)
                elif _current_p_num is not None:
                    return service.get_browse_page(
                        _sys_id,
                        p_num=_current_p_num,
                        direction=direction,
                        volume_ie=_volume_ie,
                    )
                else:
                    return service.get_browse_page(_sys_id, p_num=1, volume_ie=_volume_ie)

            def _fetch_page_with_images():
                # The library's images when they are already in memory, so the first draw
                # asks for the image Phase B would show (no network: cached_external_images).
                fetched = _fetch_page()
                apply_cached_external_images(fetched)
                return fetched

            page = await run.io_bound(in_visitor_language(_fetch_page_with_images))

            if my_gen != _load_generation['value']:
                return  # Superseded by newer load

            if page:
                # A manuscript without automatic text comes with no page count (0); keep the one
                # Phase B counted for its previous page, so the total and Next hold while it reruns.
                _prev = state.current_page
                if not page.total_pages and _prev is not None and _prev.sys_id == page.sys_id and _prev.total_pages:
                    page.total_pages = _prev.total_pages
                state.sys_id = page.sys_id  # Update in case fl_id resolved differently
                state.current_page = page
                state.page_input_value = page.p_num
                state.error = None
                # Update volume_ie from the loaded page (auto-detect if not set)
                if page.volume_ie:
                    state.volume_ie = page.volume_ie
                _leave_edit(page)
                if not await _ensure_shelf_place(page.sys_id, my_gen):
                    return  # Superseded by newer load

                # Save position to storage for persistence (Phase 74: via helper).
                # R2-1 embed: skip — an embedded candidate must not overwrite a
                # normal /browse tab's remembered position (shared cookie).
                if not embedded:
                    persist_browse_snapshot(state, page)

                # Phase 85 D-06: expose synthetic-row flag to client-side JS
                # (web/static/manuscript_viewer.js gates NLI manifest fetch +
                # NLI image proxy fallback on this flag).
                _is_synth_js = 'true' if is_synthetic_sys_id(page.sys_id) else 'false'
                _run_page_javascript(f'window.GENIZAH_IS_SYNTHETIC = {_is_synth_js};')

                # PostHog: track manuscript views (through the page's client:
                # this task has no page, or a cleared button's dead one)
                from web.analytics import posthog_capture
                posthog_capture('browse_manuscript', {
                    'sys_id': state.sys_id,
                    'shelfmark': page.shelfmark[:80] if page.shelfmark else '',
                    'page_num': page.p_num,
                }, client=_page_client)

                # Sync browser URL bar for sharing/bookmarking
                _update_browser_url()

                # Anonymous web traffic shares the process-wide local lists store;
                # persisting recents there causes cross-user leakage and blocking
                # whole-file rewrites on every uncached browse request.
                # Written after Phase A, off the loop (_record_recent): 3-4 Supabase
                # round trips here delayed this page and stalled every visitor.
                if state.sys_id and service.is_ready and GlobalAuthState.is_logged_in():
                    _recent = (state.sys_id, page.fl_id, GlobalAuthState.get_user_id())
            else:
                # No Tantivy page — try metadata-only fallback from csv_bank.
                # Phase 86: derive requested p_num from explicit p_num OR from
                # current_page + direction (Next/Prev buttons send direction=±1).
                _fallback_sys = state.sys_id
                if p_num is not None:
                    _requested_p = p_num
                elif direction != 0 and state.current_page and state.current_page.p_num:
                    _requested_p = state.current_page.p_num + direction
                else:
                    _requested_p = state.current_page.p_num if state.current_page else None
                def _fetch_metadata_only():
                    fetched = service.get_metadata_only_browse_page(_fallback_sys, p_num=_requested_p)
                    apply_cached_external_images(fetched)
                    return fetched
                meta_page = await run.io_bound(in_visitor_language(_fetch_metadata_only))
                if my_gen != _load_generation['value']:
                    return
                if meta_page:
                    state.sys_id = meta_page.sys_id
                    state.current_page = meta_page
                    state.page_input_value = meta_page.p_num
                    state.error = None
                    _leave_edit(meta_page)
                    # A manuscript without a transcription has its place on the shelf too.
                    if not await _ensure_shelf_place(meta_page.sys_id, my_gen):
                        return  # Superseded by newer load
                    _update_browser_url()
                    # Phase 85 D-06: expose synthetic-row flag to client-side JS
                    _is_synth_js = 'true' if is_synthetic_sys_id(meta_page.sys_id) else 'false'
                    _run_page_javascript(f'window.GENIZAH_IS_SYNTHETIC = {_is_synth_js};')
                else:
                    if fl_id:
                        state.error = tr('No text available') + f" (fl_id: {fl_id})"
                    else:
                        state.error = tr('No text available') + f" (sys_id: {state.sys_id})"

        except Exception as e:
            if my_gen != _load_generation['value']:
                return
            err_str = str(e)
            # NiceGUI lifecycle race: a previous render's slot was torn down
            # mid-flight (common on rapid navigation / Phase A re-render).
            # The page data has loaded; log the artifact but do NOT poison
            # state.error — that would block Phase B and any pagination
            # fix we apply there (#86).
            _err_lower = err_str.lower()
            if (
                'parent element this slot belongs to has been deleted' in _err_lower
                or 'current slot cannot be determined' in _err_lower
            ):
                logger.warning(
                    "NiceGUI slot lifecycle race during Phase A (continuing to Phase B): %s",
                    err_str,
                )
            else:
                state.error = f"{tr('Error')}: {err_str}"

        # Title translations: fast SQLite query (~1ms), safe for Phase A
        # Note: Oxford translations moved to Phase B (oxford_part_metadata is deferred)
        if state.current_page and state.current_page.sys_id:
            _title_sys_id = state.current_page.sys_id
            def _fetch_title_translations():
                title_result = None
                try:
                    from shared.translation_service import TranslationService
                    svc = TranslationService(thread_safe=True)
                    if svc.titles_available():
                        title_result = svc.get_title_translations_batch([_title_sys_id]).get(_title_sys_id)
                    svc.close()
                except Exception:
                    pass  # Translation lookup failed; continue without translation
                return title_result
            try:
                state.title_translation = await run.io_bound(_fetch_title_translations)
                state.oxford_translations = {}  # Will be populated in Phase B
            except Exception:
                pass  # Translation lookup failed; continue without translation

        state.is_loading = False
        update_content()  # Phase A complete: show image + header + title translation
        if my_gen == _load_generation['value']:
            ux_done(_page_client, 'browse_page', 'error' if state.error else 'ok',
                    server_ms=(time.perf_counter() - _ux_t0) * 1000, nav=_ux_nav,
                    img_selector='.img-loading-container img.zoomable-image', settle=True)
        # Only the current load: one overtaken during the title lookup above
        # would otherwise record its page after the newer one's.
        if _recent and my_gen == _load_generation['value']:
            background_tasks.create(_record_recent(*_recent), name='browse-recents')

        # === Phase B: Background enrichment ===
        try:
            if state.current_page and state.current_page.sys_id and not state.error:
                await _load_enrichment(state.current_page, my_gen)
        finally:
            # Phase B may draw the image again (another library's); the page's
            # measurement takes the image on screen after this (ux_timing event v2).
            if my_gen == _load_generation['value']:
                ux_settled(_page_client, 'browse_page')

    def _leave_edit(page):
        """An editor left on another page closes; its unsaved edit is kept as its own page's draft (GS-5)."""
        if (kept := end_edit_for(state, page)) is not None:
            state.keeping[kept.page.key()] = kept
            background_tasks.create(_keep_left_draft(kept, GlobalAuthState.get_user_id(), get_user_client()),
                                    name='browse-keep-draft')

    async def _keep_left_draft(kept, author_id, client):
        outcome, detail = await keep_draft(kept, lock=state.correction_lock, io_bound=run.io_bound, author_id=author_id,
                                           client=client, create=create_correction, update=update_correction)
        latest = done_keeping(state, kept)  # else a newer edit of the page is being kept: it is the reader's
        if outcome == 'failed' and latest and state.edit_page is not kept.page:  # theirs on return; at once if there
            state.unkept[kept.page.key()] = kept
            if not state.edit_mode and restore_unkept(state, state.current_page) and not client_gone(_page_client.layout):
                update_content()
        if outcome != 'nothing' and not client_gone(_page_client.layout):
            with content_container:
                ui.notify(tr('Draft saved') if outcome == 'kept' else (detail or tr(
                    'The change could not be saved. Check your connection and try again.')),
                    type='positive' if outcome == 'kept' else 'negative')

    async def _record_recent(sys_id: str, fl_id: Optional[str], user_id: Optional[str]) -> None:
        """Record a viewed manuscript in the visitor's Recently Viewed, off the loop.

        ``user_id`` is the account that viewed the page, read when it rendered.
        The client and the title are read here, on the loop: in a worker thread
        the visitor's storage is unreadable, so the write would go out as
        anonymous and RLS would drop it silently. One write at a time per account
        (_recents_lock_for); a write that waited is dropped if the browser has
        since switched account, so A's page never lands in B's history.
        """
        if not user_id:
            return
        async with _recents_lock_for(user_id):
            try:
                from web.state import state as app_state
                from web.supabase_client import add_recent_item, get_user_client
                lists_mgr = app_state.lists_mgr
                if GlobalAuthState.get_user_id() != user_id or not lists_mgr:
                    return
                meta_mgr = getattr(lists_mgr, 'meta_mgr', None)
                shelfmark, title = meta_mgr.get_meta_for_id(sys_id) if meta_mgr else (None, None)
                await run.io_bound(add_recent_item, user_id, sys_id, shelfmark, title, fl_id,
                                   client=get_user_client())
            except Exception as track_err:
                logger.error(f"Failed to track recent item: {track_err}")

    # Enrichment thin wrappers (inject state + refs into extracted module functions)
    async def _load_enrichment(page, generation):
        await _load_enrichment_fn(state, refs, page, generation)

    def _update_enrichment_sections():
        _update_enrichment_sections_fn(state, refs)

    async def go_to_page(new_page: int):
        """Navigate to a specific page number."""
        if new_page < 1:
            new_page = 1
        if state.current_page and state.current_page.total_pages and new_page > state.current_page.total_pages:
            new_page = state.current_page.total_pages  # an unknown count (0) is no ceiling
        await load_page(p_num=new_page)

    async def _open_other_manuscript(new_sys_id: str):
        """Leave the current manuscript for another, from its first page (previous / next, the
        shelf picker)."""
        _clear_search_scope_for_new_manuscript(new_sys_id)
        state.sys_id = new_sys_id
        state.view_all = False  # Reset to single page view
        state.view_joined = False  # Exit reading desk if active
        state.full_manuscript = []
        state.reading_desk_entries = []
        state.active_source = 'nli'  # Reset image source for new manuscript
        state.volume_ie = None  # Reset volume for new manuscript
        state.source_user_override = False
        enrichment_refs.clear()  # Prevent stale ref usage across navigations
        await load_page(p_num=1)  # Load first page of new manuscript

    async def navigate_shelfmark(direction: int):
        """Next/previous manuscript: on the shelf (the shelf tree, shelf tree picker plan D6) when
        the manuscript has a place there; otherwise in the transcription file's order, as before."""
        if not state.sys_id:
            return

        state.is_loading = True
        update_content()

        try:
            _sys_id = state.sys_id
            on_shelf = shelf_info.get('info') if shelf_info.get('sys_id') == _sys_id else None
            tree = shelf_tree_service()
            if on_shelf is None and tree is not None and shelf_info.get('sys_id') != _sys_id:
                # A second step while the first is still opening its manuscript: its place is not
                # installed yet. Read it now, by the placement it was opened with, so the step
                # follows the shelf and not the transcription file's order.
                _want = shelf_info.get('want')
                step = await run.io_bound(lambda: shelf_step_from(tree, _sys_id, _want))
                if state.sys_id != _sys_id:
                    return                          # the reader went elsewhere meanwhile
                if step is not None:
                    on_shelf = {'prev': step[0], 'next': step[1]}
            if on_shelf is not None:
                target = on_shelf['next'] if direction > 0 else on_shelf['prev']
                if target is None:
                    # the page stays, so the error card would not show: say it where a touch reader sees it
                    state.is_loading = False
                    update_content()
                    ui.notify(tr('At the end of the shelf') if direction > 0 else tr('At the start of the shelf'),
                              type='info', position='top')
                    return
                shelf_info['want'] = (target.sys_id, target.id)
                await _open_other_manuscript(target.sys_id)
                return
            adjacent_sys_id = await run.io_bound(
                lambda: service.get_adjacent_shelfmark(_sys_id, direction)
            )
            if adjacent_sys_id:
                await _open_other_manuscript(adjacent_sys_id)
            else:
                state.is_loading = False
                # Show message: at first/last manuscript
                state.error = tr('No more manuscripts') if direction > 0 else tr('At first manuscript')
                update_content()
        except Exception as e:
            state.error = f"{tr('Error')}: {str(e)}"
            state.is_loading = False
            update_content()

    async def _ensure_shelf_place(sys_id: str, my_gen) -> bool:
        """Read the place on the shelf when the manuscript changed, or when the reader asked for
        another of its placements. False when a newer load superseded this one meanwhile."""
        want = shelf_info.get('want')
        if placement_request_is_spent(want, sys_id) and my_gen == _load_generation['value']:
            # this load, still the current one, reached another manuscript than the one asked for
            shelf_info.pop('want', None)
            want = None
        shown = (shelf_info.get('info') or {}).get('leaf')
        if shelf_info.get('sys_id') != sys_id or (
                want and want[0] == sys_id and (shown is None or shown.id != want[1])):
            await _load_shelf_place(sys_id, my_gen)
        return my_gen == _load_generation['value']

    async def _load_shelf_place(sys_id: str, my_gen=None):
        """The manuscript's place on the shelf and its neighbours, for the header and previous /
        next (off the loop). Nothing when the shelf tree is not served or has no place for it.
        Installed only while the load that asked for it is still the current one (overlapping
        loads must not put an older manuscript's place back)."""
        tree = shelf_tree_service()
        want = shelf_info.get('want')
        placement_id = want[1] if want and want[0] == sys_id else None
        info = None
        # synthetic sys_ids are in libraries.csv too, so in the tree; a manuscript without a place has none
        if tree is not None:
            lang = get_language()

            def _compute():
                place = shelf_place_of(tree, sys_id, placement_id)
                if place is None:
                    return None
                prev_leaf, next_leaf = tree.neighbours(place.leaf.id)
                # A place other than the manuscript's first is the reader's choice (a pick, a
                # step along a catalogue list): the address keeps it, so a reload or a shared
                # link opens at it again (Codex pre-flight of the web host PR).
                first = shelf_place_of(tree, sys_id) if placement_id else place
                return {'crumbs': [(n.id, shelf_display_name(n, lang)) for n in shelf_crumbs(place)],
                        'leaf': place.leaf, 'position': shelf_position(tree, place.leaf),
                        'prev': prev_leaf, 'next': next_leaf,
                        'chosen': first is not None and first.leaf.id != place.leaf.id}
            try:
                info = await run.io_bound(_compute)
            except Exception as shelf_err:  # the shelf is an aid: never stop the page
                logger.warning("Shelf place for %s not read: %s", sys_id, shelf_err)
        if my_gen is not None and my_gen != _load_generation['value']:
            return
        if state.sys_id != sys_id:
            return
        shelf_info.update({'sys_id': sys_id, 'info': info})
        if want and want[0] == sys_id:
            # served: a later arrival at this manuscript by search, not by the shelf, gets its own place
            shelf_info.pop('want', None)

    def _shelf_start() -> Optional[str]:
        """Where the picker opens from the lookup row: the placement shown (a manuscript may sit at
        two places), else the manuscript, else what was typed."""
        on_shelf = shelf_info.get('info') if shelf_info.get('sys_id') == state.sys_id else None
        if on_shelf is not None:
            return on_shelf['leaf'].id
        return state.sys_id or (getattr(slider_refs.get('search_input'), 'value', '') or '').strip() or None

    def open_shelf_picker_at(start: Optional[str]):
        """Pick from the shelf; the chosen manuscript opens here. The picker's switch "Open more
        than one" (handoff DX16, off at every opening) turns the same dialog into the multiple
        choice, which opens what is ticked in the Reading Desk (``_browse_open_chosen``), and back."""
        tree = shelf_tree_service()
        if tree is None:
            return

        async def _picked(selection: dict):
            shelf_info['want'] = (selection['sys_id'], selection['placement_id'])
            await _open_other_manuscript(selection['sys_id'])
        opened_on = state.reading_desk_entries if state.view_joined else None
        # A click selects, Open opens; Add to List and Add to Puzzle beside it, in both modes (DX21,
        # DX22). A tick is limited by the choice alone: the desk's room is applied when "Open them in
        # the Reading Desk" is pressed (_desk_add_chosen), the list's and the Puzzle's at theirs.
        open_shelf_picker(_page_client.layout, tree, _picked, start=start, purpose='reading_desk',
                          on_confirm=lambda entries, _label: _browse_open_chosen(entries, opened_on),
                          confirm_label=tr('Open'), lists_mgr=_lists_mgr_now(),
                          switch_label=tr('Open more than one'), limit=_choice_limit(),
                          pick_label=tr('Open'), add_to=True)

    def _desk_base_ids():
        """What a Reading Desk confirm adds to: the desk's manuscripts, or the one shown, which a new
        desk begins with (nothing when nothing is shown: the first ticked opens)."""
        if state.view_joined:
            return [e.get('sys_id') for e in state.reading_desk_entries]
        return [state.sys_id] if (state.sys_id and state.current_page) else []

    def _choice_limit():
        """Browse's picker: what may be ticked at all (30 manuscripts, 1,000 pages as the desk draws
        them), whatever the desk holds (handoff, round 3): each of its buttons applies its own room."""
        return limit_for('reading_desk', pages_of=desk_pages_function(service.page_count))

    def _desk_limit():
        """The Reading Desk's limit when ticking and when adding (owner, 2026-11-21): 30 manuscripts
        and 1,000 pages, counting what the desk holds; pages as the desk draws them."""
        return limit_for('reading_desk', pages_of=desk_pages_function(service.page_count),
                         base_ids=_desk_base_ids)

    async def _browse_open_chosen(entries: list, opened_on) -> list:
        """Browse's picker with "Open more than one" on: what is ticked opens in the Reading Desk.
        A desk open: added to it; a manuscript shown: a desk begins with it (both through
        ``_desk_add_chosen``: what fits the desk's limit, the rest stay ticked). Nothing shown: the
        first ticked opens here, and the others begin a desk with it, the first counted in the limit
        (it is the manuscript shown by then); one alone just opens. Answers the ids taken."""
        chosen = [c for c in (corpus_selection(e) for e in entries) if c is not None]
        if not chosen or client_gone(_page_client.layout):
            return []
        if opened_on is not None and (not state.view_joined or state.reading_desk_entries is not opened_on):
            return []                               # the desk it was opened over was left: all stay ticked
        if state.view_joined or (state.sys_id and state.current_page):
            return await _desk_add_chosen(chosen, opened_on)
        first, rest = chosen[0], chosen[1:]
        shelf_info['want'] = (first['sys_id'], first['placement_id'])
        await _open_other_manuscript(first['sys_id'])
        if state.sys_id != first['sys_id'] or not state.current_page:
            return []                               # it did not open: all stay ticked
        if not rest:
            return [first['sys_id']]
        return [first['sys_id']] + await _desk_add_chosen(rest, None)

    async def toggle_view_all():
        """Toggle between single page and full manuscript view."""
        if state.view_all:
            # Switch back to single page
            state.view_all = False
            state.full_manuscript = []
            update_content()
        else:
            # Load full manuscript
            state.is_loading = True
            update_content()

            try:
                _sys_id = state.sys_id
                pages = await run.io_bound(lambda: service.get_full_manuscript(_sys_id))
                if pages:
                    state.full_manuscript = pages
                    state.view_all = True
                    state.error = None
                else:
                    state.error = tr('Could not load full manuscript')
            except Exception as e:
                state.error = f"{tr('Error')}: {str(e)}"
            finally:
                state.is_loading = False
                update_content()

    def enter_joined_view(fragments_info: list, pgpid: int = None, selected_sources: dict = None,
                          draw: bool = True):
        """Switch to reading desk mode showing all fragments in dual-pane layout.

        ``selected_sources``: the reader's choices on a desk being restored, in place
        before the desk is first drawn (the document panel reads them).
        ``draw``: False fills the desk without drawing it -- the desk is drawn around the
        current page, and a desk restored as the page opens has none yet; the caller loads
        one, and the desk is drawn when it arrives."""
        state.view_joined = True
        state.view_all = False
        state.joined_fragments_info = fragments_info
        state.joined_pgpid = pgpid

        # Load page data and PGP sources for each fragment
        from shared.document_service import get_all_sources_for_fragment, get_document_for_fragment
        entries = []
        for frag_info in fragments_info:
            frag_sid = frag_info.get('document_id', '')
            frag_sm = frag_info.get('shelfmark', '')
            if not frag_sid:
                continue
            pages = service.get_full_manuscript(frag_sid)
            # Get PGP sources for version selector
            sources = []
            pgp_doc = None
            try:
                sources = _merge_fgp_sources(frag_sid, get_all_sources_for_fragment(frag_sid))
                pgp_doc = get_document_for_fragment(frag_sid)
            except Exception:
                pass  # Shelfmark lookup failed; use fallback identifier
            entries.append({
                'sys_id': frag_sid,
                'shelfmark': frag_sm,
                'pages': pages or [],
                'sources': sources,
                'pgp_doc': pgp_doc or {}
            })
        state.reading_desk_entries = entries
        state.reading_desk_selected_sources = dict(selected_sources or {})
        # This desk, built, takes the place of one left to come back to: not before (a desk that failed to
        # open leaves the kept one), and never in an embedded viewer, which keeps none (Codex #109).
        if not embedded:
            forget_desk_to_return(state)
        _persist_reading_desk_state()
        if draw:
            update_content()

    refs.enter_joined_view = enter_joined_view

    def exit_joined_view():
        """Return to single page view from joined fragments mode."""
        state.view_joined = False
        state.joined_fragments_info = []
        state.joined_pgpid = None
        state.reading_desk_entries = []
        state.reading_desk_selected_sources = {}
        # Clear persisted reading desk state (Phase 74: via helper).
        # keep_position=True preserves the user's last single-page position;
        # pre-refactor this path only cleared the desk (Codex 74-CODEX-REVIEW2 #2).
        clear_browse_snapshot(keep_position=True)
        update_content()

    def add_to_puzzle():
        """Add to Puzzle (Phase 49): this page to the Fragment Puzzle. On the toolbar beside Print (owner,
        2026-11-23; it was on the green card, which most readers do not need it on)."""
        sid = state.sys_id
        fl = state.current_page.fl_id if state.current_page else None
        if fl:
            param = f'{sid},{fl}'
        elif state.current_page and state.active_source != 'nli':
            # External library — pass page index (0-based from p_num)
            page_idx = max(0, state.current_page.p_num - 1) if state.current_page.p_num else 0
            param = f'{sid},page:{page_idx}'
        else:
            param = str(sid)
        ui.navigate.to(f'/puzzle?add={param}')

    def add_to_reading_desk():
        """Add current manuscript to the reading desk, or start reading desk if not active."""
        if not state.sys_id or not state.current_page:
            ui.notify(tr('Please load a manuscript first'), type='warning')
            return

        current_sid = state.sys_id
        current_sm = state.current_page.shelfmark or f"ID: {current_sid}"

        if state.view_joined:
            # Reading desk is already active -- add the current manuscript if not already present
            existing_sids = {e.get('sys_id') for e in state.reading_desk_entries}
            if current_sid in existing_sids:
                ui.notify(tr('Already in Reading Desk'), type='info')
                return

            # Load data for the new entry
            from shared.document_service import get_all_sources_for_fragment as rd_get_sources, get_document_for_fragment as rd_get_doc
            pages = service.get_full_manuscript(current_sid)
            sources = []
            pgp_doc = None
            try:
                sources = _merge_fgp_sources(current_sid, rd_get_sources(current_sid))
                pgp_doc = rd_get_doc(current_sid)
            except Exception:
                pass  # Join operation failed; continue with available data
            state.reading_desk_entries.append({
                'sys_id': current_sid,
                'shelfmark': current_sm,
                'pages': pages or [],
                'sources': sources,
                'pgp_doc': pgp_doc or {}
            })
            _persist_reading_desk_state()
            update_content()
            ui.notify(f'{current_sm} {tr("added to Reading Desk")}', type='positive')
        else:
            # Start reading desk with this manuscript
            frag_info = [{'shelfmark': current_sm, 'document_id': current_sid}]
            enter_joined_view(frag_info, pgpid=None)
            _persist_reading_desk_state()

    def _desk_entry(sys_id: str, shelfmark: str) -> dict:
        """A desk entry: the manuscript's pages and its sources. Blocking (the shelf picker's
        batch runs it off the loop)."""
        from shared.document_service import get_all_sources_for_fragment as rd_get_sources, get_document_for_fragment as rd_get_doc
        pages = service.get_full_manuscript(sys_id)
        sources = []
        pgp_doc = None
        try:
            sources = _merge_fgp_sources(sys_id, rd_get_sources(sys_id))
            pgp_doc = rd_get_doc(sys_id)
        except Exception:
            pass  # Shelfmark lookup failed; use fallback identifier
        return {
            'sys_id': sys_id,
            'shelfmark': shelfmark,
            'pages': pages or [],
            'sources': sources,
            'pgp_doc': pgp_doc or {}
        }

    def _add_sys_id_to_reading_desk(sys_id: str, shelfmark: str, *, entry: Optional[dict] = None,
                                    quiet: bool = False) -> bool:
        """Internal helper: add a fragment by sys_id/shelfmark to the active reading desk. True when
        it was added. ``entry``: loaded already (``_desk_entry``); ``quiet``: one of a batch, whose
        caller saves, draws and tells the reader once."""
        existing_sids = {e.get('sys_id') for e in state.reading_desk_entries}
        if sys_id in existing_sids:
            if not quiet:
                ui.notify(tr('Already in Reading Desk'), type='info')
            return False
        state.reading_desk_entries.append(entry if entry is not None else _desk_entry(sys_id, shelfmark))
        if not quiet:
            _persist_reading_desk_state()
            update_content()
            ui.notify(f'{shelfmark} {tr("added to Reading Desk")}', type='positive')
        return True

    async def _desk_add_chosen(entries: list, opened_on) -> list:
        """The shelf picker's "Add them all to the Reading Desk" (plan §10.13, handoff DX5).

        Each manuscript goes through ``_add_sys_id_to_reading_desk``, as one typed in the box: the
        pages are loaded off the loop for the whole batch, then added, saved and drawn once. What
        fits the desk's limit (``_desk_limit``: 30 manuscripts and 1,000 pages with what it holds;
        owner, 2026-11-21) is added, in the order chosen; one on the desk already counts as taken
        (the desk holds it once), and one that fails to load leaves its room to the next. Answers
        the ids taken; the rest stay chosen. ``opened_on``: the
        desk that was open when the picker was (None: none was, and this starts one with the
        manuscript shown, as "Add to Reading Desk" does: a desk is drawn around a page, so none is
        started without one); left or replaced meanwhile, nothing is taken. A desk is begun only for
        something that fits: with none (the manuscript shown is already past the pages), none is
        begun and the reader is told the limit (Codex on #82)."""
        if opened_on is not None and (not state.view_joined or state.reading_desk_entries is not opened_on):
            return []
        if not state.view_joined and (not state.sys_id or not state.current_page):
            ui.notify(tr('Please load a manuscript first'), type='warning')
            return []
        was_desk = state.reading_desk_entries if state.view_joined else None
        shown = state.sys_id
        present = {e.get('sys_id') for e in was_desk} if was_desk is not None else {shown}
        taken = [e['sys_id'] for e in entries if e['sys_id'] in present]
        new = [e for e in entries if e['sys_id'] not in present]
        limit = _desk_limit()
        new_ids = [e['sys_id'] for e in new]
        fits = set(await run.io_bound(limit.take, new_ids)) if new_ids else set()
        batch = [e for e in new if e['sys_id'] in fits]
        over = None
        if len(batch) < len(new):                # the first that did not fit says which limit
            over = await run.io_bound(limit.refusal, fits, fits | {new[len(batch)]['sys_id']})
        if was_desk is not None and (not state.view_joined or state.reading_desk_entries is not was_desk):
            return []                           # the desk was left or replaced while counting
        if was_desk is None and (state.view_joined or state.sys_id != shown or not state.current_page):
            return []                           # a desk was opened, or another manuscript, meanwhile
        if not batch:
            if over is not None:
                ui.notify(refusal_message(over, tr), type='info')
            return taken                        # nothing fits: no desk begun for nothing
        if was_desk is None:
            enter_joined_view([{'shelfmark': state.current_page.shelfmark or f"ID: {state.sys_id}",
                                'document_id': state.sys_id}], pgpid=None, draw=False)
        desk = state.reading_desk_entries
        if len(batch) > 1:
            ui.notify(tr('Loading {n} manuscripts...').format(n=len(batch)), type='ongoing', timeout=3000)

        def _load():
            """In the order chosen while each fits with those loaded before it: one that fails to
            load is left chosen and the next takes its room (Codex on #88), up to the first that
            does not fit, which says which limit."""
            loaded, out = [], None
            for e in new:
                ids = [x['sys_id'] for x, _entry in loaded] + [e['sys_id']]
                if e['sys_id'] not in limit.take(ids):
                    before = set(ids[:-1])
                    out = limit.refusal(before, before | {e['sys_id']})
                    break
                try:
                    loaded.append((e, _desk_entry(e['sys_id'], e['shelfmark'])))
                except Exception as load_err:   # left chosen, for another try
                    logger.warning("Reading Desk: %s not loaded: %s", e['sys_id'], load_err)
            return loaded, out

        loaded, over = await run.io_bound(_load)
        if not state.view_joined or state.reading_desk_entries is not desk:
            return []                           # the desk was left or replaced while loading
        # Counted again as the desk is now, with no wait before the adds (Codex on #82): another
        # confirm may have filled it while these loaded; what no longer fits stays ticked.
        room = set(limit.take([e['sys_id'] for e, _entry in loaded]))
        if len(room) < len(loaded) and over is None:
            first_out = next(e['sys_id'] for e, _entry in loaded if e['sys_id'] not in room)
            over = limit.refusal(room, room | {first_out})
        added = [e['sys_id'] for e, entry in loaded
                 if e['sys_id'] in room
                 and _add_sys_id_to_reading_desk(e['sys_id'], e['shelfmark'], entry=entry, quiet=True)]
        try:                                    # what is on the desk is added, whatever the drawing does
            _persist_reading_desk_state()
            update_content()
        except Exception as draw_err:
            logger.warning("Reading Desk: drawn after adding from the shelf with an error: %s", draw_err)
        if added:
            ui.notify(tr('{n} added to the Reading Desk').format(n=len(added)), type='positive')
        if over is not None:
            ui.notify(refusal_message(over, tr), type='info')
        return taken + added

    def _desk_shelf_handler():
        """For one opening of the picker: the desk open then is the one it adds to. With no desk
        and no manuscript shown, the picker does not open (as "Add to Reading Desk")."""
        if not state.view_joined and (not state.sys_id or not state.current_page):
            ui.notify(tr('Please load a manuscript first'), type='warning')
            return None
        opened_on = state.reading_desk_entries if state.view_joined else None
        return lambda entries, _label: _desk_add_chosen(entries, opened_on)

    def _persist_reading_desk_state():
        """Save reading desk state via Phase 74 snapshot helper.

        Thin shim preserved so existing call sites do not need updating.
        page=state.current_page carries shelfmark/p_num for browse_position.
        """
        persist_browse_snapshot(state, state.current_page)

    def _restore_reading_desk_state(saved=None):
        """Restore reading desk state from session storage after language switch, or ``saved`` (the desk
        left for one of its fragments, ``desk_to_return``)."""
        # M3 audit: Class B wrapper — the try/except covers multi-step logic
        # (dict access on saved.get('entries'), enter_joined_view() call,
        # source preference restoration). The storage call moves to
        # safe_user_get (which absorbs prune-race AssertionError internally),
        # but the outer wrapper is PRESERVED because it catches AttributeError,
        # KeyError, TypeError from downstream logic.
        try:
            if saved is None:
                saved = safe_user_get('reading_desk_state')
            logger.info(f"[ReadingDesk] Attempting restore, saved state: {bool(saved)}")
            if saved and saved.get('entries'):
                frag_info = saved['entries']
                pgpid = saved.get('pgpid')
                selected_sources = saved.get('selected_sources', {})
                enter_joined_view(
                    [{'shelfmark': e['shelfmark'], 'document_id': e['sys_id']} for e in frag_info],
                    pgpid=pgpid,
                    selected_sources=selected_sources if isinstance(selected_sources, dict) else None,
                    # No page yet (the desk is being restored as the page opens): fill the
                    # desk and let the caller load a page. Drawing it here raised, and the
                    # restore "failed" its way into the page load that then drew the desk.
                    draw=state.current_page is not None,
                )
                logger.info(f"[ReadingDesk] Restored {len(frag_info)} entries")
                return True
        except Exception as e:
            logger.error(f"[ReadingDesk] Error restoring state: {e}")
        return False

    def search_for_parallels():
        """Navigate to parallels page with current text."""
        if not state.sys_id:
            return

        # Get text to search for parallels
        if state.view_all and state.full_manuscript:
            # Use all pages
            text_content = "\n\n".join([p.text for p in state.full_manuscript if p.text])
        elif state.current_page:
            # The current page as it is on screen: the version handle_version_change wrote
            # beside its source (the pair the Word export reads), an FGP or PGP edition or a
            # correction, else the automatic transcription (parallels_text).
            text_content = _parallels_page_text(state, enrichment_refs)
        else:
            return

        if not text_content:
            ui.notify(tr('No text available'), type='warning')
            return

        # Navigate to parallels page with text as URL parameter, cut to the length a link can
        # carry: a whole edition or manuscript made an address the server refused (Codex
        # review of #33).
        try:
            from shared.edition_target import parallels_url
            ui.navigate.to(parallels_url(text_content))
        except Exception as e:
            logger.error(f"Error navigating to parallels: {e}")
            ui.notify(tr('Error'), type='negative')

    def toggle_metadata():
        """Toggle metadata panel visibility."""
        show_metadata['value'] = not show_metadata['value']
        update_content()

    def export_browse_data():
        """Prepare browse data for export."""
        if not state.current_page:
            ui.notify(tr('No text available'), type='warning')
            return

        # Get library info
        library_code = ''
        library_name = ''
        if state.current_page and state.current_page.library_code:
            library_code = state.current_page.library_code
            from genizah_core import get_library_display
            library_name = get_library_display(library_code, short=False, lang=get_language())

        # Prepare export data
        #
        # The last six keys are for the SOURCE-AWARE credit (2026-09-04). The
        # docx used to print an unconditional English MiDRASH citation whatever
        # transcription the reader exported, which is wrong the moment they are
        # looking at a Princeton or Friedberg edition.
        #
        # `version_info` comes out of `enrichment_refs`, not from a local: it is
        # written by `handle_version_change` ~3400 lines below, in a sibling
        # closure this function cannot see into. `enrichment_refs` is the dict
        # both reach and it is cleared on navigation, so a stale manuscript's
        # source can never be attached to a new one's export.
        #
        # `.get`, not `[...]`: on a manuscript with no alternative sources
        # `on_version_change` is never called at all, so the key is simply
        # absent -- and absent means the plain HTR text, which is exactly what
        # `resolve_transcription_credit(None, ...)` credits.
        # The locator comes from `_citation_page_url()`, the ONE builder the chip
        # also uses, so a citation copied off the screen and one printed in the
        # .docx cannot point at different folios.
        _folio = state.current_page.folio_label
        export_data = {
            'shelfmark': state.current_page.shelfmark,
            'title': state.current_page.title,
            'sys_id': state.sys_id,
            'view_all': state.view_all,
            'library_code': library_code,
            'library_name': library_name,
            'lang': get_language(),
            # FULL MANUSCRIPT VIEW sends no source: that branch has no
            # per-page version chooser, so every folio's stored text is what is
            # exported and MiDRASH is the correct unconditional credit. The
            # single-page branch below pairs this with the displayed text.
            'version_info': (None if state.view_all
                             else enrichment_refs.get('current_version_info')),
            # FULL MANUSCRIPT VIEW contains every folio, so naming the one
            # that happened to be selected before entering it describes the
            # document as something it is not -- the same reason `version_info`
            # is dropped just above.
            'folio_label': None if state.view_all else _folio,
            'page_url': _citation_page_url(),
            'retrieved_on': retrieved_today(),
        }

        if state.view_all and state.full_manuscript:
            # Export all pages
            export_data['pages'] = [
                {
                    'p_num': p.p_num,
                    'text': p.text,
                    'full_header': p.full_header
                }
                for p in state.full_manuscript
            ]
        else:
            # Export current page.
            #
            # The DISPLAYED text, not `state.current_page.text`, which is always
            # the automatic transcription. `version_info` a few lines above and
            # this text are written together by `handle_version_change`; taking
            # one from the version selector and the other from the page state
            # put MiDRASH's transcription in a document credited to whichever
            # scholar was selected.
            #
            # Falls back to the page text when no alternative version has been
            # chosen -- which is the same condition under which `version_info`
            # is absent, so the pair stays consistent in that case too.
            export_data['p_num'] = state.current_page.p_num
            export_data['text'] = (
                enrichment_refs.get('current_version_text')
                if enrichment_refs.get('current_version_info') is not None
                else state.current_page.text)

        # Store in session storage (safe_user_set absorbs prune-race AssertionError)
        safe_user_set('browse_export_data', export_data)

        # Trigger download
        ui.download('/api/export/browse/word')

    def add_manuscript_to_list():
        """Add entire manuscript to a list."""
        if not state.sys_id or not state.current_page:
            ui.notify(tr('Please load a manuscript first'), type='warning')
            return

        from web.state import state as app_state
        from web.components import show_add_to_list_dialog
        if not app_state.lists_mgr:
            ui.notify(tr('Lists manager not available'), type='warning')
            return

        show_add_to_list_dialog(
            sys_id=state.sys_id,
            shelfmark=state.current_page.shelfmark,
            lists_mgr=app_state.lists_mgr,
            note_default='',  # Empty by default
            fl_id=None
        )

    def add_page_to_list():
        """Add specific page/image to a list."""
        if not state.sys_id or not state.current_page:
            ui.notify(tr('Please load a manuscript first'), type='warning')
            return

        from web.state import state as app_state
        from web.components import show_add_to_list_dialog
        if not app_state.lists_mgr:
            ui.notify(tr('Lists manager not available'), type='warning')
            return

        # Use FL ID if available for specific page reference
        fl_id = state.current_page.fl_id

        show_add_to_list_dialog(
            sys_id=state.sys_id,
            shelfmark=f"{state.current_page.shelfmark} - {tr('Page')} {state.current_page.p_num}",
            lists_mgr=app_state.lists_mgr,
            note_default='',  # Empty by default (user requested)
            fl_id=fl_id
        )

    # The zoom buttons (2026-11-03). A click is handled in the browser: the
    # button's js_handler calls the viewer, which applies the transform at
    # once and reports the level through the `browse_zoom` event (`_zoom_changed`
    # below). No Python click handler, so a click costs no round-trip -- PostHog
    # had 50 rage clicks by 19 readers on + in 30 days, each click a linear
    # 0.25 through the server. The `data-action` attributes stay: the page's
    # keyboard handler clicks them for + and -.
    ZOOM_IN_JS = "() => { if (window.browseZoom) window.browseZoom('in'); }"
    ZOOM_OUT_JS = "() => { if (window.browseZoom) window.browseZoom('out'); }"
    # Reset applies in the browser first (the two viewers), then reaches the
    # server for the sliders and the page's own state.
    ZOOM_RESET_JS = ('(e) => { [window.manuscriptViewer, window.fsEditViewer].forEach('
                     'function(v) { if (v && v.reset) v.reset(); }); emit(e); }')
    ROTATE_LIVE_JS = ('(angle) => { [window.manuscriptViewer, window.fsEditViewer].forEach('
                      'function(v) { if (v && v.setRotation) v.setRotation(angle); }); }')

    def _zoom_changed(e):
        """The browser's zoom level, from the viewer's `browse_zoom` event.

        `seq` numbers the report; the image markup carries the last one heard
        (`data-zoom-seq`), so the viewer can tell an image this page drew
        before hearing its latest level from one drawn after.
        """
        args = e.args if isinstance(e.args, dict) else {}
        if 'scale' not in args:
            return
        state.zoom_level = clamp_zoom(args.get('scale'))
        try:
            state.zoom_seq = max(state.zoom_seq, int(args.get('seq', 0)))
        except (TypeError, ValueError):
            pass

    ui.on('browse_zoom', _zoom_changed)

    def zoom_reset():
        """Reset zoom to 100%."""
        state.zoom_level = 1.0
        state.rotation = 0  # Also reset rotation
        _sync_rotation_sliders()
        # Reset image adjustments
        for key in ('brightness', 'contrast'):
            if slider_refs.get(key): slider_refs[key].value = 0
            if slider_refs.get(f'fs_{key}'): slider_refs[f'fs_{key}'].value = 0
        if slider_refs.get('gamma'): slider_refs['gamma'].value = 100
        if slider_refs.get('fs_gamma'): slider_refs['fs_gamma'].value = 100
        # The button's js_handler has reset both viewers already; the keyboard
        # and any other caller reach this handler alone, so do it here too.
        ui.run_javascript('''
            [window.manuscriptViewer, window.fsEditViewer].forEach(function(v) { if (v && v.reset) v.reset(); });
        ''')

    def _sync_rotation_sliders():
        """Both rotation sliders (the panel's and the full-screen editor's) show
        `state.rotation`. A slider set here calls `handle_rotation_slider`,
        which finds the angle already the page's and pushes nothing."""
        for key in ('rotate', 'fs_rotate'):
            slider = slider_refs.get(key)
            if slider is not None and not slider.is_deleted and slider.value != state.rotation:
                slider.value = state.rotation

    def _set_rotation(angle: int):
        state.rotation = angle
        _sync_rotation_sliders()
        update_image_transform()

    def rotate_left():
        """Rotate image 90 degrees counter-clockwise."""
        _set_rotation(normalize_rotation(state.rotation - 90))

    def rotate_right():
        """Rotate image 90 degrees clockwise."""
        _set_rotation(normalize_rotation(state.rotation + 90))

    def handle_rotation_slider(e):
        """Free rotation: a slider moved by the reader, by whole degrees."""
        if e.value is None:
            return
        angle = clamp_rotation(e.value)
        if angle != state.rotation:
            _set_rotation(angle)

    def _rotation_slider(key: str, width_class: str):
        """The free-rotation slider and its angle, for one image-adjustment row
        (2026-11-18: it was a toolbar slider shown only from 1440px, so a laptop
        or phone had the 90° buttons alone)."""
        ui.icon('crop_rotate').classes('text-white text-sm').tooltip(tr('Rotation'))
        slider = ui.slider(
            min=ROTATION_MIN, max=ROTATION_MAX, step=1, value=state.rotation,
            on_change=handle_rotation_slider,
        ).props(f'dark dense aria-label="{tr("Rotation")}"').classes(f'{width_class} browse-rotate-slider').style('transition: none;')
        # The image turns in the browser while the slider moves; the server
        # hears the angle (throttled) for the other slider and the next folio.
        slider.on('update:model-value', js_handler=ROTATE_LIVE_JS)
        slider_refs[key] = slider
        ui.label().bind_text_from(slider, 'value', backward=lambda v: f'{clamp_rotation(v)}°').classes(
            'text-white text-xs browse-rotate-angle').style('min-width: 2.8em; direction: ltr; unicode-bidi: isolate;')

    # The image card of the page on screen, for the full-screen toggle.
    image_card = {'el': None}

    def toggle_image_fullscreen():
        """The image alone, full screen (F; Esc leaves). The state is the page's
        and the card is drawn with it: Prev/Next rebuild the page, and a class
        set only in the browser went with the old card, so the next folio
        opened out of full screen (2026-11-19)."""
        card = image_card['el']
        if card is None or card.is_deleted:
            state.image_fullscreen = False
            return
        state.image_fullscreen = not state.image_fullscreen
        if state.image_fullscreen:
            card.classes(add='fullscreen-mode')
        else:
            card.classes(remove='fullscreen-mode')

    def toggle_fullscreen_edit():
        """Toggle fullscreen edit mode with side-by-side image and text."""
        state.fullscreen_edit = not state.fullscreen_edit
        update_content()

    def update_image_transform():
        """Push the rotation to the viewers. The zoom is the browser's: it is
        applied there and only reported here (`_zoom_changed`), so this never
        writes a scale -- a rotation right after a zoom would otherwise snap
        the image back to the level the server last heard of."""
        ui.run_javascript(f'''
            [window.manuscriptViewer, window.fsEditViewer].forEach(function(v) {{
                if (v && v.setRotation) v.setRotation({int(state.rotation)});
            }});
        ''')

    async def _submit_correction_now(clicked):
        """Submit `clicked` (what the editor held, and for which page, when Submit was clicked)."""
        edited, sent = clicked.page, (clicked.text, clicked.notes)
        if not GlobalAuthState.is_logged_in():
            ui.notify(tr('Please login first'), type='negative')
            return
        if sent == edited.submitted:
            return  # a second click: this text went out already
        if clicked.text == edited.original_text and not clicked.notes:
            ui.notify(tr('No changes to submit'), type='warning')
            return

        state.error_message = None

        user_id = GlobalAuthState.get_user_id()
        if not user_id:
            ui.notify(tr('User not found'), type='negative')
            return

        # Determine status based on role
        status = 'approved' if (GlobalAuthState.is_admin() or GlobalAuthState.is_editor()) else 'pending'

        # Do the Supabase call BEFORE any UI rebuild, off the loop: the client
        # is built here (a worker cannot read the visitor's storage and would
        # write anonymously, refused by RLS).
        client = get_user_client()
        try:
            result = await run.io_bound(write_correction, edited, draft_id=edited.draft_to_update(clicked.draft_id), author_id=user_id,
                                        text=sent[0], notes=sent[1], status=status, client=client,
                                        create=create_correction, update=update_correction)
        except Exception as e:
            ui.notify(f'{tr("Error")}: {e}', type='negative')
            logger.error(f"Submit error: {e}")
            return

        if result is None:  # no answer: cancelled, or the app is stopping; stay in edit mode
            ui.notify(tr('The change could not be saved. Check your connection and try again.'), type='negative')
            return

        if "error" in result:
            error_msg = result["error"]
            if '42501' in str(error_msg) or 'row-level security' in str(error_msg).lower():
                ui.notify(tr('Session expired. Please log out and log back in, then try again.'),
                          type='negative', timeout=10000)
            else:
                ui.notify(error_msg, type='negative')
            return

        # Success — close the editor and reload, unless it is the reader's now: on another page, or
        # holding text typed since (submission_landed). A kept draft queued by a page turn must not demote it.
        ui.notify(tr('Correction submitted successfully'), type='positive')
        if not submission_landed(state, edited, sent):
            return
        state.edit_mode = False
        state.draft_saved = False
        state.draft_id = state.edit_page = None
        await load_page(direction=0)

    async def _save_draft_now(clicked):
        """Save `clicked` as a draft, off the loop (see _submit_correction_now)."""
        edited, sent = clicked.page, (clicked.text, clicked.notes)
        if not GlobalAuthState.is_logged_in():
            ui.notify(tr('Please login to save drafts'), type='warning')
            return
        if sent == edited.submitted:
            return  # a Submit ahead of it sent this text for review: no draft of it

        user_id = GlobalAuthState.get_user_id()
        if not user_id:
            ui.notify(tr('User not found'), type='negative')
            return

        client = get_user_client()
        result = await run.io_bound(write_correction, edited, draft_id=edited.draft_to_update(clicked.draft_id), author_id=user_id,
                                    text=sent[0], notes=sent[1], status='draft', client=client,
                                    create=create_correction, update=update_correction)

        if result is None:  # no answer: cancelled, or the app is stopping; stay in edit mode
            ui.notify(tr('The change could not be saved. Check your connection and try again.'), type='negative')
            return

        if "error" in result:
            error_msg = result["error"]
            if '42501' in str(error_msg) or 'row-level security' in str(error_msg).lower():
                ui.notify(tr('Session expired. Please log out and log back in, then try again.'),
                          type='negative', timeout=10000)
            else:
                ui.notify(error_msg, type='negative')
        elif edited is not state.edit_page:
            # The reader moved to another page while the write ran: the draft is saved, and its page
            # knows it (a kept draft then updates it), but it must not become the new page's draft.
            edited.note_saved(sent, (result.get('correction') or {}).get('id'))
            ui.notify(tr('Draft saved'), type='positive')
        else:
            edited.note_saved(sent, (result.get('correction') or {}).get('id'))
            # Text typed while the write ran is not in the draft: say "Saved"
            # only when the editor still holds what was sent.
            state.draft_saved = (state.edit_text, state.edit_notes) == sent
            correction = result.get('correction', {})
            state.draft_id = correction.get('id')
            ui.notify(tr('Draft saved'), type='positive')
            update_content()  # Update UI to show green border

    # One correction write at a time per page. The write runs off the loop, so
    # the loop serves a second click at once; it now WAITS for the first and
    # then runs, as it did when the write blocked: a second Save Draft updates
    # the draft the first created, and Submit during a draft save submits it.
    # (Dropping it instead lost a Submit without a word.) What a click writes, and
    # for which page, is fixed when it is clicked (held_edit): a page turn while
    # it waits neither drops it nor moves it to another page's editor (GS-5).
    async def handle_submit_correction():
        if (clicked := held_edit(state)) is not None:  # None: a stale button
            async with state.correction_lock:
                await _submit_correction_now(clicked)

    async def handle_save_draft():
        if (clicked := held_edit(state)) is not None:
            async with state.correction_lock:
                await _save_draft_now(clicked)

    def toggle_edit_mode():
        """Toggle edit mode with fetching existing corrections."""
        if not GlobalAuthState.is_logged_in():
            ui.notify(tr('Please login to edit'), type='warning')
            return

        if state.edit_mode:
            cancel_edit()
        elif reopen_kept(state, state.current_page):  # the reader's own edit, still being kept (GS-5)
            update_content()
        else:
            # Enter edit mode - Show loading state
            state.edit_loading = True
            update_content()

            try:
                # Fetch existing corrections to see if we should resume one
                user_id = GlobalAuthState.get_user_id()
                my_corrections = []
                if user_id:
                    try:
                        # Fetch corrections for this document
                        all_corrections = get_corrections(sys_id=state.current_page.sys_id, author_id=user_id, ie_id=state.volume_ie)
                        # Filter for THIS page
                        current_p_num = state.current_page.p_num
                        my_corrections = [
                            c for c in all_corrections
                            if c.get('page_number') == current_p_num
                        ]
                        # Sort by created_at desc
                        my_corrections.sort(key=lambda x: x.get('created_at', ''), reverse=True)
                    except Exception as e:
                        logger.error(f"Error fetching corrections: {e}")

                latest = my_corrections[0] if my_corrections else None

                state.edit_mode = True

                # Default to page text
                base_text = state.current_page.text or ""
                base_notes = ""
                
                # Determine state from latest correction
                if latest:
                    # Use the latest correction text as baseline for editing
                    base_text = latest.get('corrected_text', base_text)
                    base_notes = latest.get('notes', "") or ""
                    req_status = latest.get('status')
                    
                    if req_status in ('draft', 'pending', 'needs_revision'):
                        # Resume editing this correction
                        state.draft_id = latest.get('id')
                        state.draft_saved = True 
                    else:
                        # It's approved/rejected, start fresh but with this content
                        state.draft_id = None
                        state.draft_saved = False
                else:
                    state.draft_id = None
                    state.draft_saved = False

                state.edit_text = base_text
                # Original manuscript text acts as the "original_text" reference
                state.original_edit_text = state.current_page.text or ""
                state.edit_notes = base_notes
                state.edit_page = EditedPage.bind(state, state.current_page, start=(base_text, base_notes))
                state.edit_loading = False
                update_content()
            except Exception as e:
                state.edit_loading = False
                update_content()
                ui.notify(f"Error loading edit mode: {str(e)}", type='negative')

    def cancel_edit():
        """Cancel edit and revert to view mode."""
        state.edit_mode = False
        state.edit_text = ""
        state.edit_notes = ""
        update_content()

    def highlight_text(text: str) -> str:
        """Apply highlighting to search terms in text, safely escaping HTML."""
        if not text:
            return ""

        # First escape HTML to prevent XSS
        escaped_text = html_module.escape(text)

        if not state.highlight_terms:
            return escaped_text

        # Split highlight terms and apply highlighting
        terms = state.highlight_terms.split()
        highlighted = escaped_text

        for term in terms:
            # Escape the term for safe display, then do case-insensitive replacement
            escaped_term = html_module.escape(term)
            pattern = re.compile(re.escape(escaped_term), re.IGNORECASE)
            highlighted = pattern.sub(
                f'<span class="highlight-term">{escaped_term}</span>',
                highlighted
            )

        return highlighted

    def extract_folio_number(full_header: str) -> str:
        """Extract folio number from header if available."""
        if not full_header:
            return ''
        # Try to extract folio info like "1r", "2v", etc. (but not long sys_ids)
        match = re.search(r'\b(\d{1,3}[rv]?)\b', full_header)
        if match:
            folio = match.group(1)
            # Only return if it looks like a valid folio (not a long ID)
            if len(folio) <= 4:
                return folio
        return ''

    def update_content():
        """Update the content display."""
        try:
            _client = content_container.client
        except (RuntimeError, AttributeError):
            return  # Client/session gone (user navigated away)
        # Accessing .client returns the (deleted) client object without raising,
        # so the bare access above can't catch a torn-down session. Check the
        # deletion flags explicitly — otherwise rebuilding here spams "Client has
        # been deleted but is still being used" when an async enrichment resolves
        # after the visitor navigated away (e.g. to the Joins Lab).
        if content_container.is_deleted or getattr(_client, '_deleted', False):
            return
        if state.is_loading:
            # The spinner is a row of its own above the content, shown and
            # hidden in place: building it here cost a full clear of the page
            # and a second full rebuild when Phase A landed. The old content
            # stays, dimmed (.browse-loading) and `inert`, until the new page:
            # `inert` also takes focus and Enter/Space from its buttons, which
            # `pointer-events: none` does not (a focused Submit fired again).
            loading_row.set_visibility(True)
            content_container.classes(add='browse-loading')
            content_container.props(add='inert')
            return
        loading_row.set_visibility(False)
        content_container.classes(remove='browse-loading')
        content_container.props(remove='inert')
        content_container.clear()

        with content_container:
            # The desk left for one of its fragments, to go back to (owner, 2026-11-23: a click on a shelfmark
            # in the desk left no way back). It comes back as it was left, around the page on screen. First, so
            # a shelfmark that found nothing (the error and the welcome below) still has it (Codex #109). Never in
            # an embedded viewer: it neither reads nor restores the reader's Browse state (Codex #109).
            _desk_left = desk_to_return(state) if not (state.view_joined or embedded) else None
            if _desk_left:
                async def _back_to_desk():
                    # Read, not taken: the desk forgets it once it is built again (Codex #109). One that does
                    # not come back leaves the page as it was, the desk still kept and its way back too.
                    # In the page's own context: this button is drawn away on the way (ui calls in its
                    # context raise once it is gone).
                    saved = desk_to_return(state)
                    if not saved:
                        return
                    with _page_client.layout:
                        if not _restore_reading_desk_state(saved):
                            exit_joined_view()
                            ui.notify(tr('The choice could not be applied. It is kept; try again.'),
                                      type='negative')
                            return
                        if state.current_page is None:
                            # No page to draw the desk around (the shelfmark clicked found nothing): its
                            # first fragment's, as a blank /browse with a saved desk (Codex #109).
                            first = next((e.get('sys_id') for e in state.reading_desk_entries
                                          if e.get('sys_id')), None)
                            if first:
                                state.sys_id, state.error, state.is_loading = first, None, True
                                update_content()
                                await load_page(p_num=1, _ux_nav=True)
                                if state.current_page is None:
                                    # No page came either: the desk is kept again, and its way back (the
                                    # desk had forgotten it when it was rebuilt; Codex #109).
                                    keep_desk_to_return(state)
                                    exit_joined_view()
                                    ui.notify(tr('The choice could not be applied. It is kept; try again.'),
                                              type='negative')

                with ui.row().classes('w-full print-hide browse-desk-return').style('margin-bottom: 8px;'):
                    ui.button(
                        tr('Back to the Reading Desk ({n})').format(n=len(_desk_left['entries'])),
                        icon='auto_stories', on_click=_back_to_desk,
                    ).props('outline no-caps dense color=green-8 padding="4px 12px" data-testid="desk-return"')

            if state.error and not state.current_page:
                with ui.card().classes('w-full p-8 text-center'):
                    ui.icon('error_outline', size='4rem').classes('text-red-400')
                    ui.label(state.error).classes('text-red-600 mt-4 text-lg')
                    ui.button(tr('Back'), icon='arrow_forward' if is_rtl() else 'arrow_back', on_click=lambda: load_page()).classes('mt-4')
                return

            if not state.current_page and not state.view_joined:
                # Show welcome/search prompt
                with ui.column().classes('w-full items-center py-16'):
                    ui.icon('auto_stories', size='6rem').classes('text-green-400')
                    ui.label(tr('Enter a shelfmark to browse the manuscript')).classes(
                        'mt-6 text-xl rtl-text hebrew-text'
                    ).style('color: var(--text-secondary);')
                    with ui.column().classes('mt-8 text-center'):
                        ui.label(tr('Examples')).classes('text-sm mb-2').style('color: var(--text-tertiary);')
                        with ui.row().classes('gap-2'):
                            for example in ['T-S 8J6.1', 'T-S 13J2.5', 'T-S AS 145.295']:
                                ui.button(
                                    example,
                                    on_click=lambda e=example: set_shelfmark_and_search(e)
                                ).props('flat dense').classes('text-green-700')
                return

            page = state.current_page

            # Reference to hold the notes panel refresh function
            # Will be set after the notes panel is created
            notes_refresh_ref = {'refresh': None}

            async def refresh_notes_after_comment():
                """Refresh the notes panel after a comment is submitted."""
                if notes_refresh_ref['refresh']:
                    await notes_refresh_ref['refresh']()

            # === Compact Metadata Header ===
            # `print-hide`: this card carries the library name, the shelfmark
            # and the title, but its green gradient is an INLINE `!important`
            # style that no stylesheet rule can override, and most printers
            # drop background graphics — so on paper it would be white text on
            # nothing. The print sheet rebuilds this masthead as plain text
            # instead; see the `.print-only` block in the transcription panel.
            with ui.card().classes('w-full p-3 mb-3 browse-header-card print-hide').style(
                'background: linear-gradient(135deg, #15803d 0%, #166534 100%) !important; '
                'border: none;'
            ):
                with ui.row().classes('w-full items-center justify-between'):
                    # Prev Shelfmark Button
                    _on_shelf = shelf_info.get('info') if shelf_info.get('sys_id') == page.sys_id else None
                    _prev_tip = tr('Previous manuscript')
                    if _on_shelf is not None:
                        _prev_tip = (tr('Previous on the shelf: {shelfmark}').format(shelfmark=_on_shelf['prev'].shelfmark)
                                     if _on_shelf['prev'] else tr('At the start of the shelf'))
                    ui.button(
                        icon='skip_next' if is_rtl() else 'skip_previous',
                        on_click=lambda: navigate_shelfmark(-1)
                    ).props('flat round aria-label="Previous manuscript" data-action="prev-manuscript" data-ux="browse_page"').style('color: white !important;').tooltip(_prev_tip)

                    # Shelfmark and Title
                    with ui.row().classes('flex-1 items-center justify-center gap-4 browse-header-center'):
                        # Shelfmark with Library Name - H2 (a phone: the shelfmark alone; the library
                        # is in the ⋮ menu's place on the shelf and the metadata)
                        _BrowseHeading(page.library_name, page.shelfmark or f"ID: {page.sys_id}",
                                       classes='text-xl font-bold',
                                       style='color: #ffffff !important; text-shadow: 0 2px 4px rgba(0, 0, 0, 0.3);'
                                       ).classes('browse-header-h2')

                        # Oxford Part badge (e.g. [part 6], or [fol. 27] when the Part is the
                        # whole codex). Computed once by the shared codicological helper in
                        # browse_enrichment -- never re-derived here by splitting on "part".
                        if page.oxford_part_label:
                            ui.label(f"[{page.oxford_part_label}]").classes(
                                'text-lg font-bold browse-header-part'
                            ).style(
                                'color: #3b82f6 !important; '
                                'text-shadow: 0 1px 2px rgba(0, 0, 0, 0.3);'
                            )

                        # Title (truncated with tooltip, language-aware)
                        _overlay_title = page.title
                        if state.title_translation:
                            _ol_lang = get_language()
                            if _ol_lang == 'he':
                                _overlay_title = state.title_translation.get('hebrew_title') or state.title_translation.get('english_title') or page.title
                            else:
                                _overlay_title = state.title_translation.get('english_title') or state.title_translation.get('hebrew_title') or page.title
                        if _overlay_title:
                            # The whole title, cut to the line by the CSS ("..."), its tooltip the whole
                            # of it; a tap shows it all on a phone, which has no tooltip (owner,
                            # 2026-11-23). It was cut at five words, whatever the room.
                            _ol_dir = 'rtl-text hebrew-text' if not (state.title_translation and get_language() != 'he' and state.title_translation.get('english_title')) else ''
                            _ol_has_toggle = state.title_translation and _overlay_title != page.title
                            with ui.row().classes('items-center gap-0 no-wrap browse-header-titlebox'):
                                _ol_lbl = ui.label(_overlay_title).classes(
                                    _ol_dir + ' browse-header-title'
                                ).style(
                                    'color: #ffffff !important; opacity: 0.95;'
                                ).on('click', js_handler=_TITLE_TAP_JS)
                                # The whole title on hover, in a box of bounded size (a long title's filled the
                                # page: owner, 2026-11-23); ONE tooltip, its text set by the toggle below (each
                                # `.tooltip()` call adds another).
                                _ol_tip = ui.tooltip(_overlay_title).classes('browse-header-title-tip')
                                _ol_tip.props['target'] = f'#{_ol_lbl.html_id}'
                                _ol_tip.props['max-width'] = 'min(640px, 90vw)'
                                _ol_tip.props['max-height'] = '40vh'
                                if _ol_has_toggle:
                                    _ol_st = {'showing_original': False}

                                    def _make_ol_toggle(lbl, tip, orig_title, trans_title, flag, trans_dir):
                                        def handler():
                                            flag['showing_original'] = not flag['showing_original']
                                            if flag['showing_original']:
                                                lbl.text = orig_title
                                                lbl.classes(remove=trans_dir, add='rtl-text hebrew-text')
                                                tip.text = orig_title
                                            else:
                                                lbl.text = trans_title
                                                lbl.classes(remove='rtl-text hebrew-text', add=trans_dir)
                                                tip.text = trans_title
                                        return handler
                                    ui.button(icon='swap_horiz').props('flat dense round size=xs').style(
                                        'min-width: 18px; min-height: 18px; padding: 0; opacity: 0.5; color: white !important;'
                                    ).tooltip(tr('Show original title')).on(
                                        'click.stop', _make_ol_toggle(_ol_lbl, _ol_tip, page.title or '', _overlay_title,
                                                                      _ol_st, _ol_dir)
                                    )

                        # Ktiv link — Phase 85 D-06: hidden for synthetic sys_ids (no NLI Alma record)
                        if not is_synthetic_sys_id(page.sys_id):
                            ktiv_url = f"https://www.nli.org.il/he/discover/manuscripts/hebrew-manuscripts/itempage?vid=KTIV&scope=KTIV&docId=PNX_MANUSCRIPTS{page.sys_id}"
                            with ui.link(target=ktiv_url, new_tab=True).classes(
                                'flex items-center gap-1 px-2 py-1 rounded browse-wide-only'
                            ).style(
                                'text-decoration: none; '
                                'color: #ffffff !important; '
                                'background: rgba(255, 255, 255, 0.2);'
                            ):
                                ui.icon('open_in_new', size='sm').style('color: #ffffff !important;')
                                ui.label(tr('Ktiv')).classes('text-sm font-semibold').style('color: #ffffff !important;')

                        # PGP link button placeholder (populated by enrichment Phase B)
                        pgp_link_el = ui.element('span').classes('browse-wide-only')
                        enrichment_refs['pgp_link_container'] = pgp_link_el
                        if state.enrichment_loaded and state.pgp_metadata and state.pgp_metadata.get('pgp_url'):
                            with pgp_link_el:
                                with ui.link(target=state.pgp_metadata['pgp_url'], new_tab=True).classes(
                                    'flex items-center gap-1 px-2 py-1 rounded'
                                ).style(
                                    'text-decoration: none; '
                                    'color: #ffffff !important; '
                                    'background: rgba(255, 255, 255, 0.2);'
                                ):
                                    ui.icon('open_in_new', size='sm').style('color: #ffffff !important;')
                                    ui.label('PGP').classes('text-sm font-semibold').style('color: #ffffff !important;')

                        # Library digital collection link (header)
                        if page.library_viewer_url and page.library_viewer_url.get('url'):
                            lib_info = page.library_viewer_url
                            if not (page.is_oxford and page.external_url) and not (page.is_cambridge and page.external_url):
                                _lib_name = tr(lib_info.get('label') or 'Library')
                                with ui.link(target=lib_info['url'], new_tab=True).classes(
                                    'flex items-center gap-1 px-2 py-1 rounded browse-wide-only'
                                ).style(
                                    'text-decoration: none; '
                                    'color: #ffffff !important; '
                                    'background: rgba(255, 255, 255, 0.2);'
                                ).tooltip(_lib_name):
                                    ui.icon('open_in_new', size='sm').style('color: #ffffff !important;')
                                    ui.label(_SHORT_LIBRARY_LABELS.get(lib_info.get('label') or '', _lib_name)).classes(
                                        'text-sm font-semibold').style('color: #ffffff !important;')

                        # Search for Parallels button: short on the card (owner, 2026-11-23), the whole name
                        # in its tooltip; its name is its words
                        ui.button(
                            tr('Parallels Search'),
                            icon='search',
                            on_click=search_for_parallels
                        ).props(f'flat dense aria-label="{tr("Parallels Search")}"').style(
                            'color: #ffffff !important; '
                            'background: rgba(255, 255, 255, 0.15);'
                        ).tooltip(tr('Search for Parallels')).classes('browse-icon-collapse browse-wide-only')

                        # Metadata button. One label for the text, the aria-label
                        # and the tooltip: the aria-label replaces the text for a
                        # screen reader, so a fixed "Show Metadata" named the
                        # opposite action while the panel was open (Codex on #434).
                        # The card says "Metadata" (owner, 2026-11-23); the name says the action.
                        _meta_label = tr('Hide Metadata') if show_metadata['value'] else tr('Show Metadata')
                        ui.button(
                            tr('Metadata'),
                            icon='info',
                            on_click=toggle_metadata
                        ).props(f'flat dense aria-label="{_meta_label}"').style(
                            'color: #ffffff !important; '
                            'background: rgba(255, 255, 255, 0.15);'
                        ).tooltip(_meta_label).classes('browse-icon-collapse browse-wide-only')

                        # Add manuscript to list (star button)
                        from web.state import state as app_state
                        from web.components import get_star_icon
                        star_icon = get_star_icon(app_state.lists_mgr, page.sys_id) if page else 'star_border'
                        ui.button(
                            icon=star_icon,
                            on_click=add_manuscript_to_list
                        ).props(f'flat round dense aria-label="{tr("Add to List")}"').style('color: #ffffff !important;').tooltip(
                            tr('In List') if star_icon == 'star' else tr('Add to List')).classes('browse-wide-only')

                        # Share / Copy Link button
                        def _copy_share_link():
                            ui.run_javascript('''
                                navigator.clipboard.writeText(window.location.href).then(() => {
                                    // Brief visual feedback via a toast-like notification
                                    const t = document.createElement('div');
                                    t.textContent = ''' + repr(tr('Link copied!')) + ''';
                                    t.style.cssText = 'position:fixed;bottom:20px;left:50%;transform:translateX(-50%);background:#059669;color:#fff;padding:8px 16px;border-radius:6px;z-index:9999;font-size:14px;';
                                    document.body.appendChild(t);
                                    setTimeout(() => t.remove(), 2000);
                                });
                            ''')
                        # Copy the shelfmark, then share (owner, 2026-11-23: handy on a phone above all): both in
                        # sight on every width, beside ⋮ on a phone.
                        _copy_sm = page.shelfmark or page.sys_id or ''
                        if _copy_sm:
                            # through the site's copy (web/clipboard.py): exact, "copied" only when the browser
                            # says so, and written in the click itself, which a phone's browser asks (Codex #115)
                            copy_on_click(ui.button(icon='content_copy').props(
                                f'flat round dense aria-label="{tr("Copy shelfmark")}" data-testid="browse-copy-shelfmark"'
                            ).style('color: #ffffff !important;').tooltip(tr('Copy shelfmark')).classes(
                                'browse-header-tool'), _copy_sm, success_message=tr('Copied'))
                        ui.button(
                            icon='share',
                            on_click=_copy_share_link
                        ).props(f'flat round dense aria-label="{tr("Copy Link")}"').style(
                            'color: #ffffff !important;').tooltip(tr('Copy Link')).classes('browse-header-tool')

                        # ⋮, a phone's (owner, 2026-11-23): every control above, the green card being the
                        # shelfmark and the title alone there.
                        _header_more_menu(
                            page, state, _on_shelf, _meta_label, star_icon,
                            ktiv_url=None if is_synthetic_sys_id(page.sys_id) else ktiv_url,
                            on_parallels=search_for_parallels, on_metadata=toggle_metadata,
                            on_list=add_manuscript_to_list, on_place=open_shelf_picker_at)

                    # Next Shelfmark Button
                    _next_tip = tr('Next manuscript')
                    if _on_shelf is not None:
                        _next_tip = (tr('Next on the shelf: {shelfmark}').format(shelfmark=_on_shelf['next'].shelfmark)
                                     if _on_shelf['next'] else tr('At the end of the shelf'))
                    ui.button(
                        icon='skip_previous' if is_rtl() else 'skip_next',
                        on_click=lambda: navigate_shelfmark(1)
                    ).props('flat round aria-label="Next manuscript" data-action="next-manuscript" data-ux="browse_page"').style('color: white !important;').tooltip(_next_tip)
                plain_record_link(page.sys_id)  # the manuscript's plain record, small in the card's corner (AI traffic PR 3a)

                # The place on the shelf (shelf tree picker plan §3.4): each level opens the picker there.
                if _on_shelf is not None and _on_shelf['crumbs']:
                    with ui.element('nav').props(f'aria-label="{tr("Place on the shelf")}" data-testid="shelf-place"').classes(
                            'w-full flex flex-wrap items-center justify-center gap-1 text-sm mt-1 browse-shelf-place'):
                        for _i, (_nid, _name) in enumerate(_on_shelf['crumbs']):
                            if _i:
                                ui.label(CRUMB_SEP).style('color: #d1fae5 !important;')
                            _open_here = (lambda _e=None, n=_nid: open_shelf_picker_at(n))
                            ui.link(_name).on('click', _open_here).on('keydown.enter', _open_here).on(
                                'keydown.space.prevent', _open_here).props(
                                f'data-node="{_nid}" tabindex="0" role="button"').style(
                                'color: #ffffff !important; text-decoration: underline; cursor: pointer;')
                        _pos = _on_shelf['position']
                        if _pos is not None:
                            ui.label('· ' + tr('{index} of {total}').format(index=f'{_pos.index:,}', total=f'{_pos.total:,}')).style(
                                'color: #d1fae5 !important;')

            # Opened from a catalogue search's result: where the search found this manuscript.
            if catalogue_found['lookup'] and page.sys_id == catalogue_found['sys_id']:
                from web.components.catalog_found import place_found_panel
                with ui.element('div').classes('w-full print-hide'):
                    place_found_panel(catalogue_found['lookup'])

            # === Action Buttons Row ===
            # Removed - buttons moved to appropriate headers

            # === Metadata Panel (Expandable) ===
            if show_metadata['value']:
                with ui.card().classes('w-full p-4 mb-3').style('background: var(--bg-tertiary); border: 1px solid var(--border-light);'):
                    with ui.row().classes('w-full items-center justify-between mb-3'):
                        # Changed to H3
                        h3(tr('Metadata'), classes='text-lg font-bold', style='color: var(--text-primary);')
                        ui.button(
                            icon='close',
                            on_click=toggle_metadata
                        ).props('flat round dense size=sm').tooltip(tr('Close'))

                    # Metadata grid
                    with ui.grid(columns=2).classes('w-full gap-4'):
                        # Library
                        if page.library_name:
                            with ui.column().classes('gap-1 col-span-2'):
                                ui.label(tr('Library')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                                ui.label(page.library_name).classes('text-sm').style('color: var(--text-primary);')

                        # Shelfmark (with Neubauer-Cowley catalog entry)
                        # Read crossref metadata from enrichment state (fetched in parallel by _load_enrichment)
                        _crossref = state.crossref_data or {}
                        _catalog_entry_str = _crossref.get('catalog_entry', '') or ''
                        _collection_storage = _crossref.get('collection_storage')

                        with ui.column().classes('gap-1'):
                            ui.label(tr('Shelfmark')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                            with ui.row().classes('items-center gap-2'):
                                ui.label(page.shelfmark or 'N/A').classes('text-sm').style('color: var(--text-primary);')
                            if _catalog_entry_str:
                                ui.label(_catalog_entry_str).classes('text-xs text-gray-500').style('color: var(--text-tertiary);')

                        # System ID
                        with ui.column().classes('gap-1'):
                            ui.label(tr('System ID')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                            ui.label(page.sys_id).classes('text-sm font-mono').style('color: var(--text-primary);')

                        # Title (language-aware with swap toggle)
                        if page.title:
                            with ui.column().classes('gap-1 col-span-2'):
                                ui.label(tr('Title')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                                _meta_title = page.title
                                _meta_dir = 'rtl-text hebrew-text'
                                if state.title_translation:
                                    _mt_lang = get_language()
                                    if _mt_lang == 'he':
                                        _meta_title = state.title_translation.get('hebrew_title') or state.title_translation.get('english_title') or page.title
                                    else:
                                        _meta_title = state.title_translation.get('english_title') or state.title_translation.get('hebrew_title') or page.title
                                        if state.title_translation.get('english_title'):
                                            _meta_dir = ''
                                if state.title_translation and _meta_title != page.title:
                                    _mt_st = {'showing_original': False}
                                    with ui.row().classes('items-center gap-0'):
                                        _mt_lbl = ui.label(_meta_title).classes(f'text-sm {_meta_dir}').style('color: var(--text-primary);')
                                        def _make_mt_toggle(lbl, orig, resolved, flag, resolved_dir):
                                            def handler():
                                                flag['showing_original'] = not flag['showing_original']
                                                if flag['showing_original']:
                                                    lbl.text = orig
                                                    lbl.classes(remove=resolved_dir, add='rtl-text hebrew-text')
                                                else:
                                                    lbl.text = resolved
                                                    lbl.classes(remove='rtl-text hebrew-text', add=resolved_dir)
                                            return handler
                                        ui.button(icon='swap_horiz').props('flat dense round size=xs').style(
                                            'min-width: 18px; min-height: 18px; padding: 0; opacity: 0.4;'
                                        ).tooltip(tr('Show original title')).on(
                                            'click.stop', _make_mt_toggle(_mt_lbl, page.title, _meta_title, _mt_st, _meta_dir)
                                        )
                                else:
                                    ui.label(_meta_title).classes(f'text-sm {_meta_dir}').style('color: var(--text-primary);')

                        # Total Pages (0: not known)
                        if page.total_pages:
                            with ui.column().classes('gap-1'):
                                ui.label(tr('Pages')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                                ui.label(str(page.total_pages)).classes('text-sm').style('color: var(--text-primary);')

                        # FL ID (if available)
                        if page.fl_id:
                            with ui.column().classes('gap-1'):
                                ui.label('FL ID').classes('text-xs font-bold').style('color: var(--text-secondary);')
                                ui.label(f'FL{page.fl_id}').classes('text-sm font-mono').style('color: var(--text-primary);')

                        # Material type (NLI crossref)
                        if page.physical_metadata and page.physical_metadata.get('material'):
                            with ui.column().classes('gap-1'):
                                ui.label(tr('Material')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                                ui.label(tr(page.physical_metadata['material'])).classes('text-sm').style('color: var(--text-primary);')

                        # Folio count (NLI crossref)
                        if page.physical_metadata:
                            num_folio = page.physical_metadata.get('num_folio', '')
                            num_bifolio = page.physical_metadata.get('num_bifolio', '')
                            folio_parts = []
                            if num_folio and num_folio != '0':
                                folio_parts.append(f"{num_folio} {tr('Folios')}")
                            if num_bifolio and num_bifolio != '0':
                                folio_parts.append(f"{num_bifolio} {tr('Bifolios')}")
                            if folio_parts:
                                with ui.column().classes('gap-1'):
                                    ui.label(tr('Folios')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                                    ui.label(' + '.join(folio_parts)).classes('text-sm').style('color: var(--text-primary);')

                        # Oxford Metadata (Part Title, Contents, Provenance)
                        if page.oxford_part_metadata:
                            _ox_trans = state.oxford_translations or {}
                            _ox_is_heb = get_language() == 'he'
                            for _ox_field, _ox_label in [('title', tr('Part Title')), ('contents', tr('Contents')), ('provenance', tr('Provenance'))]:
                                _ox_eng = page.oxford_part_metadata.get(_ox_field, '').strip()
                                if not _ox_eng:
                                    continue
                                _ox_heb = _ox_trans.get(_ox_eng)
                                _ox_display = _ox_heb if (_ox_is_heb and _ox_heb) else _ox_eng
                                _ox_dir = 'direction: rtl; text-align: right;' if (_ox_is_heb and _ox_heb) else ''
                                with ui.column().classes('gap-1 col-span-2'):
                                    ui.label(_ox_label).classes('text-xs font-bold').style('color: var(--text-secondary);')
                                    _ox_lbl = ui.label(_ox_display).classes('text-sm whitespace-pre-wrap').style(f'color: var(--text-primary); {_ox_dir}')
                                    if _ox_heb and _ox_heb != _ox_eng:
                                        _ox_st = {'showing_original': False if _ox_is_heb else True}
                                        _ox_badge_ref = [None]
                                        def _make_ox_toggle(lbl, badge_ref, eng, heb, flag):
                                            def handler():
                                                flag['showing_original'] = not flag['showing_original']
                                                if flag['showing_original']:
                                                    lbl.text = eng
                                                    lbl.style('color: var(--text-primary);')
                                                    badge_ref[0].text = 'Original'
                                                else:
                                                    lbl.text = heb
                                                    lbl.style('color: var(--text-primary); direction: rtl; text-align: right;')
                                                    badge_ref[0].text = tr('Translated')
                                            return handler
                                        _init_badge = tr('Translated') if _ox_is_heb else 'Original'
                                        _ox_badge = ui.badge(_init_badge, color='light-blue').props('dense outline').classes('text-xs cursor-pointer')
                                        _ox_badge_ref[0] = _ox_badge
                                        _ox_badge.on('click', _make_ox_toggle(_ox_lbl, _ox_badge_ref, _ox_eng, _ox_heb, _ox_st))
                                        from web.components.translation_report import create_report_button
                                        create_report_button(
                                            dataset='oxford', record_id=str(page.sys_id),
                                            field_name=_ox_field, direction='en2he',
                                            source_text=_ox_eng, translated_text=_ox_heb,
                                        )

                    # External Links
                    ui.separator().classes('my-3')
                    # Changed to H3 (or small title)
                    h3(tr('External link'), classes='text-xs font-bold mb-2', style='color: var(--text-secondary);')
                    with ui.row().classes('gap-2 flex-wrap'):
                        # NLI Ktiv — Phase 85 D-06: hidden for synthetic sys_ids
                        if not is_synthetic_sys_id(page.sys_id):
                            ktiv_url = f"https://www.nli.org.il/he/discover/manuscripts/hebrew-manuscripts/itempage?vid=KTIV&scope=KTIV&docId=PNX_MANUSCRIPTS{page.sys_id}"
                            _external_link('NLI Ktiv', ktiv_url)

                        # Oxford Bodleian
                        if page.is_oxford:
                            volume_url = page.bodleian_links.get('volume')
                            if page.external_url and page.external_url != volume_url:
                                _external_link(tr('Bodleian part'), page.external_url)
                            if volume_url:
                                _external_link(f"{tr('Bodleian')} · {tr('Whole volume')}", volume_url)

                        # Cambridge CUDL
                        if page.is_cambridge and page.external_url:
                            _external_link('Cambridge CUDL', page.external_url)

                        for component in page.katz_component_links:
                            _external_link(f"{tr('Katz Center')} · {component['label']}", component['url'])

                        # Princeton Geniza Project
                        if state.pgp_metadata and state.pgp_metadata.get('pgp_url'):
                            _external_link('Princeton Geniza Project', state.pgp_metadata['pgp_url'])

                        # Library digital collection (from NLI crossref)
                        if page.library_viewer_url and page.library_viewer_url.get('url'):
                            lib_url = page.library_viewer_url
                            # Only show if not already covered by Oxford/Cambridge links above
                            if not (page.is_oxford and page.external_url) and not (page.is_cambridge and page.external_url):
                                _external_link(
                                    tr(lib_url.get('label') or 'View in Library Catalog'),
                                    lib_url['url'],
                                )

                    # === PGP Metadata Section ===
                    if state.pgp_metadata:
                        ui.separator().classes('my-3')
                        # Header with link to PGP
                        with ui.row().classes('items-center gap-2 mb-2'):
                            h3(tr('Princeton Geniza Project'), classes='text-xs font-bold', style='color: var(--text-secondary);')
                            if state.pgp_metadata.get('pgp_url'):
                                ui.link('', state.pgp_metadata['pgp_url'], new_tab=True).props(
                                    'icon=open_in_new flat dense round size=xs'
                                ).style('color: var(--primary-600);').tooltip(tr('View on PGP'))

                        # Document Type + Languages (inline row)
                        doc_type = state.pgp_metadata.get('document_type')
                        lang_primary = state.pgp_metadata.get('languages_primary')
                        lang_secondary = state.pgp_metadata.get('languages_secondary')
                        if doc_type or lang_primary:
                            with ui.column().classes('gap-1 mb-2'):
                                ui.label(tr('Document Type')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                                type_parts = []
                                if doc_type:
                                    type_parts.append(doc_type)
                                if lang_primary:
                                    type_parts.append(lang_primary)
                                if lang_secondary:
                                    type_parts.append(lang_secondary)
                                type_text = ' \u00b7 '.join(type_parts)
                                # Show document_type_he when UI is Hebrew and translation toggle is on
                                _browse_type_he = None
                                _browse_type_lang = get_language()
                                _browse_pgpid = state.pgp_metadata.get('pgpid')
                                # Class A wrapper collapsed — safe_user_get absorbs prune-race AssertionError.
                                _browse_show_trans = safe_user_get('show_translations', False)
                                if _browse_show_trans and _browse_type_lang == 'he' and _browse_pgpid:
                                    try:
                                        from shared.translation_service import TranslationService
                                        _tsvc_type = TranslationService(thread_safe=True)
                                        _browse_type_he = _tsvc_type.get_pgp_document_type_he(_browse_pgpid)
                                        _tsvc_type.close()
                                    except Exception:
                                        pass  # Translation lookup failed; continue without translation
                                if _browse_type_he:
                                    ui.label(_browse_type_he).classes('text-sm').style('color: var(--text-primary); direction: rtl;')
                                else:
                                    ui.label(type_text).classes('text-sm').style('color: var(--text-primary);')

                        # Tags (clickable badges)
                        tags = state.pgp_metadata.get('tags', [])
                        if tags:
                            with ui.column().classes('gap-1 mb-2'):
                                ui.label(tr('Tags')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                                with ui.row().classes('gap-1 flex-wrap'):
                                    for tag in tags:
                                        ui.badge(tag, color='green').props('outline clickable').classes(
                                            'text-xs cursor-pointer'
                                        ).on('click', lambda t=tag: ui.navigate.to(f'/search?tag={quote(t)}'))

                        # Description (full length, with translate button or pre-translated)
                        description = (state.pgp_metadata.get('description') or '').strip()
                        if description:
                            with ui.column().classes('gap-1 mb-2'):
                                ui.label(tr('Description')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                                # Phase 46: Show translated description when toggle is on
                                # Class A wrapper collapsed — safe_user_get absorbs prune-race AssertionError.
                                _show_trans_browse = safe_user_get('show_translations', False)
                                _pgpid_browse = state.pgp_metadata.get('pgpid')
                                _trans_desc_he = None
                                _browse_lang = get_language()
                                if _show_trans_browse and _browse_lang == 'he' and _pgpid_browse:
                                    try:
                                        from shared.translation_service import TranslationService
                                        _tsvc = TranslationService(thread_safe=True)
                                        _trans_desc_he = _tsvc.get_pgp_description_he(_pgpid_browse)
                                        _tsvc.close()
                                    except Exception:
                                        pass  # Translation lookup failed; continue without translation
                                if _trans_desc_he:
                                    _br_st = {'showing_original': False}
                                    with ui.row().classes('w-full items-start gap-1'):
                                        _br_lbl = ui.label(_trans_desc_he).classes('flex-1 text-sm whitespace-pre-wrap').style(
                                            'color: var(--text-primary); direction: rtl;'
                                        )
                                        _br_badge_ref = [None]
                                        def _make_browse_toggle(lbl, badge_ref, orig, trans, flag):
                                            def handler():
                                                flag['showing_original'] = not flag['showing_original']
                                                if flag['showing_original']:
                                                    lbl.text = orig
                                                    lbl.style('color: var(--text-primary); direction: ltr; white-space: pre-wrap;')
                                                    badge_ref[0].text = tr('Original')
                                                else:
                                                    lbl.text = trans
                                                    lbl.style('color: var(--text-primary); direction: rtl; white-space: pre-wrap;')
                                                    badge_ref[0].text = tr('Translated')
                                            return handler
                                        _br_btn = ui.button(tr('Translated')).props(
                                            'flat dense no-caps size=xs'
                                        ).classes('text-xs px-1 py-0 rounded shrink-0 self-start mt-1').style(
                                            'background: #e0f2fe !important; color: #0369a1 !important; font-style: italic; font-size: 0.65rem; min-height: 0; line-height: 1.2;'
                                        )
                                        _br_btn.on('click.stop', _make_browse_toggle(_br_lbl, _br_badge_ref, description, _trans_desc_he, _br_st))
                                        _br_badge_ref[0] = _br_btn
                                        from web.components.translation_report import create_report_button
                                        create_report_button(
                                            dataset='pgp', record_id=str(_pgpid_browse),
                                            field_name='description', direction='en2he',
                                            source_text=description, translated_text=_trans_desc_he,
                                        )
                                else:
                                    ui.label(description).classes('text-sm whitespace-pre-wrap').style('color: var(--text-primary);')

                        # Dates
                        inferred_display = state.pgp_metadata.get('inferred_date_display')
                        doc_date_standard = state.pgp_metadata.get('doc_date_standard')
                        doc_date_original = state.pgp_metadata.get('doc_date_original')
                        date_rationale = state.pgp_metadata.get('inferred_date_rationale')

                        # Show dates section if any date info exists
                        if inferred_display or doc_date_standard or doc_date_original:
                            with ui.column().classes('gap-1 mb-2'):
                                ui.label(tr('Date')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                                # Primary: inferred display date, fallback to standard date
                                primary_date = inferred_display or doc_date_standard
                                if primary_date:
                                    ui.label(primary_date).classes('text-sm font-medium').style('color: var(--text-primary);')
                                # Secondary: original date (only if different from primary)
                                if doc_date_original and doc_date_original != primary_date:
                                    ui.label(f"({doc_date_original})").classes('text-xs').style('color: var(--text-tertiary);')
                                # Rationale
                                if date_rationale:
                                    ui.label(date_rationale).classes('text-sm').style('color: var(--text-tertiary); font-style: italic; font-size: 0.75rem;')

                    # === FJMS Catalog Metadata (pre-fetched in load_page) ===
                    from shared.fjms_service import merge_catalog_records, parse_textual_frame
                    fjms_data = state.fjms_data or {}
                    catalog_records = fjms_data.get('catalog_records')
                    if catalog_records:
                            ui.separator().classes('my-3')
                            # Section header with purple FJMS badge
                            with ui.row().classes('items-center gap-2 mb-2'):
                                h3(tr('FJMS Catalog'), classes='text-xs font-bold', style='color: var(--text-secondary);')
                                ui.badge('FJMS', color='purple').props('outline dense').classes('text-xs')

                            merged = merge_catalog_records(catalog_records)
                            lang = get_language()

                            # Title (language-aware)
                            title = merged.get('title_heb') if lang == 'he' else merged.get('title')
                            if title and title.strip():
                                with ui.column().classes('gap-1 mb-2'):
                                    ui.label(tr('Title')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                                    ui.label(title).classes('text-sm').style('color: var(--text-primary);')

                            # Author (prominent, clickable link to catalog browse)
                            if merged.get('author_text') and merged['author_text'].strip():
                                with ui.column().classes('gap-1 mb-2'):
                                    ui.label(tr('Author')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                                    ui.link(
                                        merged['author_text'],
                                        f'/catalog-browse?author={quote(merged["author_text"])}'
                                    ).classes('text-sm').style('color: var(--primary-600);')

                            # Copy Date and Place (inline row)
                            date = merged.get('copy_date')
                            place = merged.get('copy_place')
                            if date or place:
                                with ui.row().classes('gap-6 mb-2'):
                                    if date:
                                        with ui.column().classes('gap-1'):
                                            ui.label(tr('Copy Date')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                                            ui.label(str(date)).classes('text-sm').style('color: var(--text-primary);')
                                    if place:
                                        with ui.column().classes('gap-1'):
                                            ui.label(tr('Place')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                                            ui.label(place).classes('text-sm').style('color: var(--text-primary);')

                            # Content Identifications (TextualFrames)
                            frames = merged.get('textual_frames', [])
                            if frames:
                                with ui.column().classes('gap-1 mb-2'):
                                    ui.label(tr('Content Identification')).classes('text-xs font-bold').style('color: var(--text-secondary);')

                                    # Determine how many to show initially
                                    max_initial = 10
                                    show_frames = frames[:max_initial] if len(frames) > max_initial else frames

                                    for frame in show_frames:
                                        text = frame.get('heb') if lang == 'he' else frame.get('eng')
                                        if not text or not text.strip():
                                            # Fallback to other language if preferred is empty
                                            text = frame.get('eng') if lang == 'he' else frame.get('heb')
                                        if text and text.strip():
                                            category, content = parse_textual_frame(text)
                                            source = frame.get('source_name_heb') if lang == 'he' else frame.get('source_name')
                                            with ui.row().classes('gap-1 items-baseline'):
                                                if category:
                                                    ui.label(category).classes('text-xs font-bold').style('color: #9b59b6;')
                                                    ui.label(content).classes('text-sm').style('color: var(--text-primary);')
                                                else:
                                                    ui.label(text).classes('text-sm').style('color: var(--text-primary);')
                                                if source and source.strip():
                                                    ui.label(f'({source})').classes('text-xs').style('color: var(--text-tertiary);')

                                    # "Show all N identifications" expansion for 10+ frames
                                    if len(frames) > max_initial:
                                        remaining = frames[max_initial:]
                                        with ui.expansion(f'{tr("Show all")} {len(frames)} {tr("identifications")}').classes('text-xs'):
                                            for frame in remaining:
                                                text = frame.get('heb') if lang == 'he' else frame.get('eng')
                                                if not text or not text.strip():
                                                    text = frame.get('eng') if lang == 'he' else frame.get('heb')
                                                if text and text.strip():
                                                    category, content = parse_textual_frame(text)
                                                    source = frame.get('source_name_heb') if lang == 'he' else frame.get('source_name')
                                                    with ui.row().classes('gap-1 items-baseline'):
                                                        if category:
                                                            ui.label(category).classes('text-xs font-bold').style('color: #9b59b6;')
                                                            ui.label(content).classes('text-sm').style('color: var(--text-primary);')
                                                        else:
                                                            ui.label(text).classes('text-sm').style('color: var(--text-primary);')
                                                        if source and source.strip():
                                                            ui.label(f'({source})').classes('text-xs').style('color: var(--text-tertiary);')

                    # === FJMS Domain Classifications ===
                    domains = fjms_data.get('domains')
                    if domains:
                        with ui.column().classes('gap-1 mb-2'):
                            ui.label(tr('Subject Domains')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                            with ui.row().classes('gap-2 flex-wrap'):
                                lang = get_language()
                                # Deduplicate: skip parent if child already shown
                                all_domain_names = {d['domain'] for d in domains}
                                for dom in domains:
                                    parent = dom.get('parent_domain')
                                    if parent and parent in all_domain_names and parent != dom['domain']:
                                        continue
                                    display_name = dom['domain_heb'] if lang == 'he' else dom['domain']
                                    ui.link(
                                        display_name,
                                        f'/catalog-browse?domain={quote(dom["domain"])}'
                                    ).classes('text-sm').style('color: var(--primary-600);')

                    # === Phase 33: Catalog Cross-References ===
                    cat_refs = fjms_data.get('catalog_refs')
                    if cat_refs:
                        ui.separator().classes('my-2')
                        with ui.row().classes('items-center gap-2 mb-2'):
                            h3(tr('Catalog References'), classes='text-xs font-bold', style='color: var(--text-secondary);')
                            ui.badge('FJMS', color='purple').props('outline dense').classes('text-xs')

                        with ui.column().classes('gap-1'):
                            for ref in cat_refs:
                                acronym = ref.get('cat_acronym', '')
                                cat_entry = ref.get('catalog_entry', '')
                                display = f"{acronym} #{cat_entry}" if cat_entry else acronym
                                ui.label(display).classes('text-sm').style('color: var(--text-primary);')

                    # === Phase 33: Scholarly Source Names ===
                    source_names = fjms_data.get('source_names')
                    if source_names:
                        with ui.column().classes('gap-1 mb-2 mt-2'):
                            ui.label(tr('Scholarly Sources')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                            with ui.row().classes('gap-2 flex-wrap'):
                                for sn in source_names:
                                    ui.label(sn).classes('text-sm').style('color: var(--text-primary);')

                    # === Phase 33: Collection & Storage ===
                    if _collection_storage:
                        coll = _collection_storage.get('collection_name', '')
                        box = _collection_storage.get('ob_box', '')
                        vol_cs = _collection_storage.get('ob_volume', '')
                        folio_cs = _collection_storage.get('ob_folio', '')
                        if coll or box or vol_cs or folio_cs:
                            with ui.column().classes('gap-1 mb-2'):
                                ui.label(tr('Collection & Storage')).classes('text-xs font-bold').style('color: var(--text-secondary);')
                                parts = []
                                if coll:
                                    parts.append(coll)
                                storage = []
                                if box:
                                    storage.append(f'Box {box}')
                                if vol_cs:
                                    storage.append(f'Vol. {vol_cs}')
                                if folio_cs:
                                    storage.append(f'Fol. {folio_cs}')
                                if storage:
                                    parts.append(', '.join(storage))
                                ui.label(' - '.join(parts)).classes('text-sm').style('color: var(--text-primary);')

                    # === Related Fragments Section ===
                    # The joins lookup is blocking Supabase + SQLite work, so it
                    # never runs here, on the event loop. The section renders
                    # from the joins cache when it is warm (the toolbar Joins
                    # button fetches the same key off the loop on every view),
                    # and otherwise fills its slot later from a worker.
                    pgpid_for_joins = state.pgp_metadata.get('pgpid') if state.pgp_metadata else None

                    def _render_related_fragments(joins_data, page=page, pgpid_for_joins=pgpid_for_joins):
                        if joins_data.get('total_fragments', 1) > 1:
                            ui.separator().classes('my-3')
                            total_frags = joins_data['total_fragments']
                            other_count = total_frags - 1  # Exclude current fragment from badge count

                            # Header row: title + count badge
                            with ui.row().classes('items-center gap-2 mb-2'):
                                h3(tr('Related Fragments'), classes='text-xs font-bold', style='color: var(--text-secondary);')
                                ui.badge(str(other_count), color='green').props('dense').classes('text-xs')

                            # Build relationship/source lookup from joins data
                            current_shelfmark_upper = (page.shelfmark or '').upper()
                            joins_list = joins_data.get('joins', [])
                            frag_info_map = {}  # shelfmark_upper -> {sources, relationship_type, scholar_name}
                            for join_entry in joins_list:
                                fa = join_entry.get('fragment_a', '')
                                fb = join_entry.get('fragment_b', '')
                                sources = join_entry.get('sources', [join_entry.get('source', 'user')])
                                rel = join_entry.get('relationship_type', '')
                                scholar = join_entry.get('scholar_name', '')
                                # Map the OTHER fragment in each join pair, aggregating sources
                                for target_key, check_key in [(fb.upper(), fa.upper()), (fa.upper(), fb.upper())]:
                                    if check_key == current_shelfmark_upper and target_key:
                                        if target_key in frag_info_map:
                                            existing = frag_info_map[target_key]
                                            for s in sources:
                                                if s not in existing['sources']:
                                                    existing['sources'].append(s)
                                            if scholar and not existing.get('scholar_name'):
                                                existing['scholar_name'] = scholar
                                        else:
                                            frag_info_map[target_key] = {'sources': list(sources), 'relationship_type': rel, 'scholar_name': scholar}

                            # Clickable fragment rows (skip current fragment)
                            for frag_shelfmark in joins_data.get('fragments', []):
                                if frag_shelfmark.upper() == current_shelfmark_upper:
                                    continue

                                info = frag_info_map.get(frag_shelfmark.upper(), {})
                                frag_sources = info.get('sources', [info.get('source', 'user')])
                                frag_rel_type = info.get('relationship_type', '')

                                # Navigation handler using search_shelfmark pattern
                                def make_nav_to(target=frag_shelfmark):
                                    async def nav():
                                        state.shelfmark_query = target
                                        await search_shelfmark()
                                    return nav

                                with ui.row().classes(
                                    'items-center gap-2 cursor-pointer hover:bg-gray-50 p-1 rounded w-full'
                                ).on('click', make_nav_to()):
                                    ui.icon('description').classes('text-gray-500').style('font-size: 1.1rem;')
                                    ui.label(frag_shelfmark).classes('text-sm font-medium')
                                    for frag_src in frag_sources:
                                        if frag_src == 'FJMS':
                                            ui.badge('FJMS', color='purple').props('outline dense').classes('text-xs')
                                        elif frag_src and frag_src != 'user':
                                            ui.badge(frag_src, color='blue').props('outline dense').classes('text-xs')
                                    if frag_rel_type:
                                        rel_label = {
                                            'physical_join': tr('Physical join'),
                                            'physical': tr('Physical join'),
                                            'same_composition': tr('Same composition'),
                                            'content': tr('Same composition'),
                                            'uncertain': tr('Unknown'),
                                        }.get(frag_rel_type, frag_rel_type)
                                        ui.label(rel_label).classes('text-xs text-gray-500')
                                    scholar = info.get('scholar_name', '')
                                    if scholar:
                                        ui.label(f"({scholar})").classes('text-xs text-gray-400 italic')
                                    ui.element('div').classes('flex-grow')
                                    ui.icon('arrow_back' if is_rtl() else 'arrow_forward').classes('text-gray-400')

                            # View whole document button + dialog
                            frag_details_for_dialog = joins_data.get('fragment_details', [])
                            doc_pgpid = pgpid_for_joins

                            def open_document_viewer():
                                """Open dialog showing all fragment images and full transcription."""
                                from web.document_service import get_transcription_for_document
                                dialog = ui.dialog()
                                with dialog, ui.card().classes('w-[90vw] max-w-[900px] max-h-[90vh] p-0'):
                                    # Header
                                    with ui.row().classes('w-full items-center justify-between p-4 border-b').style(
                                        'background: linear-gradient(135deg, #15803d 0%, #166534 100%);'
                                    ):
                                        with ui.row().classes('items-center gap-2'):
                                            ui.icon('auto_stories').classes('text-xl').style('color: white !important;')
                                            header_text = f'{tr("Document")} #{doc_pgpid}' if doc_pgpid else tr('Document')
                                            ui.label(header_text).classes('text-lg font-bold').style('color: white !important;')
                                            ui.badge(f'{total_frags} {tr("fragments")}', color='white').props('outline dense').classes('text-xs').style('color: white !important;')
                                        ui.button(icon='close', on_click=dialog.close).props('flat round size=sm text-color=white')

                                    # Scrollable content
                                    with ui.scroll_area().classes('w-full').style('max-height: calc(90vh - 70px);'):
                                        with ui.column().classes('w-full p-4 gap-4'):
                                            # === Images for each fragment ===
                                            for fd in frag_details_for_dialog:
                                                frag_sm = fd.get('shelfmark', '')
                                                frag_sid = fd.get('document_id', '')
                                                if not frag_sid:
                                                    continue

                                                # Fragment header
                                                is_current = frag_sm.upper() == current_shelfmark_upper
                                                with ui.row().classes('items-center gap-2 mt-2'):
                                                    ui.icon('description', size='xs').classes('text-green-600')
                                                    ui.label(frag_sm).classes('text-sm font-bold').style('color: var(--text-primary);')
                                                    if is_current:
                                                        ui.badge(tr('Current'), color='green').props('dense').classes('text-xs')

                                                # Oxford detection for correct image endpoint
                                                frag_library_code = ''
                                                if getattr(state, 'meta_mgr', None) and frag_sid:
                                                    try:
                                                        frag_library_code = state.meta_mgr.get_library_for_id(frag_sid) or ''
                                                    except Exception:
                                                        frag_library_code = ''  # Library code lookup failed; use empty string
                                                frag_is_oxford = is_oxford_manuscript(frag_sm, frag_library_code)

                                                # Show recto and verso images side by side
                                                with ui.row().classes('w-full gap-2 flex-wrap justify-center'):
                                                    for pg_idx in range(2):  # 0=recto, 1=verso
                                                        pg_label = tr('Recto') if pg_idx == 0 else tr('Verso')
                                                        if frag_is_oxford:
                                                            img_src = get_oxford_direct_image_url(frag_sm, pg_idx)
                                                            if not img_src:
                                                                img_src = f'/api/oxford_image/{frag_sid}?page={pg_idx}'
                                                        elif is_synthetic_sys_id(frag_sid):
                                                            # Phase 85 D-06: synthetic sys_ids have no NLI image source
                                                            # — image_url stays empty so the <img> shows blank/error placeholder
                                                            img_src = ''
                                                        else:
                                                            img_src = f'/api/nli_image_by_sysid/{frag_sid}?page={pg_idx}'

                                                        with ui.column().classes('items-center'):
                                                            ui.label(pg_label).classes('text-xs text-gray-500 mb-1')
                                                            safe_sid = frag_sid.replace("'", "\\'")
                                                            is_ox_js = 'true' if frag_is_oxford else 'false'
                                                            ui.html(f'''
                                                                <img src="{img_src}"
                                                                     style="max-height: 350px; max-width: 400px; object-fit: contain; border: 1px solid #e5e7eb; border-radius: 4px;"
                                                                     loading="lazy"
                                                                     onerror="
                                                                         if ({is_ox_js}) {{
                                                                             this.style.display='none';
                                                                             this.parentElement.style.display='none';
                                                                         }} else {{
                                                                             var ox='/api/oxford_image/{safe_sid}?page={pg_idx}';
                                                                             if (this.src.indexOf('oxford_image')===-1) {{
                                                                                 this.onerror=function(){{ this.style.display='none'; this.parentElement.style.display='none'; }};
                                                                                 this.src=ox;
                                                                             }} else {{
                                                                                 this.style.display='none';
                                                                                 this.parentElement.style.display='none';
                                                                             }}
                                                                         }}
                                                                     "
                                                                />
                                                            ''', sanitize=False)
                                                ui.separator().classes('my-2')

                                            # === Full Transcription ===
                                            if doc_pgpid:
                                                full_text = get_transcription_for_document(doc_pgpid)
                                                if full_text:
                                                    with ui.row().classes('items-center gap-2 mb-2'):
                                                        ui.icon('text_snippet', size='xs').classes('text-green-600')
                                                        ui.label(tr('Full Transcription')).classes('text-sm font-bold').style('color: var(--text-primary);')
                                                        ui.badge('PGP', color='blue').props('outline dense').classes('text-xs')
                                                    # Escaped by the builder: notation such as
                                                    # '<upside down>' shows literally.
                                                    ui.html(_document_transcription_html(full_text), sanitize=False)

                                dialog.open()

                            ui.button(
                                tr('View whole document'), icon='auto_stories',
                                on_click=open_document_viewer
                            ).props('dense outline color=green').classes('w-full mt-2')

                    related_slot = ui.column().classes('w-full gap-0')
                    _joins_kwargs = dict(shelfmark=page.shelfmark, document_id=page.sys_id, pgpid=pgpid_for_joins)
                    _cached_joins = peek_connected_fragments(**_joins_kwargs)
                    if _cached_joins is not None:
                        with related_slot:
                            _render_related_fragments(_cached_joins)
                    else:
                        # Captured now, checked when the worker returns: by then
                        # the visitor may have moved to another page, closed the
                        # metadata panel, or update_content may have rebuilt
                        # (and deleted) the slot. The UI language is a process
                        # global that every page render resets, so it is
                        # captured here; the deferred render (synchronous, no
                        # await) runs in it and then restores whatever another
                        # visitor's render had set.
                        _joins_gen = _load_generation['value']
                        _joins_sys_id = page.sys_id
                        _joins_lang = get_language()

                        def _joins_still_current():
                            return (_load_generation['value'] == _joins_gen
                                    and show_metadata['value']
                                    and state.current_page is not None
                                    and state.current_page.sys_id == _joins_sys_id)

                        def _render_joins_deferred(joins_data):
                            with using_language(_joins_lang):
                                _render_related_fragments(joins_data)

                        background_tasks.create(
                            load_connected_fragments_into(
                                related_slot, _render_joins_deferred, _joins_still_current,
                                **_joins_kwargs,
                            ),
                            name='browse-related-fragments',
                        )

                    # Export
                    ui.separator().classes('my-3')
                    # Changed to H3 (or small title)
                    h3(tr('Export'), classes='text-xs font-bold mb-2', style='color: var(--text-secondary);')
                    with ui.row().classes('gap-2'):
                        ui.button(
                            tr('Export Word'),
                            icon='description',
                            on_click=export_browse_data
                        ).props('flat dense color=green')
                        # Print / Save as PDF (owner, 2026-09-04).
                        #
                        # `window.print()`, not a server-side renderer: the
                        # browser's own print dialog already offers "Save as
                        # PDF" on every platform we ship to, it needs no
                        # dependency, and it prints exactly the transcription
                        # the reader is looking at — including whichever
                        # version they picked in the version selector, which a
                        # server-side render would have to reconstruct.
                        #
                        # What makes it usable is the `@media print` block in
                        # common.css: it strips the chrome, kills Quasar's
                        # layout offsets, and un-scrolls the transcription's
                        # scroll area so the whole page prints rather than the
                        # one screenful that happened to be in view.
                        ui.button(
                            tr('Print / Save as PDF'),
                            icon='print',
                            on_click=lambda: ui.run_javascript('window.print()')
                        ).props('flat dense color=green')

            # === Main Content ===
            if state.view_all:
                # Show all pages
                with ui.card().classes('w-full').style('min-height: 60vh;'):
                    # Header -- `print-hide`: a view title and a "back" button
                    # are navigation, and the printed sheet gets its own
                    # masthead below instead.
                    with ui.row().classes('w-full items-center justify-between p-4 border-b print-hide').style('background: var(--bg-tertiary);'):
                        with ui.row().classes('items-center gap-2'):
                            # Changed to H2
                            h2(tr('Full Manuscript View'), classes='font-bold text-lg')
                            ui.label(f"({len(state.full_manuscript)} {tr('pages')})").classes('ml-2').style('color: var(--text-secondary);')
                            text_size_buttons()

                        # Back to single page button
                        ui.button(
                            tr('Back to Page View'),
                            icon='arrow_forward' if is_rtl() else 'arrow_back',
                            on_click=toggle_view_all
                        ).props('flat dense color=green')

                    # Print-only masthead for the ALL-PAGES sheet.
                    #
                    # The single-page view has its own (in the transcription
                    # panel); this branch is a separate render and had none, so
                    # an all-pages print carried no shelfmark and no credit at
                    # all -- the worst of the two, since it is the sheet most
                    # likely to leave the building.
                    #
                    # The credit is unconditionally the HTR one, and that is
                    # correct rather than a shortcut: Full Manuscript View
                    # renders `doc_page.text` for every folio and offers no
                    # per-page version selector, so what prints here IS the
                    # automatic transcription on every page. If FMV ever gains
                    # a version chooser, this has to be revisited -- and
                    # `test_the_all_pages_sheet_credits_the_automatic_transcription`
                    # is the test that will say so.
                    _fmv_shelfmark = page.shelfmark or f"ID: {page.sys_id}"
                    if page.library_name:
                        _fmv_shelfmark = f"{page.library_name}, {_fmv_shelfmark}"
                    _fmv_credit = resolve_transcription_credit(None, lang=get_language())
                    # Same reasoning as the masthead above: FMV has no per-page
                    # version chooser, so the citation is the HTR one.
                    _update_citation_chip(None)
                    with ui.element('div').classes('print-only').style(
                        'margin-bottom: 12px;'
                    ):
                        _fmv_title_html = ''
                        if page.title:
                            _fmv_title_html = (
                                f'<div style="font-size: 10pt; margin-top: 2px;">'
                                f'{html_module.escape(page.title)}</div>'
                            )
                        _fmv_rows = [
                            f'<div style="font-weight: 600;">'
                            f'{html_module.escape(_fmv_credit.heading)}</div>',
                            f'<div style="margin-top: 3px;">'
                            f'{html_module.escape(tr("When publishing material from this site, please cite:"))}'
                            f'</div>',
                        ]
                        _fmv_rows += [
                            f'<div>{html_module.escape(_l)}</div>'
                            for _l in _fmv_credit.citation_lines
                        ]
                        _fmv_rows += [
                            f'<div style="margin-top: 3px;">{html_module.escape(_l)}</div>'
                            for _l in _fmv_credit.site_lines
                        ]
                        ui.html(
                            f'<div style="font-size: 13pt; font-weight: 700;">'
                            f'{html_module.escape(_fmv_shelfmark)}</div>'
                            f'{_fmv_title_html}'
                            f'<div style="font-size: 10pt; margin-top: 2px;">'
                            f'{len(state.full_manuscript)} {html_module.escape(tr("pages"))}</div>'
                            '<div style="font-size: 7.5pt; margin-top: 6px; '
                            'padding-top: 6px; border-top: 1px solid #000; '
                            'line-height: 1.45;">' + ''.join(_fmv_rows) + '</div>',
                            sanitize=False,
                        )

                    # All pages in scroll area
                    with ui.scroll_area().classes('w-full').style('height: 70vh; padding: 24px;'):
                        for idx, doc_page in enumerate(state.full_manuscript):
                            # Page separator
                            if idx > 0:
                                ui.separator().classes('my-6')

                            # Page header
                            with ui.row().classes('w-full items-center gap-2 mb-2'):
                                # Changed to H3
                                h3(f"{tr('Page')} {doc_page.p_num}", classes='font-bold text-green-700')
                                if doc_page.full_header:
                                    ui.label(doc_page.full_header).classes('text-xs font-mono').style('color: var(--text-tertiary);')

                            # Page text — Phase 999.4 Plan 01 FMV extension (post-smoke-check):
                            # Route Full Manuscript View through `_render_line_numbered_html`
                            # so each page gets its own gutter restarting at 1. The toggle
                            # state is the same `ui.show_line_numbers` storage key the
                            # single-page Browse + Quick View toggles read.
                            if doc_page.text:
                                _show_ln = bool(safe_user_get('ui.show_line_numbers', True))
                                if state.highlight_terms:
                                    _hl_html = highlight_text(doc_page.text)
                                    _fmv_html = _render_line_numbered_html(
                                        text=doc_page.text,
                                        highlight_html=_hl_html,
                                        line_height='2.0',
                                        font_size=scaled_text('1.3rem'),
                                        show_line_numbers=_show_ln,
                                    )
                                else:
                                    _fmv_html = _render_line_numbered_html(
                                        text=doc_page.text,
                                        highlight_html=None,
                                        line_height='2.0',
                                        font_size=scaled_text('1.3rem'),
                                        show_line_numbers=_show_ln,
                                    )
                                ui.html(_fmv_html, sanitize=False)
                            else:
                                ui.label(tr('No text available')).classes('italic').style('color: var(--text-muted);')

                    # Fire the deferred print, if we got here from the print
                    # menu's "all manuscript pages".
                    #
                    # Cleared FIRST, unconditionally: without that, a reader who
                    # later switched to this view by hand would get a print
                    # dialog they never asked for.
                    #
                    # The small JS delay lets the browser lay the pages out
                    # before the dialog freezes the page. It can be short
                    # because this branch renders TEXT ONLY -- no images to wait
                    # on, unlike the single-page view.
                    if print_pending['value']:
                        print_pending['value'] = False
                        ui.run_javascript('setTimeout(() => window.print(), 300)')
            elif state.view_joined:
                # === V3 Reading Desk: Dual-Pane Synchronized View ===
                # Left pane: stacked images with per-image zoom/rotate/drag
                # Right pane: stacked texts with per-fragment PGP version selector
                # IntersectionObserver synchronizes scrolling between panes
                current_shelfmark_upper = (page.shelfmark or '').upper()

                # Document mode (web/pages/browse_desk_document.py): while every fragment
                # on the desk belongs to the PGP document it was opened for, the text side
                # is that document's edition, once -- not one text per fragment.
                try:
                    rd_document = document_desk(
                        state.joined_pgpid, [e.get('sys_id') for e in state.reading_desk_entries])
                except Exception:
                    logger.exception('[ReadingDesk] document sources for %s', state.joined_pgpid)
                    rd_document = document_desk(None, [])
                rd_view = document_view(rd_document, state.reading_desk_selected_sources)

                async def rd_navigate_to_fragment(target_sm):
                    """Exit reading desk and navigate to a specific fragment. The desk is kept to come back
                    to: Browse offers "Back to the Reading Desk" (owner, 2026-11-23)."""
                    if not embedded:  # an embedded viewer keeps nothing of the reader's Browse state
                        keep_desk_to_return(state)
                    exit_joined_view()
                    # To the top, where the way back is, above the manuscript's card (owner, 2026-11-23: on a
                    # phone the page stayed scrolled where the desk had been, the button out of sight above).
                    # Through the page: the name clicked was in the desk just drawn away, and ui.run_javascript
                    # in its context raised, which stopped the search.
                    _page_client.run_javascript(_TO_THE_TOP_JS)
                    state.shelfmark_query = target_sm
                    await search_shelfmark()

                def remove_from_desk(sys_id_to_remove):
                    """Remove a fragment from the reading desk by sys_id."""
                    state.reading_desk_entries = [
                        e for e in state.reading_desk_entries
                        if e.get('sys_id') != sys_id_to_remove
                    ]
                    if not state.reading_desk_entries:
                        # All removed -- exit reading desk
                        exit_joined_view()
                        return
                    _persist_reading_desk_state()
                    update_content()

                def move_on_desk(sys_id_to_move, delta):
                    """Move a fragment up (-1) or down (+1) on the desk: its images, its text and
                    the Puzzle's order follow, and the order is kept with the desk."""
                    moved = desk_move_entry(state.reading_desk_entries, sys_id_to_move, delta)
                    if moved is None:
                        return
                    # The image on show, one at a time, stays on show: kept by its key, since the
                    # one shown when none was chosen is found by position (Codex CLI, #83).
                    shown = shown_text_image(
                        state.reading_desk_entries, state.reading_desk_selected_sources,
                        document_text=rd_view is not None, current_shelfmark=page.shelfmark or '',
                        can_arrange=WEB_PUZZLE_ENABLED, library_for=rd_library_for)
                    if shown:
                        state.reading_desk_selected_sources[DESK_KEY_IMAGE_SHOWN] = shown['key']
                    state.reading_desk_entries = moved
                    _persist_reading_desk_state()
                    update_content()

                async def toolbar_add_by_shelfmark(shelfmark_text, on_added=None):
                    """Add a manuscript to the reading desk by shelfmark search.

                    The lookup runs off the event loop. One match adds it; several open the
                    picker (this used to add the first silently). `on_added` runs after an
                    actual add -- not when the picker is closed -- so the box keeps the text
                    of a cancelled choice.
                    """
                    if not shelfmark_text or not shelfmark_text.strip():
                        return False
                    query = shelfmark_text.strip()

                    def _add(sys_id, shelfmark):
                        _add_sys_id_to_reading_desk(sys_id, shelfmark)
                        if on_added is not None:
                            on_added()
                    try:
                        return await add_to_reading_desk_by_shelfmark(
                            service, query, content_container, _add)
                    except RuntimeError:
                        # Stale slot reference after UI rebuild -- silently ignore
                        pass
                    except Exception as e:
                        try:
                            ui.notify(f'{tr("Error")}: {str(e)}', type='negative')
                        except RuntimeError:
                            pass

                def show_add_from_list_dialog():
                    """Show dialog to add manuscripts from personal lists to the reading desk."""
                    from web.components.add_to_list_dialog import require_login_for_lists
                    if not require_login_for_lists():  # sweep C2: before any lists read
                        return
                    from web.state import state as app_state
                    lists_mgr = app_state.lists_mgr
                    if not lists_mgr:
                        ui.notify(tr('Lists not available'), type='warning')
                        return

                    with ui.dialog() as dlg, ui.card().classes('p-0 min-w-[400px] max-w-[500px]'):
                        # Header
                        with ui.row().classes('w-full items-center justify-between p-4 border-b').style(
                            'background: linear-gradient(135deg, #15803d 0%, #166534 100%);'
                        ):
                            with ui.row().classes('items-center gap-2'):
                                ui.icon('playlist_add').classes('text-xl').style('color: white !important;')
                                ui.label(tr('Add from List')).classes('text-lg font-bold').style('color: white !important;')
                            ui.button(icon='close', on_click=dlg.close).props('flat round size=sm text-color=white')

                        # Content: list of user's lists with expandable manuscript details
                        with ui.scroll_area().classes('w-full').style('max-height: 400px;'):
                            with ui.column().classes('w-full p-4 gap-2'):
                                all_lists = lists_mgr.get_all_lists(include_recent=False)
                                if not all_lists:
                                    with ui.column().classes('items-center py-6'):
                                        ui.icon('list_alt', size='3rem').classes('text-gray-300')
                                        ui.label(tr('No lists found')).classes('text-gray-500')
                                else:
                                    # Track per-list checkbox selections for "Add Selected" feature
                                    selections = {}  # list_id -> list of (sys_id, shelfmark, checkbox) tuples

                                    for lst in all_lists:
                                        list_id = lst.get('id', '')
                                        list_name = lst.get('name', lst.get('name_en', list_id))
                                        list_color = lst.get('color', '#FFD700')

                                        # Pre-fetch items for this list to show count and contents
                                        list_items = []
                                        try:
                                            list_items = lists_mgr.get_items_in_list_sync(list_id) or []
                                        except Exception:
                                            pass  # Shelfmark lookup failed; use fallback identifier

                                        # Resolve shelfmarks for display
                                        resolved_items = []
                                        for item in list_items:
                                            item_sid = item.get('sys_id', '')
                                            if not item_sid:
                                                continue
                                            item_sm = item.get('shelfmark') or item.get('shelfmark_override', '')
                                            if not item_sm and app_state.meta_mgr:
                                                try:
                                                    item_sm, _ = app_state.meta_mgr.get_meta_for_id(item_sid)
                                                except Exception:
                                                    pass  # Shelfmark lookup failed; use fallback identifier
                                            if not item_sm:
                                                item_sm = item_sid
                                            resolved_items.append({'sys_id': item_sid, 'shelfmark': item_sm})

                                        item_count = len(resolved_items)

                                        def make_add_list_handler(lid=list_id, lname=list_name, dialog_ref=dlg, r_items=resolved_items):
                                            def add_list_items():
                                                if not r_items:
                                                    ui.notify(f'{lname}: {tr("No items")}', type='info')
                                                    return
                                                added_count = 0
                                                existing_sids = {e.get('sys_id') for e in state.reading_desk_entries}
                                                for ri in r_items:
                                                    item_sid = ri['sys_id']
                                                    item_sm = ri['shelfmark']
                                                    if item_sid in existing_sids:
                                                        continue
                                                    # Load full data for the entry
                                                    from shared.document_service import get_all_sources_for_fragment as ld_src, get_document_for_fragment as ld_doc
                                                    pages = service.get_full_manuscript(item_sid)
                                                    sources = []
                                                    pgp_doc_data = None
                                                    try:
                                                        sources = _merge_fgp_sources(item_sid, ld_src(item_sid))
                                                        pgp_doc_data = ld_doc(item_sid)
                                                    except Exception:
                                                        pass  # Shelfmark lookup failed; use fallback identifier
                                                    state.reading_desk_entries.append({
                                                        'sys_id': item_sid,
                                                        'shelfmark': item_sm,
                                                        'pages': pages or [],
                                                        'sources': sources,
                                                        'pgp_doc': pgp_doc_data or {}
                                                    })
                                                    existing_sids.add(item_sid)
                                                    added_count += 1
                                                if added_count > 0:
                                                    _persist_reading_desk_state()
                                                    update_content()
                                                    ui.notify(f'{added_count} {tr("manuscripts added")}', type='positive')
                                                else:
                                                    ui.notify(tr('All items already in Reading Desk'), type='info')
                                                dialog_ref.close()
                                            return add_list_items

                                        with ui.expansion(
                                            group='rd-lists'
                                        ).classes('w-full').style(
                                            'border: 1px solid var(--border-subtle, #e5e7eb); border-radius: 8px; margin-bottom: 4px;'
                                        ) as expansion:
                                            # Custom header slot
                                            with expansion.add_slot('header'):
                                                with ui.row().classes('items-center gap-3 w-full'):
                                                    ui.icon('circle').style(f'color: {list_color}; font-size: 0.8rem;')
                                                    ui.label(list_name).classes('font-medium flex-1')
                                                    ui.badge(str(item_count), color='green').props('dense').classes('text-xs')

                                            # Expansion content: list of manuscripts + Add All button
                                            with ui.column().classes('w-full gap-1 pb-2'):
                                                if not resolved_items:
                                                    ui.label(tr('No items')).classes('text-sm italic text-gray-400 px-2')
                                                else:
                                                    for ri in resolved_items:
                                                        already_in = ri['sys_id'] in {e.get('sys_id') for e in state.reading_desk_entries}
                                                        with ui.row().classes('items-center gap-2 px-2 py-1').style(
                                                            'border-bottom: 1px solid var(--border-subtle, #f0f0f0);'
                                                        ):
                                                            if already_in:
                                                                ui.icon('check', size='xs').classes('text-green-500').tooltip(tr('Already in Reading Desk'))
                                                                ui.label(ri['shelfmark']).classes('text-sm flex-1').style('color: var(--text-primary);')
                                                            else:
                                                                cb = ui.checkbox(ri['shelfmark']).classes('text-sm flex-1')
                                                                if list_id not in selections:
                                                                    selections[list_id] = []
                                                                selections[list_id].append((ri['sys_id'], ri['shelfmark'], cb))

                                                    # Add Selected handler factory
                                                    def make_add_selected_handler(lid=list_id, dialog_ref=dlg):
                                                        def add_selected_items():
                                                            if lid not in selections:
                                                                return
                                                            added_count = 0
                                                            existing_sids = {e.get('sys_id') for e in state.reading_desk_entries}
                                                            for s_sid, s_sm, s_cb in selections[lid]:
                                                                if s_cb.value and s_sid not in existing_sids:
                                                                    _add_sys_id_to_reading_desk(s_sid, s_sm)
                                                                    existing_sids.add(s_sid)
                                                                    added_count += 1
                                                            if added_count > 0:
                                                                try:
                                                                    ui.notify(f'{added_count} {tr("manuscripts added")}', type='positive')
                                                                except RuntimeError:
                                                                    pass
                                                                dialog_ref.close()
                                                            else:
                                                                try:
                                                                    ui.notify(tr('No items selected'), type='info')
                                                                except RuntimeError:
                                                                    pass
                                                        return add_selected_items

                                                    # Button row: Add Selected + Add All
                                                    with ui.row().classes('w-full justify-end pt-2 px-2 gap-2'):
                                                        ui.button(
                                                            tr('Add Selected'),
                                                            icon='check_circle',
                                                            on_click=make_add_selected_handler()
                                                        ).props('dense outline color=green').classes('text-sm')

                                                        ui.button(
                                                            f'{tr("Add All")} ({item_count})',
                                                            icon='playlist_add',
                                                            on_click=make_add_list_handler()
                                                        ).props('dense color=green').classes('text-sm')

                    dlg.open()

                # Header bar
                with ui.card().classes('w-full mb-2').style(
                    'background: linear-gradient(135deg, #15803d 0%, #166534 100%) !important;'
                ):
                    with ui.row().classes('w-full items-center justify-between p-3'):
                        with ui.row().classes('items-center gap-3'):
                            ui.icon('auto_stories').classes('text-xl').style('color: white !important;')
                            # A desk that now holds a fragment from outside the document
                            # is a hand-built one: it no longer carries the document's name.
                            if state.joined_pgpid and not is_other_desk(rd_document):
                                header_txt = f'{tr("Document")} #{state.joined_pgpid}'
                            else:
                                header_txt = tr('Reading Desk')
                            ui.label(header_txt).classes('text-lg font-bold').style('color: white !important;')
                            ui.badge(
                                f'{len(state.reading_desk_entries)} {tr("fragments")}',
                            ).props('dense').classes('text-xs').style(
                                'border: 1px solid white; color: white !important; background: transparent;'
                            )

                        def open_desk_in_puzzle():
                            from web.joins_lab_storage import stage_fragments_for_puzzle
                            sys_ids = [e.get('sys_id') for e in state.reading_desk_entries]
                            if stage_fragments_for_puzzle(sys_ids):
                                ui.navigate.to('/puzzle')
                            else:
                                ui.notify(
                                    tr('The change could not be saved. Check your connection and try again.'),
                                    type='warning')

                        # a phone: their icons, each named (browse-icon-collapse; owner, 2026-11-23)
                        with ui.row().classes('items-center gap-2'):
                            if WEB_PUZZLE_ENABLED and len(state.reading_desk_entries) > 1:
                                ui.button(
                                    tr('Open in Puzzle'), icon='extension',
                                    on_click=open_desk_in_puzzle
                                ).props(f'flat dense text-color=white aria-label="{tr("Open in Puzzle")}"').classes(
                                    'browse-icon-collapse')
                            ui.button(
                                tr('Back to Page View'),
                                icon='arrow_forward' if is_rtl() else 'arrow_back',
                                on_click=exit_joined_view
                            ).props(f'flat dense text-color=white aria-label="{tr("Back to Page View")}"').classes(
                                'browse-icon-collapse')

                # === Reading Desk Toolbar ===
                with ui.card().classes('w-full mb-2 p-2').style(
                    'background: var(--bg-tertiary, #f3f4f6); border: 1px solid var(--border-light, #e5e7eb);'
                ):
                    # a phone: the box on a line of its own, the buttons their icons under it
                    with ui.row().classes('w-full items-center gap-3 rd-toolbar-row'):
                        # Shelfmark input for adding manuscripts
                        rd_shelfmark_input = ui.input(
                            placeholder=tr('Add by shelfmark...'),
                        ).props('dense outlined clearable color=green').classes('flex-1 rd-add-box').style('max-width: 300px;')

                        async def rd_toolbar_add():
                            # Awaited: toolbar_add_by_shelfmark is async (Enter and Add both
                            # come here). The box is cleared only once a record is added.
                            def _clear():
                                try:
                                    rd_shelfmark_input.value = ''
                                except RuntimeError:
                                    pass  # the toolbar was rebuilt meanwhile
                            await toolbar_add_by_shelfmark(rd_shelfmark_input.value, on_added=_clear)

                        rd_shelfmark_input.on('keydown.enter', rd_toolbar_add)

                        ui.button(
                            tr('Add'), icon='add',
                            on_click=rd_toolbar_add
                        ).props(f'dense color=green aria-label="{tr("Add")}"').classes('browse-icon-collapse')

                        # Pick from the shelf (shelf tree picker, PR 5 and its multiple choice):
                        # several at once, each through the box's add, to the desk that was open
                        # when the picker was (_desk_add_chosen). What is ticked is kept until added.
                        rd_shelf_btn = shelf_pick_button(on_open=_desk_shelf_handler, start=_shelf_start, multi=True,
                                          purpose='reading_desk',
                                          confirm_label=tr('Add them all to the Reading Desk'),
                                          lists_mgr=_lists_mgr_now, limit=_desk_limit,
                                          props='flat dense no-caps color=green', testid='rd-shelf-pick')
                        if rd_shelf_btn is not None:            # None: no shelf tree served
                            rd_shelf_btn.classes('browse-icon-collapse')
                        # Separator
                        ui.separator().props('vertical').classes('h-6 rd-wide-only')

                        # Add from List button
                        ui.button(
                            tr('Add from List'), icon='playlist_add',
                            on_click=show_add_from_list_dialog
                        ).props(f'flat dense color=green aria-label="{tr("Add from List")}"').classes('browse-icon-collapse')

                        ui.element('div').classes('flex-grow')

                        # Fragment count (a phone has it in the header's badge only)
                        ui.label(
                            f'{len(state.reading_desk_entries)} {tr("fragments")}'
                        ).classes('text-sm rd-wide-only').style('color: var(--text-secondary);')

                # Two-panel flex row (same pattern as single-page view)
                ui.html(f'<style>{_RD_DOCUMENT_CSS}{_RD_IMAGES_CSS}{_RD_PHONE_CSS}</style>', sanitize=False)
                # The catalogue (app_state), not the page's BrowseState: that has no meta_mgr,
                # so the desk never learned a fragment's library and a Bodleian fragment
                # named as PGP names it ("Bodl. MS heb. ...") was asked of NLI, which has
                # no image of it.
                rd_library_for = app_state.meta_mgr.get_library_for_id if getattr(app_state, 'meta_mgr', None) else None
                rd_text = {}  # 'draw': redraws the text side alone (set below)
                # A phone: Image | Text, one pane at a time (owner, 2026-11-23). The switch moves a class
                # on the panels, nothing is drawn again; the choice is kept with the desk's others.
                rd_phone = {'panels': None}

                def rd_on_phone_pane(e):
                    state.reading_desk_selected_sources[DESK_KEY_PHONE_PANE] = e.value
                    _persist_reading_desk_state()
                    panels = rd_phone['panels']
                    if panels is not None and not panels.is_deleted:
                        if e.value == 'text':
                            panels.classes(add='rd-show-text')
                        else:
                            panels.classes(remove='rd-show-text')

                rd_pane_now = desk_phone_pane(state.reading_desk_selected_sources)
                with ui.row().classes('w-full justify-center rd-phone-only rd-pane-switch'):
                    ui.toggle({'image': tr('Image'), 'text': tr('Text')}, value=rd_pane_now,
                              on_change=rd_on_phone_pane).props(
                        'no-caps unelevated spread color=white text-color=green-9 toggle-color=green-7 '
                        'toggle-text-color=white data-testid="rd-phone-pane"'
                    ).classes('w-full').style('border: 1px solid #15803d; border-radius: 6px; overflow: hidden;'
                    ).on('update:model-value', js_handler=_RD_PANE_SWITCH_JS)
                with ui.element('div').classes(
                    'reading-desk-panels' + (' rd-document-mode' if rd_view is not None else '')
                    + (' rd-show-text' if rd_pane_now == 'text' else '')
                ).style(
                    'display: flex; flex-direction: row; gap: 16px; min-height: 70vh; width: 100%;'
                ) as rd_panels:
                    rd_phone['panels'] = rd_panels

                    # === Image side (web/pages/browse_desk_images.py): one image at a time
                    # beside a filmstrip, or all images in one stack ===
                    with ui.card().classes('rd-image-card').style('flex: 0 0 50%; min-width: 0; min-height: 70vh; display: flex; flex-direction: column;'):
                        render_image_pane(
                            state.reading_desk_entries, state, document_text=rd_view is not None,
                            text_per_fragment=rd_view in (None, VIEW_FRAGMENTS),
                            current_shelfmark=page.shelfmark or '',
                            library_for=rd_library_for,
                            on_navigate=rd_navigate_to_fragment, on_remove=remove_from_desk,
                            on_layout_change=update_content,
                            # Another image: the text side alone is redrawn, not the desk
                            # (a full redraw emptied the page and threw the reader to its top).
                            on_image_change=lambda: rd_text['draw'](),
                            on_arrange=open_desk_in_puzzle if WEB_PUZZLE_ENABLED else None,
                            on_choice=_persist_reading_desk_state,
                            on_move=move_on_desk,
                        )

                    # === RIGHT PANE: Text Stack ===
                    rd_text_card = ui.card().classes('rd-text-card').style('flex: 1 1 auto; min-width: 0; min-height: 70vh; display: flex; flex-direction: column;')

                    def rd_draw_text():
                        # With one image on show and one text per fragment, the text side is
                        # that image's alone: its fragment, and its side of the fragment
                        # (None: every fragment's whole text, as in the all-images view).
                        rd_shown = shown_text_image(
                            state.reading_desk_entries, state.reading_desk_selected_sources,
                            document_text=rd_view is not None, current_shelfmark=page.shelfmark or '',
                            can_arrange=WEB_PUZZLE_ENABLED, library_for=rd_library_for)
                        rd_shown_frag = rd_shown['frag_idx'] if rd_shown else None
                        rd_shown_page = rd_shown['page_index'] if rd_shown else None
                        rd_text_card.clear()
                        with rd_text_card:
                            # The texts' head: their title (by fragment) and A- A+ (owner, 2026-11-23)
                            with ui.row().classes('w-full items-center no-wrap px-2 rd-text-head').style('gap: 4px;'):
                                if rd_view is None:
                                    ui.label(tr('Transcriptions')).classes('text-sm font-semibold').style(
                                        'color: var(--text-secondary);'
                                    )
                                ui.element('div').classes('flex-grow')
                                text_size_buttons()
                            if rd_view is not None:
                                # The document's own text, once; "By fragment" in its
                                # controls brings back the stack below.
                                render_document_text_panel(
                                    rd_document, state, rd_view, update_content,
                                    on_choice=_persist_reading_desk_state)
                            if rd_view in (None, VIEW_FRAGMENTS):
                                with ui.scroll_area().classes('rd-text-pane w-full').style('flex: 1; height: calc(70vh - 40px);'):
                                    for frag_idx, entry in enumerate(state.reading_desk_entries):
                                        if rd_shown_frag is not None and frag_idx != rd_shown_frag:
                                            continue
                                        frag_sm = entry.get('shelfmark', '')
                                        frag_sid = entry.get('sys_id', '')
                                        frag_pages = entry.get('pages', [])
                                        frag_sources = entry.get('sources', [])
                                        frag_pgp_doc = entry.get('pgp_doc', {})
                                        is_current_frag = frag_sm.upper() == current_shelfmark_upper

                                        # Fragment separator
                                        if frag_idx > 0 and rd_shown_frag is None:
                                            ui.separator().classes('my-4')

                                        # Fragment header (clickable link)
                                        with ui.element('div').props(f'id="rd-text-frag-{frag_idx}"').classes('reading-desk-fragment'):
                                            with ui.row().classes('items-center gap-2 p-2 w-full').style(
                                                'background: var(--bg-tertiary, #f3f4f6); border-radius: 4px;'
                                            ):
                                                ui.icon('description').classes('text-green-600')

                                                def make_nav_handler_text(sm=frag_sm):
                                                    return lambda: rd_navigate_to_fragment(sm)

                                                ui.label(frag_sm).classes(
                                                    'font-bold text-base cursor-pointer hover:underline'
                                                ).style('color: var(--text-primary);').on('click', make_nav_handler_text())
                                                if is_current_frag:
                                                    ui.badge(tr('Current'), color='green').props('dense').classes('text-xs')
                                                ui.element('div').classes('flex-grow')
                                                desk_move_buttons(frag_sid, frag_idx, len(state.reading_desk_entries),
                                                                  move_on_desk)

                                                def make_remove_text(sid=frag_sid):
                                                    return lambda: remove_from_desk(sid)

                                                ui.button(
                                                    icon='close', on_click=make_remove_text()
                                                ).props('flat round size=xs').classes('rd-redraws text-gray-400 hover:text-red-500').tooltip(tr('Remove'))

                                        # Per-fragment version selector
                                        # Build source options for dropdown
                                        source_options = {}
                                        source_map = {}  # option_key -> source dict
                                        if frag_sources:
                                            for src_i, src in enumerate(frag_sources):
                                                doc_rel = src.get('doc_relation', '')
                                                scholar = src.get('source_scholar', 'Unknown')
                                                lang = src.get('language', '')
                                                # FGP is a distinct provider — label it as such
                                                # so it never reads as a PGP edition (FGP-07).
                                                if source_provider(src) == 'fgp':
                                                    if source_relation_kind(src) == 'translation':
                                                        label = f"FGP {lang} {tr('Translation')}".replace('  ', ' ').strip()
                                                    else:
                                                        label = tr('FGP Transcription')
                                                    # Disambiguate the per-image navigable
                                                    # list (1r, 1v, 2r…) — one FGP row/image.
                                                    folio = src.get('folio_label')
                                                    if folio:
                                                        label = f"{label} · {folio}"
                                                elif 'Edition' in doc_rel:
                                                    label = f"PGP Edition: {scholar}"
                                                elif 'Translation' in doc_rel:
                                                    label = f"{lang} Translation: {scholar}"
                                                else:
                                                    label = f"{doc_rel}: {scholar}"
                                                key = f"src_{src_i}"
                                                source_options[key] = label
                                                source_map[key] = src
                                            # FGP entries that read alike are numbered, as in
                                            # the version menu (owner, 2026-10-27).
                                            _fgp_keys = [k for k, s in source_map.items() if source_provider(s) == 'fgp']
                                            for k, numbered in zip(_fgp_keys, number_repeated_labels(
                                                    [source_options[k] for k in _fgp_keys])):
                                                source_options[k] = numbered

                                        # Always add V0.8 as fallback
                                        source_options['v08'] = 'V0.8 (HTR)'

                                        # Default selection: first PGP edition if available, else first translation, else V0.8
                                        # "By fragment" beside a document's edition opens on what the
                                        # fragment has of its own -- its FGP transcription, else the
                                        # automatic one: the PGP sources are the document's, and as
                                        # the default they were the same text under every fragment.
                                        # They stay in the chooser.
                                        default_key = 'v08'
                                        _default_from = {
                                            k: s for k, s in source_map.items()
                                            if rd_view != VIEW_FRAGMENTS or source_provider(s) == 'fgp'}
                                        for k, src in _default_from.items():
                                            if 'Edition' in (src.get('doc_relation') or ''):
                                                default_key = k
                                                break
                                        if default_key == 'v08':
                                            for k, src in _default_from.items():
                                                if 'Translation' in (src.get('doc_relation') or ''):
                                                    default_key = k
                                                    break

                                        # The reader's own choice for this fragment, while it is still on
                                        # offer: the text side is redrawn for every image chosen, and the
                                        # selector must not fall back to its default each time.
                                        _stored_choice = state.reading_desk_selected_sources.get(frag_sid)
                                        if _stored_choice in source_options:
                                            default_key = _stored_choice

                                        # Text containers for each page (for version switching)
                                        text_containers = {}

                                        if len(source_options) > 1:
                                            with ui.row().classes('items-center gap-2 px-2 py-1'):
                                                ui.icon('history', size='xs').classes('text-green-600')

                                                def make_version_handler(f_sid=frag_sid, f_pages=frag_pages, s_map=source_map, t_containers=text_containers):
                                                    def on_change(e):
                                                        selected = e.value
                                                        state.reading_desk_selected_sources[f_sid] = selected
                                                        _persist_reading_desk_state()
                                                        # Update text display for this fragment
                                                        src = s_map.get(selected)
                                                        if src and src.get('content'):
                                                            content = src['content']
                                                            is_translation = 'Translation' in (src.get('doc_relation') or '')
                                                            is_english = src.get('language') == 'English'
                                                            text_dir = 'ltr' if (is_translation and is_english) else 'rtl'
                                                            text_align = 'left' if text_dir == 'ltr' else 'right'
                                                            is_fgp = source_provider(src) == 'fgp'
                                                            from shared.document_service import parse_transcription_sections
                                                            sections = parse_transcription_sections(content)
                                                            for pg_key, container in t_containers.items():
                                                                container.clear()
                                                                with container:
                                                                    pg_section = 'recto' if pg_key == 0 else 'verso'
                                                                    section_texts = sections.get(pg_section, [])
                                                                    if is_fgp:
                                                                        # FGP is a navigable per-image list; its image
                                                                        # numbering does not map to the fragment's
                                                                        # recto/verso, so show the full content once
                                                                        # (under the first page) — never side-split or
                                                                        # hidden on a later page (round-2 contract).
                                                                        section_text = content if pg_key == min(t_containers) else ''
                                                                    else:
                                                                        section_text = '\n\n'.join(section_texts) if section_texts else content
                                                                    if section_text:
                                                                        ui.label(section_text).style(
                                                                            f'font-size: calc(1.2rem * var(--gs-text-scale, 1)); line-height: 1.9; direction: {text_dir}; text-align: {text_align}; '
                                                                            f'font-family: "David", "Frank Ruehl", "Noto Sans Hebrew", serif; white-space: pre-wrap; '
                                                                            f'overflow-wrap: break-word; word-break: break-word; '
                                                                            f'color: var(--text-primary);'
                                                                        )
                                                                    else:
                                                                        ui.label(tr('No text for this page')).classes('italic text-gray-400')
                                                        else:
                                                            # V0.8 - use original page text
                                                            for pg_key, container in t_containers.items():
                                                                container.clear()
                                                                with container:
                                                                    pg_text = ''
                                                                    for p in f_pages:
                                                                        p_num = p.p_num if hasattr(p, 'p_num') else 0
                                                                        if max(0, p_num - 1) == pg_key:
                                                                            pg_text = p.text if hasattr(p, 'text') else ''
                                                                            break
                                                                    if pg_text:
                                                                        ui.label(pg_text).style(
                                                                            'font-size: calc(1.2rem * var(--gs-text-scale, 1)); line-height: 1.9; direction: rtl; text-align: right; '
                                                                            'font-family: "David", "Frank Ruehl", "Noto Sans Hebrew", serif; white-space: pre-wrap; '
                                                                            'overflow-wrap: break-word; word-break: break-word; '
                                                                            'color: var(--text-primary);'
                                                                        )
                                                                    else:
                                                                        ui.label(tr('No text available')).classes('italic text-gray-400')
                                                    return on_change

                                                ui.select(
                                                    options=source_options,
                                                    value=default_key,
                                                    on_change=make_version_handler()
                                                ).props('dense outlined').classes('text-sm').style('min-width: 200px;')

                                        if not frag_pages:
                                            frag_pages = [type('P', (), {'p_num': 1, 'text': '', 'full_header': '', 'fl_id': ''})(),
                                                          type('P', (), {'p_num': 2, 'text': '', 'full_header': '', 'fl_id': ''})()]

                                        # Determine initial text content based on default source selection
                                        initial_source = source_map.get(default_key)
                                        initial_sections = None
                                        initial_is_ltr = False
                                        initial_is_fgp = False
                                        if initial_source and initial_source.get('content'):
                                            from shared.document_service import parse_transcription_sections
                                            initial_sections = parse_transcription_sections(initial_source['content'])
                                            is_translation = 'Translation' in (initial_source.get('doc_relation') or '')
                                            is_english = initial_source.get('language') == 'English'
                                            initial_is_ltr = is_translation and is_english
                                            initial_is_fgp = source_provider(initial_source) == 'fgp'

                                        # Render each page's text
                                        for pg_i, pg in enumerate(frag_pages):
                                            pg_num = pg.p_num if hasattr(pg, 'p_num') else (pg_i + 1)
                                            pg_idx = max(0, pg_num - 1)
                                            pg_text = pg.text if hasattr(pg, 'text') else ''
                                            if rd_shown_page is not None and pg_idx != rd_shown_page:
                                                continue
                                            pg_label = desk_page_label(pg_idx, len(frag_pages))

                                            ui.label(f'{pg_label}').classes('text-xs font-medium text-gray-500 mt-2 ml-2')

                                            # Text content container (replaceable by version selector)
                                            tc = ui.column().classes('w-full px-3 py-2').style('min-width: 0;')
                                            text_containers[pg_idx] = tc

                                            with tc:
                                                # Show PGP source text if available and selected by default
                                                display_text = pg_text
                                                text_dir = 'rtl'
                                                text_align = 'right'

                                                if initial_is_fgp:
                                                    # FGP: full content shown once (navigable per-image
                                                    # list; its image numbering does not map to the
                                                    # fragment's recto/verso, so no side split — round-2).
                                                    display_text = initial_source.get('content', '') if pg_idx == (rd_shown_page or 0) else ''
                                                    if initial_is_ltr:
                                                        text_dir = 'ltr'
                                                        text_align = 'left'
                                                elif initial_sections is not None:
                                                    pg_section = 'recto' if pg_idx == 0 else 'verso'
                                                    section_texts = initial_sections.get(pg_section, [])
                                                    if section_texts:
                                                        display_text = '\n\n'.join(section_texts)
                                                    elif pg_idx == 0 and not initial_sections.get('verso'):
                                                        # No markers, use full content for recto
                                                        display_text = initial_source.get('content', pg_text)
                                                    if initial_is_ltr:
                                                        text_dir = 'ltr'
                                                        text_align = 'left'

                                                if display_text:
                                                    ui.label(display_text).style(
                                                        f'font-size: calc(1.2rem * var(--gs-text-scale, 1)); line-height: 1.9; direction: {text_dir}; text-align: {text_align}; '
                                                        f'font-family: "David", "Frank Ruehl", "Noto Sans Hebrew", serif; white-space: pre-wrap; '
                                                        f'overflow-wrap: break-word; word-break: break-word; '
                                                        f'color: var(--text-primary);'
                                                    )
                                                else:
                                                    ui.label(tr('No text available')).classes('italic text-gray-400')

                    rd_text['draw'] = rd_draw_text
                    rd_draw_text()

                # Inject per-image viewer JS (zoom/rotate/drag)
                ui.run_javascript('''
                    // This script runs with every redraw of the desk, which makes every image
                    // anew, unzoomed, under ids that are used again (rd-viewer-<fragment>-<page>):
                    // the views kept for the old ones go, or the first zoom or drag on a new
                    // image would jump to where an old one had been left.
                    window.rdViewers = {};

                    function rdInitState(viewerId) {
                        if (!window.rdViewers[viewerId]) window.rdViewers[viewerId] = {scale: 1, rotation: 0, x: 0, y: 0, isDragging: false, brightness: 0, contrast: 0, gamma: 1.0, invert: false};
                        return window.rdViewers[viewerId];
                    }

                    function rdApplyFilters(viewerId) {
                        const s = window.rdViewers[viewerId];
                        if (!s) return;
                        const img = document.getElementById(viewerId);
                        if (!img) return;
                        const b = 1 + s.brightness / 100;
                        const c = 1 + s.contrast / 100;
                        const inv = s.invert ? 1 : 0;
                        let f = 'brightness(' + b + ') contrast(' + c + ') invert(' + inv + ')';
                        if (s.gamma !== 1.0) {
                            const filterId = 'gamma-' + viewerId;
                            let svgFilter = document.getElementById(filterId);
                            if (!svgFilter) {
                                const svgNS = 'http://www.w3.org/2000/svg';
                                const svg = document.createElementNS(svgNS, 'svg');
                                svg.style.cssText = 'position:absolute;width:0;height:0';
                                const filter = document.createElementNS(svgNS, 'filter');
                                filter.setAttribute('id', filterId);
                                const ct = document.createElementNS(svgNS, 'feComponentTransfer');
                                ['R','G','B'].forEach(ch => {
                                    const fn = document.createElementNS(svgNS, 'feFunc' + ch);
                                    fn.setAttribute('type', 'gamma');
                                    fn.setAttribute('amplitude', '1');
                                    fn.setAttribute('exponent', '1.0');
                                    ct.appendChild(fn);
                                });
                                filter.appendChild(ct);
                                svg.appendChild(filter);
                                document.body.appendChild(svg);
                                svgFilter = filter;
                            }
                            const exp = 1.0 / s.gamma;
                            svgFilter.querySelectorAll('feFuncR, feFuncG, feFuncB').forEach(fn => fn.setAttribute('exponent', exp));
                            f += ' url(#' + filterId + ')';
                        }
                        img.style.filter = f;
                    }

                    window.rdZoom = function(viewerId, delta) {
                        const state = rdInitState(viewerId);
                        state.scale = Math.max(0.25, Math.min(4, state.scale + delta));
                        const img = document.getElementById(viewerId);
                        if (img) img.style.transform = `translate(${state.x}px, ${state.y}px) rotate(${state.rotation}deg) scale(${state.scale})`;
                        const label = document.getElementById(viewerId + '-zoom-label');
                        if (label) label.textContent = Math.round(state.scale * 100) + '%';
                    };

                    window.rdRotate = function(viewerId, degrees) {
                        const state = rdInitState(viewerId);
                        state.rotation = (state.rotation + degrees + 360) % 360;
                        const img = document.getElementById(viewerId);
                        if (img) img.style.transform = `translate(${state.x}px, ${state.y}px) rotate(${state.rotation}deg) scale(${state.scale})`;
                    };

                    window.rdResetView = function(viewerId) {
                        if (!window.rdViewers[viewerId]) return;
                        const state = window.rdViewers[viewerId];
                        state.scale = 1; state.rotation = 0; state.x = 0; state.y = 0;
                        state.brightness = 0; state.contrast = 0; state.gamma = 1.0; state.invert = false;
                        const img = document.getElementById(viewerId);
                        if (img) { img.style.transform = 'translate(0px, 0px) rotate(0deg) scale(1)'; img.style.filter = ''; }
                        const label = document.getElementById(viewerId + '-zoom-label');
                        if (label) label.textContent = '100%';
                    };

                    window.rdSetBrightness = function(viewerId, val) { rdInitState(viewerId).brightness = val; rdApplyFilters(viewerId); };
                    window.rdSetContrast = function(viewerId, val) { rdInitState(viewerId).contrast = val; rdApplyFilters(viewerId); };
                    window.rdSetGamma = function(viewerId, val) { rdInitState(viewerId).gamma = val; rdApplyFilters(viewerId); };
                    window.rdToggleInvert = function(viewerId) { const s = rdInitState(viewerId); s.invert = !s.invert; rdApplyFilters(viewerId); };
                    window.rdResetAdjustments = function(viewerId) {
                        const s = rdInitState(viewerId);
                        s.brightness = 0; s.contrast = 0; s.gamma = 1.0; s.invert = false;
                        rdApplyFilters(viewerId);
                    };

                    // Initialize drag support for all rd-zoomable images
                    // One pair of window listeners for every image, installed once per page:
                    // the image being dragged is found by its id. (A pair per image, added at
                    // each init and never removed, piled up as the filmstrip view redraws its
                    // image on every thumbnail -- with the replaced <img> kept alive by them.)
                    if (!window.rdDragBound) {
                        window.rdDragBound = true;
                        window.rdDragging = null;
                        window.addEventListener('mousemove', function(e) {
                            const id = window.rdDragging;
                            if (!id) return;
                            const state = window.rdViewers[id];
                            const img = document.getElementById(id);
                            if (!state || !img) { window.rdDragging = null; return; }
                            state.x = e.clientX - state.startX;
                            state.y = e.clientY - state.startY;
                            img.style.transform = `translate(${state.x}px, ${state.y}px) rotate(${state.rotation}deg) scale(${state.scale})`;
                        });
                        window.addEventListener('mouseup', function() {
                            const id = window.rdDragging;
                            if (!id) return;
                            window.rdDragging = null;
                            const state = window.rdViewers[id];
                            if (state) state.isDragging = false;
                            const img = document.getElementById(id);
                            if (img) img.style.cursor = 'grab';
                        });
                    }

                    window.rdInitDrag = function(viewerId) {
                        const img = document.getElementById(viewerId);
                        if (!img || img.dataset.rdDragInit) return;
                        img.dataset.rdDragInit = 'true';
                        rdInitState(viewerId);
                        img.style.cursor = 'grab';
                        img.ondragstart = (e) => e.preventDefault();

                        img.onmousedown = function(e) {
                            if (e.button !== 0) return;
                            e.preventDefault();
                            const state = rdInitState(viewerId);
                            state.isDragging = true;
                            state.startX = e.clientX - state.x;
                            state.startY = e.clientY - state.y;
                            window.rdDragging = viewerId;
                            img.style.cursor = 'grabbing';
                        };

                        img.onwheel = function(e) {
                            e.preventDefault();
                            const delta = e.deltaY > 0 ? -0.25 : 0.25;
                            window.rdZoom(viewerId, delta);
                        };
                    };

                    // Init drag for all existing rd-zoomable images
                    setTimeout(function() {
                        document.querySelectorAll('.rd-zoomable').forEach(function(img) {
                            if (img.id) window.rdInitDrag(img.id);
                        });
                    }, 300);
                ''')

                # The image and text panes scroll in step, each on its own -- never the page
                # (web/static/reading_desk_place.js).
                ui.run_javascript(f'window.rdSyncPanes && window.rdSyncPanes({len(state.reading_desk_entries)});')

            else:
                # Single page view
                # Extract FL ID and check if we have an image
                fl_id = page.fl_id
                if not fl_id and page.image_url:
                    match = re.search(r'FL(\d+)', page.image_url)
                    if match:
                        fl_id = match.group(1)

                # Prepare image URLs
                img_url = None
                fallback_url = None
                has_image = False

                fl_digits = str(fl_id or '').removeprefix('FL')

                # Use pre-computed is_oxford from BrowsePage (computed in services.py)
                # Also check shelfmark pattern as fallback
                is_oxford = page.is_oxford
                if not is_oxford:
                    is_oxford = is_oxford_manuscript(page.shelfmark, page.library_code)


                # Phase 117 Plan 03: image-URL resolution delegated to the shared helper
                # (web/components/image_resolution.py) so anchor pane + Compare can reuse it.
                # The _has_*_images flags and active_source auto-default logic live in
                # resolve_image_url; browse reads them back from the returned dict.
                _img_result = resolve_image_url(
                    sys_id=page.sys_id,
                    p_num=page.p_num,
                    fl_id=fl_digits,
                    catalogue_folios=page.folio_images if page.metadata_only else None,
                    is_oxford=is_oxford,
                    shelfmark=page.shelfmark,
                    oxford_image_url=page.bodleian_links.get('current', ''),
                    volume_suffix=page.volume_suffix,
                    cambridge_images=page.cambridge_images,
                    external_provider=page.external_provider,
                    cambridge_alignment=page.cambridge_alignment,
                    volumes=page.volumes,
                    total_pages=page.total_pages,
                    active_source=state.active_source,
                    source_user_override=state.source_user_override,
                )
                img_url = _img_result['img_url']
                fl_digits = _img_result.get('katz_fl_id') or fl_digits
                has_image = _img_result['has_image']
                state.active_source = _img_result['active_source']
                fallback_url = None

                # page_idx still needed below for NLI viewer deep-link JS
                page_idx = max(0, page.p_num - 1)

                # Reconstruct the external-source flags needed for the source-chip UI
                # (these were formerly computed inline above; now derived from page fields
                # after active_source has been set by resolve_image_url).
                _has_ext_images = bool(page.cambridge_images)
                _has_cambridge_images = _has_ext_images and not is_oxford and (page.external_provider or '') not in ('manchester', 'jts', 'katz')
                _has_manchester_images = _has_ext_images and page.external_provider == 'manchester'
                _has_jts_images = _has_ext_images and page.external_provider == 'jts'
                _has_katz_image = _img_result['has_katz_image']
                _has_oxford_images = _img_result['has_oxford_image']

                # Header bar with folio info, navigation, controls
                # Determine effective image count and folio data
                _src_info = page.image_source_info or {}
                _folio_images = page.folio_images or []
                _effective_count = _src_info.get('image_count', 0) or page.total_pages
                _is_single_page = _effective_count <= 1 and page.total_pages <= 1
                # Phase 85 D-06: synthetic sys_ids have no NLI Alma record —
                # _has_nli forced False so the NLI source chip + viewer deep-link
                # button never render. Cambridge / Manchester / JTS chips still
                # appear when their respective images are available.
                _has_nli = (not is_synthetic_sys_id(page.sys_id)) and (_src_info.get('nli_fgp', False) or _has_katz_image)
                _has_cambridge = _src_info.get('cambridge', False) or page.is_cambridge
                _has_manchester = _src_info.get('manchester', False)
                _has_jts = _src_info.get('jts', False)

                # Source switching setup -- any external source with NLI enables toggling
                _any_ext_images = _has_cambridge_images or _has_manchester_images or _has_jts_images or _has_oxford_images or _has_katz_image
                _both_sources = _has_nli and _any_ext_images
                _is_nli_active = state.active_source == 'nli' or not _any_ext_images
                _is_cambridge_active = state.active_source == 'cambridge' and _has_cambridge_images
                _is_manchester_active = state.active_source == 'manchester' and _has_manchester_images
                _is_jts_active = state.active_source == 'jts' and _has_jts_images
                _is_katz_active = state.active_source == 'katz' and _has_katz_image
                # A library's image (Katz's, and Cambridge's, JTS's, Manchester's: their credit is the library
                # alone) that the browser replaces with NLI's on error takes NLI's credit with it (Codex on #116).
                _fallback_attrs = ('data-credit-fallback="nli"'
                                   if _is_katz_active or _img_result.get('active_source') in ('cambridge', 'jts', 'manchester')
                                   else '')
                if (_is_katz_active or is_oxford) and fl_digits.isascii() and fl_digits.isdigit():
                    _fallback_attrs += f' data-nli-fl="{fl_digits}"'
                _is_oxford_active = state.active_source == 'oxford' and _has_oxford_images

                async def _switch_source(source):
                    """Show another library's image of this page. Only the image changes:
                    the page and its enrichment are already here, so it is drawn again
                    from them. It used to reload both (load_page): the page dimmed, then
                    every enrichment source was asked again and the whole page rebuilt a
                    second time, seconds later (2026-11-11)."""
                    state.active_source = source
                    state.source_user_override = True
                    if state.current_page is not None and not state.is_loading:
                        state.zoom_level = 1.0
                        update_content()
                        _run_page_javascript(
                            'if(window.manuscriptViewer) { window.manuscriptViewer.resetAdjustments();'
                            ' window.manuscriptViewer.fit(); }')
                    else:  # no page yet: load it, in the chosen source
                        await load_page(direction=0)

                async def switch_to_nli():
                    await _switch_source('nli')

                async def switch_to_cambridge():
                    await _switch_source('cambridge')

                async def switch_to_manchester():
                    await _switch_source('manchester')

                async def switch_to_jts():
                    await _switch_source('jts')

                async def switch_to_katz():
                    await _switch_source('katz')

                async def switch_to_oxford():
                    await _switch_source('oxford')

                # NLI viewer deep link handler
                # (opened in the browser, not by a round trip: _open_in_new_tab)
                if _has_nli:
                    open_nli_viewer = _nli_viewer_open_js(page.sys_id, page_idx)

                # `print-hide`: source chips, external links and page controls
                # are navigation, not content. The folio label they sit beside
                # is reproduced by the print-only masthead instead.
                with ui.card().classes('w-full mb-2 print-hide browse-controls-card').style('background: var(--bg-tertiary);'):
                    with ui.row().classes('w-full items-center flex-wrap gap-2 px-3 py-2'):
                        # -- Left group: folio label, page count, version badge, source chips --
                        with ui.row().classes('items-center gap-2'):
                            # Folio/Page label
                            if page.folio_label:
                                ui.label(f"{tr('Folio')} {page.folio_label}").classes('text-sm font-bold')
                            else:
                                folio = extract_folio_number(page.full_header)
                                if folio:
                                    ui.label(f"{tr('Folio')} {folio}").classes('text-sm font-bold')
                                else:
                                    ui.label(f"{tr('Page')} {page.p_num}").classes('text-sm font-bold')

                            # (The "V0.8" badge that stood here is gone (owner, 2026-11-23): it named the
                            # automatic transcription's model even while an edition was on screen; the
                            # version chooser at the head of the text names what is shown.)

                            # Source chips with matching external link icon colors
                            if _has_nli:
                                nli_style = (
                                    'background: #4caf50; color: white; border: 1.5px solid #4caf50; border-radius: 12px; min-height: 22px; font-weight: 600;'
                                    if _is_nli_active else
                                    'border: 1.5px solid #4caf50; border-radius: 12px; min-height: 22px; color: #4caf50; font-weight: 600;'
                                )
                                if _both_sources:
                                    _source_chip(
                                        'NLI', switch_to_nli, nli_style,
                                        tr('View NLI images') if not _is_nli_active else tr('Viewing NLI images'),
                                        opens_external=False,
                                    )
                                    _source_external_button(open_nli_viewer, '#4caf50', tr('Open in NLI KTIV'))
                                else:
                                    _source_chip('NLI', open_nli_viewer, nli_style, tr('Open in NLI KTIV'), opens_external=True)

                            if _has_cambridge:
                                # Only the item the record's Cambridge decision named
                                # (browse_enrichment): a URL built from the shelfmark is
                                # a guess, and CUDL answers most guesses "Page Not Found".
                                cudl_url = page.external_url or ''
                                if cudl_url:
                                    cudl_style = (
                                        'background: #2196f3; color: white; border: 1.5px solid #2196f3; border-radius: 12px; min-height: 22px; font-weight: 600;'
                                        if _is_cambridge_active else
                                        'border: 1.5px solid #2196f3; border-radius: 12px; min-height: 22px; color: #2196f3; font-weight: 600;'
                                    )
                                    _open_cudl = cudl_url  # a link: opens in the browser (_open_in_new_tab)
                                    if _both_sources:
                                        _source_chip(
                                            'Cambridge', switch_to_cambridge, cudl_style,
                                            tr('View Cambridge images') if not _is_cambridge_active else tr('Viewing Cambridge images'),
                                            opens_external=False,
                                        )
                                        _source_external_button(_open_cudl, '#2196f3', tr('Open in Cambridge Digital Library'))
                                    else:
                                        _source_chip('Cambridge', _open_cudl, cudl_style, tr('Open in Cambridge Digital Library'), opens_external=True)

                            if _has_manchester:
                                manchester_color = '#e91e63'
                                man_style = (
                                    f'background: {manchester_color}; color: white; border: 1.5px solid {manchester_color}; border-radius: 12px; min-height: 22px; font-weight: 600;'
                                    if _is_manchester_active else
                                    f'border: 1.5px solid {manchester_color}; border-radius: 12px; min-height: 22px; color: {manchester_color}; font-weight: 600;'
                                )
                                if _has_nli and _has_manchester_images:
                                    _source_chip(
                                        'Manchester', switch_to_manchester, man_style,
                                        tr('View Manchester images') if not _is_manchester_active else tr('Viewing Manchester images'),
                                        opens_external=False,
                                    )
                                # External link to LUNA detail page
                                lib_viewer = page.library_viewer_url or {}
                                luna_url = lib_viewer.get('url', '')
                                if luna_url:
                                    _open_luna = luna_url  # a link: opens in the browser (_open_in_new_tab)
                                    if not (_has_nli and _has_manchester_images):
                                        _source_chip('Manchester', _open_luna, man_style, tr('Open in Manchester LUNA'), opens_external=True)
                                    else:
                                        _source_external_button(_open_luna, manchester_color, tr('Open in Manchester LUNA'))

                            if _has_jts:
                                jts_color = '#ff9800'
                                jts_style = (
                                    f'background: {jts_color}; color: white; border: 1.5px solid {jts_color}; border-radius: 12px; min-height: 22px; font-weight: 600;'
                                    if _is_jts_active else
                                    f'border: 1.5px solid {jts_color}; border-radius: 12px; min-height: 22px; color: {jts_color}; font-weight: 600;'
                                )
                                if _has_nli and _has_jts_images:
                                    _source_chip(
                                        'JTS', switch_to_jts, jts_style,
                                        tr('View JTS images') if not _is_jts_active else tr('Viewing JTS images'),
                                        opens_external=False,
                                    )
                                # External link to DPUL catalog page
                                lib_viewer_jts = page.library_viewer_url or {}
                                dpul_url = lib_viewer_jts.get('url', '')
                                if dpul_url:
                                    _open_dpul = dpul_url  # a link: opens in the browser (_open_in_new_tab)
                                    if not (_has_nli and _has_jts_images):
                                        _source_chip('JTS', _open_dpul, jts_style, tr('Open in Princeton Digital Library'), opens_external=True)
                                    else:
                                        _source_external_button(_open_dpul, jts_color, tr('Open in Princeton Digital Library'))

                            if page.katz_component_links:
                                ui.label(tr('Katz Center')).classes('text-xs font-semibold')
                                for component in page.katz_component_links:
                                    _external_link(component['label'], component['url'])

                            if page.library_code == 'Katz' and (page.library_viewer_url or {}).get('label') == 'Katz Center':
                                katz_url = page.library_viewer_url['url']
                                katz_color = '#176b7b'
                                katz_style = (f'border: 1.5px solid {katz_color}; border-radius: 12px; min-height: 22px; '
                                              + (f'background: {katz_color}; color: white;' if _is_katz_active else f'color: {katz_color};'))
                                if _has_katz_image and _has_nli:
                                    _source_chip(tr('Katz Center'), switch_to_katz, katz_style,
                                                 tr('Viewing Katz Center images') if _is_katz_active else tr('View Katz Center images'),
                                                 opens_external=False)
                                    _source_external_button(katz_url, katz_color, tr('Open in Penn Libraries'))
                                else:
                                    _source_chip(tr('Katz Center'), katz_url, katz_style, tr('Open in Penn Libraries'), opens_external=True)

                            if page.is_oxford:
                                oxford_color = '#8e44ad'
                                ox_style = (
                                    f'background: {oxford_color}; color: white; border: 1.5px solid {oxford_color}; border-radius: 12px; min-height: 22px; font-weight: 600;'
                                    if _is_oxford_active else
                                    f'border: 1.5px solid {oxford_color}; border-radius: 12px; min-height: 22px; color: {oxford_color}; font-weight: 600;'
                                )
                                if _has_nli and _has_oxford_images:
                                    _source_chip(
                                        'Oxford', switch_to_oxford, ox_style,
                                        tr('View Oxford images') if not _is_oxford_active else tr('Viewing Oxford images'),
                                        opens_external=False,
                                    )
                                # External link to Bodleian detail page
                                if page.external_url:
                                    _open_bodleian = page.external_url  # a link (_open_in_new_tab)
                                    if not (_has_nli and _has_oxford_images):
                                        _source_chip('Oxford', _open_bodleian, ox_style, tr('Open in Bodleian Libraries'), opens_external=True)
                                    else:
                                        _source_external_button(_open_bodleian, oxford_color, tr('Open in Bodleian Libraries'))

                            # === Bibliography & Catalog Buttons (inline, deferred) ===
                            bib_catalog_el = ui.element('span').classes('inline-flex items-center gap-1')
                            enrichment_refs['bib_catalog_container'] = bib_catalog_el
                            if state.enrichment_loaded:
                                populate_bib_catalog_buttons(bib_catalog_el, state, page)

                        # Spacer
                        ui.element('div').classes('flex-grow')

                        # -- Volume selector for multi-IE manuscripts --
                        if page.volume_count > 1 and page.volumes:
                            _vol_options = {}
                            for _v in page.volumes:
                                _vp = _v.get('transcription_pages') or _v['page_count']
                                _label = f"{tr('Volume')} {_v['suffix']} ({_vp} {tr('Pages').lower()})"
                                _vol_options[_v['ie_id']] = _label
                            _vol_current = page.volume_ie or page.volumes[0]['ie_id']

                            async def _handle_volume_change(e):
                                new_ie = e.value
                                if new_ie and new_ie != state.volume_ie:
                                    state.volume_ie = new_ie
                                    await load_page(p_num=1)

                            ui.select(
                                options=_vol_options,
                                value=_vol_current,
                                on_change=_handle_volume_change,
                            ).classes('w-48').props('dense outlined color=orange').tooltip(
                                tr('This manuscript has multiple volumes (IEs)')
                            )

                        # -- Right group: navigation, full manuscript, star --
                        with ui.row().classes('items-center gap-1'):
                            prev_disabled = _is_single_page or page.current_idx <= 1
                            ui.button(
                                icon='chevron_right' if is_rtl() else 'chevron_left',
                                on_click=lambda: load_page(direction=-1)
                            ).props(f'flat round dense size=sm {"disabled" if prev_disabled else ""} data-action="prev" data-ux="browse_page" aria-label="{tr("Previous Page")}"').classes(
                                'text-green-700' if not prev_disabled else 'text-gray-300'
                            ).tooltip(f'{tr("Previous Page")} ({"→" if is_rtl() else "←"})')

                            # Only use folio-label dropdown when crossref image count
                            # matches the page count from the search index.  When they
                            # differ the labels would be misleading (e.g. crossref starts
                            # at leaf 4 while pages start at 1).
                            _folio_count_matches = (
                                _folio_images
                                and len(_folio_images) > 1
                                and len(_folio_images) == page.total_pages
                            )
                            if _folio_count_matches:
                                folio_options = {
                                    str(i + 1): img.get('folio_label', str(i + 1))
                                    for i, img in enumerate(_folio_images)
                                }

                                async def handle_folio_select(e):
                                    try:
                                        val = int(e.value) if e.value is not None else 1
                                    except (ValueError, TypeError):
                                        return
                                    await go_to_page(val)

                                # Clamp p_num to valid folio range to prevent ValueError
                                _folio_val = str(min(page.p_num, len(_folio_images)))
                                ui.select(
                                    options=folio_options,
                                    value=_folio_val,
                                    on_change=handle_folio_select
                                ).classes('w-20').props('dense outlined')
                            elif page.total_pages:
                                # The page by its number, from a list (owner, 2026-11-23): the box and its
                                # Go button folded on a phone to "1 ← 7 /", an arrow read as forward.
                                async def handle_page_pick(e):
                                    try:
                                        val = int(e.value)
                                    except (ValueError, TypeError):
                                        return
                                    if val != page.p_num:
                                        await go_to_page(val)

                                ui.select(
                                    options={n: str(n) for n in range(1, page.total_pages + 1)},
                                    value=min(max(page.p_num, 1), page.total_pages),
                                    on_change=handle_page_pick,
                                ).classes('browse-page-select').props(
                                    f'dense outlined options-dense aria-label="{tr("Page")}" data-ux=browse_page')
                            else:
                                # The number of pages not known (yet): the box, Enter goes there.
                                page_input = ui.number(
                                    value=page.p_num, min=1
                                ).classes('w-24').props(f'dense outlined aria-label="{tr("Page")}"')

                                async def handle_go_click():
                                    try:
                                        val = int(page_input.value) if page_input.value is not None else 1
                                    except (ValueError, TypeError):
                                        val = 1
                                    await go_to_page(val)

                                page_input.on('keydown.enter', handle_go_click)

                            if page.total_pages:  # 0: not known (yet) -- never "/ 0"
                                ui.label(f"/ {page.total_pages}").classes('text-xs').style('color: var(--text-secondary);')

                            next_disabled = _is_single_page or page.current_idx >= page.total_pages
                            ui.button(
                                icon='chevron_left' if is_rtl() else 'chevron_right',
                                on_click=lambda: load_page(direction=1)
                            ).props(f'flat round dense size=sm {"disabled" if next_disabled else ""} data-action="next" data-ux="browse_page" aria-label="{tr("Next Page")}"').classes(
                                'text-green-700' if not next_disabled else 'text-gray-300'
                            ).tooltip(f'{tr("Next Page")} ({"←" if is_rtl() else "→"})')

                            # Its words at every width (owner, 2026-11-23): its icon alone said nothing on
                            # a phone. A phone drops the icon instead (browse-icon-wide).
                            _view_all_label = tr('One page') if state.view_all else tr('All pages')
                            # with the phone's ⋮ (put in below): it never takes a line alone (owner, 2026-11-23)
                            _tools_tail = ui.row().classes('items-center no-wrap browse-tools-tail').style('gap: 4px;')
                            with _tools_tail:
                                ui.button(
                                    _view_all_label,
                                    icon='view_agenda' if not state.view_all else 'view_day',
                                    on_click=toggle_view_all
                                ).props(f'flat dense no-caps color=green size=sm aria-label="{_view_all_label}"').classes(
                                    'browse-icon-wide browse-view-all').tooltip(
                                    tr('Hide Full Manuscript') if state.view_all else tr('Show Full Manuscript'))

                            # Print / Save as PDF -- ON THE ALWAYS-VISIBLE TOOLBAR.
                            #
                            # It was first put beside "Export Word" in the
                            # Export group, which lives inside the metadata
                            # panel -- and that panel is COLLAPSED by default
                            # (`show_metadata` starts False), so the reader had
                            # to click "Show Metadata" before the button existed
                            # at all. The owner reported it as missing, which it
                            # effectively was.
                            #
                            # Worth recording how that shipped: printing was
                            # verified by driving `window.print()` directly to a
                            # real PDF, which proves the STYLESHEET and bypasses
                            # the button entirely. A working feature behind an
                            # unreachable control is not a working feature.
                            #
                            # Icon-only with a tooltip, matching the star and
                            # image buttons either side of it. `print-hide` so
                            # the control never prints itself.
                            async def _print_all_pages():
                                """Print every folio of this manuscript.

                                Two steps, and they cannot be collapsed into
                                one: Full Manuscript View is a SEPARATE render
                                branch, so the all-pages text does not exist in
                                the DOM until `toggle_view_all` has run -- and
                                that call rebuilds the content tree, destroying
                                this very menu item. So the intent is parked on
                                `print_pending` and the print is fired by the
                                FMV branch once it has rendered.

                                Already in that view: print straight away.
                                """
                                if state.view_all:
                                    ui.run_javascript('window.print()')
                                    return
                                print_pending['value'] = True
                                await toggle_view_all()
                                # `toggle_view_all` swallows a failed fetch and
                                # leaves `view_all` false. Without this the
                                # intent SURVIVED, and the next time the reader
                                # opened Full Manuscript View -- deliberately,
                                # much later -- the render branch consumed the
                                # stale flag and threw up a print dialog nobody
                                # had asked for.
                                if not state.view_all:
                                    print_pending['value'] = False

                            # A phone: this toolbar's buttons from here on are in its ⋮ (owner,
                            # 2026-11-23), each entry clicking the hidden button (data-tool) or doing
                            # the same itself; on a wider screen there is room for them all.
                            # The page's print, its edit and its comment are on the text's version line when the
                            # page has one (owner, 2026-11-23); here, the print alone, for a page without.
                            _tools_by_text = page_has_reading_view(page)
                            # The text's line is drawn in view mode only: while the page is edited its print
                            # stays here, every page's print with it (Codex on #115).
                            _print_on_toolbar = not _tools_by_text or state.edit_mode or state.edit_loading
                            _all_label = tr('Print all manuscript pages')
                            if page.total_pages and page.total_pages > 1:
                                _all_label = f'{_all_label} ({page.total_pages})'

                            def _print_button(classes: str = '') -> None:
                                """Print, a menu on the button itself (owner's choice, 2026-09-04): this page's image
                                and text, its image, its text (owner, 2026-11-23: "this page" printed both, and
                                "all pages" their text alone); every page's text."""
                                with ui.button(icon='print').props(
                                    f'flat round dense aria-label="{tr("Print / Save as PDF")}" data-testid="browse-print"'
                                ).classes(f'print-hide {classes}'.strip()).tooltip(tr('Print / Save as PDF')):
                                    with ui.menu().props('auto-close'):
                                        # DISABLED in Full Manuscript View and in edit mode, for two different
                                        # reasons. In FMV the DOM holds every folio, so "this page" printed the
                                        # entire manuscript -- indistinguishable from the last entry, and a large
                                        # job nobody asked for. In edit mode the masthead, the source credit and
                                        # the rendered transcription are built by the VIEW branch only, so what
                                        # printed was the editor: unsaved draft text with no shelfmark and no
                                        # credit on the sheet. The image alone only where the page shows one; the
                                        # text alone only where it has one to read (not a catalogue-only record,
                                        # whose sheet would be "No text available": Codex on #115).
                                        _no_single = state.view_all or state.edit_mode or state.edit_loading
                                        for _label, _part, _off in ((tr('Print this page image and text'), '', False),
                                                                    (tr('Print this page image'), 'image', not has_image),
                                                                    (tr('Print this page text'), 'text', not _tools_by_text)):
                                            _entry = _menu_entry(_label, 'print', js=_print_js(_part))
                                            if _no_single or _off:
                                                _entry.props('disable')
                                            if _no_single:
                                                _entry.tooltip(tr('Leave Full Manuscript View or '
                                                                  'finish editing to print one page'))
                                        _menu_entry(_all_label, 'print', on_click=_print_all_pages)

                            if _print_on_toolbar:
                                _print_button('text-green-700 browse-wide-only')

                            # Add page to list (star button)
                            from web.state import state as app_state
                            from web.components import get_star_icon
                            page_star_icon = get_star_icon(app_state.lists_mgr, state.sys_id)
                            ui.button(
                                icon=page_star_icon,
                                on_click=add_page_to_list
                            ).props(f'flat round dense aria-label="{tr("Add to List")}"').classes(
                                'text-green-700 browse-wide-only').tooltip(tr('In List') if page_star_icon == 'star' else tr('Add to List'))

                            # Image toggle button - placeholder, will be connected later
                            image_toggle_btn = None
                            if has_image:
                                image_toggle_btn = ui.button(
                                    icon='image'
                                ).props(f'flat dense aria-label="{tr("Toggle Image")}" data-tool="image"').classes(
                                    'text-green-700 browse-wide-only').tooltip(tr('Toggle Image'))

                            # Edit, Comment, Notes, and Joins buttons -- also on a page without an
                            # automatic transcription (its text is then empty; owner, 2026-10-27)
                            if page_has_reading_view(page):
                                from web.components import create_comment_button, create_version_selector, create_notes_button, create_joins_button

                                # Refresh callback to reload page after edits/comments
                                async def refresh_page():
                                    await load_page(direction=0)

                                # Navigation callback for joins
                                async def navigate_to_shelfmark(target_shelfmark: str):
                                    state.shelfmark_query = target_shelfmark
                                    await search_shelfmark()

                                # Custom Edit Button
                                # Phase 85 SYNTH-06 / D-10 — corrections-write deferred for
                                # synthetic rows (page_number semantics undefined for
                                # image-less FJMS-only inventories). UI hide is
                                # defense-in-depth; backend reject at corrections_client.py
                                # + supabase_corrections_client.py is the load-bearing gate.
                                with ui.element('span').classes('inline-flex browse-wide-only').props('data-tool="notes"'):
                                    create_notes_button(
                                        document_id=page.sys_id,
                                        page_number=page.p_num,
                                        shelfmark=page.shelfmark or page.sys_id,
                                        ie_id=state.volume_ie
                                    )

                                # Joins button placeholder (populated by enrichment Phase B). A phone shows
                                # it only once its count says the manuscript has joins (it is then ringed).
                                if page.shelfmark:
                                    joins_el = ui.element('span').classes('browse-joins-slot').props('data-tool="joins"')
                                    enrichment_refs['joins_container'] = joins_el
                                    enrichment_refs['navigate_to_shelfmark'] = navigate_to_shelfmark
                                    if state.enrichment_loaded:
                                        pgpid_for_joins = state.pgp_metadata.get('pgpid') if state.pgp_metadata else None
                                        # FND-05 (D-19): build Lab deep link; append volume_ie for multi-IE
                                        _joins_lab_url = f'/joins-lab?sys_id={page.sys_id}'
                                        if page.volume_ie:
                                            _joins_lab_url += f'&volume_ie={page.volume_ie}'
                                        with joins_el:
                                            create_joins_button(
                                                shelfmark=page.shelfmark,
                                                document_id=page.sys_id,
                                                pgpid=pgpid_for_joins,
                                                on_navigate=navigate_to_shelfmark,
                                                on_view_all=enter_joined_view,
                                                find_joins_url=_joins_lab_url,
                                            )

                            # Computed-identifications entry control placeholder
                            # (Phase 136, plan 136-17, PANEL-01) -- the FIFTH
                            # enrichment placeholder, beside Joins in this same
                            # second toolbar row, filled by
                            # update_enrichment_sections() once Phase B
                            # completes. Created ONLY when the discovery flag is
                            # on, so a flag-off browse page is byte-for-byte
                            # what it was before this plan.
                            if discovery_panel_enabled():
                                discovery_entry_el = ui.element('span').classes('browse-discovery-slot')
                                enrichment_refs['discovery_entry_container'] = discovery_entry_el

                            # "Add to View" button -- start or extend reading desk with current manuscript
                            ui.button(
                                icon='library_add',
                                on_click=add_to_reading_desk
                            ).props(f'flat dense aria-label="{tr("Add to Reading Desk")}"').classes(
                                'text-green-700 browse-wide-only'
                            ).tooltip(tr('Add to Reading Desk'))

                            # Add to Puzzle, beside Print and the others (owner, 2026-11-23)
                            if WEB_PUZZLE_ENABLED:
                                ui.button(icon='extension', on_click=add_to_puzzle).props(
                                    f'flat dense aria-label="{tr("Add to Puzzle")}"').classes(
                                    'text-green-700 browse-wide-only').tooltip(tr('Add to Puzzle'))

                            # The phone's ⋮ for the buttons above (owner, 2026-11-23), beside All pages.
                            with _tools_tail, ui.button(icon='more_vert').props(
                                f'flat round dense aria-label="{tr("More actions")}" data-testid="browse-tools-more"'
                            ).classes('text-green-700 print-hide browse-phone-only').tooltip(tr('More actions')):
                                with ui.menu().classes('browse-more-menu'):
                                    if _print_on_toolbar:   # else by the text, with its edit and comment
                                        # the wide menu's entries that apply: image and text, the image alone
                                        # where there is one, the text alone where there is one (Codex on #115)
                                        _phone_prints = [(tr('Print this page image and text'), '')]
                                        if has_image:
                                            _phone_prints.append((tr('Print this page image'), 'image'))
                                        if _tools_by_text:
                                            _phone_prints.append((tr('Print this page text'), 'text'))
                                        for _label, _part in _phone_prints:
                                            _print_one = _menu_entry(_label, 'print', js=_print_js(_part))
                                            if state.view_all or state.edit_mode or state.edit_loading:
                                                _print_one.props('disable')
                                        _menu_entry(_all_label, 'print', on_click=_print_all_pages)
                                    _menu_entry(tr('In List') if page_star_icon == 'star' else tr('Add to List'),
                                                page_star_icon, on_click=add_page_to_list)
                                    if image_toggle_btn is not None:
                                        _menu_entry(tr('Toggle Image'), 'image', js=_click_tool_js('image'))
                                    if page_has_reading_view(page):
                                        _menu_entry(tr("View Comments"), "forum", js=_click_tool_js("notes"))
                                        if page.shelfmark:
                                            _menu_entry(tr('Joined Fragments'), 'link', js=_click_tool_js('joins'))
                                    _menu_entry(tr('Add to Reading Desk'), 'library_add', on_click=add_to_reading_desk)
                                    if WEB_PUZZLE_ENABLED:
                                        _menu_entry(tr('Add to Puzzle'), 'extension', on_click=add_to_puzzle)

                # === SIDE-BY-SIDE LAYOUT: Image (left) + Text (right) ===
                # State for image panel visibility
                show_image_panel = {'value': has_image}  # Start visible if image available
                image_panel_ref = {'container': None}

                def toggle_image_panel():
                    show_image_panel['value'] = not show_image_panel['value']
                    if image_panel_ref['container']:
                        if show_image_panel['value']:
                            image_panel_ref['container'].style('display: block;')
                        else:
                            image_panel_ref['container'].style('display: none;')

                # Connect toggle button click handler
                if image_toggle_btn:
                    image_toggle_btn.on('click', toggle_image_panel)

                # Discovery connections panel body (Phase 136, plan 136-17).
                #
                # FULL WIDTH, DIRECTLY BELOW THE TOOLBAR that carries its entry
                # button (owner, 2026-08-07). It sat beneath the two viewer panes
                # until then, which put it a 60vh scroll away from the control
                # that opens it: the reader clicked, nothing visibly happened,
                # and the panel they had asked for was off-screen. Adjacency to
                # its own control is the whole point of the placement.
                #
                # Still full width and still OUTSIDE `viewer-panels`, for the
                # reason the old comment gave: at `flex: 0 0 50%` x 60vh neither
                # pane has room for it. Above the panes rather than inside one.
                #
                # Empty until the enrichment phase fills it; hidden until the
                # reader opens the entry control.
                if discovery_panel_enabled():
                    discovery_panel_el = ui.element('div').classes('w-full').style('display: none;')
                    enrichment_refs['discovery_panel_container'] = discovery_panel_el

                    # REFILL, exactly as the four sibling placeholders do above
                    # (`state.enrichment_loaded` guards Joins, the version
                    # selector, bibliography and catalog).
                    #
                    # `update_content()` CLEARS `content_container` and rebuilds
                    # every placeholder inside it as empty. The other four are
                    # re-populated inline on that same pass; the discovery pair
                    # was not, so any later `update_content()` -- Show Metadata,
                    # the line-number toggle, entering edit mode, a comment
                    # refresh -- left both the toolbar control and the panel body
                    # as empty divs. The panel had not failed and the reader had
                    # not closed it: it was silently unbuilt, with no way back
                    # short of a page reload (owner report, 2026-08-07).
                    #
                    # Placed HERE, after BOTH placeholders exist, because the
                    # refill fills both -- the entry control is created further
                    # up, in the toolbar. Order is load-bearing and pinned by
                    # `test_update_content_refills_the_discovery_placeholders_it_rebuilds`.
                    # No `enrichment_loaded` check: the function returns on a
                    # `None` bundle, and that single self-guard is the authority
                    # -- a second gate here could only drift from it.
                    update_discovery_panel_section(state, refs)

                # The dictionary popover (plan §6.2). ONE element per content
                # build, fixed-positioned by the click script beside the word
                # (a sheet at the foot of a phone), so where it sits in the
                # tree does not matter; here, beside the other full-width
                # placeholders, so `update_content()` rebuilds it with them
                # and a lookup in flight for a page the reader has left finds
                # a deleted element and stops. The script dispatches
                # `blau-lookup` / `blau-close` on it; the page answers from
                # the service off the loop and the renderer draws the answer.
                # The reader's language is captured now: the handler runs
                # outside any render, where the process global may be another
                # visitor's (the same capture the deferred joins render makes).
                if dict_on:
                    blau_popover = dictionaries.popover()

                # Main container with flex row
                with ui.element('div').classes('viewer-panels').style(
                    'display: flex; flex-direction: row; gap: 16px; min-height: 60vh; width: 100%;'
                ):

                    # === LEFT PANEL: Image (only if available) ===
                    if not has_image:
                        state.image_fullscreen = False  # nothing to show full screen
                    if has_image:
                        image_panel_ref['container'] = ui.card().classes('browse-image-card').style(
                            'flex: 0 0 50%; min-height: 60vh; display: block;'
                        )
                        if state.image_fullscreen:
                            image_panel_ref['container'].classes(add='fullscreen-mode')
                        image_card['el'] = image_panel_ref['container']
                        with image_panel_ref['container']:
                            # Image header with zoom controls
                            with ui.row().classes('w-full items-center justify-between p-3 print-hide browse-image-head').style(
                                'background: #1a1a1a; border-radius: 8px 8px 0 0;'
                            ):
                                ui.label(tr('Manuscript Image')).classes('text-white font-semibold browse-image-title')
                                _ox_direct_link = page.bodleian_links.get('current', '')
                                render_bodleian_links(page.bodleian_links)
                                with ui.row().classes('gap-1 browse-image-tools') as _image_tools_row:
                                    ui.button(icon='remove').props(f'flat round size=sm text-color=white aria-label="{tr("Zoom out")}" data-action="zoom-out"').on('click', js_handler=ZOOM_OUT_JS).tooltip(f'{tr("Zoom out")} (−)')
                                    ui.label(f'{zoom_percent(state.zoom_level)}%').classes('zoom-level-label text-white text-sm px-2')
                                    ui.button(icon='add').props(f'flat round size=sm text-color=white aria-label="{tr("Zoom in")}" data-action="zoom-in"').on('click', js_handler=ZOOM_IN_JS).tooltip(f'{tr("Zoom in")} (+)')
                                    ui.separator().props('vertical').classes('mx-1 h-4 bg-gray-600')
                                    ui.button(icon='rotate_left', on_click=rotate_left).props(f'flat round size=sm text-color=white aria-label="{tr("Rotate Left")}"').tooltip(tr('Rotate Left'))
                                    ui.button(icon='rotate_right', on_click=rotate_right).props(f'flat round size=sm text-color=white aria-label="{tr("Rotate Right")}"').tooltip(tr('Rotate Right'))
                                    ui.separator().props('vertical').classes('mx-1 h-4 bg-gray-600')
                                    ui.button(icon='restart_alt').props(f'flat round size=sm text-color=white aria-label="{tr("Reset View")}" data-action="zoom-reset"').on('click', zoom_reset, [], js_handler=ZOOM_RESET_JS).tooltip(f'{tr("Reset View")} (0)')
                                    ui.separator().props('vertical').classes('mx-1 h-4 bg-gray-600')
                                    ui.button(icon='fullscreen', on_click=toggle_image_fullscreen).props(f'flat round size=sm text-color=white aria-label="{tr("Fullscreen Image")}" data-action="fullscreen"').tooltip(f'{tr("Fullscreen Image")} (F)')

                            # Image adjustment controls row
                            with ui.row().classes('w-full items-center gap-1.5 px-3 py-1 print-hide browse-image-adjust').style(
                                'background: #1a1a1a; border-top: 1px solid #333;'
                            ) as _image_adjust_row:
                                _rotation_slider('rotate', 'w-24')
                                ui.icon('brightness_6').classes('text-white text-sm').tooltip(tr('Brightness'))
                                slider_refs['brightness'] = ui.slider(
                                    min=-100, max=100, step=1, value=0,
                                    on_change=lambda e: ui.run_javascript(f'if(window.manuscriptViewer) window.manuscriptViewer.setBrightness({e.value})')
                                ).props('dark dense').classes('w-20')
                                ui.icon('contrast').classes('text-white text-sm').tooltip(tr('Contrast'))
                                slider_refs['contrast'] = ui.slider(
                                    min=-100, max=100, step=1, value=0,
                                    on_change=lambda e: ui.run_javascript(f'if(window.manuscriptViewer) window.manuscriptViewer.setContrast({e.value})')
                                ).props('dark dense').classes('w-20')
                                ui.icon('timeline').classes('text-white text-sm').tooltip(tr('Gamma'))
                                slider_refs['gamma'] = ui.slider(
                                    min=20, max=300, step=1, value=100,
                                    on_change=lambda e: ui.run_javascript(f'if(window.manuscriptViewer) window.manuscriptViewer.setGamma({e.value / 100})')
                                ).props('dark dense').classes('w-20')
                                ui.button(
                                    icon='exposure',
                                    on_click=lambda: ui.run_javascript('if(window.manuscriptViewer) window.manuscriptViewer.toggleInvert()')
                                ).props('flat round size=sm text-color=white').tooltip(tr('Invert Colors'))
                                def _reset_image_adj():
                                    if slider_refs.get('brightness'): slider_refs['brightness'].value = 0
                                    if slider_refs.get('contrast'): slider_refs['contrast'].value = 0
                                    if slider_refs.get('gamma'): slider_refs['gamma'].value = 100
                                    ui.run_javascript('if(window.manuscriptViewer) window.manuscriptViewer.resetAdjustments()')
                                    if state.rotation:  # the row's rotation too, the zoom kept
                                        _set_rotation(0)
                                ui.button(
                                    icon='restart_alt',
                                    on_click=_reset_image_adj
                                ).props('flat round size=sm text-color=white').tooltip(tr('Reset Image'))

                            # The slider row above is folded behind this one
                            # button in the tools row at every width (owner's
                            # mockups, 2026-10-22).
                            with _image_tools_row:
                                ui.button(
                                    icon='tune',
                                    on_click=lambda: _image_adjust_row.classes(toggle='is-open'),
                                ).props(f'flat round size=sm text-color=white aria-label="{tr("Image adjustments")}"').classes(
                                    'browse-adjust-toggle'
                                ).tooltip(tr('Image adjustments'))

                            # Image display area - using div instead of scroll_area for drag support
                            with ui.element('div').classes('image-container w-full').style(
                                'background: #1a1a1a; height: calc(60vh - 100px); overflow: hidden; position: relative;'
                            ):
                                with ui.element('div').classes('img-loading-container').style(
                                    'display: flex; align-items: center; justify-content: center; width: 100%; height: 100%;'
                                ):
                                    safe_img_url = img_url.replace("'", "\\'").replace('"', '\\"')
                                    safe_sys_id = (page.sys_id or '').replace("'", "\\'").replace('"', '\\"')

                                    is_oxford_js = 'true' if _has_oxford_images else 'false'
                                    # Progressive loading: thumbnail first, then full resolution
                                    _thumb_url = safe_img_url
                                    _full_url = safe_img_url
                                    # Not in full screen: the 400 px preview showed at its own
                                    # size, small in the middle of the screen, before the full
                                    # image filled it -- on every page turn (2026-11-20).
                                    # Every library route that takes a width has one, not only
                                    # NLI's (2026-11-22): a Cambridge page showed nothing until
                                    # its 2000-px image came, 3-4 s from CUDL.
                                    if not state.image_fullscreen:
                                        _thumb_url = preview_url(safe_img_url) or safe_img_url
                                    _ox_direct_attr = html_module.escape(_ox_direct_link, quote=True)
                                    _ox_direct_label = html_module.escape(tr('Open in Bodleian Libraries'), quote=True)
                                    img_html = f'''
                                    <img
                                        src="{_thumb_url}"
                                        data-full-src="{_full_url}"
                                        class="zoomable-image"
                                        style="transform: translate(0px, 0px) rotate({state.rotation}deg) scale({state.zoom_level}); cursor: grab;"
                                        data-zoom-seq="{int(state.zoom_seq)}"
                                        draggable="false"
                                        data-oxford-direct="{_ox_direct_attr}"
                                        data-volume-suffix="{int(page.volume_suffix or 1)}"
                                        {_fallback_attrs}
                                        data-oxford-direct-label="{_ox_direct_label}"
                                        data-unavailable-label="{html_module.escape(tr('Image not available'), quote=True)}"
                                        onload="if(window.manuscriptViewer) window.manuscriptViewer.init()"
                                        onerror="handleImageError(this, '{safe_sys_id}', {page_idx}, {is_oxford_js}, 'manuscriptViewer')"
                                    />
                                    '''
                                    ui.html(img_html, sanitize=False)
                                    ui.run_javascript('if(window.manuscriptViewer) setTimeout(() => window.manuscriptViewer.init(), 100); initProgressiveImages();')

                            # === Image Credit/Attribution Footer ===
                            # `browse-image-credit` is a print hook. This strip is NOT
                            # `print-hide`: the image licences require the credit to
                            # travel with the image, so a printed sheet that carries
                            # the plate must carry the attribution too. common.css
                            # recolours it to black on white for print instead --
                            # possible here, unlike the green header card, because
                            # this inline background is not `!important`.
                            if page.attribution or page.attribution_nli:
                                # The first draw knows no credit but NLI's default (the catalogue's comes with
                                # Phase B): kept out of sight, its room kept (owner, 2026-11-23: NLI's credit
                                # showed, then the library's). From memory, the library's image and its credit.
                                _credit_pending = not state.enrichment_loaded and not _any_ext_images
                                with ui.row().classes('w-full items-center justify-center gap-2 py-2 browse-image-credit'
                                                      + (' is-pending' if _credit_pending else '')).style(
                                    'background: #2a2a2a; border-radius: 0 0 8px 8px; border-top: 1px solid #333;'
                                ):
                                    ui.icon('photo_library', size='xs').style('color: #888; font-size: 14px;')
                                    # Oxford licence form: "[object], Image provided by [owner]" with a
                                    # link to the Genizah Fragments site. When the NLI image is what is
                                    # on screen (manual switch, or the JS fallback chain after the
                                    # Bodleian/NLI-IIIF failures), the credit must be NLI's instead.
                                    _credit_nli_text = page.attribution_nli or (
                                        'הספרייה הלאומית' if get_language() == 'he'
                                        else 'National Library of Israel')
                                    if page.is_oxford and page.attribution:
                                        _credit_ox_text = f"{page.shelfmark} · {page.attribution}" if page.shelfmark else page.attribution
                                    else:
                                        _credit_ox_text = page.attribution
                                    # Use the shelfmark-prefixed text for the INITIAL
                                    # Oxford label too, not only in the data attribute
                                    # a later fallback reads -- the licence's
                                    # "[object] ... Image provided by [owner]" form is
                                    # what should be on screen from the start
                                    # (Codex P2, 2026-09-02).
                                    # NLI's own credit under NLI's image wherever the manuscript's credit is another
                                    # source's: Oxford, Katz, and any page with another library's images (Cambridge
                                    # images found misaligned leave NLI's on screen: Codex on #116).
                                    # NLI's image is shown too where the Cambridge proxy stands it in for a page CUDL
                                    # lacks (resolve_image_url's nli_stand_in; Codex on #116).
                                    _nli_shown = _is_nli_active or bool(_img_result.get('nli_stand_in'))
                                    credit_text = (
                                        _credit_nli_text if (_nli_shown and (page.is_oxford or page.external_provider == 'katz'
                                                                             or _any_ext_images))
                                        else (_credit_ox_text or _credit_nli_text)
                                    )
                                    # Route credit link based on the actively viewed source,
                                    # not just the manuscript's native source. If the user
                                    # switched to NLI on an Oxford manuscript, the credit
                                    # should link to NLI/Ktiv, not to Bodleian.
                                    # Phase 85 D-06: synthetic sys_ids skip NLI URL construction
                                    # entirely; credit_link falls through to the cambridge/oxford/etc.
                                    # branches if applicable, or stays empty for the no-image case.
                                    if is_synthetic_sys_id(page.sys_id):
                                        _nli_credit_url = ''
                                    else:
                                        _nli_credit_url = f'https://www.nli.org.il/he/discover/manuscripts/hebrew-manuscripts/itempage?vid=KTIV&scope=KTIV&docId=PNX_MANUSCRIPTS{page.sys_id}'
                                    if _nli_shown:
                                        credit_link = _nli_credit_url
                                    elif _is_oxford_active or (page.is_oxford and state.active_source != 'nli'):
                                        # Licence: link to the Genizah Fragments site as the source.
                                        credit_link = _ox_direct_link or page.external_url or 'https://hebrew.bodleian.ox.ac.uk/'
                                    elif _is_manchester_active or page.external_provider == 'manchester':
                                        credit_link = 'https://luna.manchester.ac.uk/'
                                    elif _is_katz_active:
                                        credit_link = (page.library_viewer_url or {}).get('url') or page.external_url
                                    elif _is_cambridge_active or page.is_cambridge:
                                        credit_link = 'https://cudl.lib.cam.ac.uk/'
                                    elif _is_jts_active or page.external_provider == 'jts':
                                        credit_link = 'https://dpul.princeton.edu/cairo_geniza'
                                    elif page.library_code == 'BL':
                                        credit_link = 'https://searcharchives.bl.uk/'
                                    else:
                                        credit_link = _nli_credit_url
                                    _credit_ox_link = _ox_direct_link or page.external_url or 'https://hebrew.bodleian.ox.ac.uk/'
                                    with ui.link(target=credit_link, new_tab=True).style('text-decoration: none;').props(
                                        f'data-role="image-credit-link" data-link-oxford="{html_module.escape(_credit_ox_link, quote=True)}" '
                                        f'data-link-nli="{html_module.escape(_nli_credit_url, quote=True)}"'
                                    ):
                                        _credit_label = ui.label(credit_text).classes('text-xs').style(
                                            'color: #aaa; font-style: italic;'
                                        ).props('data-role="image-credit"')
                                        # Set directly, not escaped into a props string, which keeps `&quot;` as
                                        # text: the catalogue's credits quote "Ktiv" (shown by the fallback script).
                                        _credit_label.props['data-credit-oxford'] = _credit_ox_text
                                        _credit_label.props['data-credit-nli'] = _credit_nli_text
                            # NLI could not answer for this manuscript, so its catalogue
                            # record and image list came from the copies kept on disk
                            # (shared/nli_metadata_store.py): say so quietly, with their date.
                            if page.nli_stale_from:
                                _stale_date = time.strftime('%Y-%m-%d', time.localtime(page.nli_stale_from))
                                ui.label(tr('Catalogue details from {date}').format(date=_stale_date)).classes(
                                    'text-xs w-full text-center py-1'
                                ).style('color: #999; font-style: italic;').props('data-role="nli-stale-note"')

                    # === RIGHT PANEL: Transcription ===
                    text_panel_flex = 'flex: 1 1 auto; min-width: 0;' if has_image else 'flex: 1 1 100%; min-width: 0;'
                    
                    # Style based on edit mode
                    panel_style = f'{text_panel_flex} min-height: 60vh; display: flex; flex-direction: column;'
                    if state.edit_mode:
                        if state.draft_saved:
                            panel_style += ' border: 3px solid #27ae60;'  # Green for Saved
                        else:
                             # Orange for Unsaved/Edit Mode
                            panel_style += ' border: 3px solid #f39c12;'

                    with ui.card().style(panel_style):
                        if state.edit_mode:
                            # === EDIT MODE ===
                            # Edit Bar
                            with ui.row().classes('w-full items-center justify-between p-2 bg-gray-100 border-b'):
                                with ui.row().classes('items-center gap-2'):
                                    ui.label(tr('Edit Mode')).classes('font-bold').style('color: var(--text-primary);')
                                    if state.draft_saved:
                                        ui.label(tr('Saved')).classes('text-green-600 text-sm font-bold')
                                    else:
                                        ui.label(tr('Unsaved changes')).classes('text-orange-600 text-sm')
                                
                                with ui.row().classes('gap-2'):
                                    ui.button(icon='fullscreen', on_click=toggle_fullscreen_edit).props('flat round dense').tooltip(tr('Fullscreen Edit'))
                                    ui.button(tr('Cancel'), icon='close', on_click=cancel_edit).props('flat dense color=grey')
                                    ui.button(tr('Save Draft'), icon='save', on_click=handle_save_draft).props('flat dense color=primary')
                                    ui.button(tr('Submit'), icon='send', on_click=handle_submit_correction).props(
                                        f'unelevated dense color=green aria-label="{tr("Submit")}"'
                                    ).classes('browse-icon-collapse browse-icon-flip-rtl')

                            # Error Message Display
                            if state.error_message:
                                ui.markdown(f"**Error:** {state.error_message}").classes('w-full p-2 text-red-600 bg-red-100 border-b border-red-200 text-sm')

                            # Text Area - use readable Hebrew font
                            textarea = ui.textarea(value=state.edit_text).classes('w-full h-full text-lg').props(
                                'borderless autofocus input-style="height: 100%; min-height: 500px;"'
                            ).style(
                                'direction: rtl; text-align: right; resize: none; flex: 1; padding: 16px; '
                                'font-family: "Noto Sans Hebrew", "Segoe UI", "Arial Hebrew", sans-serif; '
                                'font-size: 1.2rem; line-height: 1.8; min-height: 500px;'
                            )
                            # Bind value manually
                            textarea.bind_value(state, 'edit_text')

                            def on_edit_input():
                                if state.draft_saved:
                                    state.draft_saved = False
                                    update_content()
                            
                            textarea.on('input', on_edit_input)
                            
                            # Notes field (Expanded by default if notes exist)
                            with ui.expansion(tr('Add Notes'), icon='note_add', value=bool(state.edit_notes)).classes('w-full border-t bg-gray-50'):
                                ui.textarea(label=tr('Notes'), value=state.edit_notes).bind_value(state, 'edit_notes').classes('w-full p-2').props('outlined dense')
                        elif state.edit_loading:
                            # === LOADING EDIT MODE ===
                            with ui.column().classes('w-full h-full items-center justify-center'):
                                ui.spinner(size='lg', color='primary')
                                ui.label(tr('Loading...')).classes('mt-2 font-bold').style('color: var(--text-tertiary);')
                        else:
                            # === VIEW MODE ===

                            # Print-only masthead (owner, 2026-09-04).
                            #
                            # `.print-only` is display:none on screen and block
                            # under @media print, so this costs the reader
                            # nothing and only exists on paper.
                            #
                            # It restates the shelfmark, the folio and the
                            # citation because print HIDES the chrome each of
                            # them lives in on screen. The shelfmark is in the
                            # green header card, the folio label sits in the
                            # badges bar beside source chips and external links,
                            # and the citation is in the app footer. A sheet that
                            # leaves the building must still say WHICH manuscript
                            # it is and WHAT to cite.
                            #
                            # Rebuilding the header rather than restyling it is
                            # deliberate. That card's green gradient is an INLINE
                            # `!important` style, and an inline `!important`
                            # cannot be overridden from a stylesheet at any
                            # specificity — verified in the browser, where the
                            # print rule lost. Most printers drop background
                            # graphics by default, so leaving it in place prints
                            # white text on nothing. The card is `print-hide`;
                            # this is what replaces it.
                            _print_folio = (
                                f"{tr('Folio')} {page.folio_label}" if page.folio_label
                                else f"{tr('Page')} {page.p_num}"
                            )
                            _print_shelfmark = page.shelfmark or f"ID: {page.sys_id}"
                            if page.library_name:
                                _print_shelfmark = f"{page.library_name}, {_print_shelfmark}"
                            with ui.element('div').classes('print-only').style(
                                'margin-bottom: 12px;'
                            ):
                                _print_title_html = ''
                                if page.title:
                                    _print_title_html = (
                                        f'<div style="font-size: 10pt; margin-top: 2px;">'
                                        f'{html_module.escape(page.title)}</div>'
                                    )
                                ui.html(
                                    f'<div style="font-size: 13pt; font-weight: 700;">'
                                    f'{html_module.escape(_print_shelfmark)}</div>'
                                    f'{_print_title_html}'
                                    f'<div style="font-size: 10pt; margin-top: 2px;">'
                                    f'{html_module.escape(_print_folio)}</div>',
                                    sanitize=False,
                                )
                                # THE CREDIT IS A SEPARATE, LIVE ELEMENT.
                                #
                                # It cannot be baked into the masthead above,
                                # for two reasons that only showed up on a real
                                # read of the version-selector contract:
                                #
                                # 1. This block renders SYNCHRONOUSLY at page
                                #    build, and the default source is decided
                                #    ~100ms later and asynchronously, by
                                #    `shared.fgp_service.choose_default_source`.
                                #    Whatever is written here is written before
                                #    anyone knows what will be on screen.
                                # 2. The reader can switch versions afterwards.
                                #
                                # So it is seeded with the HTR credit and
                                # re-rendered from `handle_version_change`.
                                # Seeding with HTR is not a placeholder: on a
                                # manuscript with no alternative sources at all
                                # — the common case — `on_version_change` is
                                # NEVER called, and the plain V0.8 text on
                                # screen genuinely is the MiDRASH transcription.
                                _print_credit_html = ui.html('', sanitize=False)

                                def _render_print_credit(version_info=None):
                                    """Redraw everything that depends on WHICH transcription is shown.

                                    The one seam for it, deliberately: the
                                    printed sheet, the "How to cite" chip and the
                                    Word export must never disagree about who
                                    made the text, and three separate hooks into
                                    `handle_version_change` would be three
                                    chances to drift.

                                    The mapping itself lives in
                                    `shared/transcription_credits.py` — shared,
                                    so the Word export takes the same decision,
                                    and because a fifth hand-copy of the MiDRASH
                                    citation is exactly what
                                    `shared/export_utils` exists to prevent.
                                    """
                                    # (a) The Word export reads this. `version_info`
                                    # is a closure local here and
                                    # `export_browse_data` is a sibling closure
                                    # ~3400 lines earlier with no line of sight to
                                    # it; `enrichment_refs` is the dict both can
                                    # reach, already used for
                                    # 'version_container'/'version_change_handler'
                                    # and cleared on navigation.
                                    enrichment_refs['current_version_info'] = version_info
                                    # (b) The citation chip.
                                    _update_citation_chip(version_info)
                                    credit = resolve_transcription_credit(
                                        version_info, lang=get_language())
                                    _text_rows = [
                                        f'<div style="font-weight: 600;">'
                                        f'{html_module.escape(credit.heading)}</div>'
                                    ]
                                    if credit.citation_lines:
                                        _text_rows.append(
                                            f'<div style="margin-top: 3px;">'
                                            f'{html_module.escape(tr("When publishing material from this site, please cite:"))}'
                                            f'</div>'
                                        )
                                        _text_rows.extend(
                                            f'<div>{html_module.escape(_line)}</div>'
                                            for _line in credit.citation_lines
                                        )
                                    # the transcription's credit goes with its text: not on an image printed
                                    # alone (owner, 2026-11-23); the site's line stays on every sheet
                                    _rows = ['<div class="browse-print-text-credit">' + ''.join(_text_rows) + '</div>']
                                    _rows.extend(
                                        f'<div style="margin-top: 3px;">'
                                        f'{html_module.escape(_line)}</div>'
                                        for _line in credit.site_lines
                                    )
                                    _print_credit_html.content = (
                                        '<div style="font-size: 7.5pt; margin-top: 6px; '
                                        'padding-top: 6px; border-top: 1px solid #000; '
                                        'line-height: 1.45;">'
                                        + ''.join(_rows) +
                                        '</div>'
                                    )

                                _render_print_credit()

                            # The head of the text (owner, 2026-11-23): the version chooser, the line
                            # numbers, A- A+ and the dictionary switch, above the text. The row sat under
                            # it: below the fold at 1280x800, after the whole text on a phone. Filled below.
                            version_row = None
                            if page_has_reading_view(page):
                                version_row = ui.row().classes('w-full items-center p-2 border-b print-hide browse-text-head')

                            # Text content container
                            text_container = ui.column().classes('w-full h-full browse-print-text-body')
                            # The reader's switch (owner, 2026-11-04: the page
                            # never guesses the text's language). Marked, the
                            # pane's words are looked up; unmarked, a click on
                            # a word does nothing.
                            blau_lookup_on = dictionaries.mark_pane(text_container)
                            current_text = {'value': page.text}
                            # The text's HTML element while a text is shown: a new text or the line numbers
                            # change its content in place (owner, 2026-11-23: the line numbers' button made
                            # the window jump up). Drawn again from nothing, the pane was empty for a moment:
                            # the page lost its height (845px measured at 375px) and the browser pulled a
                            # short page's scroll up to its new end.
                            text_view = {'html': None}

                            def _text_html(text: str) -> str:
                                # D-07: line numbers ON by default; coerced to bool to defend against type drift.
                                show_ln = bool(safe_user_get('ui.show_line_numbers', True))
                                # The edition's exact mark, on the folio its link arrived
                                # for only (Codex review of PR #18).
                                highlight_html = (mark_html(text, state.exact_mark['mark'],
                                                            state.exact_mark['occurrence'])
                                                  if state.exact_mark and on_target_folio(state, page)
                                                  else None)
                                if highlight_html is None and state.highlight_terms:
                                    highlight_html = highlight_text(text)
                                return _render_line_numbered_html(
                                    text=text,
                                    highlight_html=highlight_html,
                                    line_height="2.2",
                                    font_size=scaled_text('1.4rem'),
                                    show_line_numbers=show_ln,
                                )

                            def render_text_content(text: str):
                                """Render text content with optional highlighting + optional line-number gutter (Phase 999.4)."""
                                shown = text_view['html']
                                if text and shown is not None and not shown.is_deleted:
                                    shown.set_content(_text_html(text))
                                    return
                                text_view['html'] = None
                                text_container.clear()
                                with text_container:
                                    with ui.scroll_area().classes('w-full').style('height: calc(60vh - 80px); padding: 20px;'):
                                        if text:
                                            text_view['html'] = ui.html(_text_html(text), sanitize=False)
                                        else:
                                            with ui.column().classes('items-center justify-center h-full'):
                                                ui.icon('text_snippet', size='4rem').style('color: var(--text-muted);')
                                                ui.label(tr('No text available')).classes('mt-4 text-xl').style('color: var(--text-muted);')
                                text_container.update()

                            def _toggle_line_numbers():
                                """D-08: persist toggle via safe_storage chokepoint, then re-render."""
                                current = bool(safe_user_get('ui.show_line_numbers', True))
                                safe_user_set('ui.show_line_numbers', not current)
                                render_text_content(current_text['value'])

                            def handle_version_change(new_text: str, version_info: dict):
                                """Handle version selection - update displayed text."""
                                current_text['value'] = new_text
                                state.exact_mark = target_mark_for(state, page, version_info)
                                # The DISPLAYED text goes into `enrichment_refs`
                                # beside the source it came from, because the
                                # Word export reads the source from there and
                                # read the TEXT from `state.current_page.text`
                                # -- the automatic transcription -- so a .docx
                                # exported while a Princeton edition was on
                                # screen contained MiDRASH's text credited to
                                # Goitein. Writing both here means they cannot
                                # separate: the export takes the pair or
                                # neither.
                                enrichment_refs['current_version_text'] = new_text
                                render_text_content(new_text)
                                # The printed credit follows the DISPLAYED text.
                                # Before this, the sheet credited MiDRASH for an
                                # FGP or PGP edition or a reader's own
                                # correction -- crediting the wrong people for
                                # someone else's scholarship. Unconditional and
                                # ahead of the notify branches below, because it
                                # must also cover the sources those branches
                                # forgot ('fgp' and 'pending' have no branch).
                                _render_print_credit(version_info)
                                source = version_info.get('source', 'unknown')
                                author = version_info.get('author', '')

                                if source == 'pgp':
                                    attribution = version_info.get('attribution', 'PGP')
                                    ui.notify(
                                        f"{tr('PGP Transcription')} - {attribution}",
                                        type='positive'
                                    )
                                elif source == 'translation':
                                    attribution = version_info.get('attribution', '')
                                    language = version_info.get('language', '')
                                    ui.notify(
                                        f"{language} {tr('Translation')} - {attribution}",
                                        type='info'
                                    )
                                elif source == 'user' and author:
                                    ui.notify(f"{tr('Showing version by')} {author}", type='info')
                                elif source in ('V0.7', 'V0.8'):
                                    ui.notify(f"{tr('Showing')} {source}", type='info')

                            # Version selector placeholder (populated by enrichment Phase B). A page without
                            # an automatic transcription gets it too, with empty text, so an edition of the
                            # page shows by the usual rule (owner, 2026-10-27).
                            if version_row is not None:
                                enrichment_refs['version_container'] = version_row
                                enrichment_refs['version_change_handler'] = handle_version_change

                                # Phase 999.4 — line-number toggle (D-07, D-08).
                                # Always visible when text is present, regardless of enrichment state.
                                with version_row:
                                    ui.button(
                                        icon='format_list_numbered',
                                        on_click=_toggle_line_numbers,
                                    ).props('flat round dense').tooltip(tr('Toggle line numbers'))
                                    text_size_buttons()
                                    if dict_on:
                                        # The switch, the hint and the "type a word" button
                                        # (web/components/dictionary_lookup.py).
                                        dictionaries.switch(text_container, blau_popover, blau_lookup_on)

                                    # The text's tools by the text (owner, 2026-11-23): copy it, with the citation
                                    # "How to cite" gives this page; print; edit; send a comment.
                                    async def _copy_text():
                                        # "Text copied" only once the browser says it is (web/clipboard.py; Codex #115)
                                        text = current_text['value'] or ''
                                        cite = page_citation['value'].as_text() if page_citation['value'] else ''
                                        await copy_text_to_clipboard('\n\n'.join(part for part in (text, cite) if part),
                                                                     success_message=tr('Text copied'))

                                    ui.button(icon='content_copy', on_click=_copy_text).props(
                                        f'flat round dense aria-label="{tr("Copy text")}" data-testid="browse-copy-text"'
                                    ).tooltip(tr('Copy text'))
                                    _print_button()
                                    # Edit and Send Comment keep their words where there is room; a phone has
                                    # their icons, each keeping its name (browse-icon-collapse).
                                    if not is_synthetic_sys_id(page.sys_id):
                                        ui.button(tr('Edit'), icon='edit', on_click=toggle_edit_mode).props(
                                            f'flat dense size=sm aria-label="{tr("Edit")}" data-testid="browse-edit"'
                                        ).classes('text-xs browse-icon-collapse').tooltip(tr('Edit Transcription'))
                                    from web.components import create_comment_button
                                    create_comment_button(
                                        document_id=page.sys_id,
                                        page_number=page.p_num,
                                        shelfmark=page.shelfmark or page.sys_id,
                                        on_submit=refresh_notes_after_comment,
                                        ie_id=state.volume_ie
                                    ).classes('browse-icon-collapse').props(f'aria-label="{tr("Send Comment")}"')

                                if state.enrichment_loaded:
                                    with version_row:
                                        create_version_selector(
                                            document_id=page.sys_id,
                                            page_number=page.p_num,
                                            original_text=page.text or '',
                                            on_version_change=handle_version_change,
                                            pgp_transcription=state.pgp_transcription,
                                            all_sources=state.all_sources,
                                            full_original_text=getattr(state, 'fgp_full_htr_text', None),
                                            # SEED-033 Option A: the search-scoped
                                            # phrase from the `/browse?highlight=`
                                            # deep link, when this page was reached
                                            # from a search hit.
                                            must_contain=_search_scope_phrase(page),
                                            # A scholarly transcription's hit: that edition.
                                            prefer_version=target_version_for(state, page),
                                        )
                                        _note_stale_edition(state)

                            # Initial render
                            render_text_content(page.text if page.text else None)

                # Comments section - below panels
                from web.components import create_notes_panel
                _, notes_refresh_fn = create_notes_panel(
                    document_id=page.sys_id,
                    page_number=page.p_num,
                    shelfmark=page.shelfmark or page.sys_id,
                    ie_id=state.volume_ie
                )
                # Store the refresh function so comment dialog can call it
                notes_refresh_ref['refresh'] = notes_refresh_fn

                # === FULLSCREEN EDIT OVERLAY ===
                if state.fullscreen_edit and state.edit_mode:
                    with ui.element('div').classes('fullscreen-edit-overlay'):
                        # Toolbar
                        with ui.element('div').classes('fullscreen-edit-toolbar'):
                            with ui.row().classes('items-center gap-4'):
                                ui.label(tr('Fullscreen Edit')).classes('font-bold').style('color: var(--text-primary);')
                                if page.shelfmark:
                                    ui.label(f"• {page.shelfmark}").classes('text-sm').style('color: var(--text-secondary);')
                                if state.draft_saved:
                                    ui.label(tr('Saved')).classes('text-green-600 text-sm font-bold')
                                else:
                                    ui.label(tr('Unsaved changes')).classes('text-orange-600 text-sm')

                            with ui.row().classes('items-center gap-2'):
                                # Save/Submit/Exit controls only
                                ui.button(tr('Save Draft'), icon='save', on_click=handle_save_draft).props('flat dense color=primary')
                                ui.button(tr('Submit'), icon='send', on_click=handle_submit_correction).props(
                                    f'unelevated dense color=green aria-label="{tr("Submit")}"'
                                ).classes('browse-icon-collapse browse-icon-flip-rtl')
                                ui.button(icon='fullscreen_exit', on_click=toggle_fullscreen_edit).props('flat round dense data-action="exit-fullscreen-edit"').tooltip(tr('Exit Fullscreen'))

                        # Content area: Image + Splitter + Text
                        with ui.element('div').classes('fullscreen-edit-content').props('id="fs-edit-content"'):
                            # Image panel (left) with its own toolbar
                            with ui.element('div').classes('fullscreen-edit-image-wrapper').props('id="fs-image-wrapper"'):
                                # Image controls toolbar
                                with ui.element('div').classes('fullscreen-image-toolbar'):
                                    ui.button(icon='remove').props(f'flat round dense size=sm aria-label="{tr("Zoom out")}"').on('click', js_handler=ZOOM_OUT_JS).tooltip(tr('Zoom out'))
                                    ui.label(f'{zoom_percent(state.zoom_level)}%').classes('text-xs zoom-level-label').style('color: #ccc; min-width: 40px; text-align: center;')
                                    ui.button(icon='add').props(f'flat round dense size=sm aria-label="{tr("Zoom in")}"').on('click', js_handler=ZOOM_IN_JS).tooltip(tr('Zoom in'))
                                    ui.separator().props('vertical').classes('mx-1 h-4')
                                    ui.button(icon='rotate_left', on_click=rotate_left).props('flat round dense size=sm').tooltip(tr('Rotate left'))
                                    ui.button(icon='rotate_right', on_click=rotate_right).props('flat round dense size=sm').tooltip(tr('Rotate right'))
                                    ui.button(icon='restart_alt').props(f'flat round dense size=sm aria-label="{tr("Reset view")}"').on('click', zoom_reset, [], js_handler=ZOOM_RESET_JS).tooltip(tr('Reset view'))

                                # Fullscreen image adjustment controls
                                with ui.element('div').classes('fullscreen-image-toolbar').style(
                                    'border-top: 1px solid #444; padding: 2px 8px;'
                                ):
                                    _rotation_slider('fs_rotate', 'w-24')
                                    ui.icon('brightness_6').style('color: #ccc; font-size: 1rem;').tooltip(tr('Brightness'))
                                    slider_refs['fs_brightness'] = ui.slider(
                                        min=-100, max=100, step=1, value=0,
                                        on_change=lambda e: ui.run_javascript(f'if(window.fsEditViewer) window.fsEditViewer.setBrightness({e.value})')
                                    ).props('dark dense').classes('w-20')
                                    ui.icon('contrast').style('color: #ccc; font-size: 1rem;').tooltip(tr('Contrast'))
                                    slider_refs['fs_contrast'] = ui.slider(
                                        min=-100, max=100, step=1, value=0,
                                        on_change=lambda e: ui.run_javascript(f'if(window.fsEditViewer) window.fsEditViewer.setContrast({e.value})')
                                    ).props('dark dense').classes('w-20')
                                    ui.icon('timeline').style('color: #ccc; font-size: 1rem;').tooltip(tr('Gamma'))
                                    slider_refs['fs_gamma'] = ui.slider(
                                        min=20, max=300, step=1, value=100,
                                        on_change=lambda e: ui.run_javascript(f'if(window.fsEditViewer) window.fsEditViewer.setGamma({e.value / 100})')
                                    ).props('dark dense').classes('w-20')
                                    ui.button(
                                        icon='exposure',
                                        on_click=lambda: ui.run_javascript('if(window.fsEditViewer) window.fsEditViewer.toggleInvert()')
                                    ).props('flat round size=sm').tooltip(tr('Invert Colors'))
                                    def _fs_reset_adj():
                                        if slider_refs.get('fs_brightness'): slider_refs['fs_brightness'].value = 0
                                        if slider_refs.get('fs_contrast'): slider_refs['fs_contrast'].value = 0
                                        if slider_refs.get('fs_gamma'): slider_refs['fs_gamma'].value = 100
                                        ui.run_javascript('if(window.fsEditViewer) window.fsEditViewer.resetAdjustments()')
                                        if state.rotation:
                                            _set_rotation(0)
                                    ui.button(
                                        icon='restart_alt',
                                        on_click=_fs_reset_adj
                                    ).props('flat round size=sm').tooltip(tr('Reset Image'))

                                # Image display area
                                with ui.element('div').classes('fullscreen-edit-image img-loading-container').props('id="fs-image-panel"'):
                                    if has_image and img_url:
                                        safe_img_url = img_url.replace("'", "\\'").replace('"', '\\"')
                                        safe_sys_id = (page.sys_id or '').replace("'", "\\'").replace('"', '\\"')
                                        is_oxford_js = 'true' if _has_oxford_images else 'false'
                                        _fs_oxford = html_module.escape(page.bodleian_links.get('current', ''), quote=True)
                                        _fs_full = safe_img_url
                                        _fs_thumb = preview_url(safe_img_url) or safe_img_url
                                        # what handleImageError says if no source's image loads, in the reader's language (Codex on #116)
                                        _fs_said = (f'data-oxford-direct-label="{html_module.escape(tr("Open in Bodleian Libraries"), quote=True)}" '
                                                    f'data-unavailable-label="{html_module.escape(tr("Image not available"), quote=True)}"')
                                        img_html = f'<img src="{_fs_thumb}" data-full-src="{_fs_full}" data-oxford-direct="{_fs_oxford}" data-volume-suffix="{int(page.volume_suffix or 1)}" {_fallback_attrs} {_fs_said} class="zoomable-image" id="fs-zoomable-image" style="transform: translate(0px, 0px) rotate({state.rotation}deg) scale({state.zoom_level}); cursor: grab;" data-zoom-seq="{int(state.zoom_seq)}" draggable="false" onerror="handleImageError(this, \'{safe_sys_id}\', {page_idx}, {is_oxford_js}, \'fsEditViewer\')" />'
                                        ui.html(img_html, sanitize=False)
                                        ui.run_javascript('initProgressiveImages();')
                                    else:
                                        with ui.column().classes('items-center justify-center h-full'):
                                            ui.icon('image_not_supported', size='4rem').style('color: #666;')
                                            ui.label(tr('No image available')).style('color: #888;')

                            # Draggable splitter
                            ui.element('div').classes('fullscreen-edit-splitter').props('id="fs-splitter"')

                            # Text panel (right)
                            with ui.element('div').classes('fullscreen-edit-text').props('id="fs-text-panel"'):
                                fs_textarea = ui.textarea(value=state.edit_text).classes('w-full fullscreen-textarea').props(
                                    'outlined autogrow id="fs-textarea"'
                                ).style(
                                    'direction: rtl; text-align: right; '
                                    'font-family: "Noto Sans Hebrew", "Segoe UI", "Arial Hebrew", sans-serif; '
                                    'font-size: 1.2rem; line-height: 1.8;'
                                )
                                fs_textarea.bind_value(state, 'edit_text')

                                def on_fs_edit():
                                    if state.draft_saved:
                                        state.draft_saved = False
                                fs_textarea.on('input', on_fs_edit)

                                # JavaScript to force textarea height after render
                                ui.run_javascript('''
                                    setTimeout(() => {
                                        const panel = document.getElementById('fs-text-panel');
                                        const textarea = panel?.querySelector('textarea');
                                        if (panel && textarea) {
                                            const setHeight = () => {
                                                const h = panel.clientHeight - 20;
                                                textarea.style.height = h + 'px';
                                                textarea.style.minHeight = h + 'px';
                                                textarea.style.maxHeight = h + 'px';
                                            };
                                            setHeight();
                                            // Also handle resize
                                            new ResizeObserver(setHeight).observe(panel);
                                            textarea.focus();
                                        }
                                    }, 50);
                                ''')

                        # JavaScript: ESC key, splitter drag, image pan/zoom
                        ui.run_javascript('''
                            (function() {
                                const fsOverlay = document.querySelector('.fullscreen-edit-overlay');
                                if (!fsOverlay) return;

                                // ESC key to exit
                                const escHandler = (e) => {
                                    if (e.key === 'Escape') {
                                        document.querySelector('[data-action="exit-fullscreen-edit"]')?.click();
                                    }
                                };
                                document.addEventListener('keydown', escHandler);

                                // The fullscreen editor's image: the shared viewer (zoom in the
                                // browser, wheel and double-click at the pointer, pinch on a
                                // phone), reporting its level like the main one. Until 2026-11-03
                                // this was a second, inline copy of the viewer with its own wheel
                                // step.
                                setTimeout(() => {
                                    const fsImage = document.getElementById('fs-zoomable-image');
                                    const fsImagePanel = document.getElementById('fs-image-panel');
                                    if (fsImage && fsImagePanel && typeof createManuscriptViewer === 'function') {
                                        window.fsEditViewer = createManuscriptViewer({
                                            imageSelector: '#fs-zoomable-image',
                                            containerSelector: '#fs-image-panel',
                                            zoomLabelSelector: '.fullscreen-image-toolbar .zoom-level-label',
                                            gammaFilterId: 'gamma-fs',
                                            onChange: window.browseZoomChanged
                                        });
                                        window.fsEditViewer.init();
                                    }
                                }, 100);

                                // Splitter drag functionality
                                const splitter = document.getElementById('fs-splitter');
                                const imageWrapper = document.getElementById('fs-image-wrapper');
                                const textPanel = document.getElementById('fs-text-panel');
                                const content = document.getElementById('fs-edit-content');

                                if (splitter && imageWrapper && textPanel && content) {
                                    let isDragging = false;
                                    let startX, startWidth;

                                    splitter.addEventListener('mousedown', (e) => {
                                        isDragging = true;
                                        startX = e.clientX;
                                        startWidth = imageWrapper.offsetWidth;
                                        splitter.classList.add('dragging');
                                        document.body.style.cursor = 'col-resize';
                                        document.body.style.userSelect = 'none';
                                        e.preventDefault();
                                    });

                                    document.addEventListener('mousemove', (e) => {
                                        if (!isDragging) return;
                                        const delta = e.clientX - startX;
                                        const newWidth = Math.max(200, Math.min(startWidth + delta, content.offsetWidth - 250));
                                        imageWrapper.style.flex = 'none';
                                        imageWrapper.style.width = newWidth + 'px';
                                    });

                                    document.addEventListener('mouseup', () => {
                                        if (isDragging) {
                                            isDragging = false;
                                            splitter.classList.remove('dragging');
                                            document.body.style.cursor = '';
                                            document.body.style.userSelect = '';
                                            // Recalculate textarea height
                                            const textarea = textPanel.querySelector('textarea');
                                            if (textarea) {
                                                const h = textPanel.clientHeight - 20;
                                                textarea.style.height = h + 'px';
                                            }
                                        }
                                    });
                                }
                            })();
                        ''')

    refs.update_content = update_content

    async def set_shelfmark_and_search(shelfmark: str):
        """Set shelfmark and trigger search."""
        state.shelfmark_query = shelfmark
        await search_shelfmark()

    # === Main Layout ===
    with ui.column().classes('w-full max-w-7xl mx-auto p-4 browse-root'):
        # Page title
        # Changed to H1
        if not embedded:
            h1(tr('Browse Manuscripts'), classes='text-3xl font-bold mb-6 text-center text-green-800 print-hide browse-page-title'
               ).classes('browse-title-wrap')

        # Shelfmark Search Box - Simple and Working
        # `print-hide`: a lookup form is furniture, not part of the sheet.
        with ui.card().classes('w-full p-4 mb-6 print-hide browse-lookup-card').style('background: var(--bg-tertiary); border: 1px solid var(--border-light);') as _search_card:
            with ui.row().classes('w-full gap-4 items-center browse-lookup-row'):
                # Search icon
                ui.icon('search', size='md').classes('text-green-600 browse-lookup-icon')

                # Simple input that works
                search_input = ui.input(
                    placeholder=tr('e.g. T-S 8J6.1'),
                    label=tr('Enter shelfmark or NLI system ID')
                ).classes('flex-1').props('outlined dense clearable color=green')

                # Store reference for updates from other functions (e.g. suggestion dialog)
                slider_refs['search_input'] = search_input

                # Set initial value if we have one
                if state.shelfmark_query:
                    search_input.value = state.shelfmark_query

                async def do_search():
                    state.shelfmark_query = search_input.value or ''
                    state.search_error = None  # Clear previous error
                    if state.shelfmark_query.strip():
                        await search_shelfmark()

                search_input.on('keydown.enter', do_search)

                # Go button
                ui.button(
                    tr('Go'),
                    icon='search',
                    on_click=do_search
                ).props(f'color=green aria-label="{tr("Go")}"').classes('px-6 browse-icon-collapse')

                # Pick from the shelf (shelf tree picker plan §3.4): only when the shelf tree is served.
                if shelf_tree_service() is not None:
                    ui.button(
                        tr('Pick from the shelf'),
                        icon='shelves',
                        on_click=lambda: open_shelf_picker_at(_shelf_start()),
                    ).props(f'outline color=green no-caps aria-label="{tr("Pick from the shelf")}" data-testid="shelf-picker-open"').classes('browse-icon-collapse')
                    # Several at once for the Reading Desk: the picker's own switch "Open more than
                    # one" (handoff DX16), not a second button.

            # Error notice area (below search bar)
            search_error_container = ui.row().classes('w-full mt-2 items-center')
            slider_refs['search_error_container'] = search_error_container

        if embedded and _search_card is not None:
            _search_card.set_visibility(False)  # R2-1 embed: hide the search card in the iframe

        # Service status warning (never on paper: owner, 2026-11-23)
        if not service.is_ready:
            with ui.card().classes('w-full p-4 bg-yellow-50 border border-yellow-300 mb-4 print-hide browse-service-warning'):
                with ui.row().classes('items-center gap-2'):
                    ui.icon('warning', color='orange')
                    ui.label(tr('Service not available')).classes('text-yellow-800')

        # The loading spinner, built once and toggled by update_content(). A
        # zero-height sticky row (.browse-loading-row): it floats over the top
        # of the dimmed content and stays in view when the reader has scrolled,
        # instead of pushing the content down while a page loads.
        loading_row = ui.row().classes('w-full justify-center browse-loading-row')
        with loading_row:
            with ui.row().classes('items-center browse-loading-pill'):
                ui.spinner(size='xl', color='green')
                ui.label(tr('Loading...')).classes('ml-3 text-lg').style('color: var(--text-secondary);')
        loading_row.set_visibility(False)
        refs.loading_row = loading_row

        # Opened from a search result: the bar to that search's other results.
        browse_results_bar(results_trail, kept=trail_kept, on_close=_update_browser_url)

        # Main content container
        content_container = ui.column().classes('w-full')
        # Expose it on refs so deferred enrichment (Phase B) can check page
        # liveness before rebuilding UI on a torn-down client.
        refs.content_container = content_container

        # Phase 74 (D-17): precedence logic extracted to resolve_browse_bootstrap.
        # asyncio.ensure_future calls remain here because create_browse_page() still
        # requires deferred init - the UI container must mount (update_content spinner)
        # before load_page() begins async work. Pure scheduling stays with this caller;
        # precedence logic is unit-tested separately.
        if embedded:
            saved_position, saved_reading_desk = None, None  # R2-1 embed: no snapshot restore
        else:
            saved_position, saved_reading_desk = restore_browse_snapshot(state)
        bootstrap = resolve_browse_bootstrap(
            initial_fl_id=initial_fl_id_value,
            initial_sys_id=initial_sys_id,
            initial_page=initial_page or 1,        # normalize Optional[int] -> int (Codex #8)
            pending_shelfmark=_pending_shelfmark,
            saved_reading_desk=saved_reading_desk,
            saved_position=saved_position,
        )

        action = bootstrap['action']
        # Several from the header's or the home page's shelf picker: the list kept for this page,
        # opened as this page's own picker opens it (a new desk, not the one kept from before).
        handed = take_reading_desk_handoff(initial_sys_id) if desk_from_shelf and not embedded else []
        if handed:
            clear_browse_snapshot(keep_position=True)
            state.is_loading = True
            update_content()

            async def _open_handed():
                # In the page's own slot: a task started here has none, and the desk's notices
                # ("Loading 2 manuscripts...", "... added") need one. Without it the first of them
                # raised, after the first manuscript had opened and a desk of it alone was begun:
                # several from the home page or the header opened one, and Browse later restored a
                # desk of one (owner, 2026-11-23).
                with _page_client.layout:
                    await _browse_open_chosen(handed, None)

            # Cat-2: deferred init - container must mount before async load.
            asyncio.ensure_future(_open_handed())
        elif action == 'fl_id':
            state.is_loading = True
            update_content()  # Show spinner synchronously before async kicks in
            # Cat-2: deferred to next event loop tick to allow spinner to render before load.
            # p_num is passed alongside fl_id purely as a FALLBACK: the fl_id
            # route wins when it resolves, but when the FL id is stale/unknown
            # (or its uid has no text) _fetch_page retries the volume+page
            # route instead of dead-ending on 'No text available'.
            asyncio.ensure_future(load_page(fl_id=bootstrap['fl_id'], p_num=bootstrap['p_num'], _ux_nav=True))
        elif action == 'sys_id':
            if bootstrap['clear_desk']:
                # Stale desk - use snapshot helper, not direct pop (Codex HIGH #9).
                # keep_position=True: pre-refactor this path only dropped reading_desk_state
                # (Codex 74-CODEX-REVIEW2 #2).
                clear_browse_snapshot(keep_position=True)
            state.is_loading = True
            update_content()
            # Cat-2: deferred init - container must mount before async load.
            asyncio.ensure_future(load_page(p_num=bootstrap['p_num'], _ux_nav=True))
        elif action == 'restore_desk':
            # Reuses the existing local _restore_reading_desk_state() helper.
            # NOTE (Codex MEDIUM #5): _restore_reading_desk_state is responsible for
            # fully-populated page/source hydration - restore_browse_snapshot only
            # returned the minimal dict for precedence resolution.
            _restore_reading_desk_state()
            if state.current_page is None:
                # The desk is drawn around a current page and there is none yet, restored
                # or not: load the page the address names, else the desk's first fragment
                # (a blank /browse with a saved desk), and the desk comes up with it. With
                # neither -- the restore failed and left nothing -- the welcome screen.
                _desk_first = next((e.get('sys_id') for e in state.reading_desk_entries
                                    if e.get('sys_id')), None)
                if not initial_sys_id and _desk_first:
                    state.sys_id = _desk_first
                if initial_sys_id or _desk_first:
                    state.is_loading = True
                    update_content()
                    # Cat-2: deferred init - container must mount before async load.
                    asyncio.ensure_future(load_page(p_num=bootstrap['p_num'], _ux_nav=True))
                else:
                    state.view_joined = False
                    update_content()
        elif action == 'shelfmark':
            # Shelfmark passed via URL param - auto-search on load.
            state.shelfmark_query = bootstrap['shelfmark']
            # Show it in the box (the homepage box sends readers here), so a
            # "No manuscript found" can be corrected in place.
            search_input.value = state.shelfmark_query
            # Cat-2: bootstrap deferred init.
            asyncio.ensure_future(search_shelfmark())
        elif action == 'restore_position':
            # PRESERVE live side effects from pre-refactor block (Codex HIGH #6).
            state.sys_id = bootstrap['sys_id']
            state.shelfmark_query = bootstrap.get('shelfmark') or ''
            # Restore volume_ie with validation (D-12: invalid falls back to None).
            restored_vie = bootstrap.get('volume_ie')
            if restored_vie:
                from genizah_core import get_volumes_for_sys_id
                volumes = get_volumes_for_sys_id(bootstrap['sys_id'])
                if any(v['ie_id'] == restored_vie for v in volumes):
                    state.volume_ie = restored_vie
                # else: silently fall back to None (primary IE)
            state.is_loading = True
            update_content()
            # Cat-2: bootstrap deferred init.
            asyncio.ensure_future(load_page(p_num=bootstrap['p_num'], _ux_nav=True))
        else:  # action == 'none'
            update_content()

        # Keyboard shortcuts (listed on the card, web/keyboard_shortcuts.py; each
        # button's tooltip names its key). The arrows follow the page as the
        # buttons do: in Hebrew the next page is to the left, in English to the
        # right. F and 0 by the physical key too, so they work on a Hebrew
        # layout (F types כ there). Never with Ctrl/Alt/Cmd: Ctrl+F is the browser's
        # find and Ctrl++ its zoom, and they used to toggle full screen and zoom
        # the image as well (2026-11-05).
        ui.add_body_html('''
        <script>
            document.addEventListener('keydown', function(e) {
                if (e.ctrlKey || e.altKey || e.metaKey) return;
                // A dialog or menu is open (the shortcuts card, a confirmation, a
                // dropdown): its keys are its own, never the manuscript's behind it
                // (Codex, PR #484). Browse's full-screen modes are classes, not dialogs.
                if (document.querySelector('.q-dialog, .q-menu')) return;
                // Esc leaves the image's full screen through its own button, so
                // the page's state follows (a rebuilt page draws the card with it).
                if (e.key === 'Escape') {
                    if (document.querySelector('.fullscreen-mode')) {
                        document.querySelector('[data-action="fullscreen"]')?.click();
                    }
                    return;
                }
                // A page is loading: the old content is inert, so no second load
                // from its (still clickable, programmatically) navigation buttons.
                if (document.querySelector('.browse-loading')) return;
                // Ignore if focused on any text input element
                const tag = document.activeElement.tagName;
                if (tag === 'INPUT' || tag === 'TEXTAREA' || document.activeElement.isContentEditable) return;
                // A focused slider (rotation, brightness...) owns the arrow keys:
                // one degree must never also turn the folio (Codex on #45). Its
                // other keys are not its own, so + - 0 F still work there.
                if ((e.key === 'ArrowLeft' || e.key === 'ArrowRight')
                    && e.target.closest && e.target.closest('.q-slider, [role="slider"]')) return;
                const rtl = __BROWSE_RTL__;
                let action = null;
                if (e.key === 'ArrowLeft') action = rtl ? 'next' : 'prev';
                else if (e.key === 'ArrowRight') action = rtl ? 'prev' : 'next';
                else if (e.key === '+' || e.key === '=') action = 'zoom-in';
                else if (e.key === '-') action = 'zoom-out';
                else if (e.key === '0' || e.code === 'Digit0' || e.code === 'Numpad0') action = 'zoom-reset';
                else if (e.code === 'KeyF' || e.key === 'f' || e.key === 'F') action = 'fullscreen';
                if (action) document.querySelector('[data-action="' + action + '"]')?.click();
            });
        </script>
        '''.replace('__BROWSE_RTL__', 'true' if is_rtl() else 'false'))
