# -*- coding: utf-8 -*-
"""
Search Serializer for Phase 77 JSON exports + Phase 78+ /api/* responses.

This module is the SINGLE SOURCE OF TRUTH for the "Claude-friendly JSON" payload
shape. Two named functions share a private _serialize_item() per D-14 / EXPORT-03:

    serialize_search_payload(results, *, meta_mgr, query, mode, ...) -> dict
    serialize_parallels_payload(main, filtered, *, meta_mgr, source_text, ...) -> dict

Both Phase 77 download handlers (web/api.py /api/export/json + /api/export/parallels/json)
AND Phase 78 /api/search + Phase 80 /api/parallels import these functions; modifying
_serialize_item() updates download AND API in lockstep.

Architecture decisions locked in 77-01-PLAN.md (deviations from 77-CONTEXT.md):
    - `domains: list[str]` (plural, forward-compatible) instead of D-01 singular `domain`
    - Image URL is server-relative `/api/nli_image_by_sysid/{sys_id}?page={p_num-1}` or null
      (CONTEXT.md D-08 was based on a misconception: display['img'] is a page number, NOT a URL)
    - image_url is null where no image route answers (Oxford, Mosseri, unmeasured libraries)
      and names the page's own volume -- see page_image_route below (2026-11-28)
    - chunk_index is 0-based (matches existing `for i, ...` loop in lab_composition_search)
    - D-13 Path A: consume `chunk_hits` field that Plan 02 added to results_map[uid]
    - HIGH-05: DO NOT call .close() on the FJMS service -- it is a module-level singleton at
      shared/fjms_service.py:3160-3169; close is reserved for reset_fjms_service()
    - HIGH-06: filename builders use MILLISECOND resolution so consecutive same-second
      calls produce distinct filenames (EXPORT-04). Prior second-resolution scheme collided.

The serializer is read-only. It does not mutate inputs. It calls existing helpers:
    - shared_export_utils.remove_highlight_markers (strip *term* markers)
    - meta_mgr.parse_full_id_components (header -> {sys_id, ie_id, p_num, fl_id})
    - shared.fjms_service for batch domain/catalog lookup (graceful when fjms unavailable)
    - genizah_core.get_library_display for library full names (graceful when import fails)

Memory note (LOW-02): the parallels code path consumes `chunk_hits` populated by Plan 02
in genizah_core. Each chunk_hit tuple includes a manuscript_snippet substring of the
already-retained `content` string; per-result memory grows by O(hits x snippet_len) but
is bounded by what's already in memory. No new pressure beyond Plan 02's STRIDE T-77.02-02.
"""

from __future__ import annotations

import itertools
import logging
import re
from datetime import datetime, timezone
from typing import Any, Optional

# Phase 85 D-14 (SYNTH-06): is_synthetic field is the single source of truth
# for synthetic-vs-real classification on /api/search, /api/browse, and
# /api/parallels response items. Skill consumers branch on this field for
# browse-honesty annotations (see docs/SEARCH_API.md).
from shared.synthetic_sys_id import is_synthetic_sys_id
# Phase 95 REQ-9 defense-in-depth: filter LOCAL items from /api/* payloads.
from shared.local_sys_id import is_local_sys_id
from shared.sys_id_patterns import CORPUS_SYS_ID_RE

logger = logging.getLogger(__name__)

# Schema version -- bump if envelope/item shape changes incompatibly.
# Phase 77 ships with version 1; Phase 78+ inherit unchanged.
SCHEMA_VERSION = 1


# -----------------------------------------------------------------------------
# A page's image address (/api/search image_url, /api/browse image.url)
# -----------------------------------------------------------------------------
#: The libraries whose pages NLI's route (/api/nli_image_by_sysid, by the page's place in its
#: volume's current manifest) never answered on the live site, 2026-11-28: Oxford (0 of 3),
#: Mosseri (0 of 4), Lehmann (0 of 4), Geneva (0 of 3) -- NLI's manifests list no image of
#: theirs it serves. Every other library measured answered: CUL, JTS, RNL, BL, AIU, NLI, Katz,
#: HAS, Strasbourg, Lutzki, RSL, Vienna, Columbia and InstFrance 3 of 3 (or more) each;
#: HUC 1 of 4. tests/test_api_page_image_route.py.
#: The API keeps NLI's route for a library not measured (the best-effort address R-PR-01
#: promises); the plain record pages link only measured libraries
#: (web/transcription_page.py::NLI_IMAGE_LIBRARIES, PR #166), since a reader follows the link.
PAGE_IMAGE_NO_NLI_LIBRARIES = frozenset({'Oxford', 'Mosseri', 'Lehmann', 'Geneva'})


def page_image_route(sys_id, p_num, library_code, *, volume_suffix: int = 1,
                     canvas_offset: Optional[int] = 0, volume_known: bool = True):
    """``(url, provider)`` of a page's image for the public API, or ``(None, None)`` where no
    route was seen to answer.

    - Manchester: ``/api/manchester_image`` (3 of 3). Its canvases run through all the volumes,
      so a page is at its index plus ``canvas_offset``, the earlier volumes' pages (as Browse
      offsets it, web/components/image_resolution.py); 0 in volume 1. A later volume whose
      offset is not known (``None``): none.
    - A library in PAGE_IMAGE_NO_NLI_LIBRARIES, no library, an unusable page number, or a volume
      the volume map does not tell apart (``volume_known=False``): none. Oxford's own route
      answered an HTML page (the Bodleian's bot check), 3 of 3.
    - Any other library: ``/api/nli_image_by_sysid/<sys_id>?page=<p-1>``, with ``&suffix=<n>``
      for a page in a later volume (its own manifest; without it, volume 1's image at that
      place). CUL and JTS too: /api/cambridge_image and /api/jts_image take no volume, and
      /api/jts_image did not answer for a JTS manuscript without JTS's own images.

    Never an address built from the page's FL id: NLI renumbered its image ids, and the
    index's locators carry the old ones.
    """
    if not sys_id or not volume_known:
        return (None, None)
    try:
        page_idx = int(p_num) - 1
    except (ValueError, TypeError):
        return (None, None)
    if page_idx < 0 or not library_code or library_code in PAGE_IMAGE_NO_NLI_LIBRARIES:
        return (None, None)
    if library_code == 'Manchester':
        if int(volume_suffix or 1) == 1:
            canvas_offset = 0
        if canvas_offset is None:
            return (None, None)
        return (f'/api/manchester_image/{sys_id}?page={page_idx + int(canvas_offset)}', 'manchester')
    suffix = f'&suffix={int(volume_suffix)}' if int(volume_suffix or 1) > 1 else ''
    return (f'/api/nli_image_by_sysid/{sys_id}?page={page_idx}{suffix}', 'nli')


def canvas_offset(volumes, suffix: int) -> Optional[int]:
    """The pages of the volumes before ``suffix`` (their ``transcription_pages``, as Browse adds
    them for Manchester); 0 for volume 1; None when one of them does not say."""
    if suffix <= 1:
        return 0
    earlier = [v for v in volumes if int(v.get('suffix') or 1) < suffix]
    if any(not isinstance(v.get('transcription_pages'), int) for v in earlier):
        return None
    return sum(v['transcription_pages'] for v in earlier)


def _volume_of(sys_id, ie_id) -> tuple[int, Optional[int], bool]:
    """``(suffix, canvas_offset, volume_known)`` of the volume ``ie_id`` names, from the volume
    map (shared/browse_map_utils.py, as genizah_core.resolve_volume_suffix reads it). A
    manuscript the map has no volumes for is one volume; an IE not among the volumes it does
    have is not known (its manifest cannot be told from volume 1's)."""
    try:
        from shared.browse_map_utils import _load_ie_volume_map
        volumes = (_load_ie_volume_map().get(sys_id) or {}).get('volumes') or []
    except Exception:
        volumes = []
    if not volumes:
        return (1, 0, True)
    for volume in volumes:
        if volume.get('ie_id') == ie_id:
            suffix = int(volume.get('suffix') or 1)
            return (suffix, canvas_offset(volumes, suffix), True)
    return (1, 0, not ie_id)


# -----------------------------------------------------------------------------
# Filename uniqueness counter (HIGH-06)
# -----------------------------------------------------------------------------
# Module-level monotonic counter ensures consecutive same-millisecond calls also
# produce distinct filenames (extreme edge case but covered). The counter is
# combined with the millisecond timestamp so filenames remain time-sortable.
_filename_counter = itertools.count()


# -----------------------------------------------------------------------------
# Private helpers
# -----------------------------------------------------------------------------

# MUST-FIX 94-02-A -- Shared sys_id regex for batch resolution. CORPUS
# namespace only: LOCAL rows are dropped by ``_is_local_item`` and must never
# resolve here. See shared/sys_id_patterns.py for why this must not be
# widened to 97 -- an unanchored 99-only pattern MIS-MATCHES inside a LOCAL
# id (6.36% of them), which is why the anchored shared constant is used.
_SYS_ID_REGEX = CORPUS_SYS_ID_RE


def _is_local_item(result: dict) -> bool:
    """Return True if a result row is a LOCAL hit (REQ-9 defense-in-depth).

    Web Tantivy has no LOCAL data today, but the helper is shared and a
    belt-and-suspenders gate avoids future regressions.
    """
    display = result.get('display', {}) or {}
    sys_id = display.get('id', '') or result.get('sys_id', '') or ''
    library_code = display.get('library_code', '') or ''
    return library_code == 'LOCAL' or is_local_sys_id(sys_id)


# A whole-manuscript or codicological-part document's uid. /api/browse takes only a
# page's IE{N}_P{M}_FL{K} and refuses these (400 locator_conflict), so a result item
# never carries one: such a row is given as the page its match starts on when the
# engine placed it (Composition's match_page_uid / match_page_header), else with
# `uid` null and the locator of its raw_header -- the document's first page.
_AGGREGATE_UID_PREFIXES = ('sys:', 'part:')


def _match_page(result: dict) -> Optional[tuple[str, str]]:
    """(uid, header) of the page an aggregate row's match starts on, or None: for a
    page's own row, and for an aggregate row the engine did not place."""
    if not str(result.get('uid') or '').startswith(_AGGREGATE_UID_PREFIXES):
        return None
    uid, header = result.get('match_page_uid'), result.get('match_page_header')
    if isinstance(uid, str) and uid and isinstance(header, str) and header:
        return uid, header
    return None


def _public_uid(result: dict) -> Optional[str]:
    """The item's `uid`: the row's own, the page its match starts on for an aggregate
    row, or None for an aggregate row that names no page."""
    uid = result.get('uid', '') or ''
    if not str(uid).startswith(_AGGREGATE_UID_PREFIXES):
        return uid
    page = _match_page(result)
    return page[0] if page else None


def _locating_header(result: dict) -> str:
    """The header a row is located and grouped by: its match page's for an aggregate
    row the engine placed, else its raw_header. Always the same page as _public_uid."""
    page = _match_page(result)
    return page[1] if page else (result.get('raw_header', '') or '')


def _extract_sys_id_for_batch(result: dict, meta_mgr=None) -> str:
    """MUST-FIX 94-02-A -- Shared sys_id resolution chain for batch lookups.

    Mirrors ``_serialize_item``'s SEED-002 fallback so the batch builder
    in ``serialize_search_payload`` resolves the same sys_id as the
    per-item serializer. Without this, compacted rows (post
    ``_compact_search_result_row`` -- display dict stripped) yield an
    empty sys_ids list to the FJMS domain batch, and the ``domains``
    key is empty for every item that reached the export path through
    the session payload.

    Resolution order:
      1. Top-level ``result['sys_id']`` (preserved by compaction allowlist)
      2. ``result['display']['id']`` (live, pre-compaction)
      3. ``raw_header`` regex match (``99\\d{8,}``)
      4. ``uid`` parsed via ``meta_mgr.parse_full_id_components(uid)`` when available
    """
    if not isinstance(result, dict):
        return ''
    sid = result.get('sys_id')
    if isinstance(sid, str) and sid.strip():
        return sid.strip()
    display = result.get('display') or {}
    if isinstance(display, dict):
        did = display.get('id')
        if isinstance(did, str) and did.strip():
            return did.strip()
    raw = _locating_header(result)
    if isinstance(raw, str) and raw:
        m = _SYS_ID_REGEX.search(raw)
        if m:
            return m.group(1)
    uid = result.get('uid') or ''
    if uid and meta_mgr is not None:
        try:
            parsed = meta_mgr.parse_full_id_components(uid) or {}
            sid2 = parsed.get('sys_id')
            if isinstance(sid2, str) and sid2.strip():
                return sid2.strip()
        except Exception:
            pass
    return ''


def _extract_match_terms(snippet: Optional[str]) -> list[str]:
    """D-03: Extract unique *term* markers in order of first appearance.

    Snippet 'foo *bar* baz *qux* *bar*' -> ['bar', 'qux'] (deduped, in-order).
    """
    if not snippet:
        return []
    found = re.findall(r'\*([^*]+)\*', snippet)
    seen: set[str] = set()
    out: list[str] = []
    for t in found:
        if t and t not in seen:
            seen.add(t)
            out.append(t)
    return out


def _build_image_url(
    sys_id: Optional[str],
    p_num: Optional[str],
    library_code: Optional[str] = None,
    ie_id: Optional[str] = None,
) -> Optional[str]:
    """A search hit's ``image_url``: :func:`page_image_route` for its page, in the volume its
    locator's IE names. None for a metadata-only hit (no page) and where no route answers.
    Until 2026-11-28 it ignored the volume and sent Manchester and Mosseri to NLI's route,
    which answers neither."""
    if not sys_id or not p_num:
        return None
    suffix, canvas_offset, volume_known = _volume_of(sys_id, ie_id)
    url, _provider = page_image_route(sys_id, p_num, library_code, volume_suffix=suffix,
                                      canvas_offset=canvas_offset, volume_known=volume_known)
    return url


def _browse_volume(page: Any) -> tuple[int, Optional[int], bool]:
    """``(suffix, canvas_offset, volume_known)`` of a BrowsePage, as Browse reads its volume
    (web/services.py: ``volume_suffix`` from the volume map, 1 when the map has no entry). A
    page whose IE is not among the volumes the map lists for its manuscript is not known."""
    volumes = getattr(page, 'volumes', None)
    volumes = [v for v in volumes if isinstance(v, dict)] if isinstance(volumes, (list, tuple)) else []
    volume_ie = getattr(page, 'volume_ie', None)
    known = not (volumes and volume_ie and volume_ie not in {v.get('ie_id') for v in volumes})
    try:
        suffix = int(getattr(page, 'volume_suffix', 1) or 1)
    except (TypeError, ValueError):
        suffix = 1
    return (suffix, canvas_offset(volumes, suffix), known)


def _safe_library_name(code: Optional[str]) -> str:
    """Resolve library code -> full English name; degrade gracefully on import failure."""
    if not code:
        return ''
    try:
        from shared.browse_map_utils import get_library_display
        return get_library_display(code, short=False, lang='en') or code
    except Exception:
        return code or ''


def _safe_fjms_lookups(sys_ids: list[str]) -> tuple[dict, dict]:
    """Batch domain + catalog lookup via shared.fjms_service. Graceful when unavailable.

    Returns (domain_batch, catalog_batch).
        domain_batch: dict[sys_id, list[domain_dict]] where domain_dict has 'domain', 'domain_heb' keys
        catalog_batch: dict[sys_id, catalog_dict] where catalog_dict has 'copy_date' key

    Both empty when fjms.is_available() returns False.

    HIGH-05: DO NOT call .close() on the returned service. shared/fjms_service.py:3160-3169
    returns a module-level singleton; closing it leaves subsequent callers (search
    enrichment, parallels enrichment, browse enrichment) with a closed connection.
    The serializer uses the service for the duration of the call but does not
    own the lifecycle. close() is reserved for shared.fjms_service.reset_fjms_service()
    which is called only when the fjms_enrichment.db sidecar file is replaced.
    """
    domain_batch: dict[str, list[dict]] = {}
    catalog_batch: dict[str, dict] = {}
    if not sys_ids:
        return domain_batch, catalog_batch
    try:
        from shared.fjms_service import get_fjms_service
        fjms = get_fjms_service(thread_safe=True)
        if fjms.is_available():
            try:
                domain_batch = fjms.get_domains_for_sys_ids(sys_ids) or {}
            except Exception as e:
                logger.warning(f"FJMS domain batch failed: {e}")
            for sid in sys_ids:
                try:
                    cat = fjms.get_catalog(sid)
                    if cat:
                        catalog_batch[sid] = cat
                except Exception:
                    pass  # Per-record failure is non-fatal; field falls back to None
        # HIGH-05: DO NOT close -- singleton is shared system-wide.
    except ImportError:
        # FJMS service not available; fields will be empty
        pass
    return domain_batch, catalog_batch


def _serialize_item(
    result: dict,
    *,
    meta_mgr: Any,
    domain_batch: dict[str, list[dict]],
    catalog_batch: dict[str, dict],
    # Phase 94 EXPORT-META-07 -- additive per-item enrichment flags.
    # MUST-FIX 94-02-B opt-in / D-11 public API stability: when BOTH
    # kwargs are None (public /api/search path), has_pgp and is_printed
    # are OMITTED from the returned dict entirely. When EITHER kwarg is
    # provided (export path), BOTH keys are ALWAYS boolean (never None,
    # never missing) per CONTEXT D-06.
    transcription_sys_ids: Optional[set] = None,
    printed_sys_ids: Optional[set] = None,
) -> dict:
    """Single source of truth for per-item shape (D-14 / EXPORT-03).

    Used by serialize_search_payload directly and by serialize_parallels_payload
    via _to_parallels_envelope_item which wraps a synthetic result dict.

    Per-item shape (D-01 modified, D-02, D-03, D-04):
        {uid, locator, score, shelfmark, title, library, domains, dating,
         snippet, excerpt, match_terms, image_url}

    Phase 94 EXPORT-META-07: OPTIONAL per-item additive flags ``has_pgp``
    and ``is_printed`` (always boolean per D-06) appear ONLY when at least
    one of ``transcription_sys_ids`` / ``printed_sys_ids`` is provided.
    """
    from shared_export_utils import remove_highlight_markers

    display = result.get('display', {}) or {}
    sys_id_raw = display.get('id', '') or ''

    # Locator from raw_header -- D-04 always-present, fields may be null. An aggregate
    # (sys:/part:) row: from the page its match starts on, the page `uid` names.
    raw_header = _locating_header(result)
    if raw_header and meta_mgr is not None:
        try:
            parsed = meta_mgr.parse_full_id_components(raw_header) or {}
        except Exception:
            parsed = {}
    else:
        parsed = {}
    final_sys_id = sys_id_raw or parsed.get('sys_id') or ''

    # SEED-002 fixup (2026-05-19): rehydrate display fields from meta_mgr when
    # the row carries the compact shape stored by web/export_state.py (no
    # display dict). Tier order matches web.export_service._resolve_result_display:
    #   Tier 2: result['sys_id'] (compactor-synthesized; the canonical path)
    #   Tier 3: raw_header regex (legacy / non-compacted rows)
    #   Tier 4: parse_full_id_components(uid) (legacy / sys-id-bearing uids)
    # When the sys_id resolves but meta_mgr returns Unknown, the shelfmark
    # falls back to ``ID: {sys_id}`` mirroring genizah_core.py:4925.
    if not display and meta_mgr is not None:
        _sid = ''
        explicit_sys = result.get('sys_id')
        if isinstance(explicit_sys, str) and explicit_sys:
            _sid = explicit_sys
        if not _sid and raw_header:
            try:
                m = CORPUS_SYS_ID_RE.search(raw_header)
                if m:
                    _sid = m.group(1)
            except Exception:
                _sid = ''
        if not _sid:
            uid_for_parse = result.get('uid', '') or ''
            if uid_for_parse:
                try:
                    parsed_uid = meta_mgr.parse_full_id_components(uid_for_parse) or {}
                    _sid = parsed_uid.get('sys_id') or ''
                except Exception:
                    _sid = ''
        if _sid:
            try:
                _meta = meta_mgr.get_meta_for_id(_sid)
                if isinstance(_meta, tuple) and len(_meta) >= 2:
                    _shelf = _meta[0] or f'ID: {_sid}'
                    _title = _meta[1] or ''
                else:
                    _shelf, _title = f'ID: {_sid}', ''
            except Exception:
                _shelf, _title = f'ID: {_sid}', ''
            try:
                _lib = meta_mgr.get_library_for_id(_sid) or ''
            except Exception:
                _lib = ''
            display = {
                'id': _sid,
                'shelfmark': _shelf,
                'title': _title,
                'library_code': _lib,
            }
            final_sys_id = final_sys_id or _sid

    # Snippet stripped + match_terms (D-03)
    snippet_raw = result.get('snippet', '') or ''
    snippet_clean = remove_highlight_markers(snippet_raw)
    match_terms = _extract_match_terms(snippet_raw)

    # Excerpt slice (D-02 -- no full_text field)
    full_text = result.get('full_text', '') or result.get('full_text_excerpt', '') or ''
    excerpt = full_text[:500] if full_text else ''

    # Library
    library_code = display.get('library_code', '') or ''
    library_name = _safe_library_name(library_code)

    # Domains (Plan 01 lock: plural list -- empty list when unknown)
    domains: list[str] = []
    if final_sys_id:
        domain_records = domain_batch.get(final_sys_id) or []
        domains = [d.get('domain', '') for d in domain_records if d.get('domain')]

    # Dating (FJMS catalog.copy_date; Hebrew text from FJMS)
    dating: Optional[str] = None
    if final_sys_id:
        cat = catalog_batch.get(final_sys_id) or {}
        dating = cat.get('copy_date') or None

    # Score -- round to 4 decimals
    score_raw = result.get('sort_score')
    if score_raw is None:
        score_raw = result.get('score', 0)
    try:
        score = round(float(score_raw or 0), 4)
    except (ValueError, TypeError):
        score = 0.0

    # Phase 94 EXPORT-META-07 / MUST-FIX 94-02-B -- additive boolean flags,
    # schema_version stays 1. Opt-in semantics: when both kwargs are None
    # (public /api/search path), OMIT both keys entirely. When EITHER kwarg
    # is provided (export path), BOTH keys are ALWAYS boolean (never None,
    # never missing) per D-06.
    _emit_enrichment_flags = (
        transcription_sys_ids is not None or printed_sys_ids is not None
    )

    out = {
        'uid': _public_uid(result),
        'locator': {
            'sys_id': final_sys_id or None,
            'volume_ie': parsed.get('ie_id'),
            'p_num': parsed.get('p_num'),
        },
        # Phase 85 SYNTH-06 / D-14 — top-level (NOT nested under locator per A3)
        # additive boolean flag: True iff sys_id is a Phase-85 synthetic 18-digit
        # "99 + InventoryId.zfill(10) + 000000" identifier. Skill consumers branch
        # on this for browse-honesty annotations (no NLI metadata for synthetic).
        # Schema version stays 1 (additive change per Phase 83 stability commitment).
        'is_synthetic': is_synthetic_sys_id(final_sys_id),
        'score': score,
        'shelfmark': display.get('shelfmark', '') or '',
        'title': display.get('title', '') or '',
        'library': {'code': library_code, 'name': library_name},
        'domains': domains,
        'dating': dating,
        'snippet': snippet_clean,
        'excerpt': excerpt,
        'match_terms': match_terms,
        # The page's place in its own volume; null where no image route answers (page_image_route)
        'image_url': _build_image_url(final_sys_id, parsed.get('p_num'), library_code, parsed.get('ie_id')),
    }
    # MUST-FIX 94-02-B: emit has_pgp/is_printed ONLY when caller opted in.
    # When the caller passes either set kwarg (the export path), BOTH keys
    # are emitted as booleans per D-06. When neither is passed (the public
    # /api/search path), both keys are absent so the prior response shape
    # is unchanged.
    if _emit_enrichment_flags:
        _trans_set = transcription_sys_ids or set()
        _printed_set = printed_sys_ids or set()
        out['has_pgp'] = bool(final_sys_id and final_sys_id in _trans_set)
        out['is_printed'] = bool(final_sys_id and final_sys_id in _printed_set)
    catalogue = result.get('catalogue')
    if catalogue:
        # A catalogue text search's row (catalogue plan §4.4): where its words were found.
        out['catalogue_source'] = catalogue.get('source', '')
        out['catalogue_field'] = catalogue.get('field', '')
        out['automatic_translation'] = bool(catalogue.get('automatic'))
        out['near_spelling'] = bool(catalogue.get('near'))
    if 'members' in result:
        # A search that read the scholarly editions (editions plan §3.5): one result per
        # page. The fields above are the best member's; these say what else matched.
        out['sources'] = list(result.get('sources') or [])
        out['page_identified'] = bool(result.get('page_identified', True))
        out['edition'] = public_edition(result.get('edition'))
        out['members'] = [_serialize_member(m, meta_mgr) for m in result.get('members') or []]
        if result.get('also_in'):
            # The same text in other manuscripts, folded into this result (fold_same_text).
            out['also_in'] = [{'sys_id': str(a.get('sys_id') or ''), 'shelfmark': str(a.get('shelfmark') or '')}
                              for a in result['also_in']]
    return out


# The fields of an edition record a reader or a client can use (shared/editions_search.py::
# edition_record): its version (`fgp:<id>` / `pgp:<id>`, the browse endpoint's `version`), the
# manuscript, whether its page was identified, and whom to credit; and whether it is an
# edition or a translation, with a translation's language (translations plan).
_PUBLIC_EDITION_KEYS = ('kind', 'id', 'version', 'sys_id', 'located', 'cross_page', 'credit',
                        'relation', 'language')


def public_edition(edition: Optional[dict]) -> Optional[dict]:
    """An edition record's public fields, or None for automatic text. ``relation`` is
    ``edition`` for a record kept from before the translations (it names no relation)."""
    if not edition:
        return None
    out = {k: edition.get(k) for k in _PUBLIC_EDITION_KEYS}
    out['relation'] = out['relation'] or 'edition'
    return out


def _serialize_member(member: dict, meta_mgr: Any) -> dict:
    """One matching text of a result (editions plan §3.5): which source, its own snippet,
    its locator, and its edition record (None for the automatic transcription)."""
    from shared_export_utils import remove_highlight_markers
    from shared.editions_search import source_label
    raw_header = member.get('raw_header', '') or ''
    parsed = {}
    if raw_header and meta_mgr is not None:
        try:
            parsed = meta_mgr.parse_full_id_components(raw_header) or {}
        except Exception:
            parsed = {}
    snippet_raw = member.get('snippet', '') or ''
    sys_id = (member.get('display') or {}).get('id') or parsed.get('sys_id') or None
    return {
        'source': source_label(member),
        'uid': member.get('uid', '') or '',
        'locator': {'sys_id': sys_id, 'volume_ie': parsed.get('ie_id'), 'p_num': parsed.get('p_num')},
        'snippet': remove_highlight_markers(snippet_raw),
        'match_terms': _extract_match_terms(snippet_raw),
        'edition': public_edition(member.get('edition')),
    }


def _utc_iso_now() -> str:
    """Generated-at ISO8601 UTC, second-resolution: '2026-04-27T15:30:42Z'."""
    return datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')


# -----------------------------------------------------------------------------
# Filename builders (EXPORT-04 -- HIGH-06 fix: millisecond resolution + counter)
# -----------------------------------------------------------------------------

def _filename_timestamp_with_ms() -> str:
    """Millisecond-resolution UTC timestamp + monotonic counter for filenames.

    Format: '2026-04-27T153042_837_n' where _837 is the millisecond and _n is
    a monotonically-incrementing counter (0, 1, 2, ...). The counter guarantees
    distinct filenames even if two calls land in the same millisecond -- extreme
    edge case but eliminates the failure mode entirely.

    EXPORT-04 / HIGH-06: prior revision used second-resolution and would collide
    on fast consecutive clicks (`time.sleep(1.0)` was hiding the bug in tests).
    This scheme makes the unit test `test_filename_uniqueness_consecutive` pass
    without sleeping at all.
    """
    now = datetime.now(timezone.utc)
    # %f produces microseconds; slice to first 3 chars for milliseconds.
    base = now.strftime('%Y-%m-%dT%H%M%S')
    ms = f"{now.microsecond // 1000:03d}"
    counter = next(_filename_counter)
    return f"{base}_{ms}_{counter}"


def build_search_filename() -> str:
    """Search download filename: 'genizah-search-{ts}.json'."""
    return f"genizah-search-{_filename_timestamp_with_ms()}.json"


def build_parallels_filename() -> str:
    """Parallels download filename: 'genizah-parallels-{ts}.json'."""
    return f"genizah-parallels-{_filename_timestamp_with_ms()}.json"


# -----------------------------------------------------------------------------
# Public: serialize_search_payload
# -----------------------------------------------------------------------------

def serialize_search_payload(
    results: list[dict],
    *,
    meta_mgr: Any,
    query: str = '',
    mode: str = 'text',
    gap: Optional[int] = None,
    filters: Optional[dict] = None,
    warnings: Optional[list[str]] = None,
    total: Optional[int] = None,
    # Phase 81A — when present, embedded verbatim under top-level `request`.
    # Phase 77 download path leaves this None to preserve back-compat.
    request_echo: Optional[dict] = None,
    # Phase 94 EXPORT-META-07 -- enrichment flags propagated to each item
    # via _serialize_item. When BOTH are None (public /api/search path),
    # the additive has_pgp/is_printed keys are OMITTED per D-11 (MUST-FIX
    # 94-02-B). When EITHER set is provided (export path), both keys are
    # emitted as booleans per D-06.
    transcription_sys_ids: Optional[set] = None,
    printed_sys_ids: Optional[set] = None,
    # MUST-FIX 94-02-A -- when provided, per-item ``domains`` populated
    # directly from this dict (sys_id -> List[str]) instead of doing a
    # fresh FJMS batch lookup. The session payload already has up-to-date
    # domains; this kwarg short-circuits the FJMS round-trip. When None,
    # falls back to FJMS lookup (the batch builder uses
    # ``_extract_sys_id_for_batch`` so compacted rows are not silently
    # dropped).
    result_domains: Optional[dict] = None,
) -> dict:
    """Phase 77 EXPORT-01/03. Same shape Phase 78 /api/search will inherit.

    Args:
        results: list of dicts as returned by SearchEngine.execute_search; each has
                 'display', 'snippet', 'full_text', 'sort_score', 'uid', 'raw_header'.
        meta_mgr: MetadataManager instance with parse_full_id_components(header).
        query: clean query string echoed in envelope (D-06).
        mode: search mode (text/Title/Shelfmark/Responsa) echoed (D-06).
        gap: word-gap parameter echoed when present (D-06).
        filters: page-level filter dict echoed (D-06).
        warnings: cascade-downgrade or cap-truncation warnings (D-07; always emitted as []).
        total: server-side total count when results is a paginated subset; defaults to len(results).

    Returns:
        Envelope dict per D-05/06/07/09/10. JSON-serializable with json.dumps(ensure_ascii=False).
    """
    # MUST-FIX 94-02-A -- short-circuit FJMS domain lookup when caller
    # supplied result_domains from the session payload. Skill consumers
    # of /api/search (no session) get the FJMS-batch behavior. The
    # _serialize_item consumer expects domain_batch in the shape
    # ``sys_id -> List[{'domain': str, ...}]``; convert the simpler
    # ``sys_id -> List[str]`` kwarg shape here.
    if result_domains is not None:
        domain_batch = {
            sid: [{'domain': d} for d in (dlist or [])]
            for sid, dlist in result_domains.items()
        }
        # No catalog batch on the short-circuit path -- the export path
        # does not need catalog.copy_date for dating; the JSON consumer
        # gets None for dating which is the documented behavior when
        # FJMS does not have a catalog row.
        catalog_batch = {}
    else:
        # MUST-FIX 94-02-A: use shared helper that survives compacted rows.
        sys_ids = [_extract_sys_id_for_batch(r, meta_mgr=meta_mgr) for r in results]
        sys_ids = [s for s in sys_ids if s]
        domain_batch, catalog_batch = _safe_fjms_lookups(sys_ids)

    # Phase 95 REQ-9 defense-in-depth — drop LOCAL items before serializing.
    # Web Tantivy has no LOCAL data today, but the helper is shared and a
    # belt-and-suspenders gate avoids future regressions.
    results = [r for r in results if not _is_local_item(r)]

    items = [
        _serialize_item(
            r,
            meta_mgr=meta_mgr,
            domain_batch=domain_batch,
            catalog_batch=catalog_batch,
            # Phase 94 EXPORT-META-07 thread-through:
            transcription_sys_ids=transcription_sys_ids,
            printed_sys_ids=printed_sys_ids,
        )
        for r in results
    ]

    envelope = {
        'schema_version': SCHEMA_VERSION,
        'source': 'search',
        'query': query or '',
        'mode': mode or 'text',
        'gap': gap,
        'filters': filters,
        'count': len(items),
        'total': total if total is not None else len(items),
        'warnings': list(warnings) if warnings else [],
        'generated_at': _utc_iso_now(),
        'results': items,
    }
    # Phase 81A — embed `request` echo block verbatim when supplied. None
    # for the Phase 77 download path preserves the original envelope shape.
    if request_echo is not None:
        envelope['request'] = request_echo
    return envelope


# -----------------------------------------------------------------------------
# Phase 79: serialize_browse_payload (sibling serializer per D-26)
# -----------------------------------------------------------------------------
#
# Same envelope conventions as serialize_search_payload (schema_version, source,
# generated_at, locator, warnings always present). Different `source` value
# ('browse' vs 'search') and a different shape (single page vs ranked list).
#
# R-PR-01 (D-14 reopened 2026-04-29): image.url is emitted UNCONDITIONALLY based
# on library_code. The serializer NEVER probes upstream availability and NEVER
# emits a probe-failure warning. Image URLs are best-effort; clients handle
# proxy failures via image.sources[] alternates.
#
# R-PR-09: serialize_browse_payload's signature is keyword-only. The locator
# block is built entirely from the resolved BrowsePage attributes; Plan 03's
# normalized locator is the source of truth before this call.


def _truncate_text_at_word_boundary(text: str, cap: int) -> tuple[str, bool]:
    """Truncate text at last word boundary <= cap; append U+2026 ellipsis.

    Returns (truncated_text, was_truncated). When len(text) <= cap, returns
    (text, False). Otherwise slices to cap, trims back to last whitespace
    boundary if one exists, and appends a single '…' character (NOT three dots).
    """
    if len(text) <= cap:
        return (text, False)
    sliced = text[:cap]
    # Trim back to last whitespace boundary if one exists.
    space_idx = sliced.rfind(' ')
    if space_idx > 0:
        sliced = sliced[:space_idx]
    return (sliced + '…', True)


def _build_pgp_subset(pgp: dict) -> dict:
    """Stable PGP metadata, including the selected text's source attribution.

    ``fragments``: the PGP document's fragments in PGP's order, ``{shelfmark, sys_id}`` each
    (``sys_id`` null where the fragment has no record here); several make a join, and a
    ``pgp_transcription`` is then the document's text. Languages are names, never letters."""
    from shared.document_service import split_pgp_languages
    return {
        'description':           pgp.get('description'),
        'tags':                  list(pgp.get('tags') or []),
        'document_type':         pgp.get('document_type'),
        'languages_primary':     split_pgp_languages(pgp.get('languages_primary')),
        'languages_secondary':   split_pgp_languages(pgp.get('languages_secondary')),
        'doc_date_original':     pgp.get('doc_date_original'),
        'doc_date_standard':     pgp.get('doc_date_standard'),
        'inferred_date_display': pgp.get('inferred_date_display'),
        'pgpid':                 pgp.get('pgpid'),
        'pgp_url':               pgp.get('pgp_url'),
        'transcription_source':  pgp.get('transcription_source'),
        'doc_relation':          pgp.get('doc_relation'),
        'fragments':             [{'shelfmark': f.get('shelfmark') or '', 'sys_id': f.get('sys_id') or None}
                                  for f in pgp.get('fragments') or []],
    }


def _build_fjms_subset(fjms: dict) -> dict:
    """R-07 stable shape (3 keys, D-08)."""
    return {
        'source_names':           list(fjms.get('source_names') or []),
        'has_measurements':       bool(fjms.get('has_measurements')),
        'has_visual_suggestions': bool(fjms.get('has_visual_suggestions')),
    }


def _build_nli_subset(nli: dict, page: Any) -> dict:
    """R-07 stable shape (2 keys, D-09).

    `physical_metadata` is a dict-or-None pre-shaped by shared/nli_crossref_service.
    `folio` is built upstream in Plan 02's service layer ({fl_id, folio_label, thumb_url}).
    Both inner values may be None — but the outer metadata.nli object is non-empty.
    """
    return {
        'physical_metadata': nli.get('physical_metadata'),
        'folio':             nli.get('folio'),
    }


def _build_browse_image(page: Any) -> dict:
    """Phase 79 D-13 image block. R-PR-01: NO upstream probe; NO probe-failure warning.

    image.url is :func:`page_image_route` for the page, in its own volume: null where no
    route was seen to answer (Oxford, Mosseri, libraries not measured, a Manchester
    manuscript of several volumes, a volume the map does not list). Until 2026-11-28 it was
    emitted for every page and named volume 1's image for a page in a later volume.
    image.sources[] MAY be [] when no usable URL exists (R-06).
    Each source entry has keys: url, provider, role, kind, fl_id, folio_label.
    role ∈ {iiif_proxy, external_viewer, companion_folio}; kind ∈ {image, viewer}.
    """
    suffix, canvas_offset, volume_known = _browse_volume(page)
    url, provider = page_image_route(
        getattr(page, 'sys_id', None),
        getattr(page, 'p_num', None),
        getattr(page, 'library_code', None),
        volume_suffix=suffix, canvas_offset=canvas_offset, volume_known=volume_known,
    )
    sources: list[dict] = []
    if url:
        sources.append({
            'url': url,
            'provider': provider,
            'role': 'iiif_proxy',
            'kind': 'image',
            'fl_id': getattr(page, 'fl_id', None),
            'folio_label': getattr(page, 'folio_label', None) or None,
        })
    # Companion folios — BrowsePage.cambridge_images is list of {url, fl_id, folio_label, ...}.
    for img in (getattr(page, 'cambridge_images', None) or []):
        if not isinstance(img, dict) or not img.get('url'):
            continue
        sources.append({
            'url': img['url'],
            'provider': getattr(page, 'external_provider', None) or 'cambridge',
            'role': 'companion_folio',
            'kind': 'image',
            'fl_id': img.get('fl_id'),
            'folio_label': img.get('folio_label'),
        })
    # External viewer (CUDL / Bodleian landing page) — kind=viewer per R-05.
    viewer = getattr(page, 'library_viewer_url', None)
    if isinstance(viewer, dict) and viewer.get('url'):
        sources.append({
            'url': viewer['url'],
            'provider': (viewer.get('library_abbrev') or 'external').lower() + '_viewer',
            'role': 'external_viewer',
            'kind': 'viewer',
            'fl_id': None,
            'folio_label': None,
        })
    return {'url': url, 'provider': provider, 'sources': sources}


def serialize_browse_payload(
    *,
    page: Any,
    pgp: Optional[dict],
    fjms: Optional[dict],
    nli: Optional[dict],
    text_cap: int = 4000,
    warnings: Optional[list] = None,
    edition: Optional[dict] = None,
) -> dict:
    """Phase 79 D-26 sibling serializer — same envelope conventions as serialize_search_payload.

    *edition* (editions plan §3.5, the request's ``version``): ``{'entry', 'resolved'}``
    (web/editions_assets.py::edition_for_page). The text is then that edition's own,
    ``text_source`` 'fgp_edition' / 'pgp_edition', and the envelope adds ``edition``.

    The `page` argument MUST be a `web.services.BrowsePage` dataclass instance
    (Plan 02 returns these from WebDataService.get_browse_page / _by_fl). The
    serializer reads attributes directly; no dict duck-typing.

    R-PR-01 (D-14 reopened): image.url is emitted unconditionally based on
    library_code. NO availability probe. NO probe-failure warning emission.
    Clients handle proxy failures via image.sources[] alternates.

    R-PR-09: signature is keyword-only with no requested-locator parameters.
    The locator block is built entirely from the resolved page's attributes.
    Plan 03's normalized locator is the source of truth before this call.

    Args:
        page: BrowsePage dataclass instance (web.services.BrowsePage).
        pgp: PGP enrichment dict or None — None means PGP unavailable for this sys_id.
            When dict, may contain 'page_section_text' for text-source override (D-10).
        fjms: FJMS catalog enrichment dict or None.
        nli: NLI crossref enrichment dict or None.
        text_cap: char cap for the text field (D-11). Default 4000; Plan 03 may
            override per-request via ?text_cap=N (clamped to [100, 10000]).
        warnings: caller-supplied warnings (e.g., enrichment_timeout, volume_ie_defaulted).
            transcription_truncated is appended internally on truncation.

    Returns:
        Envelope dict per D-06 with keys: schema_version, source='browse',
        generated_at, locator (uid/sys_id/volume_ie/p_num/fl_id), page_indexing,
        shelfmark, title, library, text, text_source, text_truncated, metadata
        (pgp/fjms/nli), image, warnings.
    """
    warnings_list = list(warnings) if warnings else []

    # Locator (R-04: fl_id always echoed). Read from resolved BrowsePage.
    locator = {
        'uid':       getattr(page, 'uid', None) or None,
        'sys_id':    getattr(page, 'sys_id', None) or None,
        'volume_ie': getattr(page, 'volume_ie', None),
        'p_num':     getattr(page, 'p_num', None),
        'fl_id':     getattr(page, 'fl_id', None),
    }

    # Text + text_source (D-10). PGP page-scoped transcription wins; else snippet; else none.
    raw_text = getattr(page, 'text', None) or ''
    edition_out = None
    if edition is not None:
        entry, resolved = edition['entry'], edition['resolved']
        raw_text = resolved.get('original') or ''
        # An edition's or a translation's own text (translations plan): 'pgp_translation' ...
        relation = resolved.get('relation') or entry.get('relation') or 'edition'
        text_source = f"{resolved.get('kind')}_{relation}"
        edition_out = {
            'kind': resolved.get('kind'), 'id': str(resolved.get('id')),
            'version': resolved.get('version'),
            'credit': entry.get('credit') or resolved.get('credit'),
            'page_identified': bool(entry.get('page_uid')),
            'relation': relation,
            'language': resolved.get('language') or entry.get('language'),
        }
        if resolved.get('kind') == 'pgp':
            # Its own document's fragments (web/search_api.py::_edition_fragments); None: not read.
            fragments = resolved.get('fragments')
            edition_out['fragments'] = None if fragments is None else [
                {'shelfmark': f.get('shelfmark') or '', 'sys_id': f.get('sys_id') or None} for f in fragments]
    elif pgp and pgp.get('page_section_text'):
        raw_text = pgp['page_section_text']
        text_source = 'pgp_transcription'
    elif raw_text:
        text_source = 'snippet'
    else:
        text_source = 'none'
    text, text_truncated = _truncate_text_at_word_boundary(raw_text, text_cap)
    if text_truncated:
        warnings_list.append({
            'code': 'transcription_truncated',
            'message': f'transcription text truncated at {text_cap} chars',
        })

    # Metadata groups (R-07: each is None or fully-populated; never {}).
    metadata = {
        'pgp':  _build_pgp_subset(pgp)       if pgp  is not None else None,
        'fjms': _build_fjms_subset(fjms)     if fjms is not None else None,
        'nli':  _build_nli_subset(nli, page) if nli  is not None else None,
    }

    # Image (D-12, D-13, D-14 REOPENED — best-effort URL, no probe).
    image = _build_browse_image(page)

    envelope = {
        'schema_version':  SCHEMA_VERSION,
        'source':          'browse',
        'generated_at':    _utc_iso_now(),
        'locator':         locator,
        'page_indexing':   '1-based',
        # Phase 85 SYNTH-06 / D-14 — top-level (NOT nested under locator per A3)
        # additive boolean flag matching the per-item flag on /api/search results.
        # Schema version stays 1 (additive change per Phase 83 stability commitment).
        'is_synthetic':    is_synthetic_sys_id(getattr(page, 'sys_id', None)),
        'shelfmark':       getattr(page, 'shelfmark', None) or '',
        'title':           getattr(page, 'title', None) or '',
        'library': {
            'code': getattr(page, 'library_code', None) or '',
            'name': _safe_library_name(getattr(page, 'library_code', None)),
        },
        'text':            text,
        'text_source':     text_source,
        'text_truncated':  text_truncated,
        'metadata':        metadata,
        'image':           image,
        'warnings':        warnings_list,
    }
    if edition_out is not None:
        envelope['edition'] = edition_out
    return envelope


# -----------------------------------------------------------------------------
# Public: serialize_parallels_payload
# -----------------------------------------------------------------------------

def _group_parallels_by_sys_id(items: list[dict], *, meta_mgr: Any,
                               order_key: str = None) -> list[dict]:
    """Group raw parallels items by sys_id derived from raw_header. D-13 grouping core.

    Returns sorted-descending list of group dicts:
        {sys_id, representative, items: [...], aggregate_score: float}

    `aggregate_score` is ALWAYS the sum of each row's `score` -- matched
    letters -- because it becomes the envelope's `sort_score`, which
    `_serialize_item` in turn emits as the item's top-level `score`. One scale,
    every method, every response.

    `order_key` decides ONLY the order of the returned groups, and defaults to
    the same aggregate. The multi-witness passage path passes `'fusion_score'`:
    the rows were selected by rank fusion, so ordering them by raw matched
    letters would present a ranking nothing produced. The fusion value is
    reported per group under `witness_fusion.fusion_score`.

    These were ONE parameter until a review found the consequence: summing
    fusion into `aggregate_score` turned the public `score` field into ~0.03
    on multi-witness responses, silently redefining a documented field that
    the UI badges and the export columns read.

    A consumer sorting a multi-witness response by `score` therefore gets a
    different order than the array's. That is deliberate and documented; the
    alternative was a `score` that means two different things.
    """
    groups: dict[str, dict] = {}
    for item in items:
        # An aggregate row belongs to the manuscript of the page its match starts on
        # (an Oxford part can span manuscripts): the one its item's locator names.
        raw_header = _locating_header(item)
        parsed = {}
        if raw_header and meta_mgr is not None:
            try:
                parsed = meta_mgr.parse_full_id_components(raw_header) or {}
            except Exception:
                parsed = {}
        sys_id = parsed.get('sys_id') or 'unknown'
        grp = groups.setdefault(sys_id, {
            'sys_id': sys_id,
            'representative': item,
            'items': [],
            'aggregate_score': 0.0,
        })
        grp['items'].append(item)
        # Plan 01 lock: SUM aggregation across uids in same sys_id
        try:
            grp['aggregate_score'] += float(item.get('score', 0.0) or 0.0)
        except (ValueError, TypeError):
            pass
        if order_key:
            try:
                grp['_order'] = grp.get('_order', 0.0) + float(
                    item.get(order_key, 0.0) or 0.0)
            except (ValueError, TypeError):
                pass

    def _rank(g: dict) -> float:
        return float(g.get('_order', g['aggregate_score']) if order_key
                     else g['aggregate_score'])

    ordered = sorted(groups.values(), key=_rank, reverse=True)
    for g in ordered:
        g.pop('_order', None)   # internal; never reaches the envelope
    return ordered


def _sort_parallels_groups(groups: list[dict], sort: str) -> list[dict]:
    """Re-order sys_id groups under a caller-chosen `sort`.

    Applied AFTER grouping because `witness_count` is a UNION across the
    group's rows, not a sum: a manuscript found on three pages by one witness
    is one witness, and `aggregate_score`-style summing would report three.

    `'fused'` is a no-op -- `_group_parallels_by_sys_id` already ordered the
    groups by the score key it was given, which the multi-witness path sets
    to `fusion_score`.
    """
    from shared.passage_fusion import group_stats

    if sort == 'witness_count':
        return sorted(groups, key=lambda g: (
            group_stats(g.get('items') or [])['witness_count'],
            float(g.get('aggregate_score') or 0.0),
        ), reverse=True)
    if sort == 'best_match':
        # "Which manuscript contains the strongest single match", as against
        # "which is pointed at by the most witnesses".
        #
        # From `best_witness_score`, NOT from `score`. `fuse()` deliberately
        # leaves the RANK WINNER's score in `score`, so that the number
        # beside a row describes the span the row actually highlights: a
        # record found at rank 1 by a 400-letter witness and at rank 31 by a
        # 900-letter one renders the short witness. Ordering by `score`
        # therefore ranked by whichever contributor won on RANK -- which is
        # what `fused` already does -- and contradicted both the field's
        # documented meaning and the `best_witness_score` this same
        # serializer emits two functions below under `witness_fusion`.
        return sorted(groups, key=lambda g: (
            group_stats(g.get('items') or [])['best_witness_score'],
            float(g.get('aggregate_score') or 0.0),
        ), reverse=True)
    return groups


def _to_parallels_envelope_item(
    group: dict,
    *,
    meta_mgr: Any,
    domain_batch: dict,
    catalog_batch: dict,
    with_witness_fusion: bool = False,
) -> dict:
    """Convert a sys_id group to a parallels envelope item with matches[]. D-13.

    Wraps the shared _serialize_item by building a synthetic "result-like" dict
    from the representative item, then adds the parallels-specific `matches` array.
    """
    from shared_export_utils import remove_highlight_markers

    rep = group['representative']
    sys_id = group['sys_id']

    # Build a synthetic result dict the shared _serialize_item can consume.
    # Use rep['raw_header'] and synthesize a minimal display from meta_mgr if missing.
    synth: dict = dict(rep)
    synth['sort_score'] = round(group['aggregate_score'], 4)
    if 'display' not in synth or not synth['display']:
        shelf = ''
        title = ''
        lib_code = ''
        if meta_mgr is not None and sys_id and sys_id != 'unknown':
            try:
                meta = meta_mgr.get_meta_for_id(sys_id)
                if isinstance(meta, tuple) and len(meta) >= 2:
                    shelf, title = meta[0] or '', meta[1] or ''
                try:
                    lib_code = meta_mgr.get_library_for_id(sys_id) or ''
                except Exception:
                    lib_code = ''
            except Exception:
                pass
        synth['display'] = {
            'id': sys_id if sys_id != 'unknown' else '',
            'shelfmark': shelf,
            'title': title,
            'library_code': lib_code,
        }

    # Map parallels-shape fields to search-shape so _serialize_item produces
    # a meaningful snippet/excerpt/match_terms. Parallels items use 'text'
    # (manuscript snippet WITH *term* markers) and either 'full_text' (lab
    # mode, line 1488) or 'content' (standard mode does not surface this) --
    # fall back to 'text' when neither is present so excerpt is non-empty.
    if not synth.get('snippet'):
        synth['snippet'] = rep.get('text', '') or ''
    if not synth.get('full_text'):
        synth['full_text'] = (
            rep.get('full_text', '')
            or rep.get('content', '')
            or rep.get('text', '')
            or ''
        )

    item = _serialize_item(
        synth,
        meta_mgr=meta_mgr,
        domain_batch=domain_batch,
        catalog_batch=catalog_batch,
    )
    # Phase 94 EXPORT-META-07 / D-10: parallels envelope shape does NOT
    # inherit search-side additive flags. With the opt-in / MUST-FIX
    # 94-02-B semantics ``_serialize_item`` does not emit the keys when
    # both kwargs are None (the path this function takes), so this strip
    # is defense-in-depth against future callers that opt in here. The
    # negative regression test tests/test_parallels_envelope_no_pgp_keys.py
    # pins the contract.
    item.pop('has_pgp', None)
    item.pop('is_printed', None)

    # D-13 matches[] -- consume Plan 02's chunk_hits when it is a list of
    # per-chunk tuples (lab_composition_search path). Two collision cases fall
    # through to the Path B degenerate single-match:
    #   1. chunk_hits is missing/empty (legacy callers, future producers).
    #   2. chunk_hits is an int -- search_composition_logic uses the same key
    #      name for a chunk-COUNT counter (genizah_core.py:7651, 7740, 7854).
    #      Iterating an int raises TypeError; defensively skip and degrade.
    # Group-level dedup: NLI sometimes catalogs the same physical manuscript
    # under multiple Alma uids on the same sys_id. Per-uid dedup in core can't
    # catch this because each uid has its own rec. Keep the highest-scoring
    # match per (chunk_index, stripped_snippet) within the group.
    seen: dict[tuple[Optional[int], str], int] = {}
    matches: list[dict] = []

    def _push_match(entry: dict) -> None:
        key = (entry.get('chunk_index'), entry.get('manuscript_snippet') or '')
        existing_idx = seen.get(key)
        if existing_idx is None:
            seen[key] = len(matches)
            matches.append(entry)
        elif entry.get('score', 0) > matches[existing_idx].get('score', 0):
            matches[existing_idx] = entry

    for sub in group['items']:
        chunk_hits = sub.get('chunk_hits')
        if isinstance(chunk_hits, list) and chunk_hits:
            for tup in chunk_hits:
                # Tuple shape: (chunk_index, source_chunk_text, score, manuscript_snippet)
                if len(tup) < 4:
                    continue
                ch_idx, ch_text, ch_score, ms_snip = tup[0], tup[1], tup[2], tup[3]
                _push_match({
                    'chunk_index': int(ch_idx) if isinstance(ch_idx, (int, float)) else None,
                    'source_chunk_text': ch_text or '',
                    'manuscript_snippet': remove_highlight_markers(ms_snip or ''),
                    'score': round(float(ch_score or 0), 4),
                })
        else:
            # Path B fallback (degenerate single match) -- triggers for callers
            # without Plan 02 attribution AND for the standard-mode int-counter
            # collision described above.
            _push_match({
                'chunk_index': None,
                'source_chunk_text': sub.get('source_ctx', '') or '',
                'manuscript_snippet': remove_highlight_markers(sub.get('text', '') or ''),
                'score': round(float(sub.get('score', 0.0) or 0.0), 4),
            })
    # Sort by chunk_index (ascending; None goes first) for stable, readable output.
    matches.sort(key=lambda m: (m.get('chunk_index') is not None, m.get('chunk_index') or 0))
    item['matches'] = matches

    # Multi-witness facts, NESTED under one key and emitted only when this
    # group actually carries them.
    #
    # Do NOT be tempted to add `witness_count` / `fusion_score` as bare
    # top-level item keys. `_serialize_item` emits a FIXED key set shared with
    # /api/search, and tests/test_search_serializer.py::
    # test_search_and_parallels_share_item_shape pins the difference between
    # the two shapes at exactly {'matches'}. Bare keys here would break the
    # CHUNK path's contract as well, for a field the chunk path never
    # produces. One nested, conditional key leaves every existing fixture
    # untouched.
    if with_witness_fusion:
        from shared.passage_fusion import group_stats
        stats = group_stats(group.get('items') or [])
        if stats['witness_count']:
            item['witness_fusion'] = {
                'witness_count': stats['witness_count'],
                'witness_ids': stats['witness_ids'],
                'fusion_score': round(stats['fusion_score'], 6),
                # The strongest single match any witness made on this
                # manuscript. NOT the same as `score`, which sums the
                # matched letters of the witness each row actually renders --
                # a row shows one witness's highlighted span, so a score from
                # another would describe text the reader cannot see.
                'best_witness_score': round(stats['best_witness_score'], 2),
            }
    return item


def serialize_parallels_payload(
    main_results: list[dict],
    filtered_results: Optional[list[dict]] = None,
    *,
    meta_mgr: Any,
    source_text: str = '',
    chunk_size: Optional[int] = 5,
    mode: str = 'exact',
    max_freq: Optional[float] = None,
    boundary_options: Optional[dict] = None,
    warnings: Optional[list[str]] = None,
    # Phase 81A — when present, embedded verbatim under top-level `request`.
    # Phase 77 download path leaves this None to preserve back-compat.
    request_echo: Optional[dict] = None,
    # Multi-witness passage search. Both default to today's behaviour, so
    # every existing caller -- the whole chunk path included -- is unchanged.
    # `order_key` reorders the groups WITHOUT touching aggregate_score /
    # sort_score / score, which stay matched letters on every path.
    order_key: Optional[str] = None,
    sort: Optional[str] = None,
    with_witness_fusion: bool = False,
) -> dict:
    """Phase 77 EXPORT-02/03. Same shape Phase 80 /api/parallels will inherit.

    Args:
        main_results: list of raw parallels result dicts (each has raw_header, score,
                      source_ctx, text, optionally chunk_hits per Plan 02).
        filtered_results: separate list of high-frequency / filtered hits per D-11.
        meta_mgr: MetadataManager for parse_full_id_components and get_meta_for_id.
        source_text: the input composition text echoed in envelope (D-06).
        chunk_size, mode, max_freq, boundary_options: search parameters echoed (D-06).
        warnings: any cascade-downgrade or restored-from-history warnings (D-07).

    Returns:
        Envelope dict with separate `results` (main, sorted desc by aggregate_score)
        and `filtered` arrays per D-11. Each item has matches[] per D-13.
    """
    filtered_results = filtered_results or []

    main_groups = _group_parallels_by_sys_id(main_results, meta_mgr=meta_mgr,
                                             order_key=order_key)
    filt_groups = _group_parallels_by_sys_id(filtered_results, meta_mgr=meta_mgr,
                                             order_key=order_key)
    if sort:
        main_groups = _sort_parallels_groups(main_groups, sort)
        filt_groups = _sort_parallels_groups(filt_groups, sort)

    # Batch lookups across both groups
    all_sys_ids = list({
        g['sys_id'] for g in (main_groups + filt_groups)
        if g['sys_id'] and g['sys_id'] != 'unknown'
    })
    domain_batch, catalog_batch = _safe_fjms_lookups(all_sys_ids)

    main_envelope = [
        _to_parallels_envelope_item(
            g, meta_mgr=meta_mgr,
            domain_batch=domain_batch, catalog_batch=catalog_batch,
            with_witness_fusion=with_witness_fusion,
        )
        for g in main_groups
    ]
    filt_envelope = [
        _to_parallels_envelope_item(
            g, meta_mgr=meta_mgr,
            domain_batch=domain_batch, catalog_batch=catalog_batch,
            with_witness_fusion=with_witness_fusion,
        )
        for g in filt_groups
    ]

    envelope = {
        'schema_version': SCHEMA_VERSION,
        'source': 'parallels',
        'source_text': source_text or '',
        'chunk_size': chunk_size,
        'mode': mode or 'exact',
        'max_freq': max_freq,
        'boundary_options': boundary_options,
        'count': len(main_envelope),
        'total': len(main_envelope),
        'warnings': list(warnings) if warnings else [],
        'generated_at': _utc_iso_now(),
        'results': main_envelope,
        'filtered': filt_envelope,
    }
    # Phase 81A — embed `request` echo block verbatim when supplied. None
    # for the Phase 77 download path preserves the original envelope shape.
    if request_echo is not None:
        envelope['request'] = request_echo
    return envelope
