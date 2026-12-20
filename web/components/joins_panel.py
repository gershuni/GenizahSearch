# -*- coding: utf-8 -*-
"""
Fragment Joins Panel Component

Shows connected fragments for a manuscript and allows creating new joins.
Uses the simplified pairwise joins model with connected components.
"""

import asyncio
import logging
from nicegui import run, ui
from web.tool_icons import tool_icon
from web.translations import tr, is_rtl
from shared.sys_id_patterns import CORPUS_SYS_ID_RE
from web.components.shelf_pick import shelf_pick_button
from shared.shelfmark_tree_limits import limit_for
from web.feature_flags import WEB_PUZZLE_ENABLED
from web.auth_state import GlobalAuthState
from web.supabase_client import (get_fragment_joins, create_fragment_join, create_fragment_joins,
                                 delete_fragment_join)
# Every Supabase read left in this module is a PUBLIC read (published puzzle
# joins, profiles) that runs in a worker thread, so it goes through the
# anonymous short-timeout read client. The local name stays `get_client`
# because tests and callers patch `web.components.joins_panel.get_client`.
from web.supabase_client import get_public_read_client as get_client
from web.state import state
from typing import Optional, Callable, Dict, List
from urllib.parse import quote
import time
import threading

logger = logging.getLogger(__name__)


def _corpus_sys_id(value) -> str:
    """``value`` when all of it is a corpus system number, else ''."""
    text = value.strip() if isinstance(value, str) else ''
    return text if CORPUS_SYS_ID_RE.fullmatch(text) else ''


# Simple in-memory cache for joins data (key -> (timestamp, data)), shared by every
# visitor. Written only through _cache_put, which keeps it bounded: the TTL used to
# be checked only on read, so an expired entry stayed for good and a crawler
# walking /browse grew the dict by one entry per manuscript until the next restart.
# Now every write drops the expired entries and, past _CACHE_MAX_ENTRIES, the
# oldest. Reported in /_internal/memstat (runtime_caches.joins_panel).
_joins_cache: Dict[str, tuple] = {}
_joins_cache_lock = threading.Lock()
# Cache TTL (configurable via environment variable, default 30 seconds)
import os
_CACHE_TTL = int(os.environ.get('JOINS_CACHE_TTL', '30'))
# The most entries it holds. One entry is one manuscript's (or document's) connected
# fragments, a few KB; within a 30 s TTL even a fast crawler stays far below this.
_CACHE_MAX_ENTRIES = 2000

# The most fragments the add-join form takes from the shelf at a time. A join may hold many fragments
# (10, sometimes 20): each is joined to this one. More than this is almost surely a whole volume
# ticked by mistake, so nothing is taken and the picker stays open (shelf tree picker, DX15).
JOIN_SHELF_MAX = 30


def _resolve_shelfmark_to_sys_id(member_shelfmark: str) -> Optional[str]:
    """Resolve a shelfmark string to a sys_id via the in-memory csv_bank.

    This replaces a dead no-op resolution block that called
    ``state.meta_mgr.get_meta_for_id(shelfmark)`` (which actually takes a
    sys_id, not a shelfmark) and discarded the result. That left community
    members with an empty sys_id, which corrupted the re-anchor pin.

    Uses the same normalization the rest of this module already applies to
    csv_bank lookups (strip non-word chars, lowercase, drop a leading 'ms').
    Returns the resolved sys_id, or None when no match is found (the caller
    falls back to open-in-browse only).
    """
    if not member_shelfmark:
        return None
    if not state.meta_mgr or not hasattr(state.meta_mgr, 'csv_bank'):
        return None
    try:
        import re
        target = re.sub(r'[^\w]', '', member_shelfmark).lower()
        if target.startswith('ms'):
            target = target[2:]
        if not target:
            return None
        for sys_id, meta in state.meta_mgr.csv_bank.items():
            shelf = meta.get('shelfmark', '')
            if not shelf:
                continue
            norm = re.sub(r'[^\w]', '', shelf).lower()
            if norm.startswith('ms'):
                norm = norm[2:]
            if norm and norm == target:
                return sys_id
    except Exception:
        return None
    return None


def _joins_cache_key(shelfmark, document_id, pgpid, confirmed_only=False) -> str:
    """The one cache key shared by fetch_connected_fragments and peek_connected_fragments."""
    base_key = f"doc:{document_id}:pgp:{pgpid}" if document_id else f"shelf:{shelfmark}:pgp:{pgpid}"
    return f"{base_key}:confirmed" if confirmed_only else base_key


def _cache_put(cache_key: str, result: Dict) -> None:
    """Store a result as the newest entry, then evict: every expired entry, and the
    oldest past _CACHE_MAX_ENTRIES. The newest is never evicted, so a caller waiting
    on the in-flight lookup (fetch_connected_fragments) always finds it."""
    now = time.time()
    with _joins_cache_lock:
        _joins_cache.pop(cache_key, None)  # re-inserted at the end: insertion order is age
        _joins_cache[cache_key] = (now, result)
        expired = [key for key, (cached_at, _data) in _joins_cache.items()
                   if now - cached_at >= _CACHE_TTL and key != cache_key]
        for key in expired:
            del _joins_cache[key]
        while len(_joins_cache) > _CACHE_MAX_ENTRIES:
            del _joins_cache[next(iter(_joins_cache))]


def _joins_cache_stats() -> Dict:
    with _joins_cache_lock:
        return {'entries': len(_joins_cache), 'max_entries': _CACHE_MAX_ENTRIES,
                'ttl_seconds': _CACHE_TTL, 'inflight': len(_joins_inflight)}


def _cache_get_fresh(cache_key: str) -> Optional[Dict]:
    with _joins_cache_lock:
        entry = _joins_cache.get(cache_key)
    if entry is None:
        return None
    cached_time, cached_data = entry
    if time.time() - cached_time < _CACHE_TTL:
        return cached_data
    return None


def peek_connected_fragments(shelfmark: str = None, document_id: str = None, pgpid: int = None,
                             confirmed_only: bool = False) -> Optional[Dict]:
    """Return the cached connected-fragments result, or None on a miss. NO I/O.

    Safe to call on the event loop. The toolbar Joins button
    (create_joins_button.load_count) already fetches the same key off the loop
    on every /browse view, so this usually hits; on a miss the caller fills the
    section later with ``load_connected_fragments_into``.
    """
    return _cache_get_fresh(_joins_cache_key(shelfmark, document_id, pgpid, confirmed_only))


async def load_connected_fragments_into(slot, render: Callable[[Dict], None],
                                        is_current: Callable[[], bool], **fetch_kwargs) -> bool:
    """Fetch connected fragments in a worker thread, then render them into ``slot``.

    ``fetch_connected_fragments`` does blocking Supabase and SQLite work, so it
    runs through ``run.io_bound``. By the time it returns the page may have
    moved on, so nothing is rendered when the result is None (app stopping or
    cancelled), when ``slot`` or its client has been deleted, or when
    ``is_current()`` is False. ``render`` runs synchronously inside
    ``with slot:`` -- a task started with background_tasks.create has an
    EMPTY slot stack, so it must not call ui.notify / ui.run_javascript.

    Returns True when ``render`` ran.
    """
    try:
        data = await run.io_bound(fetch_connected_fragments, **fetch_kwargs)
    except Exception as e:
        logger.warning("deferred joins fetch failed: %s", e)
        return False
    if data is None:
        return False
    if getattr(slot, 'is_deleted', False):
        return False
    if getattr(getattr(slot, 'client', None), '_deleted', False):
        return False
    try:
        if not is_current():
            return False
        with slot:
            render(data)
    except RuntimeError as e:
        # The client was torn down between the checks and the render.
        logger.debug("deferred joins render skipped: %s", e)
        return False
    return True


# Single-flight for fetch_connected_fragments: cache key -> Event set when the
# caller doing that key's lookup finishes. Guarded by _joins_cache_lock.
_joins_inflight: Dict[str, threading.Event] = {}
# How long a second caller waits for the first one's result before doing its own
# lookup. Above the lookup's own worst case (two 5 s PostgREST reads + SQLite).
_JOINS_INFLIGHT_WAIT_S = 15.0

try:
    from web.api import register_runtime_cache_stats
    register_runtime_cache_stats('joins_panel', _joins_cache_stats)
except Exception as _e:  # the cache still works; only /_internal/memstat misses it
    logger.warning('Joins cache stats not registered: %s', _e)


def fetch_connected_fragments(shelfmark: str = None, document_id: str = None, pgpid: int = None, force_refresh: bool = False, confirmed_only: bool = False) -> Dict:
    """Connected fragments for a shelfmark or document_id; ONE lookup per cache key at a time.

    BLOCKING (Supabase + SQLite): call it through run.io_bound, never on the
    event loop. On a cold cache the Browse Related Fragments fill and the
    toolbar Joins button ask for the same key within ~100 ms; the second caller
    now waits for the first one's result instead of repeating the lookup. If
    the first produced nothing cacheable (its error result is not cached), or
    took longer than _JOINS_INFLIGHT_WAIT_S, the waiter does its own lookup.
    ``force_refresh`` always goes to the source. Arguments and result as in
    ``_fetch_connected_fragments_uncached``.
    """
    kwargs = dict(shelfmark=shelfmark, document_id=document_id, pgpid=pgpid,
                  confirmed_only=confirmed_only)
    if force_refresh:
        return _fetch_connected_fragments_uncached(force_refresh=True, **kwargs)
    cache_key = _joins_cache_key(shelfmark, document_id, pgpid, confirmed_only)
    cached = _cache_get_fresh(cache_key)
    if cached is not None:
        return cached
    with _joins_cache_lock:
        event = _joins_inflight.get(cache_key)
        leader = event is None
        if leader:
            event = threading.Event()
            _joins_inflight[cache_key] = event
    if not leader:
        event.wait(_JOINS_INFLIGHT_WAIT_S)
        cached = _cache_get_fresh(cache_key)
        if cached is not None:
            return cached
        return _fetch_connected_fragments_uncached(**kwargs)
    try:
        return _fetch_connected_fragments_uncached(**kwargs)
    finally:
        with _joins_cache_lock:
            if _joins_inflight.get(cache_key) is event:
                del _joins_inflight[cache_key]
        event.set()


def _fetch_connected_fragments_uncached(shelfmark: str = None, document_id: str = None, pgpid: int = None, force_refresh: bool = False, confirmed_only: bool = False) -> Dict:
    """
    Fetch all fragments connected to the given shelfmark or document_id.
    Merges user-created pairwise joins (fragment_joins table) with PGP
    multi-fragment document joins (document_fragments table).

    Prefers document_id if provided (more reliable).
    Results are cached for 30 seconds.

    Args:
        shelfmark: Current fragment shelfmark
        document_id: System ID of the document (sys_id)
        pgpid: PGP document ID (avoids redundant Supabase lookup)
        force_refresh: Force cache bypass (pass True after an insert/delete to see
            the new join immediately without the ~30s cache delay).
        confirmed_only: When True, use status='confirmed' filter
            and a separate ':confirmed' cache key so the Lab path result never contaminates
            the browse-dialog full-joins cache.
            When False (the Lab path): all community
            joins (proposed + confirmed) are shown, consistent with the /browse behavior
            verified live by the user.

    Returns:
        Dict with fragments, joins, total_fragments, total_joins, fragment_details
        Each join dict includes a 'user_id' key (None for PGP/merged joins).
    """
    # Build cache key (include pgpid for proper cache separation).
    # The confirmed_only path uses a ':confirmed' suffix so it
    # is stored in an isolated key — a confirmed-only result can NEVER poison the
    # browse-dialog full-joins cache (which uses the unconfirmed key).
    # The Lab path (confirmed_only=False) uses the non-':confirmed' key so
    # proposed joins inserted by the current user appear after a force_refresh.
    cache_key = _joins_cache_key(shelfmark, document_id, pgpid, confirmed_only)

    # Check cache (unless force refresh)
    if not force_refresh:
        cached_data = _cache_get_fresh(cache_key)
        if cached_data is not None:
            return cached_data

    try:
        # Fetch user joins from Supabase.
        # confirmed_only (Lab path): pass status='confirmed' so that any
        # user's unconfirmed (proposed) joins are excluded at the query layer.
        # confirmed_only=False (Lab path): fetch ALL community
        # joins (proposed + confirmed) — consistent with the /browse show-all behavior
        # verified live. RLS is USING(true) — all rows are publicly readable.
        if document_id:
            if confirmed_only:
                joins = get_fragment_joins(fragment_sys_id=document_id, status='confirmed')
            else:
                joins = get_fragment_joins(fragment_sys_id=document_id)
        elif shelfmark:
            # Try to find by shelfmark in the joins
            joins = get_fragment_joins()
            joins = [j for j in joins if
                     j.get('fragment_a_shelfmark', '').upper() == shelfmark.upper() or
                     j.get('fragment_b_shelfmark', '').upper() == shelfmark.upper()]
        else:
            return {"fragments": [], "joins": [], "total_fragments": 1, "total_joins": 0, "fragment_details": []}

        # Build connected fragments set from user joins
        fragments_set = set()
        # Track upper-cased shelfmarks to avoid duplicates when merging PGP joins
        fragments_upper = set()
        formatted_joins = []
        fragment_details = []

        # Track which shelfmarks already have fragment_details entries
        details_upper = set()

        for j in joins:
            frag_a = j.get('fragment_a_shelfmark', '')
            frag_b = j.get('fragment_b_shelfmark', '')
            # A join row is written by its author: only a corpus system number is kept as an id.
            frag_a_sid = _corpus_sys_id(j.get('fragment_a_sys_id', ''))
            frag_b_sid = _corpus_sys_id(j.get('fragment_b_sys_id', ''))
            if frag_a:
                fragments_set.add(frag_a)
                fragments_upper.add(frag_a.upper())
                if frag_a_sid and frag_a.upper() not in details_upper:
                    fragment_details.append({'shelfmark': frag_a, 'document_id': frag_a_sid})
                    details_upper.add(frag_a.upper())
            if frag_b:
                fragments_set.add(frag_b)
                fragments_upper.add(frag_b.upper())
                if frag_b_sid and frag_b.upper() not in details_upper:
                    fragment_details.append({'shelfmark': frag_b, 'document_id': frag_b_sid})
                    details_upper.add(frag_b.upper())
            formatted_joins.append({
                'id': j.get('id'),
                'fragment_a': frag_a,
                'fragment_b': frag_b,
                'relationship_type': j.get('join_type'),
                'sources': ['user'],
                'notes': j.get('notes', ''),
                'created_by_username': j.get('created_by_username', ''),
                'created_at': j.get('created_at', ''),
                'user_id': j.get('user_id'),  # own-join detection
            })

        # --- Merge PGP document joins ---
        from shared.document_service import get_document_for_fragment, get_fragments_for_document

        resolved_pgpid = pgpid
        if not resolved_pgpid and document_id:
            # Resolve pgpid from document_id (sys_id)
            pgp_doc = get_document_for_fragment(document_id)
            if pgp_doc:
                resolved_pgpid = pgp_doc.get('pgpid')

        if resolved_pgpid:
            pgp_fragments = get_fragments_for_document(resolved_pgpid)

            # Only include if there are MORE THAN 1 unique sys_ids
            # (filters out single-fragment PGP documents - no false "Related Fragments")
            unique_sys_ids = set()
            for pf in pgp_fragments:
                sid = pf.get('sys_id')
                if sid:
                    unique_sys_ids.add(sid)

            if len(unique_sys_ids) > 1:
                current_shelfmark_upper = shelfmark.upper() if shelfmark else ''

                for pf in pgp_fragments:
                    pf_shelfmark = pf.get('shelfmark', '')
                    pf_sys_id = pf.get('sys_id', '')

                    if not pf_shelfmark:
                        continue

                    # Populate fragment_details for shelfmark_to_docid lookup in dialog
                    # (skip if already added from user joins)
                    if pf_shelfmark.upper() not in details_upper:
                        fragment_details.append({
                            'shelfmark': pf_shelfmark,
                            'document_id': pf_sys_id
                        })
                        details_upper.add(pf_shelfmark.upper())

                    # Skip current shelfmark (already in the set implicitly)
                    if pf_shelfmark.upper() == current_shelfmark_upper:
                        # Still add to fragments_set if not already there
                        if pf_shelfmark.upper() not in fragments_upper:
                            fragments_set.add(pf_shelfmark)
                            fragments_upper.add(pf_shelfmark.upper())
                        continue

                    # Deduplicate: skip if already present from user joins
                    if pf_shelfmark.upper() in fragments_upper:
                        continue

                    fragments_set.add(pf_shelfmark)
                    fragments_upper.add(pf_shelfmark.upper())

                    # Create formatted join entry for PGP fragment
                    formatted_joins.append({
                        'id': None,  # Not user-created, prevents admin delete button
                        'fragment_a': shelfmark or '',
                        'fragment_b': pf_shelfmark,
                        'relationship_type': 'same_composition',
                        'sources': ['PGP'],
                        'notes': f'PGP Document #{resolved_pgpid}'
                    })

        # --- Merge FJMS scholarly joins ---
        try:
            from shared.fjms_service import get_fjms_service
            fjms_svc = get_fjms_service(thread_safe=True)
            if fjms_svc.is_available() and document_id is not None:
                fjms_joins = fjms_svc.get_join_group(document_id)
                for member in fjms_joins:
                    alma_id = member.get('alma_id', '')
                    if not alma_id or alma_id == document_id:
                        continue

                    # Resolve shelfmark from metadata
                    resolved_shelfmark = None
                    if state.meta_mgr:
                        try:
                            resolved_shelfmark, _ = state.meta_mgr.get_meta_for_id(alma_id)
                        except Exception:
                            pass  # Shelfmark lookup failed; use fallback identifier

                    if not resolved_shelfmark or resolved_shelfmark == 'Unknown':
                        continue

                    # Check if this fragment already exists from user/PGP joins
                    if resolved_shelfmark.upper() in fragments_upper:
                        # Merge FJMS source into existing entry instead of dropping
                        for existing_join in formatted_joins:
                            if existing_join.get('fragment_b', '').upper() == resolved_shelfmark.upper():
                                existing_sources = existing_join.get('sources', [existing_join.get('source', 'user')])
                                if 'FJMS' not in existing_sources:
                                    existing_sources.append('FJMS')
                                existing_join['sources'] = existing_sources
                                # Merge scholar name if existing entry lacks one
                                fjms_scholar = ', '.join(member.get('scholar_names', [])) if member.get('scholar_names') else ''
                                if fjms_scholar and not existing_join.get('scholar_name'):
                                    existing_join['scholar_name'] = fjms_scholar
                                # Merge relationship type if existing entry lacks one
                                fjms_rel_type = ', '.join(member.get('join_types', [])) if member.get('join_types') else ''
                                if fjms_rel_type and not existing_join.get('relationship_type'):
                                    existing_join['relationship_type'] = fjms_rel_type
                                break
                        continue

                    fragments_set.add(resolved_shelfmark)
                    fragments_upper.add(resolved_shelfmark.upper())

                    if resolved_shelfmark.upper() not in details_upper:
                        fragment_details.append({
                            'shelfmark': resolved_shelfmark,
                            'document_id': alma_id
                        })
                        details_upper.add(resolved_shelfmark.upper())

                    formatted_joins.append({
                        'id': None,  # Not user-created
                        'fragment_a': shelfmark or '',
                        'fragment_b': resolved_shelfmark,
                        'relationship_type': ', '.join(member.get('join_types', [])) if member.get('join_types') else '',
                        'sources': ['FJMS'],
                        'notes': '',
                        'scholar_name': ', '.join(member.get('scholar_names', [])) if member.get('scholar_names') else '',
                        'join_group_id': member.get('join_group_ids', []),
                    })
        except Exception as e:
            logger.error("FJMS joins merge error: %s", e)

        # --- Merge community puzzle joins (Lab path only) ---
        # Only on the confirmed_only path so the browse dialog community section
        # (create_joins_dialog :671-742) is unaffected (is_published=True only).
        if confirmed_only and WEB_PUZZLE_ENABLED and document_id:
            try:
                client = get_client()
                pjf_resp = client.table('published_join_fragments').select(
                    'join_id, shelfmark'
                ).eq('sys_id', document_id).execute()
                if pjf_resp.data:
                    join_ids = list(set(r['join_id'] for r in pjf_resp.data))
                    pj_resp = client.table('published_joins').select(
                        'id, user_id, title, shelfmarks, thumbnail_path, created_at'
                    ).in_('id', join_ids).eq('is_published', True).execute()
                    pj_rows = pj_resp.data or []
                    # Anchor shelfmark upper for comparison
                    anchor_upper = shelfmark.upper() if shelfmark else ''
                    for pj in pj_rows:
                        pj_shelfmarks = pj.get('shelfmarks', []) or []
                        for member_shelfmark in pj_shelfmarks:
                            if not member_shelfmark:
                                continue
                            # Skip the anchor itself
                            if member_shelfmark.upper() == anchor_upper:
                                continue
                            # Resolve the member shelfmark → sys_id
                            # via the in-memory csv_bank (NO Supabase round-trip).
                            # The previous block called get_meta_for_id(shelfmark)
                            # — which takes a sys_id, not a shelfmark — and discarded
                            # the result (`pass`), so member_sys_id was always None.
                            # That empty sys_id then flowed through the known-joins
                            # re-anchor pin and corrupted the stored anchor.
                            member_sys_id = _resolve_shelfmark_to_sys_id(member_shelfmark)
                            if member_shelfmark.upper() in fragments_upper:
                                # Merge 'community' into existing formatted join
                                for existing_join in formatted_joins:
                                    if existing_join.get('fragment_b', '').upper() == member_shelfmark.upper():
                                        existing_sources = existing_join.get('sources', [])
                                        if 'community' not in existing_sources:
                                            existing_sources.append('community')
                                        existing_join['sources'] = existing_sources
                                        break
                            else:
                                # New member from community puzzle join
                                fragments_set.add(member_shelfmark)
                                fragments_upper.add(member_shelfmark.upper())
                                if member_shelfmark.upper() not in details_upper:
                                    fragment_details.append({
                                        'shelfmark': member_shelfmark,
                                        'document_id': member_sys_id or '',
                                    })
                                    details_upper.add(member_shelfmark.upper())
                                formatted_joins.append({
                                    'id': None,
                                    'fragment_a': shelfmark or '',
                                    'fragment_b': member_shelfmark,
                                    'relationship_type': 'community_puzzle',
                                    'sources': ['community'],
                                    'notes': pj.get('title', ''),
                                })
            except Exception as e:
                logger.error("Community puzzle joins merge error: %s", e)

        # Ensure current shelfmark is in fragments_set
        if shelfmark and shelfmark.upper() not in fragments_upper:
            fragments_set.add(shelfmark)
        # ... and among the details, first: a user's join names both its fragments, a PGP document all of
        # its own, but an FJMS group or a community puzzle only the others, so "View All Fragments" opened
        # the desk without the fragment it was opened from (ENA 2069.29: a desk of one).
        if shelfmark and document_id and shelfmark.upper() not in details_upper:
            fragment_details.insert(0, {'shelfmark': shelfmark, 'document_id': document_id})
            details_upper.add(shelfmark.upper())

        # If no joins at all (no user joins, no PGP joins, no FJMS joins), return empty
        if not formatted_joins:
            result = {"fragments": [], "joins": [], "total_fragments": 1, "total_joins": 0, "fragment_details": fragment_details}
            _cache_put(cache_key, result)
            return result

        result = {
            "fragments": list(fragments_set),
            "joins": formatted_joins,
            "total_fragments": len(fragments_set),
            "total_joins": len(formatted_joins),
            "fragment_details": fragment_details
        }

        # Cache the result
        _cache_put(cache_key, result)
        return result
    except Exception as e:
        logger.error("Error fetching connected fragments: %s", e)
        return {"fragments": [], "joins": [], "total_fragments": 1, "total_joins": 0, "fragment_details": []}


def view_all_entries(fragment_details, fragments, docid_for: Callable[[str], Optional[str]]) -> List[Dict]:
    """Every fragment of a join for the Reading Desk: the details first, in their order, then each fragment
    they miss, its id from ``docid_for(shelfmark)`` (one with no id found is left out). It used the details
    alone whenever there were any, and a fragment they missed was not on the desk."""
    entries, have = [], set()
    for fd in fragment_details or []:
        shelf = fd.get('shelfmark') or ''
        if not shelf or shelf.upper() in have:
            continue
        sid = fd.get('document_id') or docid_for(shelf)
        entries.append({**fd, 'document_id': sid or ''})
        have.add(shelf.upper())
    for shelf in fragments or []:
        if not shelf or shelf.upper() in have:
            continue
        sid = docid_for(shelf)
        if sid:
            entries.append({'shelfmark': shelf, 'document_id': sid})
            have.add(shelf.upper())
    return entries


def invalidate_joins_cache(document_id: str = None, shelfmark: str = None, clear_all: bool = False):
    """
    Invalidate cached joins data after creating/deleting a join.

    When clear_all is True, clears the entire cache to ensure no stale data
    persists for transitively connected fragments.
    """
    with _joins_cache_lock:
        if clear_all:
            _joins_cache.clear()
            return
        # Clear any cache entries matching the document_id or shelfmark
        # (cache keys now include pgpid suffix, so we match by prefix)
        keys_to_remove = []
        if document_id:
            prefix = f"doc:{document_id}:"
            keys_to_remove.extend(k for k in _joins_cache if k.startswith(prefix))
        if shelfmark:
            prefix = f"shelf:{shelfmark}:"
            keys_to_remove.extend(k for k in _joins_cache if k.startswith(prefix))
        for k in keys_to_remove:
            _joins_cache.pop(k, None)


def delete_join(join_id: int) -> bool:
    """
    Delete a join by ID (admin only).

    Goes through ``delete_fragment_join`` (the logged-in user's client plus a
    row check). It used to delete through the anonymous ``get_client()``, which
    RLS filters to 0 rows, and still returned True. Call it ON the event loop:
    the user client reads the tokens from storage.

    Returns:
        True only if a row was actually deleted, False otherwise
    """
    result = delete_fragment_join(join_id)
    if result.get('success') is True:
        return True
    logger.error("Error deleting join %s: %s", join_id, result.get('error'))
    return False


def _fetch_community_puzzle_joins(document_id: str) -> List[Dict]:
    """Published puzzle joins that contain ``document_id``. BLOCKING -- use run.io_bound.

    Three PostgREST reads on public data (published_join_fragments,
    published_joins with is_published=True, profiles) through the anonymous
    short-timeout read client. Each returned row carries ``_author`` and
    ``_thumb_url`` (``get_public_url`` builds a URL locally, no request).
    Returns [] on any error.
    """
    try:
        client = get_client()
        pjf_resp = client.table('published_join_fragments').select(
            'join_id, shelfmark'
        ).eq('sys_id', document_id).execute()
        if not pjf_resp.data:
            return []
        join_ids = list(set(r['join_id'] for r in pjf_resp.data))
        pj_resp = client.table('published_joins').select(
            'id, user_id, title, shelfmarks, thumbnail_path, created_at'
        ).in_('id', join_ids).eq('is_published', True).execute()
        pj_rows = pj_resp.data or []
        if not pj_rows:
            return []
        # Resolve author names
        pj_user_ids = list(set(r['user_id'] for r in pj_rows))
        pj_profiles = {}
        try:
            pj_profiles_resp = client.table('profiles').select(
                'id, full_name, username'
            ).in_('id', pj_user_ids).execute()
            pj_profiles = {
                p['id']: p.get('full_name') or p.get('username') or 'Anonymous'
                for p in (pj_profiles_resp.data or [])
            }
        except Exception:
            pass  # Author names are optional; fall back to 'Anonymous'
        bucket = client.storage.from_('puzzle-images')
        for pj in pj_rows:
            pj['_author'] = pj_profiles.get(pj['user_id'], 'Anonymous')
            pj['_thumb_url'] = bucket.get_public_url(pj['thumbnail_path']) if pj.get('thumbnail_path') else ''
        return pj_rows
    except Exception as e:
        logger.error("Community Puzzle Joins error: %s", e)
        return []


def create_joins_button(
    shelfmark: str,
    document_id: str = None,
    pgpid: int = None,
    on_navigate: Optional[Callable[[str], None]] = None,
    on_view_all: Optional[Callable[[List[Dict], Optional[int]], None]] = None,
    size: str = "sm",
    find_joins_url: Optional[str] = None,
):
    """
    Create a joins button that shows count and opens the joins panel.

    Args:
        shelfmark: Current fragment shelfmark
        document_id: System ID of the document (optional)
        pgpid: PGP document ID (avoids redundant Supabase lookup)
        on_navigate: Callback when user clicks to navigate to another fragment
        on_view_all: Callback(fragment_details, pgpid) to enter joined view mode
        size: Button size (sm, md, lg)
        find_joins_url: Optional deep link to /joins-lab.
            When provided and joins exist: the dialog gains a "Find more joins" button.
            When provided and NO joins: the button recolors to neutral and clicking
            goes straight to the Lab in a new tab.

    Returns:
        The button element
    """
    # State for the button
    join_count = {'value': 0}
    button_ref = {'btn': None}

    async def load_count():
        """Load the count of connected fragments."""
        # Off-loop Supabase read — a synchronous call here runs on the event loop
        # via call_later and, on an expired JWT / slow network, can stall the loop
        # exactly when the user clicks the button (so the dialog's open() never
        # flushes). run.io_bound keeps the loop responsive.
        data = await run.io_bound(
            fetch_connected_fragments,
            shelfmark=shelfmark, document_id=document_id, pgpid=pgpid,
        )
        if data is None:
            return  # cancelled or app stopping
        if button_ref['btn'] is not None and button_ref['btn'].is_deleted:
            return  # the page turned while the count was fetched: the button is gone
        join_count['value'] = data.get('total_fragments', 1)
        total = join_count['value']
        if button_ref['btn']:
            if total > 1:
                # Joins exist — prominent green recolor; keep dialog-opening click
                button_ref['btn'].props('color=green').classes('bg-green-100 ring-2 ring-green-500', remove='text-green-700')
            elif find_joins_url:
                # No joins, but find_joins_url provided — recolor + tooltip.
                # The click stays bound to open_joins_panel (single handler — a
                # second .on('click') would double-fire); the dialog's no-joins
                # branch now carries the visible "Find Joins in the Joins Lab"
                # button, so the entry point is never lost.
                button_ref['btn'].props(remove='color=green')
                button_ref['btn'].classes('text-neutral-500', remove='text-green-700 bg-green-100 ring-2 ring-green-500')
                button_ref['btn'].tooltip(tr('Find Joins in the Joins Lab'))

    def open_joins_panel():
        """Open the joins panel dialog."""
        create_joins_dialog(
            shelfmark=shelfmark,
            document_id=document_id,
            pgpid=pgpid,
            on_navigate=on_navigate,
            on_view_all=on_view_all,
            find_joins_url=find_joins_url,
        )

    # Create the button
    btn = ui.button(
        icon=tool_icon('joins'),
        on_click=open_joins_panel
    ).props(f'flat dense size={size}').classes('text-primary').tooltip(tr('Joined Fragments'))

    button_ref['btn'] = btn

    # Load count in background. Re-enter the captured client context so the
    # recolor/tooltip mutations after the await run under a valid UI context
    # (a bare ensure_future task starts with an empty slot stack). The fetch
    # itself is a public anonymous read (get_public_read_client) in a worker
    # thread; it reads no per-user storage.
    _btn_client = ui.context.client

    def _safe_load_count():
        async def _runner():
            try:
                with _btn_client:
                    await load_count()
            except RuntimeError:
                pass  # Parent element deleted / client torn down (NiceGUI lifecycle)
            except Exception:
                pass  # joins-count hint is best-effort
        asyncio.ensure_future(_runner())

    # Use call_later instead of ui.timer to avoid parent_slot RuntimeError
    # when content_container.clear() destroys the timer's parent element
    asyncio.get_event_loop().call_later(0.1, _safe_load_count)

    return btn


def create_joins_dialog(
    shelfmark: str,
    document_id: str = None,
    pgpid: int = None,
    on_navigate: Optional[Callable[[str], None]] = None,
    on_view_all: Optional[Callable[[List[Dict], Optional[int]], None]] = None,
    find_joins_url: Optional[str] = None,
):
    """
    Create a dialog showing connected fragments and allowing new joins.

    Args:
        shelfmark: Current fragment shelfmark
        document_id: System ID of the document
        pgpid: PGP document ID (avoids redundant Supabase lookup)
        on_navigate: Callback when navigating to another fragment
        on_view_all: Callback(fragment_details, pgpid) to enter joined view mode
        find_joins_url: Optional deep link to /joins-lab.
            When provided and joins exist, adds a "Find more joins" button below
            "View All Fragments" so the user can continue searching in the Lab.
    """
    dialog = ui.dialog()

    with dialog, ui.card().classes('w-[500px] max-h-[80vh] p-0'):
        # Header
        with ui.row().classes('w-full items-center justify-between p-4 border-b').style(
            'background: linear-gradient(135deg, #15803d 0%, #166534 100%);'
        ):
            with ui.row().classes('items-center gap-2'):
                ui.icon('link').classes('text-white text-xl')
                ui.label(tr('Joined Fragments')).classes('text-lg font-bold text-white')
            ui.button(icon='close', on_click=dialog.close).props('flat round size=sm text-color=white')

        # Content area
        content = ui.column().classes('w-full p-4 gap-3')

        # Loading state - use dict to track if deleted
        spinner_state = {'spinner': ui.spinner(size='lg').classes('mx-auto my-8'), 'deleted': False}

        async def load_content():
            """Load and display connected fragments."""
            # Off-loop: a synchronous Supabase call here (esp. on an expired JWT
            # or slow network) blocks the event loop right after dialog.open(),
            # which can stop the open() update from ever reaching the browser —
            # i.e. "the dialog never appears". run.io_bound keeps the loop free.
            data = await run.io_bound(
                fetch_connected_fragments,
                shelfmark=shelfmark, document_id=document_id, pgpid=pgpid,
            )
            if data is None:
                # Cancelled or app stopping: no answer -- drop the spinner, show no claim.
                if not spinner_state['deleted']:
                    try:
                        spinner_state['spinner'].delete()
                    except Exception:
                        pass  # Already gone with the dialog
                    spinner_state['deleted'] = True
                return
            # Community puzzle joins: blocking PostgREST reads, also off the loop.
            community_rows = []
            if WEB_PUZZLE_ENABLED and document_id:
                community_rows = await run.io_bound(_fetch_community_puzzle_joins, document_id) or []

            # Delete spinner only if it exists and hasn't been deleted
            if not spinner_state['deleted']:
                try:
                    spinner_state['spinner'].delete()
                except Exception:
                    pass  # Shelfmark lookup failed; use fallback identifier
                spinner_state['deleted'] = True

            content.clear()

            with content:
                fragments = data.get('fragments', [])
                joins = data.get('joins', [])
                total = data.get('total_fragments', 1)

                if total <= 1:
                    # No joins yet
                    with ui.column().classes('w-full items-center py-6'):
                        ui.icon('link_off', size='3rem').classes('text-gray-300')
                        ui.label(tr('No joins yet')).classes('text-gray-500 mt-2')
                        ui.label(f"{shelfmark}").classes('font-medium text-gray-700 mt-1')
                        # Never a dead-end — offer a visible Lab
                        # entry point even with zero known joins.
                        if find_joins_url:
                            # A link: the browser opens the tab during the click. A
                            # window.open sent back from the server after a round trip
                            # is stopped by popup blockers.
                            lab_btn = ui.button(
                                tr('Find Joins in the Joins Lab'), icon='science',
                                on_click=dialog.close,
                            ).props('flat color=primary').classes('mt-4').tooltip(
                                tr('Go to Joins Lab to find more joins')
                            )
                            lab_btn.props['href'] = find_joins_url
                            lab_btn.props['target'] = '_blank'
                else:
                    # Show cluster info
                    ui.label(f"{tr('This fragment is part of a group of')} {total}:").classes(
                        'text-sm text-gray-600 mb-2'
                    )

                    # Build relationship map for display
                    # Track which fragments are DIRECTLY joined to current shelfmark
                    relationship_map = {}
                    direct_joins = {}  # fragment -> join_id for direct connections only

                    # Build map of shelfmark -> document_id from fragment_details
                    fragment_details = data.get('fragment_details', [])
                    shelfmark_to_docid = {}
                    for fd in fragment_details:
                        fd_shelf = fd.get('shelfmark', '')
                        fd_docid = fd.get('document_id')
                        if fd_shelf and fd_docid:
                            shelfmark_to_docid[fd_shelf.upper()] = fd_docid

                    for join in joins:
                        frag_a = join.get('fragment_a', '')
                        frag_b = join.get('fragment_b', '')
                        rel_type = join.get('relationship_type')
                        sources = join.get('sources', [join.get('source', 'user')])
                        join_id = join.get('id')

                        scholar_name = join.get('scholar_name', '') or join.get('created_by_username', '')
                        notes = join.get('notes', '')

                        # Map each fragment to its relationship info, aggregating sources
                        for frag_key in [frag_a, frag_b]:
                            if frag_key not in relationship_map:
                                relationship_map[frag_key] = {'type': rel_type, 'sources': list(sources), 'scholar_name': scholar_name, 'notes': notes}
                            else:
                                existing = relationship_map[frag_key]
                                existing_sources = existing.get('sources', [existing.get('source', 'user')])
                                for s in sources:
                                    if s not in existing_sources:
                                        existing_sources.append(s)
                                existing['sources'] = existing_sources
                                if scholar_name and not existing.get('scholar_name'):
                                    existing['scholar_name'] = scholar_name
                                if notes and not existing.get('notes'):
                                    existing['notes'] = notes

                        # Track DIRECT joins to current shelfmark only
                        if frag_a.upper() == shelfmark.upper():
                            direct_joins[frag_b] = join_id
                        elif frag_b.upper() == shelfmark.upper():
                            direct_joins[frag_a] = join_id

                    # Build fallback map from csv_bank for title lookup
                    shelf_to_sys = {}
                    if state.meta_mgr and hasattr(state.meta_mgr, 'csv_bank'):
                        for sys_id, meta in state.meta_mgr.csv_bank.items():
                            shelf = meta.get('shelfmark', '')
                            if shelf:
                                # Simple normalization for matching
                                import re
                                norm = re.sub(r'[^\w]', '', shelf).lower()
                                if norm.startswith('ms'):
                                    norm = norm[2:]
                                shelf_to_sys[norm] = sys_id

                    # List fragments
                    with ui.scroll_area().classes('w-full').style('max-height: 300px;'):
                        for frag in fragments:
                            is_current = frag.upper() == shelfmark.upper() or frag == shelfmark

                            # Get title for display
                            title_preview = ""
                            frag_doc_id = shelfmark_to_docid.get(frag.upper())

                            # Fallback: use csv_bank
                            if not frag_doc_id and state.meta_mgr:
                                import re
                                norm = re.sub(r'[^\w]', '', frag).lower()
                                if norm.startswith('ms'):
                                    norm = norm[2:]
                                frag_doc_id = shelf_to_sys.get(norm)

                            if frag_doc_id and state.meta_mgr:
                                try:
                                    _, title = state.meta_mgr.get_meta_for_id(frag_doc_id)
                                    if title:
                                        words = title.split()[:4]
                                        title_preview = ' '.join(words)
                                        if len(title.split()) > 4:
                                            title_preview += "..."
                                except Exception:
                                    pass  # Join operation failed; continue with available data

                            # Create click handler - capture is_current properly
                            def make_click_handler(f, current):
                                if current:
                                    return lambda: None  # No-op for current
                                return lambda: handle_navigate(f)

                            with ui.card().classes(
                                'w-full p-3 mb-2 cursor-pointer hover:bg-gray-50'
                                + (' bg-green-50 border-green-300' if is_current else '')
                            ).on('click', make_click_handler(frag, is_current)):
                                with ui.row().classes('w-full items-center justify-between'):
                                    with ui.row().classes('items-center gap-2'):
                                        ui.icon('description').classes(
                                            'text-green-600' if is_current else 'text-gray-500'
                                        )
                                        with ui.column().classes('gap-0'):
                                            ui.label(frag).classes(
                                                'font-medium' + (' text-green-700' if is_current else '')
                                            )
                                            if title_preview:
                                                ui.label(title_preview).classes('text-xs text-gray-500')
                                        if is_current:
                                            ui.badge(tr('Current')).props('color=green outline')

                                    if not is_current:
                                        ui.icon('arrow_back' if is_rtl() else 'arrow_forward').classes('text-gray-400')

                                # Show relationship type if known
                                rel_info = relationship_map.get(frag, {})
                                rel_type = rel_info.get('type')

                                # Check if this is a DIRECT join to current fragment
                                direct_join_id = direct_joins.get(frag)

                                with ui.row().classes('items-center gap-2 mt-1'):
                                    if rel_type:
                                        rel_label = {
                                            'physical_join': tr('Physical join'),
                                            'physical': tr('Physical join'),
                                            'same_composition': tr('Same composition'),
                                            'content': tr('Same composition'),
                                            'uncertain': tr('Unknown'),
                                        }.get(rel_type, rel_type)
                                        ui.label(rel_label).classes('text-xs text-gray-500')

                                    sources = rel_info.get('sources', [rel_info.get('source', 'user')])
                                    for src in sources:
                                        if src == 'FJMS':
                                            ui.badge('FJMS').props('color=purple outline dense').classes('text-xs')
                                        elif src and src != 'user':
                                            ui.badge(src).props('color=blue outline dense').classes('text-xs')

                                    scholar = rel_info.get('scholar_name', '')
                                    if scholar:
                                        ui.label(f"({scholar})").classes('text-xs text-gray-400 italic')

                                    notes = rel_info.get('notes', '')
                                    if notes:
                                        ui.label(notes).classes('text-xs text-gray-400')

                                    # Show "direct" badge for directly joined fragments
                                    if direct_join_id:
                                        ui.badge(tr('direct')).props('color=green outline dense').classes('text-xs')

                                    # Admin delete button - ONLY for direct joins
                                    if GlobalAuthState.is_admin() and direct_join_id and not is_current:
                                        def make_delete_handler(jid, main_dialog, frag_shelf, frag_doc_id):
                                            def do_delete():
                                                # Create confirmation dialog
                                                confirm_dlg = ui.dialog()
                                                with confirm_dlg, ui.card().classes('p-4'):
                                                    ui.label(tr('Delete this join?')).classes('text-lg font-bold')
                                                    ui.label(tr('This action cannot be undone.')).classes('text-gray-500')
                                                    with ui.row().classes('w-full justify-end gap-2 mt-4'):
                                                        ui.button(tr('Cancel'), on_click=confirm_dlg.close).props('flat')

                                                        def confirm_delete():
                                                            confirm_dlg.close()
                                                            if delete_join(jid):
                                                                ui.notify(tr('Join deleted'), type='positive')
                                                                # Clear entire cache to ensure no stale transitive connections
                                                                invalidate_joins_cache(clear_all=True)
                                                                # Close the main dialog - user can reopen to see updated list
                                                                main_dialog.close()
                                                            else:
                                                                ui.notify(tr('Failed to delete join'), type='negative')

                                                        ui.button(tr('Delete'), on_click=confirm_delete).props('color=red')
                                                confirm_dlg.open()
                                            return do_delete
                                        frag_doc_id = shelfmark_to_docid.get(frag.upper())
                                        # Use click.stop to prevent event bubbling to parent card
                                        ui.button(icon='delete').props(
                                            'flat dense size=xs color=red'
                                        ).on('click.stop', make_delete_handler(direct_join_id, dialog, frag, frag_doc_id)
                                        ).tooltip(tr('Delete join (admin)'))

                # View All Fragments button
                if on_view_all and total > 1:
                    ui.separator().classes('my-2')

                    def handle_view_all():
                        dialog.close()

                        def _docid_for(f):
                            f_docid = shelfmark_to_docid.get(f.upper())
                            if f_docid:
                                return f_docid
                            # Try csv_bank fallback
                            if state.meta_mgr and hasattr(state.meta_mgr, 'csv_bank'):
                                import re as _re
                                norm = _re.sub(r'[^\w]', '', f).lower()
                                if norm.startswith('ms'):
                                    norm = norm[2:]
                                return shelf_to_sys.get(norm)
                            return None

                        # Every fragment of the join: the details, and any fragment they miss
                        on_view_all(view_all_entries(fragment_details, fragments, _docid_for), pgpid)

                    ui.button(
                        tr('View All Fragments'), icon='auto_stories',
                        on_click=handle_view_all
                    ).props('outline color=green').classes('w-full')

                # The whole join on one canvas: the fragments side by side, to
                # be moved into place, where the view above shows one after another.
                if WEB_PUZZLE_ENABLED and total > 1:
                    def handle_open_in_puzzle():
                        from web.joins_lab_storage import stage_fragments_for_puzzle
                        members = [d.get('document_id') for d in (fragment_details or [])]
                        if not any(members):
                            members = [shelfmark_to_docid.get(f.upper()) for f in fragments]
                        # The fragment being viewed first: the details of some
                        # joins list only its partners (kept once if listed too).
                        sys_ids = [document_id] + members
                        if not stage_fragments_for_puzzle(sys_ids):
                            ui.notify(
                                tr('The change could not be saved. Check your connection and try again.')
                                if any(sys_ids) else tr('No images found'), type='warning')
                            return
                        dialog.close()
                        ui.navigate.to('/puzzle')

                    ui.button(
                        tr('Open in Puzzle'), icon=tool_icon('puzzle'),
                        on_click=handle_open_in_puzzle
                    ).props('outline color=green').classes('w-full')

                # Find more joins button — only when Lab URL provided and joins exist
                if find_joins_url and total > 1:
                    # A link, as "Find Joins in the Joins Lab" above.
                    lab_btn = ui.button(
                        tr('Find more joins'), icon='science',
                        on_click=dialog.close,
                    ).props('flat color=primary').classes('w-full').tooltip(
                        tr('Go to Joins Lab to find more joins')
                    )
                    lab_btn.props['href'] = find_joins_url
                    lab_btn.props['target'] = '_blank'

                # Add new join button
                ui.separator().classes('my-2')

                if GlobalAuthState.is_logged_in():
                    ui.button(
                        tr('Join Another Fragment'),
                        icon='add_link',
                        on_click=lambda: show_add_join_form(shelfmark, document_id, on_refresh=load_content)
                    ).props('flat color=green').classes('w-full')
                else:
                    with ui.row().classes('w-full items-center justify-center gap-2 text-gray-500'):
                        ui.icon('info', size='sm')
                        ui.label(tr('Login to create joins')).classes('text-sm')

                # ── Community Puzzle Joins section ──
                # (rows fetched off the loop above, by _fetch_community_puzzle_joins)
                if community_rows:
                    try:
                        pj_rows = community_rows
                        ui.separator().classes('my-3')
                        with ui.row().classes('items-center gap-2'):
                            ui.icon(tool_icon('puzzle'), size='sm').classes('text-cyan-600')
                            ui.label(tr('Community Puzzle Joins')).classes(
                                'text-subtitle2 font-bold'
                            ).style('color: var(--text-primary);')

                        for pj in pj_rows:
                            pj_thumb_url = pj.get('_thumb_url', '')
                            pj_title = pj.get('title', '') or 'Untitled'
                            pj_author = pj.get('_author', 'Anonymous')
                            pj_shelfmarks = pj.get('shelfmarks', [])

                            def make_pj_click(pj_id=pj['id']):
                                def go_to_puzzle():
                                    dialog.close()
                                    ui.navigate.to(f'/puzzle?doc={pj_id}')
                                return go_to_puzzle

                            with ui.card().classes(
                                'w-full p-2 cursor-pointer hover:bg-cyan-50'
                            ).on('click', make_pj_click()):
                                with ui.row().classes('items-center gap-2 w-full'):
                                    if pj_thumb_url:
                                        ui.image(pj_thumb_url).style(
                                            'width: 48px; height: 48px; object-fit: contain; '
                                            'border-radius: 4px;'
                                        )
                                    else:
                                        ui.icon(tool_icon('puzzle'), size='lg').classes('text-cyan-400')
                                    with ui.column().classes('gap-0 flex-1'):
                                        ui.label(pj_title).classes('text-body2 font-medium')
                                        if pj_shelfmarks:
                                            ui.label(' + '.join(pj_shelfmarks[:3])).classes(
                                                'text-caption font-mono'
                                            ).style('color: var(--text-secondary);')
                                        ui.label(pj_author).classes('text-caption').style(
                                            'color: var(--text-tertiary);'
                                        )
                    except Exception as e:
                        logger.error("Community Puzzle Joins error: %s", e)

        async def handle_navigate(target_shelfmark: str):
            """Handle navigation to another fragment."""
            dialog.close()
            if on_navigate:
                result = on_navigate(target_shelfmark)
                if hasattr(result, '__await__'):
                    await result
            else:
                # Default: navigate to browse page with shelfmark
                # Use safe='' to encode all special chars including /
                ui.navigate.to(f'/browse?shelfmark={quote(target_shelfmark, safe="")}')

        # Load content
        async def _deferred_load():
            await asyncio.sleep(0.1)
            try:
                await load_content()
            except Exception:
                pass  # Shelfmark lookup failed; use fallback identifier
        asyncio.ensure_future(_deferred_load())

    dialog.open()
    return dialog


def show_add_join_form(
    current_shelfmark: str,
    document_id: str = None,
    on_refresh: Optional[Callable] = None,
    prefill_shelfmark: str = None,
    prefill_sys_id: str = None,
):
    """
    Show a dialog to add a new join using lists/recent picker.

    Args:
        current_shelfmark: The current fragment shelfmark
        document_id: System ID of current document
        on_refresh: Callback to refresh the joins list
        prefill_shelfmark: Optional shelfmark to pre-select as fragment B
        prefill_sys_id: Optional sys_id for pre-selected fragment B
    """
    # Sweep C2: the picker reads the visitor's lists and recents, and creating
    # a join needs an account anyway. Gate here, the chokepoint for every caller.
    if not GlobalAuthState.is_logged_in():
        ui.notify(tr('Login to create joins'), type='warning')
        return None

    dialog = ui.dialog()

    # State to track selected fragment, or several ((shelfmark, sys_id), in the order chosen): a join
    # may hold many fragments, each joined to this one. The relationship and notes typed are kept when
    # the selection changes.
    selected_fragment = {'shelfmark': None, 'sys_id': None, 'several': []}
    form_values = {'relationship': '', 'notes': ''}
    submitting = {'on': False}

    with dialog, ui.card().classes('w-[500px] p-0'):
        # Header
        with ui.row().classes('w-full items-center justify-between p-4 border-b').style(
            'background: linear-gradient(135deg, #15803d 0%, #166534 100%);'
        ):
            with ui.column().classes('gap-0'):
                ui.label(tr('Join Fragment')).classes('text-lg font-bold text-white')
                ui.label(f"{current_shelfmark}").classes('text-sm text-white/80')
            ui.button(icon='close', on_click=dialog.close).props('flat round size=sm text-color=white')

        # Content area
        with ui.column().classes('w-full p-4 gap-4'):
            # Target fragment selection - show either picker or selected fragment
            selection_container = ui.column().classes('w-full')

            def choose_fragment(shelfmark, sys_id):
                """Fragment B chosen: from the recent items, a list, the visual suggestions or the
                shelf, the one way the form takes it (both fields, then the selected view)."""
                selected_fragment['shelfmark'] = shelfmark
                selected_fragment['sys_id'] = sys_id
                selected_fragment['several'] = []
                show_selected()

            def choose_several(picks):
                """Fragments chosen from the shelf, ``(shelfmark, sys_id)`` each: one is fragment B as
                before; several are each joined to this fragment."""
                if len(picks) == 1:
                    choose_fragment(*picks[0])
                    return
                selected_fragment['shelfmark'] = None
                selected_fragment['sys_id'] = None
                selected_fragment['several'] = list(picks)
                show_selected()

            def shelf_confirmed(entries, _label):
                """Fragments picked from the shelf, one or several (shelf tree picker, DX15: a join may
                hold many). This fragment itself and repeats are left out. More than JOIN_SHELF_MAX:
                nothing is taken and the picker stays open."""
                if not dialog.value:
                    return []  # the form was closed while the picker was open: all stay chosen
                picks, seen, itself = [], set(), False
                for entry in entries:
                    sid = entry['sys_id']
                    if document_id and sid == document_id:
                        itself = True
                        continue
                    if sid in seen:
                        continue
                    seen.add(sid)
                    picks.append((entry.get('shelfmark') or sid, sid))
                if len(picks) > JOIN_SHELF_MAX:
                    ui.notify(tr('A join takes at most {n} fragments at a time').format(n=JOIN_SHELF_MAX),
                              type='warning')
                    return []
                if itself:
                    ui.notify(tr('That is this fragment itself'), type='warning')
                if picks:
                    choose_several(picks)
                return None

            def show_picker():
                """Show the fragment picker."""
                selection_container.clear()
                with selection_container:
                    ui.label(tr('Select fragment to join:')).classes('text-sm font-medium text-gray-700 mb-2')
                    # Pick from the shelf, one or several: opens at this fragment's own place, where
                    # its neighbours are.
                    shelf_pick_button(shelf_confirmed, start=document_id or None, multi=True, purpose='join',
                                      confirm_label=tr('Add them to the join'), limit=lambda: limit_for('join'),
                                      props='flat dense no-caps color=green', testid='join-shelf-pick')

                    # Tabs for Recent Activity, Lists, and Visual Suggestions
                    with ui.tabs().classes('w-full') as tabs:
                        recent_tab = ui.tab('recent', label=tr('Recent Activity'))
                        lists_tab = ui.tab('lists', label=tr('My Lists'))
                        vs_tab = ui.tab('vs', label=tr('Visual Similarity'))

                    with ui.tab_panels(tabs, value='recent').classes('w-full').style('min-height: 200px;'):
                        with ui.tab_panel('recent'):
                            recent_container = ui.column().classes('w-full gap-1')

                            def load_recent():
                                recent_container.clear()
                                with recent_container:
                                    if state.lists_mgr:
                                        # Use get_items_in_list to get proper item dicts
                                        recent_items = state.lists_mgr.get_items_in_list_sync('recent')
                                        if recent_items:
                                            with ui.scroll_area().classes('w-full').style('max-height: 200px;'):
                                                for item in recent_items[:20]:
                                                    item_sys_id = item.get('sys_id', '')
                                                    item_shelfmark = item.get('shelfmark') or item.get('shelfmark_override')

                                                    # Look up shelfmark from metadata if not stored
                                                    if not item_shelfmark and item_sys_id and state.meta_mgr:
                                                        try:
                                                            item_shelfmark, _ = state.meta_mgr.get_meta_for_id(item_sys_id)
                                                        except Exception:
                                                            pass  # Shelfmark lookup failed; use fallback identifier

                                                    # Fallback to sys_id only if we can't find shelfmark
                                                    if not item_shelfmark:
                                                        item_shelfmark = item_sys_id

                                                    # Skip current shelfmark
                                                    if item_shelfmark and current_shelfmark and item_shelfmark.upper() == current_shelfmark.upper():
                                                        continue

                                                    # Skip items without valid shelfmark
                                                    if not item_shelfmark:
                                                        continue

                                                    def make_select(sm=item_shelfmark, sid=item_sys_id):
                                                        def select():
                                                            choose_fragment(sm, sid)
                                                        return select

                                                    with ui.card().classes('w-full p-2 cursor-pointer hover:bg-green-50 border').on('click', make_select()):
                                                        with ui.row().classes('items-center gap-2'):
                                                            ui.icon('description').classes('text-gray-500')
                                                            ui.label(item_shelfmark).classes('font-medium text-sm')
                                        else:
                                            ui.label(tr('No recent activity')).classes('text-gray-500 text-sm')
                                    else:
                                        ui.label(tr('Recent items not available')).classes('text-gray-500 text-sm')

                            load_recent()

                        with ui.tab_panel('lists'):
                            lists_container = ui.column().classes('w-full gap-1')

                            def load_lists():
                                lists_container.clear()
                                with lists_container:
                                    if state.lists_mgr:
                                        lists = state.lists_mgr.data.get('lists', {})
                                        if lists:
                                            for list_id, list_data in lists.items():
                                                list_name = list_data.get('name', list_id)
                                                color = list_data.get('color', '#999')

                                                def make_show_list(lid=list_id, lname=list_name):
                                                    def show_list():
                                                        lists_container.clear()
                                                        items = state.lists_mgr.get_items_in_list_sync(lid)
                                                        with lists_container:
                                                            # Back button
                                                            ui.button(tr('Back'), icon='arrow_forward' if is_rtl() else 'arrow_back', on_click=load_lists).props('flat dense size=sm').classes('mb-2')
                                                            ui.label(lname).classes('font-bold mb-2')

                                                            if items:
                                                                with ui.scroll_area().classes('w-full').style('max-height: 180px;'):
                                                                    for item in items:
                                                                        item_sys_id = item.get('sys_id', '')
                                                                        item_shelfmark = item.get('shelfmark') or item.get('shelfmark_override')

                                                                        # Look up shelfmark from metadata if not stored
                                                                        if not item_shelfmark and item_sys_id and state.meta_mgr:
                                                                            try:
                                                                                item_shelfmark, _ = state.meta_mgr.get_meta_for_id(item_sys_id)
                                                                            except Exception:
                                                                                pass  # Metadata lookup failed; fall back to sys_id below

                                                                        # Fallback to sys_id only if we can't find shelfmark
                                                                        if not item_shelfmark:
                                                                            item_shelfmark = item_sys_id

                                                                        # Skip current shelfmark
                                                                        if item_shelfmark and current_shelfmark and item_shelfmark.upper() == current_shelfmark.upper():
                                                                            continue

                                                                        # Skip items without valid shelfmark
                                                                        if not item_shelfmark:
                                                                            continue

                                                                        def make_select(sm=item_shelfmark, sid=item_sys_id):
                                                                            def select():
                                                                                choose_fragment(sm, sid)
                                                                            return select

                                                                        with ui.card().classes('w-full p-2 cursor-pointer hover:bg-green-50 border').on('click', make_select()):
                                                                            with ui.row().classes('items-center gap-2'):
                                                                                ui.icon('description').classes('text-gray-500')
                                                                                ui.label(item_shelfmark).classes('font-medium text-sm')
                                                            else:
                                                                ui.label(tr('No items in this list')).classes('text-gray-500 text-sm')
                                                    return show_list

                                                with ui.card().classes('w-full p-2 cursor-pointer hover:bg-gray-100 border').on('click', make_show_list()):
                                                    with ui.row().classes('items-center gap-2'):
                                                        ui.icon('circle').style(f'color: {color}; font-size: 0.8rem;')
                                                        ui.label(list_name).classes('font-medium text-sm')
                                        else:
                                            ui.label(tr('No lists found')).classes('text-gray-500 text-sm')
                                    else:
                                        ui.label(tr('Lists not available')).classes('text-gray-500 text-sm')

                            load_lists()

                        with ui.tab_panel('vs'):
                            vs_container = ui.column().classes('w-full gap-1')

                            def load_vs_suggestions():
                                vs_container.clear()
                                with vs_container:
                                    try:
                                        from shared.visual_similarity_service import get_vs_service
                                        svc = get_vs_service(thread_safe=True)
                                        if not svc.is_available() or not svc.has_suggestions(document_id or ''):
                                            ui.label(tr('No visual similarity suggestions')).classes('text-sm').style('color: var(--text-muted);')
                                            return
                                        suggestions = svc.get_suggestions(document_id or '', 50)
                                        if not suggestions:
                                            ui.label(tr('No visual similarity suggestions')).classes('text-sm').style('color: var(--text-muted);')
                                            return
                                        # Enrich with shelfmarks
                                        csv_bank = state.meta_mgr.csv_bank if state.meta_mgr else None
                                        for s in suggestions:
                                            meta = csv_bank.get(s['alma_id']) if csv_bank else None
                                            s['shelfmark'] = meta.get('shelfmark', s['alma_id']) if meta else s['alma_id']

                                        with ui.scroll_area().classes('w-full').style('max-height: 200px;'):
                                            for s in suggestions:
                                                s_shelf = s['shelfmark']
                                                s_id = s['alma_id']
                                                s_rank = s.get('rank', 0)
                                                if s_shelf.upper() == current_shelfmark.upper():
                                                    continue

                                                def make_vs_select(sm=s_shelf, sid=s_id):
                                                    def select():
                                                        choose_fragment(sm, sid)
                                                    return select

                                                with ui.card().classes('w-full p-2 cursor-pointer hover:bg-orange-50 border').on('click', make_vs_select()):
                                                    with ui.row().classes('items-center gap-2'):
                                                        ui.badge(f'#{s_rank}').props('color=deep-orange-1 text-color=deep-orange-9').classes('text-xs')
                                                        ui.label(s_shelf).classes('font-medium text-sm')
                                    except Exception as e:
                                        ui.label(tr('Could not load visual similarity data. Try again later.')).classes('text-sm').style('color: var(--text-muted);')

                            load_vs_suggestions()

            def drop_one(sys_id):
                """One of several taken out of the join: one left is fragment B, none the picker."""
                rest = [p for p in selected_fragment['several'] if p[1] != sys_id]
                if rest:
                    choose_several(rest)
                else:
                    selected_fragment['several'] = []
                    show_picker()

            def show_selected():
                """Show the selected fragment (or fragments) and relationship options."""
                several = selected_fragment['several']
                selection_container.clear()
                with selection_container:
                    if several:
                        # Several, each to be joined to this fragment
                        ui.label(tr('Selected fragments:')).classes('text-sm font-medium text-gray-700')
                        with ui.card().classes('w-full p-3 bg-green-50 border-green-300 border mb-4').props(
                                'data-testid="join-several"'):
                            # a plain scrolling column: a scroll area sized by max-height alone may
                            # draw at no height
                            with ui.column().classes('w-full gap-1 no-wrap').style(
                                    'max-height: 180px; overflow-y: auto;'):
                                for shelfmark, sys_id in several:
                                    with ui.row().classes('items-center justify-between w-full no-wrap'):
                                        with ui.row().classes('items-center gap-2 no-wrap'):
                                            ui.icon('link').classes('text-green-600')
                                            ui.label(shelfmark).classes('font-bold text-green-700')
                                        ui.button(icon='close', on_click=lambda s=sys_id: drop_one(s)).props(
                                            'flat round size=xs').tooltip(tr('Remove'))
                            ui.button(tr('Change selection'), on_click=show_picker).props('flat dense no-caps size=sm')
                    else:
                        # Selected fragment display
                        ui.label(tr('Selected fragment:')).classes('text-sm font-medium text-gray-700')
                        with ui.card().classes('w-full p-3 bg-green-50 border-green-300 border mb-4'):
                            with ui.row().classes('items-center justify-between w-full'):
                                with ui.row().classes('items-center gap-2'):
                                    ui.icon('link').classes('text-green-600')
                                    ui.label(selected_fragment['shelfmark']).classes('font-bold text-green-700')
                                ui.button(icon='close', on_click=show_picker).props('flat round size=xs').tooltip(tr('Change selection'))

                    # Relationship type
                    ui.label(tr('Relationship (optional)')).classes('text-sm font-medium text-gray-700 mb-1')
                    relationship_options = {
                        '': tr('Not sure / just related'),
                        'physical_join': tr('Physical join'),
                        'same_composition': tr('Same composition')
                    }
                    relationship_select = ui.radio(
                        relationship_options,
                        value=form_values['relationship'],
                        on_change=lambda e: form_values.update(relationship=e.value or ''),
                    ).props('dense')

                    # Notes (optional)
                    notes_input = ui.textarea(
                        label=tr('Notes (optional)'),
                        placeholder=tr('Add notes about this join...'),
                        value=form_values['notes'],
                        on_change=lambda e: form_values.update(notes=e.value or ''),
                    ).classes('w-full mt-2').props('outlined rows=2')

                    # Error message
                    error_label = ui.label('').classes('text-red-500 text-sm hidden mt-2')

                    # Action buttons
                    with ui.row().classes('w-full justify-end gap-2 mt-4'):
                        ui.button(tr('Cancel'), on_click=dialog.close).props('flat')

                        def submit_join():
                            """Submit the new join: this fragment joined to fragment B, or to each of
                            several (one insert, so all are made or none)."""
                            if submitting['on']:
                                return  # a second click after the joins were made
                            target = selected_fragment['shelfmark']
                            several = selected_fragment['several']

                            if not target and not several:
                                error_label.text = tr('Please select a fragment')
                                error_label.classes('visible', remove='hidden')
                                return

                            # Get user ID
                            user_id = GlobalAuthState.get_user_id()
                            if not user_id:
                                error_label.text = tr('User not found')
                                error_label.classes('visible', remove='hidden')
                                return

                            join_type = relationship_select.value if relationship_select.value else 'uncertain'
                            notes = notes_input.value.strip() if notes_input.value else ''
                            # Submit to Supabase (neither call raises: a failure is {'error': ...})
                            if several:
                                result = create_fragment_joins(
                                    user_id=user_id,
                                    fragment_a_sys_id=document_id or '',
                                    fragment_a_shelfmark=current_shelfmark,
                                    fragments_b=[(sys_id, shelfmark) for shelfmark, sys_id in several],
                                    join_type=join_type,
                                    notes=notes,
                                )
                            else:
                                result = create_fragment_join(
                                    user_id=user_id,
                                    fragment_a_sys_id=document_id or '',
                                    fragment_a_shelfmark=current_shelfmark,
                                    fragment_b_sys_id=selected_fragment.get('sys_id', ''),
                                    fragment_b_shelfmark=target,
                                    join_type=join_type,
                                    notes=notes
                                )

                            if "error" in result:
                                error_msg = result.get("error", "Error creating join")
                                error_label.text = error_msg
                                error_label.classes('visible', remove='hidden')
                            else:
                                submitting['on'] = True  # made: a second click makes no copy
                                ui.notify(tr('{n} joins created').format(n=len(several)) if several
                                          else tr('Join created'), type='positive')
                                # Clear entire cache to ensure fresh data for all connected fragments
                                invalidate_joins_cache(clear_all=True)
                                dialog.close()
                                if on_refresh:
                                    on_refresh()

                        ui.button(
                            tr('Create Join'),
                            icon='add_link',
                            on_click=submit_join
                        ).props('color=green')

            # If prefill provided, go straight to selected state
            if prefill_shelfmark:
                choose_fragment(prefill_shelfmark, prefill_sys_id or '')
            else:
                show_picker()

    dialog.open()
    return dialog


def create_joins_indicator(
    shelfmark: str,
    document_id: str = None,
    pgpid: int = None,
    on_navigate: Optional[Callable[[str], None]] = None
):
    """
    Create a small indicator showing join count with tooltip.
    Shown in metadata or header areas.

    Args:
        shelfmark: Current fragment shelfmark
        document_id: System ID
        pgpid: PGP document ID (avoids redundant Supabase lookup)
        on_navigate: Navigation callback

    Returns:
        Container element
    """
    container = ui.row().classes('items-center gap-1')

    def render_indicator(data: dict) -> None:
        total = data.get('total_fragments', 1)

        container.clear()
        with container:
            if total > 1:
                # Has joins - show clickable indicator
                with ui.button(on_click=lambda: create_joins_dialog(shelfmark, document_id, pgpid, on_navigate)).props(
                    'flat dense round'
                ).classes('text-green-700'):
                    ui.icon('link', size='sm')
                    ui.badge(str(total)).props('color=green floating')

                ui.tooltip(f"{total} {tr('joined fragments')}")
            else:
                # No joins - show grayed out
                ui.icon('link_off', size='sm').classes('text-gray-400')
                ui.tooltip(tr('No joins'))

    async def _deferred_load_display():
        # PERF: `fetch_connected_fragments` is a BLOCKING Supabase
        # call. It used to be invoked as `await load_and_display()` on a plain
        # `def`, which (a) ran the whole blocking fetch ON the event loop --
        # stalling every other request, since uvicorn runs a single worker --
        # and (b) then raised `TypeError: object NoneType can't be used in
        # 'await' expression`, silently eaten by `except Exception: pass`.
        # Safe to run in a worker thread: the joins RLS is `USING(true)` (all
        # rows publicly readable) and `fetch_connected_fragments` guards its
        # module cache with a lock, so losing the per-user auth context in the
        # worker cannot change the result. Do NOT copy this to readers whose
        # RLS is per-user scoped -- there the anon fallback silently drops rows.
        await asyncio.sleep(0.1)
        try:
            data = await run.io_bound(
                fetch_connected_fragments, shelfmark=shelfmark, document_id=document_id, pgpid=pgpid
            )
            if data is None:
                return  # app shutting down mid-flight
            render_indicator(data)
        except Exception as e:
            logger.debug("joins indicator load failed: %s", e, exc_info=False)
    asyncio.ensure_future(_deferred_load_display())
    return container
