# -*- coding: utf-8 -*-
"""Paging /api/search past its first page, through an opaque cursor.

A cursor names the request it continues (a hash of the normalized request), the generation of
the index and sidecars it was read from (web/search_result_cache.py::generation_token, which
changes on every restart too) and the next position. It is signed, so a caller can neither forge
a position nor read one as a contract. A caller sends the same request again with ``cursor``;
``limit`` (the page size) may change between pages, nothing else may.

A page is a slice of one list. On a cache hit it is the cached list itself. On a miss the search
runs again built to the page's end (execute_search's ``max_rows``: the first rows it builds are
the whole list's first rows), and the rows it builds grow geometrically, so reading ten pages
runs a handful of searches. Nothing here changes the ranking.

One rule decides whether a result can be paged or cached, for a first page and a continuation
alike: its order is complete and stable. A search stopped by time (``interrupted``), one that
left crossings out by its own rule (``partial``, ``limited``) or one whose editions leg failed
(``editions_skipped``) is not; ``capped`` is, since its candidate cap is deterministic. The
generation is read before the search and again after it: a change in between is the same as an
incomplete result for a first page (no cursor, nothing cached) and expires a continuation.

The deepest position a cursor reaches is ``SEARCH_API_MAX_DEPTH`` (default 1000), never below
the mode's own per-request ceiling, and for the catalogue search never past the rows it keeps.
"""
import base64
import binascii
import hashlib
import hmac
import json
import os
import secrets
import threading
from dataclasses import dataclass
from typing import Callable, Optional

from shared.api_errors import APIError
from web import search_result_cache
from web.search_result_cache import CachedSearch, search_cache

DEFAULT_MAX_DEPTH = 1000
HARD_MAX_DEPTH = 10000
CURSOR_VERSION = 1
CURSOR_MAX_CHARS = 200
PAGING_INTERRUPTED_RETRY_SECONDS = 5
#: The cut-off flags that leave a result's order incomplete (search_engine._note_search_cutoff).
UNSTABLE_CUTOFF_FLAGS = ('interrupted', 'partial', 'limited')
_KEY_VERSION = 1
_KEY_CHARS = 16
_SIGNATURE_BYTES = 16
_CURSOR_LABEL = b'genizah-search-api-cursor'


def max_depth(search_mode: str, mode_ceiling: int) -> int:
    """The deepest position a page of this mode may reach."""
    raw = os.environ.get('SEARCH_API_MAX_DEPTH', '').strip()
    depth = DEFAULT_MAX_DEPTH
    if raw:
        try:
            depth = int(raw)
        except ValueError:
            depth = DEFAULT_MAX_DEPTH
    depth = max(1, min(depth, HARD_MAX_DEPTH))
    depth = max(depth, int(mode_ceiling))
    if search_mode == 'catalog':
        from shared.catalog_text_rows import CATALOG_MAX_ROWS
        depth = min(depth, CATALOG_MAX_ROWS)
    return depth


def _normal_filters(filters: Optional[dict]):
    if not filters:
        return None
    out = {}
    for name in sorted(filters):
        value = filters[name]
        if isinstance(value, (list, tuple, set)):
            value = sorted(str(v) for v in value)
        out[name] = value
    return out


def request_key(req, query: str, filters: Optional[dict], sources_effective: Optional[str],
                catalog_effective: Optional[dict]) -> str:
    """The hash of everything that decides a search's results -- not ``limit`` and not
    ``cursor``. Omitted Responsa options and all-false ones are the same search; so are a
    filter's values in any order, and ``sources`` omitted or given as what it defaults to."""
    responsa = None
    if req.search_mode == 'responsa':
        opts = req.responsa_options.model_dump() if req.responsa_options is not None else {}
        responsa = {k: True for k, v in sorted(opts.items()) if v}
    canonical = {
        'v': _KEY_VERSION,
        'search_mode': req.search_mode,
        'query': query,
        'gap': req.gap or 0,
        'filters': _normal_filters(filters),
        'responsa': responsa,
        'sources': sources_effective,
        'catalog': dict(sorted(catalog_effective.items())) if catalog_effective else None,
    }
    text = json.dumps(canonical, ensure_ascii=False, sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(text.encode('utf-8')).hexdigest()


# --- The cursor --------------------------------------------------------------------------------

_random_key = None
_random_key_lock = threading.Lock()


def _signing_key() -> bytes:
    """Derived under its own label from GENIZAH_STORAGE_SECRET (required to run the web app);
    without one (a bare test app) a key made once per process."""
    global _random_key
    secret = os.environ.get('GENIZAH_STORAGE_SECRET', '')
    if secret:
        return hmac.new(secret.encode('utf-8'), _CURSOR_LABEL, hashlib.sha256).digest()
    with _random_key_lock:
        if _random_key is None:
            _random_key = secrets.token_bytes(32)
        return _random_key


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode('ascii').rstrip('=')


def _unb64(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + '=' * (-len(text) % 4))


def _sign(body: str) -> str:
    return _b64(hmac.new(_signing_key(), body.encode('ascii'), hashlib.sha256).digest()[:_SIGNATURE_BYTES])


def encode_cursor(key: str, generation: str, offset: int) -> str:
    payload = {'v': CURSOR_VERSION, 'k': key[:_KEY_CHARS], 'g': generation, 'o': int(offset)}
    body = _b64(json.dumps(payload, separators=(',', ':')).encode('ascii'))
    return f'{body}.{_sign(body)}'


def _invalid(message: str) -> APIError:
    return APIError('invalid_cursor', message, http_status=400)


def decode_cursor(text: str):
    """``(key prefix, generation, offset)`` of a cursor this server issued; 400 invalid_cursor
    for anything else."""
    if (not isinstance(text, str) or not text or len(text) > CURSOR_MAX_CHARS or not text.isascii()
            or text.count('.') != 1):
        raise _invalid('cursor is not one this server issued; send the next_cursor of the previous page unchanged')
    body, signature = text.split('.')
    if not hmac.compare_digest(signature, _sign(body)):
        raise _invalid('cursor is not one this server issued; send the next_cursor of the previous page unchanged')
    try:
        payload = json.loads(_unb64(body))
        key, generation, offset = payload['k'], payload['g'], payload['o']
        if payload.get('v') != CURSOR_VERSION or not isinstance(offset, int) or offset < 1:
            raise ValueError(payload)
    except (ValueError, KeyError, TypeError, binascii.Error):
        raise _invalid('cursor could not be read; start again without a cursor') from None
    return str(key), str(generation), offset


# --- One request's paging ----------------------------------------------------------------------

@dataclass
class Paging:
    key: str
    generation: str
    offset: int
    page_size: int
    depth: int
    continuation: bool
    hit: Optional[CachedSearch]
    #: Rows to build and keep on a miss (execute_search's max_rows); 0 on a hit.
    build_rows: int

    @property
    def cache_hit(self) -> bool:
        return self.hit is not None

    @property
    def end(self) -> int:
        return min(self.offset + self.page_size, self.depth)


def begin(req, query: str, filters: Optional[dict], sources_effective: Optional[str],
          catalog_effective: Optional[dict], page_size: int, mode_ceiling: int,
          cache=search_cache) -> Paging:
    """Read the cursor, if any, against this request and the current generation, and look the
    search up in the cache. Called after the rate limits are charged: a cached answer is a
    request like any other."""
    generation = search_result_cache.generation_token()
    key = request_key(req, query, filters, sources_effective, catalog_effective)
    depth = max_depth(req.search_mode, mode_ceiling)
    offset, continuation = 0, False
    if req.cursor is not None:
        cursor_key, cursor_generation, cursor_offset = decode_cursor(req.cursor)
        if not hmac.compare_digest(cursor_key, key[:_KEY_CHARS]):
            raise APIError('cursor_mismatch',
                           'cursor belongs to another search: send the same query, search_mode, gap, '
                           'filters, sources and options as the page it came from (limit may change)',
                           http_status=400)
        if cursor_generation != generation:
            raise _expired()
        if cursor_offset >= depth:
            raise _invalid(f'cursor points past the deepest position ({depth})')
        offset, continuation = cursor_offset, True
    end = min(offset + page_size, depth)
    entry = cache.get(key, generation)
    if entry is not None and entry.covers(end):
        return Paging(key, generation, offset, page_size, depth, continuation, entry, 0)
    built = len(entry.items) if entry is not None else 0
    # A first page builds what it shows, as before. A later page builds at least twice its
    # position, so the pages after it are mostly cache hits.
    build_rows = min(depth, max(end, 2 * offset, 2 * built)) if continuation else end
    return Paging(key, generation, offset, page_size, depth, continuation, None, build_rows)


def _expired() -> APIError:
    return APIError('cursor_expired',
                    'the index changed, or the server restarted, since this cursor was issued; '
                    'start again without a cursor', http_status=409)


def pageable(search_cutoff: Optional[dict], editions_skipped: bool) -> bool:
    """Is this result's order complete and stable?"""
    cutoff = search_cutoff or {}
    return not editions_skipped and not any(cutoff.get(flag) for flag in UNSTABLE_CUTOFF_FLAGS)


def enrichment_available() -> bool:
    """The FJMS catalogue the items' domains and dating come from is open: a result serialized
    without it is never cached."""
    try:
        from shared.fjms_service import get_fjms_service
        return bool(get_fjms_service(thread_safe=True).is_available())
    except Exception:  # noqa: BLE001
        return False


def _encode_item(item: dict) -> bytes:
    return json.dumps(item, ensure_ascii=False, separators=(',', ':')).encode('utf-8')


def respond(paging: Paging, rows: list, *, total: int, warnings: list, request_warnings: list,
            request_at: int, cascade_meta: Optional[dict], search_cutoff: Optional[dict],
            editions_skipped: bool, searched: bool, serialize: Callable[..., dict],
            cache=search_cache) -> dict:
    """The envelope for this page. *serialize(rows, total=, warnings=)* is the endpoint's
    serialize_search_payload with everything but those bound. On a miss (*searched*: the engine
    ran) the rows are serialized once and, when the result may be paged, cached; the page is
    always cut from those serialized items, so a hit and a miss answer alike. Raises for a
    continuation whose own run cannot be paged (503 paging_interrupted) or read another
    generation (409 cursor_expired).

    *warnings* is the miss's whole list; *request_warnings* the part of it that comes from this
    request alone (the source choice's warning), found at *request_at*. Two requests that are
    one search (the same key) can differ there, so only the rest -- the run's -- is cached, and a
    hit puts this request's own back at the same place: a hit gives the warnings a miss gives."""
    if paging.hit is not None:
        items, total = paging.hit.items, paging.hit.total
        at = paging.hit.request_at
        warnings = paging.hit.warnings[:at] + list(request_warnings) + paging.hit.warnings[at:]
        stable = True
    else:
        whole = serialize(rows, total=total, warnings=warnings)
        items = [_encode_item(item) for item in whole['results']]
        ordered = pageable(search_cutoff, editions_skipped)
        same = search_result_cache.generation_token() == paging.generation
        if paging.continuation and not ordered:
            raise APIError('paging_interrupted',
                           'the search could not complete in a fixed order this time, so this page '
                           'cannot follow the last one; send the same request again',
                           http_status=503,
                           headers={'Retry-After': str(PAGING_INTERRUPTED_RETRY_SECONDS)})
        if paging.continuation and not same:
            raise _expired()
        stable = ordered and same
        end_of_own = request_at + len(request_warnings)
        separable = list(warnings[request_at:end_of_own]) == list(request_warnings)
        if stable and searched and separable and enrichment_available():
            cache.put(paging.key, paging.generation,
                      CachedSearch(items=items, total=total,
                                   warnings=list(warnings[:request_at]) + list(warnings[end_of_own:]),
                                   cascade_meta=cascade_meta, request_at=request_at))
    start, end = paging.offset, paging.end
    page = [json.loads(b) for b in items[start:end]]
    shown = list(warnings)
    if end >= paging.depth and total > paging.depth and start < paging.depth:
        shown.append('paging_depth_reached')
    envelope = serialize([], total=total, warnings=shown)
    envelope['results'] = page
    envelope['count'] = len(page)
    more = stable and end < min(total, paging.depth) and len(items) >= end
    envelope['next_cursor'] = encode_cursor(paging.key, paging.generation, end) if more else None
    if isinstance(envelope.get('request'), dict):
        envelope['request']['offset'] = start
    return envelope
