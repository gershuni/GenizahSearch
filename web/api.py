import logging
import functools
import json

from nicegui import app
from fastapi import Body, Response
from fastapi.responses import RedirectResponse
from starlette.requests import Request
from typing import Optional
from web.state import state
from web.export_service import get_export_service, encode_filename_for_header
import requests
import requests.adapters

from shared.nli_fetch import RedirectNotAllowed, nli_image_get, nli_refused
from shared.misbound_volumes import CORRECTIONS
from shared.puzzle_image_service import RedirectNotFollowed
import re
import os
import contextlib
import threading
import time as _module_time
from collections import OrderedDict
from shared.synthetic_sys_id import is_synthetic_sys_id
from web import nli_image_store
from shared import nli_metadata_store, same_manuscript
from urllib.parse import quote, urlparse
from web.crawler_visibility import (
    ARCHIVE_DISALLOWED_PATHS,
    ARCHIVE_USER_AGENT_TOKENS,
    BROWSE_LIMITED_ROBOTS_AGENTS,
    BROWSE_PATH,
    GENERAL_DISALLOWED_PATHS,
    PERSON_FETCHER_ROBOTS_AGENTS,
    RECORD_PAGE_PATH,
    SEO_TOOL_ROBOTS_AGENTS,
)
from web.sitemap_cache import (  # the manuscript sitemaps built once, and the crawler files' cache headers
    LOADING_CACHE_CONTROL, ROBOTS_CACHE_CONTROL, SITEMAP_CACHE_CONTROL, SitemapIds, chunk_response,
    chunks_listed,
)

# Shared NLI circuit breaker + env-driven timeouts.
from shared.nli_circuit_breaker import (
    is_open as _nli_circuit_is_open,
    note_trouble as _nli_note_trouble,
    record_failure as _nli_record_failure,
    record_success as _nli_record_success,
    retry_after as _nli_retry_after,
    watch_trouble as _nli_watch_trouble,
    NLI_CIRCUIT_WINDOW,
    NLI_CONNECT_TIMEOUT,
    NLI_IIIF_READ_TIMEOUT,
    NLI_MARC_READ_TIMEOUT,
    NLI_IMAGE_READ_TIMEOUT,
)

# Library hosts other than NLI: a breaker per host, admission per upstream (GS-111).
from shared.upstream_fetch import IMAGE_TIMEOUT, HostUnavailable, guarded, guarded_get
from web.upstream_admission import (
    fixed_upstream, host_admitted, not_answering_response, upstream_stats, provider_upstream,
    proxied_upstream, unavailable_response,
)

logger = logging.getLogger(__name__)

# NOTE: Backend API routes removed - now using Supabase directly
# Auth, users, corrections, comments, discoveries all go through Supabase

# Cache TTL values (configurable via environment variables)
NLI_CACHE_TTL = int(os.environ.get('NLI_CACHE_TTL', '300'))  # 5 minutes default
NLI_FAIL_CACHE_TTL = 60  # negative-cache failures for 60s to avoid hammering NLI
# Rosetta's "no image" placeholder is ~1615 bytes; a real thumbnail is larger.
# The `nli_image` route and the Rosetta fallback share this one constant.
_ROSETTA_PLACEHOLDER_MAX_BYTES = 2000
NLI_DISK_CACHE_TTL = int(os.environ.get('NLI_DISK_CACHE_TTL', str(30 * 24 * 60 * 60)))  # 30 days
IMAGE_CACHE_TTL = int(os.environ.get('IMAGE_CACHE_TTL', '600'))  # 10 minutes default
NLI_MAX_CONCURRENT_FETCHES = max(1, int(os.environ.get('NLI_MAX_CONCURRENT_FETCHES', '8')))
# Waiting more than 1s on a semaphore burns
# Starlette threadpool workers doing nothing useful. Env override preserved
# for emergencies.
NLI_SEMAPHORE_TIMEOUT = int(os.environ.get('NLI_SEMAPHORE_TIMEOUT', '1'))
IMAGE_CACHE_MAX_BYTES = max(0, int(os.environ.get('IMAGE_CACHE_MAX_BYTES', str(256 * 1024 * 1024))))
# 2048 entries: ~100 images per library could not hold one Visual
# Similarity grid. The byte cap is unchanged, so the memory ceiling is too.
IMAGE_CACHE_MAX_ENTRIES = max(0, int(os.environ.get('IMAGE_CACHE_MAX_ENTRIES', '2048')))
# Browser and Cloudflare lifetime of SUCCESSFUL image bytes from the library image proxies:
# a week. These routes set no session cookie
# (web/framework_patches.py _is_public_image_route), so the answer is the same for everyone.
IMAGE_HTTP_MAX_AGE = max(0, int(os.environ.get('IMAGE_HTTP_MAX_AGE', '604800')))
NLI_MEMORY_CACHE_MAX_ENTRIES = max(0, int(os.environ.get('NLI_MEMORY_CACHE_MAX_ENTRIES', '50000')))
# The Bodleian's images are fetched by shared/bodleian_images.py alone (GS-255): one named,
# rate-capped client with a copy on disk. Its (connect, read) timeout is short: the website
# once waited 31 s for this route before showing "Image not available" with its Bodleian
# link (measured 2026-11-22), and a host that answers at all answers well inside it.
from shared import bodleian_images
OXFORD_IMAGE_TIMEOUT = bodleian_images.BODLEIAN_TIMEOUT
PUZZLE_RATE_LIMIT_BUCKET_TTL = max(60, int(os.environ.get('PUZZLE_RATE_LIMIT_BUCKET_TTL', '3600')))

# Concurrency cap for NLI IIIF fetches (prevents burst-flooding the upstream)
_nli_semaphore = threading.Semaphore(NLI_MAX_CONCURRENT_FETCHES)

# One manifest download per manuscript at a time. Browse asks for a page's
# preview and its full image together, so two requests for a manuscript nobody has
# opened arrived at once and each downloaded its NLI manifest. The second now waits for
# the first and reads its answer from the memory cache. Only requests for the same
# manuscript wait, and at most FL_FETCH_WAIT seconds (a manifest's own connect + read
# limits): past that one fetches for itself rather than hold a worker. A manuscript's
# entry exists only while a request for it is here (striped locks made
# unrelated manuscripts wait for each other, without a limit).
FL_FETCH_WAIT = NLI_CONNECT_TIMEOUT + NLI_IIIF_READ_TIMEOUT
_fl_fetch_guard = threading.Lock()
_fl_fetch_inflight: dict = {}  # cache key -> [lock, requests holding or waiting]


@contextlib.contextmanager
def _fl_fetch_turn(cache_key: str):
    """Wait (bounded) for another request fetching this manuscript's ids; yields whether
    this request holds the turn (False: it waited FL_FETCH_WAIT and goes ahead anyway)."""
    with _fl_fetch_guard:
        slot = _fl_fetch_inflight.get(cache_key)
        if slot is None:
            slot = _fl_fetch_inflight[cache_key] = [threading.Lock(), 0]
        slot[1] += 1
    held = slot[0].acquire(timeout=FL_FETCH_WAIT)
    try:
        yield held
    finally:
        if held:
            slot[0].release()
        with _fl_fetch_guard:
            slot[1] -= 1
            if slot[1] <= 0 and _fl_fetch_inflight.get(cache_key) is slot:
                del _fl_fetch_inflight[cache_key]

# Persistent session for NLI requests (connection reuse via keep-alive)
_nli_session = requests.Session()
_nli_session.headers.update({
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
})
_nli_adapter = requests.adapters.HTTPAdapter(
    pool_connections=NLI_MAX_CONCURRENT_FETCHES,
    pool_maxsize=max(8, NLI_MAX_CONCURRENT_FETCHES * 2),
)
_nli_session.mount('https://iiif.nli.org.il', _nli_adapter)


def _estimate_cache_value_bytes(value) -> int:
    """Approximate the heap footprint of cache values dominated by image bytes."""
    if value is None:
        return 0
    if isinstance(value, (bytes, bytearray, memoryview)):
        return len(value)
    if isinstance(value, str):
        return len(value.encode('utf-8', errors='ignore'))
    if isinstance(value, dict):
        return sum(
            _estimate_cache_value_bytes(k) + _estimate_cache_value_bytes(v)
            for k, v in value.items()
        )
    if isinstance(value, (tuple, list, set)):
        return sum(_estimate_cache_value_bytes(v) for v in value)
    return 64


class _TTLMemoryCache:
    """Small thread-safe LRU+TTL cache for response bytes.

    The previous route-local dict caches stored full image responses forever
    when every request used a new key. This cache evicts on age, entry count,
    and approximate byte budget so crawls or gallery browsing cannot ratchet
    process RSS upward indefinitely.
    """

    def __init__(self, name: str, *, ttl_seconds: int, max_entries: int, max_bytes: int):
        self.name = name
        self.ttl_seconds = max(1, int(ttl_seconds))
        self.max_entries = max(0, int(max_entries))
        self.max_bytes = max(0, int(max_bytes))
        self._items: OrderedDict[object, tuple[object, int, float]] = OrderedDict()
        self._total_bytes = 0
        self._lock = threading.Lock()

    def get(self, key):
        now = _module_time.time()
        with self._lock:
            item = self._items.get(key)
            if item is None:
                return None
            value, size, cached_at = item
            if now - cached_at >= self.ttl_seconds:
                self._remove_locked(key)
                return None
            self._items.move_to_end(key)
            return value

    def set(self, key, value) -> None:
        if self.max_entries == 0 or self.max_bytes == 0:
            return
        now = _module_time.time()
        size = _estimate_cache_value_bytes(value)
        if size > self.max_bytes:
            return
        with self._lock:
            self._remove_locked(key)
            self._items[key] = (value, size, now)
            self._total_bytes += size
            self._evict_locked(now)

    def _remove_locked(self, key) -> None:
        item = self._items.pop(key, None)
        if item is not None:
            self._total_bytes -= item[1]

    def _evict_locked(self, now: float) -> None:
        expired = [
            key for key, (_, _, cached_at) in self._items.items()
            if now - cached_at >= self.ttl_seconds
        ]
        for key in expired:
            self._remove_locked(key)
        while self.max_entries and len(self._items) > self.max_entries:
            _key, (_value, size, _cached_at) = self._items.popitem(last=False)
            self._total_bytes -= size
        while self.max_bytes and self._total_bytes > self.max_bytes and self._items:
            _key, (_value, size, _cached_at) = self._items.popitem(last=False)
            self._total_bytes -= size

    def stats(self) -> dict:
        now = _module_time.time()
        with self._lock:
            self._evict_locked(now)
            return {
                'entries': len(self._items),
                'bytes_estimate': max(0, self._total_bytes),
                'max_entries': self.max_entries,
                'max_bytes': self.max_bytes,
                'ttl_seconds': self.ttl_seconds,
            }


_RUNTIME_CACHE_STAT_PROVIDERS = {}


def _register_runtime_cache_stats(name: str, provider) -> None:
    _RUNTIME_CACHE_STAT_PROVIDERS[name] = provider


# Public alias for out-of-module providers (e.g. web/malloc_trim.py) so they
# don't have to import a private name. Same registry, surfaces in
# /_internal/memstat via get_runtime_cache_stats().
register_runtime_cache_stats = _register_runtime_cache_stats


def get_runtime_cache_stats() -> dict:
    """Return lightweight diagnostics for route-local runtime caches."""
    stats = {}
    for name, provider in list(_RUNTIME_CACHE_STAT_PROVIDERS.items()):
        try:
            stats[name] = provider()
        except Exception:
            stats[name] = {'error': True}
    return stats


def _make_image_cache(name: str) -> _TTLMemoryCache:
    shard_count = 6
    max_bytes = IMAGE_CACHE_MAX_BYTES // shard_count if IMAGE_CACHE_MAX_BYTES else 0
    max_entries = IMAGE_CACHE_MAX_ENTRIES // shard_count if IMAGE_CACHE_MAX_ENTRIES else 0
    cache = _TTLMemoryCache(
        name,
        ttl_seconds=IMAGE_CACHE_TTL,
        max_entries=max(1, max_entries) if IMAGE_CACHE_MAX_ENTRIES else 0,
        max_bytes=max(1, max_bytes) if IMAGE_CACHE_MAX_BYTES else 0,
    )
    _register_runtime_cache_stats(name, cache.stats)
    return cache


def _bodleian_response(answer) -> Response:
    """A reader's answer for one Bodleian image (shared/bodleian_images.py::Answer).

    The image; 404 when there is no such image; otherwise 503 with Retry-After, which the
    viewer (manuscript_viewer.js) shows as the library not answering, with "Try again" and the
    Bodleian link. Only the image is kept by browsers and Cloudflare (``_image_cache_headers``).
    """
    if answer.has_image:
        return Response(content=answer.content, media_type=answer.content_type or 'image/jpeg')
    if answer.status in ('missing', 'invalid'):
        return Response(content="No such Bodleian image", status_code=404)
    return Response(content="Bodleian image not available now", status_code=503,
                    headers={'Retry-After': str(max(1, int(answer.retry_after or 0)))})


def _nli_not_answering() -> Response:
    """503 for an NLI image NLI did not deliver because it did not answer: the breaker is
    open, or the request timed out, failed to connect, or met a 5xx or a 429.

    ``Retry-After`` is the breaker's time left, or its whole window while it is still closed
    (a failed manuscript is remembered that long). The viewer (manuscript_viewer.js) says the
    library's server is not answering and tries again then; a 404 would read as no image."""
    retry = _nli_retry_after() or NLI_CIRCUIT_WINDOW
    return Response(content="NLI's image server is not answering", status_code=503,
                    headers={'Retry-After': str(max(1, int(retry))), 'Cache-Control': 'no-store'})


def _nli_image_missing(trouble) -> Response:
    """The answer when no NLI image came: 503 if NLI was in trouble (``trouble.seen``, from
    ``watch_trouble``, or the breaker open now), else 404 -- NLI answered, and has no image."""
    if trouble.seen or _nli_circuit_is_open():
        return _nli_not_answering()
    return Response(content="Image not found", status_code=404)


#: Up to this width an image is a small one in a list, which says nothing of whose it is. Less than the
#: preview that Browse and Quick View draw first (``image_resolution.PREVIEW_WIDTH``): they name the source.
SMALL_IMAGE_WIDTH = 320


def _library_image_instead(sys_id: str, page: int, width: int) -> Optional[RedirectResponse]:
    """To Cambridge's own image of the page, for a small image NLI did not give; None where Cambridge does
    not hold the manuscript.

    NLI's server can say of an image it has that the record does not exist, which reads as no image and opens
    no breaker; a list of results then had none, though Cambridge has them. The route told to is the one that
    pairs pages by leaf and side; ``nli=false``, as NLI has just been asked."""
    if not 0 < width <= SMALL_IMAGE_WIDTH:
        return None
    row = (getattr(state.meta_mgr, 'csv_bank', None) or {}).get(sys_id) or {}
    if row.get('library_code') != 'CUL':
        return None
    return RedirectResponse(f'/api/cambridge_image/{quote(sys_id, safe="")}?page={int(page)}&width={int(width)}&nli=false',
                            status_code=307)


def _image_cache_headers(route):
    """Set the Cache-Control of a library image proxy's answer.

    Image bytes (200, ``image/*``) are kept ``IMAGE_HTTP_MAX_AGE`` seconds. Everything
    else -- a 404, "no image", an error, the Oxford redirect to the library -- is
    ``no-store``, so a passing outage is never kept. A 204 (synthetic sys_id) is left
    as it was. A route's own ``no-store`` stands: an image made under a provisional
    Cambridge decision (shared/cudl_identity.py) must not be kept by the browser either.

    ``Server-Timing: page-image`` says that the image is the page's that the address names:
    ``own``, or ``nli`` for NLI's in place of Cambridge's. A page can read it of an image it
    shows (word_positions.js). A stand-in, which is ``no-store``, has none; nor has an image
    chosen by position alone (``X-Image-By-Position``), or ``oxford_image``, which answers a
    page it lacks with another leaf.
    """
    @functools.wraps(route)
    def _wrapped(*args, **kwargs):
        response = route(*args, **kwargs)
        if not isinstance(response, Response) or response.status_code == 204:
            return response
        is_image = response.headers.get('content-type', '').startswith('image/')
        route_no_store = 'no-store' in (response.headers.get('cache-control') or '').lower()
        if response.status_code == 200 and is_image and IMAGE_HTTP_MAX_AGE and not route_no_store:
            response.headers['Cache-Control'] = f'public, max-age={IMAGE_HTTP_MAX_AGE}'
        else:
            response.headers['Cache-Control'] = 'no-store'
        by_position = 'x-image-by-position' in response.headers or route.__name__ == 'oxford_image'
        if response.status_code == 200 and is_image and not route_no_store and not by_position:
            whose = response.headers.get('x-image-fallback-source', 'own')
            response.headers['Server-Timing'] = f'page-image;desc="{whose}"'
        return response
    return _wrapped


# Allowed domains for image proxy (prevents SSRF attacks)
ALLOWED_IMAGE_DOMAINS = [
    'rosetta.nli.org.il',
    'iiif.nli.org.il',
    'www.nli.org.il',
    'nli.org.il',
    'hebrew.bodleian.ox.ac.uk',
    'luna.manchester.ac.uk',
    'iiif-cloud.princeton.edu',
    'figgy.princeton.edu',
]


def _save_nli_persistent_cache(
    cache: dict[str, object],
    cache_time: dict[str, float],
    cache_path: str | None = None,
    *,
    now: float | None = None,
) -> bool:
    """Keep positive NLI FL-id entries for ``NLI_DISK_CACHE_TTL`` (30 days).

    The one write into the FL-id store (web/nli_image_store.py), which the proxy
    reads when its 5-minute memory cache misses. Called with just the entries
    resolved now -- not a copy of the memory cache, which is what kept the old
    JSON file at five minutes' worth. replace it with a no-op
    to keep their sys_ids out of the store.
    """
    return nli_image_store.fl_id_store_put(
        cache, cache_time, NLI_DISK_CACHE_TTL, path=cache_path, now=now,
    )

# Test seam: closure-encapsulated helpers (fetch_fl_ids_from_nli,
# _fetch_nli_image_bytes, etc.) live inside init_api_routes(). Tests need to
# call them directly without going through TestClient. After init_api_routes()
# runs, the seam below points at the registered closures. Production code never
# reads this dict; it exists purely so tests/test_api_nli_breaker_integration.py
# can monkey-patch and call the breaker-guarded NLI fetch path.
_api_test_seam: dict = {}

#: ``fetch_fl_ids_from_nli`` and ``_fl_ids_complete`` as init_api_routes() registered them.
_registered_nli_fl_ids: dict = {}


def nli_fl_ids(sys_id: str, suffix: int = 1) -> list:
    """The manuscript's NLI image FL ids in manifest order: the list ``/api/nli_image_by_sysid`` pages through.

    BLOCKING (the routes' cache, then the 30-day store, then the manifest itself): call it off the event loop.
    Empty when the routes are not set up, NLI cannot be read, or only the MARC record's partial list was found.
    """
    fetch, complete = _registered_nli_fl_ids.get('fetch'), _registered_nli_fl_ids.get('complete')
    if fetch is None or not sys_id:
        return []
    fl_ids = fetch(sys_id, suffix) or []
    return list(fl_ids) if complete(sys_id, suffix) else []


#: The download-completion handshake. A browser-initiated download is a
#: NAVIGATION (the findings page starts one from its export control):
#: nothing reports back to the server, and nothing reports back to the PAGE
#: either, so the progress card the click raised had no event that could dismiss
#: it and sat there after the file had landed.
#:
#: A cookie is the one signal that crosses from a download response to the
#: document that asked for it. The page mints a token, passes it as `dl`, and
#: polls `document.cookie` for it; the route sets it on EVERY response, so the
#: card clears on a 503 and a 504 exactly as it does on a workbook -- a spinner
#: that only stops on success is a spinner that hangs on failure, which is the
#: same bug with extra steps.
#:
#: STRICT, ANCHORED HEX, because the value becomes a Set-Cookie NAME: reflecting
#: arbitrary text there is header injection. Anything else is IGNORED rather
#: than rejected -- the handshake is a convenience, and a malformed token should
#: cost the reader a spinner that times out, not their download.
#: NO `^...$`. In Python `$` also matches immediately before a FINAL
#: NEWLINE, so `dl=abcdef12%0A` satisfied an anchored pattern, put a
#: newline into the cookie NAME and made `set_cookie` raise
#: `CookieError` -- discarding a successful, expensive build as a 500
#: Matched with `fullmatch`, which has no
#: such affordance.
_DL_TOKEN_RE = re.compile(r'[0-9a-f]{8,64}')


def stamp_download_done(response, token):
    """Mark this response as the end of the download `token` was minted for."""
    if token and _DL_TOKEN_RE.fullmatch(str(token)):
        try:
            response.set_cookie(f'gs_dl_{token}', '1', max_age=900,
                                path='/', samesite='lax', httponly=False)
        except Exception:
            # THE HANDSHAKE NEVER COSTS THE READER THE FILE. It is a
            # convenience that closes a progress card; the worst a
            # failure here may do is leave that card to time out. This
            # runs outside the route's own handler, so without the
            # catch a stamping error discards a finished workbook.
            logger.warning('download completion stamp failed', exc_info=True)
    return response


def _export_bad_request(error):
    """Preserve known user messages without exposing arbitrary exceptions."""
    messages = {
        'No results to export': 'No results to export',
        'List is empty': 'List is empty',
        'No parallels results to export': 'No parallels results to export',
        'No browse data to export': 'No browse data to export',
    }
    return Response(messages.get(str(error), 'Invalid export request'), status_code=400)


def init_api_routes(app_override=None):
    """Register API routes for image proxy and exports.

    Args:
        app_override: Optional FastAPI/Starlette app to register routes onto.
                      When None (default, production), registers onto the
                      module-level NiceGUI singleton ``app``. When a bare app
                      is passed (test fixtures), registers onto that instead -
                      keeps the NiceGUI singleton clean across multiple
                      TestClient setups.
    """
    # NOTE: Backend database and routers removed - using Supabase now
    target_app = app_override if app_override is not None else app
    logger.info("API routes initialized (Supabase mode)")

    # The plain record page (/manuscript/<sys_id>, /manuscript?shelfmark=): the routes, outcomes
    # and HTML are in web/record_page.py.
    from web.record_page import register_record_routes
    register_record_routes(target_app)

    # ── SEO: robots.txt and sitemap.xml ──────────────────────────────
    @target_app.get('/robots.txt')
    def robots_txt():
        # /search and /parallels are crawlable (not disallowed) so bots can
        # see their <meta name="robots" content="noindex"> tags.  Blocking
        # them here would prevent Google from ever reading the noindex directive.
        #
        # Each group is its agents, then its rules, with no empty line inside it and no
        # leading "Allow: /": a parser that ends a group at an empty line never
        # read the disallows, and one that takes the first matching rule (Python's) stopped
        # at "Allow: /". Anything not disallowed is allowed.
        def agents(names):
            return ''.join(f"User-agent: {agent}\n" for agent in names)

        def disallows(paths):
            return ''.join(f"Disallow: {path}\n" for path in paths)

        # /manuscript for every crawler: closed until a plain page can be indexed, then the
        # whole texts, then all but one page's own page (web/manuscript_indexing.py).
        from web.manuscript_indexing import general_record_lines
        content = (
            "User-agent: *\n"
            f"{disallows(GENERAL_DISALLOWED_PATHS)}{general_record_lines(RECORD_PAGE_PATH)}"
            "\n"
            "# Fetchers that act on a person's request may read the plain record page;\n"
            "# their group repeats every other rule.\n"
            f"{agents(PERSON_FETCHER_ROBOTS_AGENTS)}"
            f"{disallows(GENERAL_DISALLOWED_PATHS)}"
            "\n"
            "# Crawlers that build a whole manuscript page per visit and bring no readers:\n"
            "# kept off /browse; their group repeats every other rule.\n"
            f"{agents(BROWSE_LIMITED_ROBOTS_AGENTS)}"
            f"{disallows(GENERAL_DISALLOWED_PATHS)}{general_record_lines(RECORD_PAGE_PATH)}"
            f"Disallow: {BROWSE_PATH}\n"
            "\n"
            "# Keep Wayback captures focused on user-facing pages, not app internals.\n"
            f"{agents(ARCHIVE_USER_AGENT_TOKENS)}"
            f"{disallows(ARCHIVE_DISALLOWED_PATHS)}"
            "\n"
            "# SEO-tool crawlers: no search-engine value, constant heavy load on\n"
            "# /browse (2026-07-08: SemrushBot crawled ~7K pages/day, 24/7).\n"
            f"{agents(SEO_TOOL_ROBOTS_AGENTS)}"
            "Disallow: /\n"
            "\n"
            "Sitemap: https://genizahsearch.com/sitemap.xml\n"
        )
        return Response(content=content, media_type="text/plain",
                        headers={'Cache-Control': ROBOTS_CACHE_CONTROL})

    # ── /llms.txt ─ guidance for LLM crawlers (https://llmstxt.org) ──
    # The addresses that read one manuscript come from web/agent_addresses.py, which the /ai page
    # also lists (AI traffic PR 3c); built per request, so the MCP line follows MCP_ENABLED.
    @target_app.get('/llms.txt')
    def llms_txt():
        from web.agent_addresses import llms_sections
        from web.manuscript_indexing import llms_robots_lines
        content = (
            "# Dicta Genizah Search\n"
            "\n"
            "> A collaborative research platform for the Cairo Genizah: full-text\n"
            "> search across ~255,000 manuscript fragments, with transcriptions,\n"
            "> high-resolution images, scholarly metadata, parallels, and\n"
            "> midrash/halakhic source linking. Bilingual (Hebrew / English).\n"
            "\n"
            "Maintained by Dicta — Israel Center for Text Analysis. Public,\n"
            "non-commercial scholarly resource.\n"
            "\n"
            "## Primary entry points\n"
            "\n"
            "- [Home](https://genizahsearch.com/): site overview and navigation\n"
            "- [Start here](https://genizahsearch.com/start): guided routes, prepared searches, and selected manuscripts for visitors without a query\n"
            "- [About](https://genizahsearch.com/about): project background and the Cairo Genizah\n"
            "- [Help](https://genizahsearch.com/help): user guide and search tips\n"
            "- [Catalog browse](https://genizahsearch.com/catalog-browse): structured browse by domain, author, work\n"
            "- [Browse manuscript](https://genizahsearch.com/browse): per-manuscript view (e.g. /browse?sys_id=...)\n"
            "- [Community](https://genizahsearch.com/discoveries): what readers found, asked, joined and corrected\n"
            "- [Download desktop](https://genizahsearch.com/download): Windows desktop application\n"
            "\n"
            f"{llms_sections()}"
            "## Machine-readable endpoints\n"
            "\n"
            "- [Sitemap index](https://genizahsearch.com/sitemap.xml): the site's pages, and a page for each manuscript\n"
            "\n"
            "## For programs that call the API\n"
            "\n"
            "Not for crawling: robots.txt closes /api/ to every crawler and fetcher. A\n"
            "program or agent that calls the API directly can read its contract here.\n"
            "\n"
            "- [OpenAPI](https://genizahsearch.com/api/openapi.json): public search API contract\n"
            "- [API docs](https://genizahsearch.com/api/docs): Swagger UI\n"
            "\n"
            "## What is the Cairo Genizah\n"
            "\n"
            "The Cairo Genizah is a collection of over 350,000 Jewish manuscript\n"
            "fragments discovered in the Ben Ezra Synagogue in Fustat (Old Cairo).\n"
            "It spans roughly the 9th-19th centuries and includes biblical,\n"
            "rabbinic, liturgical, halakhic, mystical, scientific, and documentary\n"
            "material in Hebrew, Aramaic, Judeo-Arabic, and other languages.\n"
            "Major holding libraries include Cambridge University Library (Taylor-Schechter),\n"
            "the Jewish Theological Seminary, the National Library of Russia,\n"
            "Oxford Bodleian, the British Library, and the National Library of Israel.\n"
            "\n"
            "## Crawler guidance\n"
            "\n"
            "- /search and /parallels are dynamic result pages. A manuscript's stable\n"
            "  address, the one to cite, is /browse?sys_id=<sys_id>.\n"
            "- /browse is drawn by scripts: a fetcher that runs none gets only a short\n"
            "  summary and a link. To read a manuscript without running scripts, a fetcher\n"
            "  that acts on a person's request fetches /manuscript/<sys_id> (above).\n"
            f"{llms_robots_lines()}"
        )
        return Response(content=content, media_type="text/plain",
                        headers={'Cache-Control': ROBOTS_CACHE_CONTROL})

    # -- Sitemap index (split into static pages + manuscript chunks) --
    # The sorted sys_ids, once the catalogue has been read to the end, and each chunk built once
    # (web/sitemap_cache.py)
    _sitemap_ids = SitemapIds()

    @target_app.get('/sitemap.xml')
    def sitemap_index():
        """Sitemap index pointing to sub-sitemaps."""
        sitemaps = [
            'https://genizahsearch.com/sitemap-static.xml',
        ]
        # The catalogue is read once: it may finish loading during the request, and two reads
        # could then list a manuscript twice or not at all. Until it is read to the end, no
        # manuscript file, and nothing kept.
        browse_ids = _sitemap_ids.ids(state.meta_mgr)
        if browse_ids:
            # The plain pages' files: none until a plain page can be indexed; the Browse files of
            # the manuscripts the released records files list are left out (web/manuscript_indexing.py).
            from web.manuscript_indexing import records_cover, sitemap_index_entries
            for i in chunks_listed(len(browse_ids), records_cover(browse_ids)):
                sitemaps.append(f'https://genizahsearch.com/sitemap-manuscripts-{i}.xml')
            sitemaps.extend(sitemap_index_entries())
        entries = '\n'.join(
            f'  <sitemap>\n    <loc>{s}</loc>\n  </sitemap>'
            for s in sitemaps
        )
        xml = (
            '<?xml version="1.0" encoding="UTF-8"?>\n'
            '<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
            f'{entries}\n'
            '</sitemapindex>\n'
        )
        cache = SITEMAP_CACHE_CONTROL if browse_ids else LOADING_CACHE_CONTROL
        return Response(content=xml, media_type="application/xml", headers={'Cache-Control': cache})

    @target_app.get('/sitemap-static.xml')
    def sitemap_static():
        """Static/editorial pages sitemap."""
        from shared import help_source
        from web.components.help_address import help_url, topic_url
        pages = [
            ('/', '1.0', 'weekly'),
            ('/start', '0.9', 'weekly'),
            ('/catalog-browse', '0.8', 'weekly'),
            ('/discoveries', '0.7', 'weekly'),
            ('/browse', '0.6', 'daily'),
            ('/about', '0.6', 'monthly'),
            ('/help', '0.5', 'monthly'),
            *((topic_url(slug), '0.4', 'monthly') for slug in dict.fromkeys(help_source.where('web').values())),
            ('/whats-new', '0.4', 'monthly'),
            ('/download', '0.5', 'monthly'),
            ('/accessibility', '0.3', 'yearly'),
            ('/privacy', '0.3', 'yearly'),
        ]
        # A sitemap lists only pages a search engine may index: while the topic with the
        # confidence bands carries noindex (web/discovery.py::discovery_methods_noindex), listing
        # it is a contradiction Search Console reports as an error.
        from web.discovery import discovery_methods_noindex
        if discovery_methods_noindex():
            pages = [page for page in pages if page[0] != help_url('confidence').partition('#')[0]]
        # A page with a language address is listed in both languages (web/language_address.py)
        from web.language_address import static_sitemap_xml
        xml = static_sitemap_xml(pages)
        return Response(content=xml, media_type="application/xml",
                        headers={'Cache-Control': SITEMAP_CACHE_CONTROL})

    from web.manuscript_indexing import register_sitemap_routes
    register_sitemap_routes(target_app)

    @target_app.get('/sitemap-manuscripts-{chunk}.xml')
    def sitemap_manuscripts(chunk: int, request: Request):
        """Manuscript sitemap chunk (up to 40K URLs per file), built once and kept compressed."""
        compressed = _sitemap_ids.chunk(state.meta_mgr, chunk)
        # Every Accept-Encoding field, joined: repeated fields mean their comma-joined form
        accept_encoding = ', '.join(request.headers.getlist('accept-encoding'))
        return chunk_response(compressed, accept_encoding, _sitemap_ids.ready())

    # Initialize NLI crossref service for local FL ID resolution
    from shared.nli_crossref_service import get_nli_crossref_service
    nli_svc = get_nli_crossref_service(thread_safe=True)
    if nli_svc.is_available():
        logger.info("NLI crossref sidecar loaded (local FL ID resolution enabled)")
    else:
        logger.info("NLI crossref sidecar not available (will use network manifest fetch)")

    # Sentinel for negative cache entries (distinguishes "cached empty" from "not cached")
    _NLI_FAIL_SENTINEL = object()
    # The same, for a manuscript whose ids did not come because NLI did not answer (a
    # timeout, a 5xx, a 429): a hit on it is NLI trouble (note_trouble), so the image
    # routes answer 503, not 404, for as long as it is remembered.
    _NLI_OUTAGE_SENTINEL = object()

    def _is_negative(value) -> bool:
        return value is _NLI_FAIL_SENTINEL or value is _NLI_OUTAGE_SENTINEL
    # The memory cache starts empty: a miss reads the 30-day FL-id store
    # (web/nli_image_store.py). The old nli_fl_ids_cache.json is not read.
    nli_image_store.fl_id_store_prepare(NLI_DISK_CACHE_TTL)
    nli_image_store.thumb_cache_prepare()
    # The parsed MARC / manifest answers MetadataManager serves during an NLI outage
    # (shared/nli_metadata_store.py): bring the file under its row cap.
    nli_metadata_store.metadata_store_prepare()
    _nli_cache = OrderedDict()
    _nli_cache_time = OrderedDict()
    _nli_cache_lock = threading.Lock()
    # Memory entries that are not the manifest's own list, read lately: the one image the MARC
    # record names, or a list saved over 30 days ago. They live NLI_CACHE_TTL and are never
    # stored for 30 days or used to keep a thumbnail: stored, a missing page was answered with
    # another page's image for a month after NLI recovered.
    _nli_partial_keys = set()

    def _prune_nli_memory_cache_locked(now: float) -> None:
        """Drop expired/oldest FL-ID cache entries from the in-process cache."""
        stale_keys = []
        for key, cached_at in list(_nli_cache_time.items()):
            cached_val = _nli_cache.get(key)
            ttl = NLI_FAIL_CACHE_TTL if _is_negative(cached_val) else NLI_CACHE_TTL
            if now - cached_at >= ttl:
                stale_keys.append(key)
        for key in stale_keys:
            _nli_cache.pop(key, None)
            _nli_cache_time.pop(key, None)
            _nli_partial_keys.discard(key)
        while NLI_MEMORY_CACHE_MAX_ENTRIES and len(_nli_cache) > NLI_MEMORY_CACHE_MAX_ENTRIES:
            key, _value = _nli_cache.popitem(last=False)
            _nli_cache_time.pop(key, None)
            _nli_partial_keys.discard(key)

    def _nli_memory_cache_stats() -> dict:
        import time as _time
        now = _time.time()
        with _nli_cache_lock:
            _prune_nli_memory_cache_locked(now)
            negative_count = sum(1 for value in _nli_cache.values() if _is_negative(value))
            positive_count = len(_nli_cache) - negative_count
            return {
                'entries': len(_nli_cache),
                'positive_entries': positive_count,
                'negative_entries': negative_count,
                'max_entries': NLI_MEMORY_CACHE_MAX_ENTRIES,
                'ttl_seconds': NLI_CACHE_TTL,
                'negative_ttl_seconds': NLI_FAIL_CACHE_TTL,
            }

    _register_runtime_cache_stats('nli_fl_ids', _nli_memory_cache_stats)
    _register_runtime_cache_stats('nli_image_store', nli_image_store.stats)
    _register_runtime_cache_stats('nli_metadata_store', nli_metadata_store.stats)

    def _remember_fl_ids(cache_key: str, fl_ids: list, *, complete: bool = True, store: bool = True) -> None:
        """Put freshly resolved FL ids in the memory cache, and a manifest's (complete)
        list in the 30-day store too; a MARC fallback list stays in memory only, and so
        does a list from the metadata store (``store=False``), which has an age of its own."""
        import time as _time
        now = _time.time()
        with _nli_cache_lock:
            _nli_cache[cache_key] = fl_ids
            _nli_cache_time[cache_key] = now
            if complete:
                _nli_partial_keys.discard(cache_key)
            else:
                _nli_partial_keys.add(cache_key)
            _prune_nli_memory_cache_locked(now)
        if complete and store:
            _save_nli_persistent_cache({cache_key: fl_ids}, {cache_key: now})

    def _fl_ids_complete(system_id: str, suffix: int = 1) -> bool:
        """False while the memory cache holds a MARC fallback list, or an old saved one, for this manuscript."""
        system_id = same_manuscript.with_pages(system_id)
        cache_key = f"{system_id}:{suffix}" if suffix != 1 else system_id
        with _nli_cache_lock:
            return cache_key not in _nli_partial_keys

    def _saved_fl_ids(system_id: str, suffix: int = 1) -> list:
        """The same manifest's list as the page's details were read from it, or [] when none is saved.

        ``fetch_iiif_manifest`` (shared/metadata_manager.py) asks for the manifest too and keeps
        its images, in order, on disk (shared/nli_metadata_store.py): one of the two requests may
        succeed where the other timed out. Over 30 days old, it is served as a partial one is."""
        stored = nli_metadata_store.metadata_store_get('manifest', system_id, suffix)
        fl_ids = list((stored.payload.get('canvas_map') or {})) if stored is not None else []
        if fl_ids:
            cache_key = f"{system_id}:{suffix}" if suffix != 1 else system_id
            _remember_fl_ids(cache_key, fl_ids, complete=stored.fresh, store=False)
            logger.info(f"Read {len(fl_ids)} FL IDs for {cache_key} from the saved manifest")
        return fl_ids

    def _fl_ids_after_failure(cached_val, system_id: str, suffix: int) -> list:
        """The answer while a failed fetch is remembered. After an outage, a manifest that
        the page's details have brought meanwhile is used; without one, it is NLI trouble."""
        if cached_val is not _NLI_OUTAGE_SENTINEL:
            return []
        fl_ids = _saved_fl_ids(system_id, suffix)
        if not fl_ids:
            _nli_note_trouble()
        return fl_ids

    def fetch_fl_ids_from_nli(system_id: str, suffix: int = 1) -> list:
        """Fetch ALL FL IDs from NLI IIIF manifest (contains all pages). Results are cached.

        Args:
            system_id: NLI system ID
            suffix: IIIF manifest suffix (1=primary IE, 2=second IE, etc.)
                    Maps to MARC 907 field order. Default 1 for single-IE manuscripts.

        Resolution order:
        1. In-memory cache — includes negative entries to avoid retrying failures (fastest)
        2. The 30-day FL-id store (web/nli_image_store.py), copied into memory on a hit
        3. NLI IIIF manifest network fetch (all pages)
        4. The manifest saved with the page's details (_saved_fl_ids), when the fetch gave none
        5. The one image the MARC record names, only when NLI answered and has no manifest: in
           an outage the answer is [] and the image routes say 503, "trying again"
        """
        system_id = same_manuscript.with_pages(system_id)
        # These legacy records can have a printed book as their first MARC
        # 907 or in the old cache. Only the verified IIIF pair is usable.
        fix = CORRECTIONS.get(system_id)
        if fix:
            return list(fix.image_fls) if suffix == 1 else []
        import time as _time

        cache_key = f"{system_id}:{suffix}" if suffix != 1 else system_id

        # Check cache first (both positive and negative entries)
        with _nli_cache_lock:
            _prune_nli_memory_cache_locked(_time.time())
            cached_present = cache_key in _nli_cache
            cached_val = _nli_cache.get(cache_key)
            cache_age = _time.time() - _nli_cache_time.get(cache_key, 0)
        if cached_present:
            if _is_negative(cached_val):
                # Negative cache: return empty if still within cooldown
                if cache_age < NLI_FAIL_CACHE_TTL:
                    return _fl_ids_after_failure(cached_val, system_id, suffix)
                # Cooldown expired — fall through to retry
            elif cache_age < NLI_CACHE_TTL:
                return cached_val

        # Resolved within NLI_DISK_CACHE_TTL: no manifest download, and no
        # semaphore slot -- a grid of cards no longer queues for 8 slots.
        stored = nli_image_store.fl_id_store_get(cache_key, NLI_DISK_CACHE_TTL)
        if stored:
            with _nli_cache_lock:
                _nli_cache[cache_key] = stored
                _nli_cache_time[cache_key] = _time.time()
                _nli_partial_keys.discard(cache_key)
                _prune_nli_memory_cache_locked(_time.time())
            return stored

        # Circuit check BEFORE semaphore acquisition. If NLI is
        # known-degraded, return [] immediately — do not even attempt to acquire
        # the semaphore (which itself blocks up to NLI_SEMAPHORE_TIMEOUT seconds).
        if _nli_circuit_is_open():
            return []

        # A request for the same manuscript already downloading its manifest is waited
        # for here (at most FL_FETCH_WAIT), holding no semaphore slot;
        # _fetch_fl_ids_network then finds its answer in the memory cache.
        with _fl_fetch_turn(cache_key):
            # Acquire semaphore to cap concurrent NLI requests
            acquired = _nli_semaphore.acquire(timeout=NLI_SEMAPHORE_TIMEOUT)
            if not acquired:
                logger.warning(f"NLI semaphore timeout for {cache_key} — too many concurrent fetches")
                _nli_note_trouble()   # busy, not "no such manuscript": try again
                return []
            try:
                # Defensive re-check AFTER semaphore acquire. Another
                # thread may have tripped the breaker while we were waiting. The
                # try/finally ensures the semaphore slot is released even on this
                # short-circuit path (no semaphore leak).
                if _nli_circuit_is_open():
                    return []
                return _fetch_fl_ids_network(system_id, suffix)
            finally:
                _nli_semaphore.release()

    def _fetch_fl_ids_network(system_id: str, suffix: int = 1) -> list:
        """Network fetch for FL IDs (called under semaphore). A failure is remembered
        NLI_FAIL_CACHE_TTL seconds: as an outage when NLI did not answer, else as none."""
        with _nli_watch_trouble() as trouble:
            return _fetch_fl_ids_network_watched(system_id, suffix, trouble)

    def _fetch_fl_ids_network_watched(system_id: str, suffix: int, trouble) -> list:
        import time as _time

        cache_key = f"{system_id}:{suffix}" if suffix != 1 else system_id

        # Re-check cache after acquiring semaphore (another thread may have resolved it
        # or stored a negative entry while we were waiting)
        with _nli_cache_lock:
            _prune_nli_memory_cache_locked(_time.time())
            cached_present = cache_key in _nli_cache
            cached_val = _nli_cache.get(cache_key)
            cache_age = _time.time() - _nli_cache_time.get(cache_key, 0)
        if cached_present:
            if _is_negative(cached_val):
                if cache_age < NLI_FAIL_CACHE_TTL:
                    return _fl_ids_after_failure(cached_val, system_id, suffix)
            elif cache_age < NLI_CACHE_TTL:
                return cached_val

        # Use IIIF manifest endpoint - this has ALL page images, unlike MARC which only has 1
        url = f"https://iiif.nli.org.il/IIIFv21/DOCID/PNX_MANUSCRIPTS{system_id}-{suffix}/manifest"
        try:
            # Env-driven (connect, read) timeout tuple.
            # Every redirect hop must stay on the library hosts.
            from shared.puzzle_image_service import get_with_checked_redirects
            resp = get_with_checked_redirects(
                url,
                session=_nli_session,
                timeout=(NLI_CONNECT_TIMEOUT, NLI_IIIF_READ_TIMEOUT),
                verify=True,
            )
            if resp.status_code == 200:
                data = resp.json()
                fl_ids = []

                # Extract FL IDs from canvas images in order
                if 'sequences' in data and data['sequences']:
                    for canvas in data['sequences'][0].get('canvases', []):
                        images = canvas.get('images', [])
                        if images:
                            resource = images[0].get('resource', {})
                            service = resource.get('service', {})
                            service_id = service.get('@id', '')
                            # Extract FL number (e.g. .../FL7734473/...)
                            fl_match = re.search(r'FL(\d+)', service_id)
                            if fl_match:
                                fl_ids.append(fl_match.group(1))

                if fl_ids:
                    _remember_fl_ids(cache_key, fl_ids)
                    logger.info(f"Resolved {len(fl_ids)} FL IDs for {cache_key} from network IIIF manifest")
                    # Real success — close the breaker.
                    _nli_record_success(path='fetch_fl_ids_from_nli')
                    return fl_ids
                # 200 with empty fl_ids → per-sys_id negative cache below; do NOT
                # trip the breaker.
            elif resp.status_code == 429:
                # 429 (rate-limited) counts as a breaker failure.
                _nli_record_failure(failure_type='429', path='fetch_fl_ids_from_nli')
                logger.warning(f"NLI 429 for {cache_key}")
            elif 500 <= resp.status_code < 600:
                # A 5xx response is a breaker failure even though
                # no exception was raised .
                _nli_record_failure(failure_type='5xx', path='fetch_fl_ids_from_nli')
                logger.warning(f"NLI {resp.status_code} for {cache_key}")
            # 404 / other 4xx / non-200 with no fl_ids → negative cache only, no breaker.
        except RedirectNotFollowed as e:
            # Not an NLI outage: no breaker failure.
            logger.warning(f"NLI manifest redirect not followed for {cache_key}: {e}")
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as e:
            logger.error(f"Failed to fetch FL IDs from IIIF manifest for {cache_key}: {e}")
            failure_type = 'timeout' if isinstance(e, requests.exceptions.Timeout) else 'connection_error'
            _nli_record_failure(failure_type=failure_type, path='fetch_fl_ids_from_nli')

        saved = _saved_fl_ids(system_id, suffix)
        if saved:
            return saved

        # Fallback to MARC API — only for suffix 1, and only when NLI answered that it has no
        # manifest. The record names one image a volume, not always its first page: after a
        # manifest that timed out once, JTS Ms. 9690 showed its binding on every page for the
        # five minutes that list was remembered. An outage says so instead, and is tried again.
        if suffix == 1 and not trouble.seen and not _nli_circuit_is_open():
            try:
                marc_url = f"https://iiif.nli.org.il/IIIFv21/marc/bib/{system_id}"
                # Env-driven (connect, read) timeout tuple.
                from shared.puzzle_image_service import get_with_checked_redirects
                resp = get_with_checked_redirects(
                    marc_url,
                    session=_nli_session,
                    timeout=(NLI_CONNECT_TIMEOUT, NLI_MARC_READ_TIMEOUT),
                    verify=True,
                )
                if resp.status_code == 200:
                    # The first volume's alone: the next id is another volume's, not page 2.
                    named = re.search(r'FL(\d+)', resp.text)
                    if named:
                        fl_ids = [named.group(1)]
                        _remember_fl_ids(cache_key, fl_ids, complete=False)
                        logger.info(f"Cached the FL ID that MARC names for {system_id}")
                        # MARC fallback succeeded.
                        _nli_record_success(path='fetch_fl_ids_from_nli')
                        return fl_ids
                elif resp.status_code == 429:
                    _nli_record_failure(failure_type='429', path='fetch_fl_ids_from_nli')
                    logger.warning(f"NLI MARC 429 for {system_id}")
                elif 500 <= resp.status_code < 600:
                    _nli_record_failure(failure_type='5xx', path='fetch_fl_ids_from_nli')
                    logger.warning(f"NLI MARC {resp.status_code} for {system_id}")
            except RedirectNotFollowed as e:
                logger.warning(f"NLI MARC redirect not followed for {system_id}: {e}")
            except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as e:
                logger.error(f"MARC fallback also failed for {system_id}: {e}")
                failure_type = 'timeout' if isinstance(e, requests.exceptions.Timeout) else 'connection_error'
                _nli_record_failure(failure_type=failure_type, path='fetch_fl_ids_from_nli')

        # Both attempts failed — negative-cache to avoid immediate retry
        # (as an outage when NLI did not answer: the image routes then say 503, not 404).
        with _nli_cache_lock:
            _nli_cache[cache_key] = _NLI_OUTAGE_SENTINEL if trouble.seen else _NLI_FAIL_SENTINEL
            _nli_cache_time[cache_key] = _time.time()
            _prune_nli_memory_cache_locked(_time.time())
        return []

    @target_app.get('/api/whats-new')
    def whats_new_api(since: Optional[str] = None, upto: Optional[str] = None,
                      app: Optional[str] = None):
        """What's New in every version (shared/whats_new_history.py), both languages.

        ``since``: only the releases after it; ``upto``: up to and including it;
        ``app``: ``web`` or ``desktop``, only the items that app shows. The desktop
        update notice asks ``?since=<its version>&upto=<the new one>&app=desktop``.
        Public and cheap (a module constant): cacheable for an hour.
        """
        from starlette.responses import JSONResponse
        from shared import whats_new_history as wnh
        try:
            if app is not None and app not in wnh.APPS:
                raise ValueError(f'app must be one of {list(wnh.APPS)}')
            if since:
                found = wnh.releases_between(since, upto, app=app)
            elif upto:
                high = wnh.version_key(upto)
                found = [r for r in wnh.releases(app) if wnh.version_key(r['version']) <= high]
            else:
                found = wnh.releases(app)
        except ValueError as exc:
            return JSONResponse({'error': 'invalid_request', 'message': str(exc)}, status_code=400)
        newest = wnh.releases()
        return JSONResponse(
            {'latest': newest[0]['version'] if newest else None,
             'releases': [wnh.to_public(r) for r in found]},
            headers={'Cache-Control': 'public, max-age=3600'},
        )

    @target_app.get('/api/fl_ids/{sys_id}')
    def get_fl_ids(sys_id: str):
        """Return manifest FL IDs for a sys_id (cached). Used by NLI viewer deep links.

        Phase 85 D-14: synthetic sys_ids skip NLI resolution. Returns 200 + JSON
        empty list dict (NOT 204) — JSON-expecting clients call .json() and would
        break on 204 No Content per REVIEWS-MODE Codex MEDIUM closure.
        """
        if is_synthetic_sys_id(sys_id):
            return {"fl_ids": []}
        fl_ids = fetch_fl_ids_from_nli(sys_id)
        return fl_ids

    @target_app.get('/api/nli_image/{fl_id}')
    @_image_cache_headers
    def nli_image(fl_id: str):
        """
        Fetch NLI image by FL ID. Tries IIIF first (for valid IDs), then Rosetta.

        No image: 503 with Retry-After when NLI did not answer, 404 when it has none
        (``_nli_image_missing``).
        """
        with _nli_watch_trouble() as trouble:
            answer = _nli_image_by_fl(fl_id)
        return answer if answer is not None else _nli_image_missing(trouble)

    def _nli_image_by_fl(fl_id: str):
        """nli_image's body: the image's Response, a 400, or None when no image came."""
        # Clean the FL ID
        digits = re.sub(r"\D", "", str(fl_id))
        if not digits:
            return Response(content="Invalid FL ID", status_code=400)

        # Circuit check first. If NLI is down, no image now (503 from nli_image).
        if _nli_circuit_is_open():
            return None

        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
            'Referer': 'https://www.nli.org.il/',
        }

        # Try IIIF first (works for valid FL IDs, returns real images)
        iiif_url = f"https://iiif.nli.org.il/IIIFv21/FL{digits}/full/2000,/0/default.jpg"
        try:
            # Bounded image timeout; every redirect hop checked.
            from shared.puzzle_image_service import get_with_checked_redirects
            resp = get_with_checked_redirects(
                iiif_url,
                headers=headers,
                timeout=(NLI_CONNECT_TIMEOUT, NLI_IMAGE_READ_TIMEOUT),
                verify=True,
            )
            if resp.status_code == 200 and 'image' in resp.headers.get('Content-Type', ''):
                # Verify it's not a tiny placeholder (real images are > 5KB)
                if len(resp.content) > 5000:
                    _nli_record_success(path='nli_image')
                    return Response(
                        content=resp.content,
                        media_type=resp.headers.get('Content-Type', 'image/jpeg')
                    )
            elif resp.status_code == 429:
                _nli_record_failure(failure_type='429', path='nli_image')
            elif 500 <= resp.status_code < 600:
                if not nli_refused(resp):
                    _nli_record_failure(failure_type='5xx', path='nli_image')
            else:
                # Audit #36: previously fell through silently. Low-noise debug
                # log of the unexpected status (404 + any 3xx/other 4xx) so
                # NLI-side behaviour changes are observable.
                logger.debug(
                    "NLI IIIF non-success status %s for FL%s (falling through to Rosetta)",
                    resp.status_code, digits,
                )
            # 404 / other → fall through to Rosetta
        except RedirectNotFollowed as e:
            logger.warning(f"IIIF redirect not followed for FL{digits}: {e}")
        except requests.exceptions.Timeout as e:
            logger.error(f"IIIF timeout for FL{digits}: {e}")
            _nli_record_failure(failure_type='timeout', path='nli_image')
        except requests.exceptions.ConnectionError as e:
            logger.error(f"IIIF connection error for FL{digits}: {e}")
            _nli_record_failure(failure_type='connection_error', path='nli_image')

        # Fallback to Rosetta - but filter out the "no image" placeholder.
        # Re-check the breaker BEFORE Rosetta.
        # IIIF may have just tripped the breaker; without this recheck we would
        # immediately burn another image-read timeout against Rosetta even
        # though both must be guarded. Cheap (lock-protected int read).
        if _nli_circuit_is_open():
            return None
        rosetta_url = f"https://rosetta.nli.org.il/delivery/DeliveryManagerServlet?dps_func=thumbnail&dps_pid=FL{digits}"
        try:
            # Bounded image timeout; every redirect hop checked.
            from shared.puzzle_image_service import get_with_checked_redirects
            resp = get_with_checked_redirects(
                rosetta_url,
                headers=headers,
                timeout=(NLI_CONNECT_TIMEOUT, NLI_IMAGE_READ_TIMEOUT),
                verify=True,
            )
            if resp.status_code == 200 and 'image' in resp.headers.get('Content-Type', ''):
                # The "no image" placeholder is ~1615 bytes, real images are larger
                if len(resp.content) > _ROSETTA_PLACEHOLDER_MAX_BYTES:
                    _nli_record_success(path='nli_image')
                    return Response(
                        content=resp.content,
                        media_type=resp.headers.get('Content-Type', 'image/png')
                    )
            elif resp.status_code == 429:
                _nli_record_failure(failure_type='429', path='nli_image')
            elif 500 <= resp.status_code < 600:
                if not nli_refused(resp):
                    _nli_record_failure(failure_type='5xx', path='nli_image')
            else:
                # Audit #36: previously fell through silently to the final 404.
                logger.debug(
                    "NLI Rosetta non-success status %s for FL%s (returning 404)",
                    resp.status_code, digits,
                )
        except RedirectNotFollowed as e:
            logger.warning(f"Rosetta redirect not followed for FL{digits}: {e}")
        except requests.exceptions.Timeout as e:
            logger.error(f"Rosetta timeout for FL{digits}: {e}")
            _nli_record_failure(failure_type='timeout', path='nli_image')
        except requests.exceptions.ConnectionError as e:
            logger.error(f"Rosetta connection error for FL{digits}: {e}")
            _nli_record_failure(failure_type='connection_error', path='nli_image')

        return None

    # Image cache: (sys_id, page, width, suffix) -> (content, content_type, fl_id, kept).
    # Only this page's own image is put here (``kept``: see _fetch_nli_image_bytes).
    _image_cache = _make_image_cache('image_nli')

    def _fetch_nli_image_bytes(sys_id: str, page: int, width: int = 2000, suffix: int = 1,
                               *, with_kept: bool = False):
        """Internal helper: fetch NLI image bytes for (sys_id, page, width, suffix).

        Returns (content_bytes, content_type, fl_id) on success, or None when
        nothing was retrievable. The fl_id is the FL digit string that
        actually succeeded (for logging / observability); '' for a thumbnail
        served from disk.

        ``with_kept=True`` adds a fourth item: whether a browser or Cloudflare may keep
        the answer for IMAGE_HTTP_MAX_AGE -- True only for this page's own IIIF image
        from the manifest's list. A Rosetta stand-in, or the image the MARC record names
        (page 0 alone), is right only until NLI answers again.

        A page is never answered with another page's image: when NLI does not deliver
        it, or its list has no such page, the answer is None. T-S 12.782 showed its
        verso as 1r, kept a week by the browser and Cloudflare, and JTS Ms. 9690 its
        binding on every page.

        Grid thumbnails (NLI_THUMB_CACHE_WIDTHS, 300) are kept on disk
        (web/nli_image_store.py): read before the breaker check, so they show
        during an NLI outage, and written only for the requested page's own
        IIIF image, from a manifest's list -- never a Rosetta stand-in, or the image
        of a MARC fallback list.

        FL ids are sourced from fetch_fl_ids_from_nli, which reads the NLI
        IIIF manifest's canvas_map. This is the AUTHORITATIVE source. NEVER
        construct NLI IIIF URLs from nli_crossref FGPImageNumberId — that
        column holds Friedberg photo numbers, not NLI FL ids (they are
        different numbering systems).
        """
        sys_id = same_manuscript.with_pages(sys_id)
        width = max(100, min(width, 2000))
        cache_key = (sys_id, page, width, suffix)
        fix = CORRECTIONS.get(sys_id)
        if fix:
            if suffix != 1 or not 0 <= page < len(fix.image_fls):
                return None
            # Evade thumbnails cached for the former volume at this position.
            cache_key += (fix.image_fls[page],)

        def _answer(content, content_type, fl_id, kept):
            return (content, content_type, fl_id, kept) if with_kept else (content, content_type, fl_id)

        entry = _image_cache.get(cache_key)
        if entry is not None:
            return _answer(*entry)

        stored = None if fix else nli_image_store.thumb_get(sys_id, page, width, suffix)
        if stored is not None:
            return _answer(stored, 'image/jpeg', '', True)

        # Circuit check before anything is asked of NLI.
        if _nli_circuit_is_open():
            return None

        fl_ids = fetch_fl_ids_from_nli(sys_id, suffix=suffix)
        if not fl_ids:
            return None
        # Whether the list is a manifest's, read with the list: after the image fetch a MARC
        # list's marker may have been pruned with it, and its image would pass as kept.
        # Only THIS list is vouched for: a list no longer in memory is not,
        # nor one another request has since replaced (a MARC list answered here, a manifest
        # list stored meanwhile). fetch_fl_ids_from_nli returns the very
        # object it keeps, so identity tells the two apart.
        fl_key = f"{sys_id}:{suffix}" if suffix != 1 else sys_id
        with _nli_cache_lock:
            list_complete = _nli_cache.get(fl_key) is fl_ids and fl_key not in _nli_partial_keys
        if fix:
            list_complete = True        # the verified images are the whole list

        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
            'Referer': 'https://www.nli.org.il/',
        }

        def _try_fl(fl_id):
            # Again: fetching the list may have opened it. Cheap (lock-protected int read).
            if _nli_circuit_is_open():
                return None
            iiif_url = f"https://iiif.nli.org.il/IIIFv21/FL{fl_id}/full/{width},/0/default.jpg"
            from shared.puzzle_image_service import (
                RedirectNotFollowed, get_with_checked_redirects, is_allowed_image_url,
            )
            try:
                # Bounded image timeout. Each redirect hop is
                # checked against the library image hosts.
                resp = get_with_checked_redirects(
                    iiif_url,
                    headers=headers,
                    timeout=(NLI_CONNECT_TIMEOUT, NLI_IMAGE_READ_TIMEOUT),
                    verify=True,
                )
                min_size = 1000 if width < 500 else 5000  # Thumbnails are smaller
                ct = resp.headers.get('Content-Type', '')
                if resp.status_code == 200 and 'image' in ct and len(resp.content) > min_size:
                    _nli_record_success(path='_fetch_nli_image_bytes')
                    return (resp.content, ct or 'image/jpeg', 'iiif')
                elif resp.status_code == 429:
                    _nli_record_failure(failure_type='429', path='_fetch_nli_image_bytes')
                elif 500 <= resp.status_code < 600 and not nli_refused(resp):
                    _nli_record_failure(failure_type='5xx', path='_fetch_nli_image_bytes')
            # Record the IIIF failure and FALL THROUGH to
            # Rosetta. Returning here meant an unreachable or TLS-failing IIIF host
            # produced no image at all, even with Rosetta healthy -- the exact
            # scenario the fallback below exists for. `SSLError` is a subclass of
            # ConnectionError, so it lands in the same branch.
            except requests.exceptions.Timeout:
                _nli_record_failure(failure_type='timeout', path='_fetch_nli_image_bytes')
            except requests.exceptions.ConnectionError:
                _nli_record_failure(failure_type='connection_error', path='_fetch_nli_image_bytes')
            except RedirectNotFollowed:
                pass  # a redirect off the library image hosts; not an NLI outage
            except requests.exceptions.RequestException:
                _nli_record_failure(failure_type='request_error', path='_fetch_nli_image_bytes')

            # 260902 (debug/oxford-fgp-image-mismatch): parity with the desktop
            # loader's Rosetta fallback (desktop/image_loader.py attempt C). NLI's
            # IIIF server intermittently answers 5xx for a whole manuscript
            # (MS heb. g.2/27: HTTP 500 on all four FL ids at every size) while
            # Rosetta still serves a thumbnail of the same FL. The Rosetta
            # *stream* (attempt B on desktop) is skipped here on purpose: it is a
            # full-resolution TIFF a browser <img> cannot render, and it answered
            # 401 for these FL ids anyway. A small PNG beats "Image not available".
            # NO breaker re-check here. `_try_fl` already
            # consulted the breaker on entry; the IIIF failure recorded moments ago
            # can be the one that trips it, and re-checking would then skip the
            # Rosetta host -- which is still healthy -- in exactly the
            # IIIF-down/Rosetta-up case this fallback exists for. Work stays bounded:
            # at most one IIIF attempt plus one Rosetta attempt.
            rosetta_thumb = (
                "https://rosetta.nli.org.il/delivery/DeliveryManagerServlet"
                f"?dps_func=thumbnail&dps_pid=FL{fl_id}"
            )
            try:
                # Through the shared NLI wrapper, not a bare requests.get: both
                # iiif.nli.org.il and rosetta.nli.org.il serve a legacy certificate
                # chain, and shared/nli_fetch.py owns that host-scoped policy
                # (verification disabled for those two hosts ONLY, warning
                # suppressed inside the call). A bare verify=True can raise
                # SSLError here -- swallowed as a connection failure -- in exactly
                # the IIIF-down/Rosetta-up case this fallback exists for.
                r2 = nli_image_get(
                    rosetta_thumb,
                    headers=headers,
                    timeout=(NLI_CONNECT_TIMEOUT, NLI_IMAGE_READ_TIMEOUT),
                    allowed_url=is_allowed_image_url,
                )
                ct2 = (r2.headers.get('Content-Type', '') or '').split(';', 1)[0].strip()
                if r2.status_code == 200 and ct2.startswith('image/'):
                    # Rosetta answers 200 with a ~1615-byte "no image" placeholder for
                    # an FL it cannot deliver. The `nli_image` route has rejected
                    # anything under this size ; the fallback must too,
                    # or it caches the placeholder and shows it as the manuscript
                    # (observed live: one FL of MS heb. g.2/27
                    # returns exactly 1615 bytes while another returns 21734).
                    if len(r2.content) > _ROSETTA_PLACEHOLDER_MAX_BYTES:
                        _nli_record_success(path='_fetch_nli_image_bytes_rosetta_thumb')
                        logger.info("NLI IIIF unavailable for FL%s; served Rosetta thumbnail (%d bytes)", fl_id, len(r2.content))
                        return (r2.content, ct2 or 'image/png', 'rosetta')
                    logger.info("Rosetta returned the no-image placeholder for FL%s (%d bytes)", fl_id, len(r2.content))
                # A Rosetta 429/5xx is a breaker failure exactly as an IIIF one is
                # (shared/nli_circuit_breaker.py). 404 does NOT trip it.
                elif r2.status_code == 429:
                    _nli_record_failure(failure_type='429', path='_fetch_nli_image_bytes_rosetta_thumb')
                elif 500 <= r2.status_code < 600 and not nli_refused(r2):
                    _nli_record_failure(failure_type='5xx', path='_fetch_nli_image_bytes_rosetta_thumb')
            except RedirectNotAllowed:
                pass  # a redirect off the library image hosts; not an NLI outage
            except requests.exceptions.Timeout:
                _nli_record_failure(failure_type='timeout', path='_fetch_nli_image_bytes_rosetta_thumb')
            except requests.exceptions.ConnectionError:
                _nli_record_failure(failure_type='connection_error', path='_fetch_nli_image_bytes_rosetta_thumb')
            except requests.exceptions.RequestException:
                # TooManyRedirects (the wrapper caps redirects), ChunkedEncodingError,
                # and the rest. Uncaught they escaped `_fetch_nli_image_bytes`, so
                # /api/nli_image_by_sysid and the Oxford fallback answered 500 instead
                # of a normal not-found.
                _nli_record_failure(failure_type='request_error', path='_fetch_nli_image_bytes_rosetta_thumb')
            return None

        if 0 <= page < len(fl_ids):
            got = _try_fl(fl_ids[page])
            if got is not None:
                kept = got[2] == 'iiif' and list_complete
                if list_complete:       # else the next list may name another image for this page
                    _image_cache.set(cache_key, (got[0], got[1], fl_ids[page], kept))
                if kept and not fix:            # a corrected record's kept thumbnail is not read either
                    nli_image_store.thumb_put(sys_id, page, width, suffix, got[0])
                return _answer(got[0], got[1], fl_ids[page], kept)
        # This page's own image did not come, or the list has no such page: no answer rather
        # than another page's. The viewer's fallback (manuscript_viewer.js) asks NLI itself.
        return None

    # Test seam: expose closure-encapsulated NLI helpers so
    # tests/test_api_nli_breaker_integration.py can call them directly without
    # going through TestClient (and without monkey-patching the registered
    # FastAPI route). Production code never reads this dict.
    _api_test_seam['fetch_fl_ids_from_nli'] = fetch_fl_ids_from_nli
    _api_test_seam['_fetch_nli_image_bytes'] = _fetch_nli_image_bytes
    # Expose the image route so tests can assert the
    # non-200/non-429/non-5xx status logging without going through TestClient.
    _api_test_seam['nli_image'] = nli_image
    # For nli_fl_ids() below: the page code's way to the same cached FL-id list.
    _registered_nli_fl_ids['fetch'] = fetch_fl_ids_from_nli
    _registered_nli_fl_ids['complete'] = _fl_ids_complete

    @target_app.get('/api/nli_image_by_sysid/{sys_id}')
    @_image_cache_headers
    def nli_image_by_sysid(sys_id: str, page: int = 0, width: int = 2000, suffix: int = 1,
                           middle: bool = False):
        """
        Fetch NLI image by System ID. Dynamically gets FL IDs from NLI IIIF manifest.

        Args:
            suffix: IIIF manifest suffix (1=primary IE, 2=second IE, etc.).
                    For multi-IE manuscripts, each IE has its own manifest with
                    different images. Default 1 for single-IE manuscripts.
            middle: the manuscript's middle image instead of ``page`` (a microfilm's, past its
                    START frame and catalogue card: ``middle_image``), worked out here from the
                    image list this route reads anyway, so a page need not read it for a tile.

        Phase 85 D-14: synthetic sys_ids return 204 No Content. Image endpoint;
        <img> consumers handle 204 as "image not available" without breaking.
        """
        if is_synthetic_sys_id(sys_id):
            return Response(content="", status_code=204)
        whole = True
        with _nli_watch_trouble() as trouble:
            if middle:
                from shared.shelfmark_tree_details import middle_image
                page = middle_image(len(fetch_fl_ids_from_nli(sys_id, suffix=suffix) or []))
                whole = _fl_ids_complete(sys_id, suffix)
            got = _fetch_nli_image_bytes(sys_id, page, width=width, suffix=suffix, with_kept=True)
        if got is None:
            instead = _library_image_instead(sys_id, page, width) if suffix == 1 and not middle else None
            return instead or _nli_image_missing(trouble)   # 503 when NLI did not answer, else 404
        content, content_type, _fl_id, kept = got
        kept = kept and whole         # the middle of a list that is not the whole one: not kept
        # A stand-in (Rosetta, or the image the MARC record names) is not kept: a week in the
        # browser and at Cloudflare outlived the NLI hiccup that made it.
        return Response(
            content=content,
            media_type=content_type,
            headers=None if kept else {'Cache-Control': 'no-store'},
        )

    # Oxford image cache: (sys_id, page, width) -> (content, content_type)
    _oxford_image_cache = _make_image_cache('image_oxford')
    _register_runtime_cache_stats('upstream_hosts', upstream_stats)

    # Cambridge image cache (260419-cfx shape):
    #   key   = (_CAMBRIDGE_CACHE_VERSION, sys_id, page)
    #   value = (content, content_type, extra_headers_dict)
    # Bumping _CAMBRIDGE_CACHE_VERSION invalidates all server-side entries.
    # _CAMBRIDGE_ETAG_VERSION is the matching ETag suffix exposed to clients;
    # bump BOTH in lockstep when the resolver contract changes so browsers
    # and CDNs revalidate via ETag too.
    # 3: the record-level Cambridge decision (shared/cudl_identity.py) -- an entry made
    # before it may hold another item's image.
    _CAMBRIDGE_CACHE_VERSION = 3
    _CAMBRIDGE_ETAG_VERSION = "v3"
    _cambridge_image_cache = _make_image_cache('image_cambridge')
    # sys_ids for which we have already logged a "degraded: legacy positional"
    # WARNING (once per process lifetime, per sys_id — not per request).
    _cambridge_degraded_warned = set()

    def _external_entry(sys_id: str) -> dict:
        """The nli_cache entry to take sys_id's external images, links and Cambridge
        decision from -- all from this one entry (shared/cudl_identity.py::
        fresh_external_entry), enriched first when cold or decided under older rules.

        The provider image endpoints (cambridge/manchester/jts) used to
        404 whenever nli_cache was cold (e.g. a Joins-Lab grid thumbnail requested
        during an NLI outage before anything warmed the cache). enrich_metadata
        resolves CUDL/Manchester/JTS canvases from the LOCAL crossref sidecar (+
        non-NLI CUDL/LUNA/Figgy manifest fetches), so it populates images_ext even
        when the NLI circuit breaker is OPEN. enrich_metadata is itself
        NLI-breaker-guarded, so its NLI sub-calls fast-fail during an outage rather
        than hang. Runs in the FastAPI route threadpool, never the NiceGUI loop.
        """
        mm = state.meta_mgr
        if not mm or not hasattr(mm, 'nli_cache'):
            return {}
        from shared.cudl_identity import fresh_external_entry
        try:
            return fresh_external_entry(mm, sys_id)
        except Exception as e:
            logger.warning("_external_entry: enrich failed for %s: %s", sys_id, e)
            return {}

    def _ensure_images_ext(sys_id: str) -> list:
        """images_ext of _external_entry (Manchester / JTS routes)."""
        return _external_entry(sys_id).get('images_ext', []) or []

    @target_app.get('/api/cambridge_image/{sys_id}')
    @host_admitted(fixed_upstream('cambridge'))
    @_image_cache_headers
    def cambridge_image(sys_id: str, page: int = 0, width: int = 2000, nli: bool = True):
        """
        Fetch Cambridge IIIF image by System ID with folio+side matching.

        Resolution:
          1. Consult resolve_cambridge_canvas_for_page(sys_id, page, images_ext)
             — maps page N → CUDL canvas whose (folio_num, side) matches the
             N-th NLI nli_images row for this sys_id.
          2. On match: serve the CUDL IIIF tile.
          3. No match (resolver returns None): serve the NLI image for this
             page via _fetch_nli_image_bytes (X-Image-Fallback-Source: nli).
          4. Degraded (resolver returns {'degraded': True}): fall back to
             legacy positional images_ext[page] behavior and log WARN once
             per sys_id.

        All responses carry X-Image-Resolver-Version and ETag headers so
        downstream caches (browser + CDN) can revalidate after a deploy.

        ``nli=false``: a page Cambridge has no image of is a 404, never NLI's.
        """
        return _cambridge_image(sys_id, page, width, nli=nli)

    def _cambridge_image(sys_id: str, page: int = 0, width: int = 2000, entry=None, nli: bool = True,
                         in_list: bool = False):
        """cambridge_image's body. ``entry``: the nli_cache entry the caller took its
        Cambridge decision from (the Puzzle names its disk copy after it); without one,
        _external_entry. The canvases come from that same entry, and bytes are kept in
        the memory cache only when its decision is final. ``in_list``: ``page`` is a place in
        Cambridge's own list (the Puzzle's, web/puzzle_folios.py), not a page of the record."""
        # Imported locally to avoid adding a hot-path import at module load.
        from shared.nli_crossref_service import resolve_cambridge_canvas_for_page
        from shared.cudl_identity import entry_decision_stale

        width = max(100, min(int(width or 2000), 2000))
        cache_key = (_CAMBRIDGE_CACHE_VERSION, sys_id, page, width, in_list)
        cacheable = True  # a memory-cache hit was made under a final decision; set below

        def _base_headers():
            """Resolver-version metadata on every response (success, fallback,
            legacy). ETag lets clients revalidate after a deploy. Under a provisional
            decision, no-store: the browser must not keep what may change."""
            headers = {
                "ETag": f'"{sys_id}-p{page}-w{width}-{_CAMBRIDGE_ETAG_VERSION}"',
                "X-Image-Resolver-Version": str(_CAMBRIDGE_CACHE_VERSION),
            }
            if not cacheable:
                headers["Cache-Control"] = "no-store"
            return headers

        cached_entry = _cambridge_image_cache.get(cache_key)
        if cached_entry is not None:            # with NLI's in it, NLI gave one earlier: right in either case
            content, content_type, headers_extra = cached_entry
            resp_headers = _base_headers()
            if headers_extra:
                resp_headers.update(headers_extra)
            return Response(content=content, media_type=content_type, headers=resp_headers)

        # Look up Cambridge images from nli_cache (enriched on demand when cold).
        if not state.meta_mgr or not hasattr(state.meta_mgr, 'nli_cache'):
            return Response(content="Metadata not available", status_code=503)

        if entry is None:
            entry = _external_entry(sys_id)
        images_ext = entry.get('images_ext', []) or []
        # A decision still unavailable (catalogue loading) may change: nothing it led to
        # is kept, so a later request decides and fetches again.
        cacheable = not entry_decision_stale(state.meta_mgr, entry)

        if not images_ext and not nli:
            return Response(content="No Cambridge images available", status_code=404)
        if not images_ext:
            # No CUDL canvases for this manuscript — fall back to the NLI image
            # (a hard 404 here broke CUL grid thumbnails when
            # the cache was cold). _fetch_nli_image_bytes is breaker-guarded and
            # returns None when NLI itself is down → 503 (not a 404: there may be one).
            with _nli_watch_trouble() as trouble:
                got = _fetch_nli_image_bytes(sys_id, page, width=width, suffix=1, with_kept=True)
            if got is None:
                if trouble.seen or _nli_circuit_is_open():
                    return _nli_not_answering()
                return Response(content="No Cambridge images available", status_code=404)
            content, ct, _resolved_fl_id, nli_kept = got
            cacheable = cacheable and nli_kept  # an NLI stand-in is not kept (_fetch_nli_image_bytes)
            extra_headers = {"X-Image-Fallback-Source": "nli"}
            if cacheable:
                _cambridge_image_cache.set(cache_key, (content, ct, extra_headers))
            resp_headers = _base_headers()
            resp_headers.update(extra_headers)
            return Response(content=content, media_type=ct, headers=resp_headers)

        # Resolve page → canvas or NLI fallback. Sentinel check via
        # `.get('degraded')` — never identity-compare the _DEGRADED dict.
        try:
            resolved = ({'degraded': True} if in_list
                        else resolve_cambridge_canvas_for_page(sys_id, page, images_ext, svc=nli_svc))
        except Exception as e:  # defensive: never 500 on resolver error
            logger.warning(
                "cambridge_image: resolver raised for sys_id=%s page=%s: %s — "
                "falling back to legacy positional", sys_id, page, e,
            )
            resolved = {'degraded': True}

        canvas_entry = None
        fallback_to_nli = False
        matched_folio_side = None  # e.g. '8r' — when resolver produced (folio, side)

        if resolved is None:
            # Resolver identified a target (folio, side) but no CUDL canvas
            # matches → serve NLI fallback. Attempt to record the folio
            # label for the X-Folio-Matched response header.
            fallback_to_nli = True
            try:
                folio_rows = nli_svc.get_folio_images(sys_id) if nli_svc else []
                if 0 <= page < len(folio_rows):
                    matched_folio_side = folio_rows[page].get('folio_label') or None
            except Exception:
                matched_folio_side = None
        elif resolved.get('degraded'):
            # Sidecar unavailable OR sys_id has no nli_images rows → legacy
            # positional behavior. Warn once per sys_id per process.
            if not in_list and sys_id not in _cambridge_degraded_warned:
                logger.warning(
                    "cambridge_image: nli_crossref unavailable or empty for "
                    "sys_id=%s — using legacy positional canvas lookup", sys_id,
                )
                _cambridge_degraded_warned.add(sys_id)
            if 0 <= page < len(images_ext):
                canvas_entry = images_ext[page]
            else:
                return Response(content="Page out of range", status_code=404)
        else:
            # Exact (folio, side) match.
            idx = resolved.get('canvas_index')
            matched_folio_side = f"{resolved['folio_num']}{resolved['side']}"
            if idx is not None and 0 <= idx < len(images_ext):
                canvas_entry = images_ext[idx]
            else:
                # Resolver produced an index but it was out of range — treat
                # as NLI fallback. Shouldn't happen with well-formed data.
                fallback_to_nli = True

        if fallback_to_nli and not nli:
            return Response(content="No Cambridge image of this page", status_code=404)
        if fallback_to_nli:
            # KNOWN LIMITATION: suffix=1 is
            # hardcoded here because the /api/cambridge_image endpoint
            # contract has no `suffix` query param (adding one is out of
            # scope). Multi-IE CUL shelfmarks (rare) may
            # therefore receive the wrong volume's NLI image on the web
            # fallback path. Desktop does NOT have this limitation.
            with _nli_watch_trouble() as trouble:
                got = _fetch_nli_image_bytes(sys_id, page, width=width, suffix=1, with_kept=True)
            if got is None:
                return _nli_image_missing(trouble)
            content, ct, resolved_fl_id, nli_kept = got
            cacheable = cacheable and nli_kept  # an NLI stand-in is not kept (_fetch_nli_image_bytes)
            logger.info(
                "cambridge_image NLI fallback: sys_id=%s page=%s folio=%s fl_id=%s",
                sys_id, page, matched_folio_side or "?", resolved_fl_id or "?",
            )
            extra_headers = {"X-Image-Fallback-Source": "nli"}
            if matched_folio_side:
                extra_headers["X-Folio-Matched"] = matched_folio_side
            if cacheable:
                _cambridge_image_cache.set(cache_key, (content, ct, extra_headers))
            resp_headers = _base_headers()
            resp_headers.update(extra_headers)
            return Response(content=content, media_type=ct, headers=resp_headers)

        # Normal CUDL fetch path.
        canvas_url = (canvas_entry or {}).get('url', '')
        if not canvas_url:
            return Response(content="No canvas URL for this page", status_code=404)
        if bodleian_images.is_bodleian_host(canvas_url):
            # An Oxford manuscript's image: only /api/bodleian_image asks the Bodleian (GS-255).
            return Response(content="No canvas URL for this page", status_code=404)

        img_url = f"{canvas_url}/full/{width},/0/default.jpg"
        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
            'Referer': 'https://cudl.lib.cam.ac.uk/',
        }

        try:
            # Each redirect hop is checked against the library image hosts.
            from shared.puzzle_image_service import get_with_checked_redirects
            resp = guarded_get(img_url, path='cambridge_image', getter=get_with_checked_redirects,
                               headers=headers, timeout=IMAGE_TIMEOUT, verify=True)
            if resp.status_code == 200 and 'image' in resp.headers.get('Content-Type', ''):
                content_type = resp.headers.get('Content-Type', 'image/jpeg')
                extra_headers = ({"X-Folio-Matched": matched_folio_side} if matched_folio_side
                                 else {"X-Image-By-Position": "1"})
                if cacheable:
                    _cambridge_image_cache.set(cache_key, (resp.content, content_type, extra_headers))
                resp_headers = _base_headers()
                resp_headers.update(extra_headers)
                return Response(
                    content=resp.content,
                    media_type=content_type,
                    headers=resp_headers,
                )
            else:
                return Response(
                    content=f"Failed to fetch Cambridge image: {resp.status_code}",
                    status_code=resp.status_code,
                )
        except HostUnavailable as exc:
            return unavailable_response(exc)
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError):
            logger.warning("Cambridge image server not answering for %s", sys_id)
            return not_answering_response(img_url)
        except Exception:
            logger.exception("Error fetching Cambridge image")
            return Response(content="Error fetching Cambridge image", status_code=500)

    # Manchester image cache: (sys_id, page, width) -> (content, content_type)
    _manchester_image_cache = _make_image_cache('image_manchester')

    @target_app.get('/api/manchester_image/{sys_id}')
    @host_admitted(fixed_upstream('manchester'))
    @_image_cache_headers
    def manchester_image(sys_id: str, page: int = 0, width: int = 2000):
        """
        Fetch Manchester IIIF image by System ID.
        Uses images_ext from nli_cache populated by enrich_metadata via LUNA IIIF manifest.
        """
        width = max(100, min(int(width or 2000), 2000))
        cache_key = (sys_id, page, width)

        # Check cache
        cached_entry = _manchester_image_cache.get(cache_key)
        if cached_entry is not None:
            content, content_type = cached_entry
            return Response(content=content, media_type=content_type)

        # Look up Manchester images from nli_cache (enriched on demand when cold).
        if not state.meta_mgr or not hasattr(state.meta_mgr, 'nli_cache'):
            return Response(content="Metadata not available", status_code=503)

        images_ext = _ensure_images_ext(sys_id)

        if not images_ext:
            return Response(content="No Manchester images available", status_code=404)

        if page < 0 or page >= len(images_ext):
            return Response(content="Page out of range", status_code=404)

        canvas_entry = images_ext[page]
        canvas_url = canvas_entry.get('url', '')
        if not canvas_url:
            return Response(content="No canvas URL for this page", status_code=404)
        if bodleian_images.is_bodleian_host(canvas_url):
            # An Oxford manuscript's image: only /api/bodleian_image asks the Bodleian (GS-255).
            return Response(content="No canvas URL for this page", status_code=404)

        # Build IIIF Image API URL from canvas base URL
        img_url = f"{canvas_url}/full/{width},/0/default.jpg"

        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
            'Referer': 'https://luna.manchester.ac.uk/',
        }

        try:
            # Each redirect hop is checked against the library image hosts.
            from shared.puzzle_image_service import get_with_checked_redirects
            resp = guarded_get(img_url, path='manchester_image', getter=get_with_checked_redirects,
                               headers=headers, timeout=IMAGE_TIMEOUT, verify=True)
            if resp.status_code == 200 and 'image' in resp.headers.get('Content-Type', ''):
                content_type = resp.headers.get('Content-Type', 'image/jpeg')
                _manchester_image_cache.set(cache_key, (resp.content, content_type))
                return Response(content=resp.content, media_type=content_type)
            else:
                return Response(content=f"Failed to fetch Manchester image: {resp.status_code}", status_code=resp.status_code)
        except HostUnavailable as exc:
            return unavailable_response(exc)
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError):
            logger.warning("Manchester image server not answering for %s", sys_id)
            return not_answering_response(img_url)
        except Exception:
            logger.exception("Error fetching Manchester image")
            return Response(content="Error fetching Manchester image", status_code=500)

    # JTS image cache: (sys_id, page, width) -> (content, content_type)
    _jts_image_cache = _make_image_cache('image_jts')

    @target_app.get('/api/jts_image/{sys_id}')
    @host_admitted(fixed_upstream('jts'))
    @_image_cache_headers
    def jts_image(sys_id: str, page: int = 0, width: int = 2000):
        """
        Fetch JTS/Princeton IIIF image by System ID.
        Uses images_ext from nli_cache populated by enrich_metadata via Figgy IIIF manifest.
        """
        width = max(100, min(int(width or 2000), 2000))
        cache_key = (sys_id, page, width)

        # Check cache
        cached_entry = _jts_image_cache.get(cache_key)
        if cached_entry is not None:
            content, content_type = cached_entry
            return Response(content=content, media_type=content_type)

        # Look up JTS images from nli_cache (enriched on demand when cold).
        if not state.meta_mgr or not hasattr(state.meta_mgr, 'nli_cache'):
            return Response(content="Metadata not available", status_code=503)

        images_ext = _ensure_images_ext(sys_id)

        if not images_ext:
            return Response(content="No JTS images available", status_code=404)

        if page < 0 or page >= len(images_ext):
            return Response(content="Page out of range", status_code=404)

        canvas_entry = images_ext[page]
        canvas_url = canvas_entry.get('url', '')
        if not canvas_url:
            return Response(content="No canvas URL for this page", status_code=404)
        if bodleian_images.is_bodleian_host(canvas_url):
            # An Oxford manuscript's image: only /api/bodleian_image asks the Bodleian (GS-255).
            return Response(content="No canvas URL for this page", status_code=404)

        # Build IIIF Image API URL from canvas base URL
        img_url = f"{canvas_url}/full/{width},/0/default.jpg"

        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
            'Referer': 'https://dpul.princeton.edu/',
        }

        try:
            # Each redirect hop is checked against the library image hosts.
            from shared.puzzle_image_service import get_with_checked_redirects
            resp = guarded_get(img_url, path='jts_image', getter=get_with_checked_redirects,
                               headers=headers, timeout=IMAGE_TIMEOUT, verify=True)
            if resp.status_code == 200 and 'image' in resp.headers.get('Content-Type', ''):
                content_type = resp.headers.get('Content-Type', 'image/jpeg')
                _jts_image_cache.set(cache_key, (resp.content, content_type))
                return Response(content=resp.content, media_type=content_type)
            else:
                return Response(content=f"Failed to fetch JTS image: {resp.status_code}", status_code=resp.status_code)
        except HostUnavailable as exc:
            return unavailable_response(exc)
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError):
            logger.warning("JTS image server not answering for %s", sys_id)
            return not_answering_response(img_url)
        except Exception:
            logger.exception("Error fetching JTS image")
            return Response(content="Error fetching JTS image", status_code=500)

    _katz_images = _make_image_cache('image_katz')

    @target_app.get('/api/katz_image/{sys_id}')
    @host_admitted(fixed_upstream('katz'))
    @_image_cache_headers
    def katz_image(sys_id: str, page: int = 0, width: int = 2000, fl: str = ''):
        """Serve a Penn scan from the matched manuscript and image sequence."""
        from shared.nli_crossref_service import katz_viewer_url
        from shared.puzzle_image_service import get_with_checked_redirects

        if page < 0 or not katz_viewer_url(sys_id):
            return Response(status_code=404)
        entry = _external_entry(sys_id)
        images = entry.get('images_ext') or []
        if entry.get('external_provider') != 'katz' or page >= len(images):
            return Response(status_code=404)
        scan = images[page]
        if fl and fl != scan.get('fl_id'):
            return Response(status_code=404)
        width = max(100, min(width, 2000))
        url = f"{scan['url']}/full/{width},/0/default.jpg"
        cached = _katz_images.get(url)
        if cached is not None:
            return Response(content=cached, media_type='image/jpeg')

        try:
            response = guarded_get(
                url, path='katz_image', getter=get_with_checked_redirects,
                allowed=lambda u: u.startswith('https://iiif-images.library.upenn.edu/'),
                timeout=IMAGE_TIMEOUT,
            )
            if response.status_code != 200 or response.headers.get('Content-Type', '').split(';')[0] != 'image/jpeg':
                return Response(status_code=502)
            _katz_images.set(url, response.content)
            return Response(content=response.content, media_type='image/jpeg')
        except HostUnavailable as exc:
            return unavailable_response(exc)
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError):
            logger.warning("Katz Center image server not answering for %s", sys_id)
            return not_answering_response(url)
        except requests.RequestException as exc:
            logger.warning("Katz Center image request failed for %s: %s", sys_id, exc)
            return Response(status_code=502)

    def _extract_folio_number(shelfmark: str) -> int:
        """Extract folio number from Oxford shelfmark like 'MS heb. f.21/21' -> 21"""
        # Pattern: MS heb. X.YY/ZZ where ZZ is the folio number
        from shared.codicological import current_oxford_shelfmark
        match = re.search(r'/(\d+)', current_oxford_shelfmark(shelfmark) or '')
        if match:
            return int(match.group(1))
        return 0

    @target_app.get('/api/oxford_image/{sys_id}')
    @host_admitted(fixed_upstream('oxford'))
    @_image_cache_headers
    def oxford_image(sys_id: str, page: int = 0, width: int = 2000):
        """
        Fetch Oxford image by System ID using CodicologicalManager.
        Automatically finds the correct folio image based on shelfmark.
        """
        width = max(100, min(int(width or 2000), 2000))
        cache_key = (sys_id, page, width)

        # Check image cache first
        cached_entry = _oxford_image_cache.get(cache_key)
        if cached_entry is not None:
            content, content_type = cached_entry
            return Response(
                content=content,
                media_type=content_type
            )

        if not state.meta_mgr or not state.meta_mgr.codico_mgr:
            return Response(content="Oxford manager not initialized", status_code=503)

        codico = state.meta_mgr.codico_mgr
        if not getattr(codico, '_loaded', False):
            return Response(content="Oxford database still loading", status_code=503)

        # Get the Part ID for this system ID
        part_id = codico.get_part_for_folio(sys_id)

        # Get shelfmark for folio number extraction
        shelfmark = ''
        shelfmark_tuple = state.meta_mgr.get_meta_for_id(sys_id)
        if shelfmark_tuple and shelfmark_tuple[0]:
            shelfmark = shelfmark_tuple[0]

        if not part_id and shelfmark:
            # Try to find part by shelfmark
            part_id, is_part = codico.parse_part_identifier(shelfmark)
            if not is_part:
                part_id = None

        if not part_id:
            return Response(content="No Oxford Part found for this document", status_code=404)

        # Get images for this part
        images = codico.get_part_images(part_id)
        if not images:
            return Response(content="No images available for this Part", status_code=404)

        # Extract folio number from shelfmark and find the matching image
        folio_num = _extract_folio_number(shelfmark)
        img_data = None
        img_url = ''

        if folio_num > 0:
            # Find all images matching this folio number (both 'a' and 'b' sides)
            folio_images = [img for img in images if img.get('folio_num') == folio_num]

            if folio_images:
                # Use page param to select: 0 = first (recto/a), 1 = second (verso/b)
                idx = min(page, len(folio_images) - 1)
                img_data = folio_images[idx]
            else:
                # If image not in database but folio is in range, generate URL dynamically
                metadata = codico.part_metadata.get(part_id, {})
                folio_range = metadata.get('folio_range', [])
                if len(folio_range) >= 2 and folio_range[0] <= folio_num <= folio_range[1]:
                    # Generate URL based on part_id pattern
                    # MS. Heb. f. 21/1 -> MS_HEB_f_21_18a.jpg or MS_HEB_f_21_18b.jpg
                    match = re.match(r'^MS\.?\s*Heb\.?\s*([a-z])\.?\s*(\d+)', part_id, re.IGNORECASE)
                    if match:
                        letter, volume = match.groups()
                        # page 0 = recto (a), page 1 = verso (b)
                        side = 'b' if page == 1 else 'a'
                        img_url = f"https://hebrew.bodleian.ox.ac.uk/fragments/full/MS_HEB_{letter}_{volume}_{folio_num}{side}.jpg"

        # Fallback to page index if folio not found and no dynamic URL
        if not img_data and not img_url:
            if page < 0 or page >= len(images):
                page = 0
            img_data = images[page]

        if not img_url and img_data:
            thumb_url = img_data.get('thumb_url', '')
            if thumb_url and width <= 600:
                img_url = thumb_url
            else:
                img_url = img_data.get('full_url', '')

        parsed = bodleian_images.parse_image_url(img_url)
        if not parsed:
            return Response(content="No image URL available", status_code=404)

        # The one Bodleian client (shared/bodleian_images.py). A failure is answered here and
        # never with a redirect to the Bodleian: a browser sent there meets the bot check,
        # and the Bodleian would see the reader as one more unnamed client.
        answer = bodleian_images.default_fetcher().get(*parsed)
        if answer.has_image:
            _oxford_image_cache.set(cache_key, (answer.content, answer.content_type))
        return _bodleian_response(answer)

    @target_app.get('/api/bodleian_image/{kind}/{name}')
    @host_admitted(fixed_upstream('oxford'))
    @_image_cache_headers
    def bodleian_image(kind: str, name: str):
        """One image of the Bodleian's Genizah Fragments site, by its folder (``full`` or
        ``thumbs``) and file name: what readers' browsers and the desktop load instead of
        the Bodleian's own address (shared/bodleian_images.py)."""
        return _bodleian_response(bodleian_images.default_fetcher().get(kind, name))

    @target_app.get('/api/oxford_image_url/{sys_id}')
    def oxford_image_url(sys_id: str, page: int = 0):
        """
        Get the direct Oxford URL for an image (no proxy).
        Returns JSON with the URL that the browser can fetch directly.
        """
        if not state.meta_mgr or not state.meta_mgr.codico_mgr:
            return {"error": "Oxford manager not initialized", "url": None}

        codico = state.meta_mgr.codico_mgr
        if not getattr(codico, '_loaded', False):
            return {"error": "Oxford database still loading", "url": None}

        # Get shelfmark for folio number extraction
        shelfmark = ''
        shelfmark_tuple = state.meta_mgr.get_meta_for_id(sys_id)
        if shelfmark_tuple and shelfmark_tuple[0]:
            shelfmark = shelfmark_tuple[0]

        part_id = codico.get_part_for_folio(sys_id)
        if not part_id and shelfmark:
            part_id, is_part = codico.parse_part_identifier(shelfmark)
            if not is_part:
                part_id = None

        if not part_id:
            return {"error": "No Oxford Part found", "url": None}

        images = codico.get_part_images(part_id)
        folio_num = _extract_folio_number(shelfmark)
        img_url = None

        if folio_num > 0:
            # Find images for this folio
            folio_images = [img for img in images if img.get('folio_num') == folio_num]
            if folio_images:
                idx = min(page, len(folio_images) - 1)
                img_url = folio_images[idx].get('full_url', '')
            else:
                # Generate dynamically if not in database
                metadata = codico.part_metadata.get(part_id, {})
                folio_range = metadata.get('folio_range', [])
                if len(folio_range) >= 2 and folio_range[0] <= folio_num <= folio_range[1]:
                    match = re.match(r'^MS\.?\s*Heb\.?\s*([a-z])\.?\s*(\d+)', part_id, re.IGNORECASE)
                    if match:
                        letter, volume = match.groups()
                        side = 'b' if page == 1 else 'a'
                        img_url = f"https://hebrew.bodleian.ox.ac.uk/fragments/full/MS_HEB_{letter}_{volume}_{folio_num}{side}.jpg"

        if not img_url and images:
            idx = min(page, len(images) - 1)
            img_url = images[idx].get('full_url', '')

        return {"url": img_url, "folio": folio_num, "page": page, "part_id": part_id}

    @target_app.get('/api/oxford_images/{sys_id}')
    def oxford_images_list(sys_id: str):
        """
        Get list of available Oxford images for a system ID.
        Returns JSON with image metadata.
        """
        if not state.meta_mgr or not state.meta_mgr.codico_mgr:
            return {"error": "Oxford manager not initialized", "images": []}

        codico = state.meta_mgr.codico_mgr
        if not getattr(codico, '_loaded', False):
            return {"error": "Oxford database still loading", "images": []}

        # Get the Part ID for this system ID
        part_id = codico.get_part_for_folio(sys_id)
        if not part_id:
            return {"error": "No Oxford Part found", "images": [], "part_id": None}

        # Get images for this part
        images = codico.get_part_images(part_id)

        return {
            "part_id": part_id,
            "images": [
                {
                    "index": i,
                    "label": img.get('label', ''),
                    "folio_num": img.get('folio_num'),
                    "url": f"/api/oxford_image/{sys_id}?page={i}"
                }
                for i, img in enumerate(images)
            ]
        }

    # === Puzzle Canvas API

    def _puzzle_image_response(image_bytes: bytes, browser_copy: bool) -> Response:
        """An image answer. A browser's own copy is never marked shareable."""
        content_type = 'image/png' if image_bytes[:4] == b'\x89PNG' else 'image/jpeg'
        cache_control = "private, max-age=3600" if browser_copy else "public, max-age=3600"
        return Response(content=image_bytes, media_type=content_type,
                        headers={"Cache-Control": cache_control})

    @target_app.get('/api/puzzle_image')
    def puzzle_image(request: Request, fl_id: str, threshold: float = 30.0, size: int = 800,
                     processed: bool = True, is_cul: bool = False):
        """Serve processed/original fragment image for puzzle canvas.
        Tries the shared cache, then the requesting browser's own uploads,
        then a server-side IIIF fetch (works on desktop/local dev).
        Returns 404 when the server cannot fetch the image; the browser JS then
        tries its other sources.
        """
        from shared.puzzle_image_service import get_puzzle_image_service, normalize_request_params
        from web.puzzle_image_access import browser_key_for_request
        if not _PUZZLE_FL_ID_RE.match(fl_id or ''):
            return Response(content="Invalid fl_id", status_code=400,
                            headers={"Cache-Control": "private, no-store"})
        service = get_puzzle_image_service()
        size, threshold = normalize_request_params(size, threshold)
        browser_key = browser_key_for_request(request)
        cached = service.read_cached(fl_id, size, threshold, processed, is_cul,
                                     browser_key=browser_key)
        if cached is not None:
            return _puzzle_image_response(*cached)
        image_bytes = service.resolve_fragment_image(
            fl_id=fl_id, size=size, threshold=threshold, processed=processed,
            is_cul=is_cul, web=True,
        )
        if image_bytes is None:
            # Generate upload token so the browser extension can fetch + upload
            from web.puzzle_tokens import generate_upload_token
            token = generate_upload_token(fl_id, threshold, is_cul,
                                          size=size, processed=processed)
            return Response(
                content="Image not found", status_code=404,
                headers={
                    "X-Puzzle-Upload-Token": token,
                    "Access-Control-Expose-Headers": "X-Puzzle-Upload-Token",
                    "Cache-Control": "private, no-store",
                }
            )
        return _puzzle_image_response(image_bytes, False)

    # NLI image ids as the puzzle names them: digits, optionally prefixed FL.
    _PUZZLE_FL_ID_RE = re.compile(r'^(FL)?\d+$')

    # In-memory rate limiter for puzzle upload endpoints
    _puzzle_rate_limits = {}  # IP -> (count, window_start_epoch)

    def _puzzle_rate_limit_stats() -> dict:
        now = _module_time.time()
        stale = [
            ip for ip, (_count, window_start) in _puzzle_rate_limits.items()
            if now - window_start > PUZZLE_RATE_LIMIT_BUCKET_TTL
        ]
        for ip in stale:
            _puzzle_rate_limits.pop(ip, None)
        return {
            'entries': len(_puzzle_rate_limits),
            'bucket_ttl_seconds': PUZZLE_RATE_LIMIT_BUCKET_TTL,
        }

    _register_runtime_cache_stats('puzzle_rate_limits', _puzzle_rate_limit_stats)

    def _check_puzzle_rate_limit(request: Request, max_per_min: int = 60):
        """Check per-IP rate limit. Returns Response if exceeded, else None."""
        import time as _time
        client_ip = request.client.host if request.client else 'unknown'
        now = _time.time()
        stale = [
            ip for ip, (_count, window_start) in _puzzle_rate_limits.items()
            if now - window_start > PUZZLE_RATE_LIMIT_BUCKET_TTL
        ]
        for ip in stale:
            _puzzle_rate_limits.pop(ip, None)
        entry = _puzzle_rate_limits.get(client_ip)
        if entry:
            count, window_start = entry
            if now - window_start < 60:
                if count >= max_per_min:
                    return Response(content="Rate limit exceeded", status_code=429)
                _puzzle_rate_limits[client_ip] = (count + 1, window_start)
            else:
                _puzzle_rate_limits[client_ip] = (1, now)
        else:
            _puzzle_rate_limits[client_ip] = (1, now)
        return None

    @target_app.post('/api/puzzle_process')
    async def puzzle_process(request: Request):
        """Process client-fetched image bytes with background removal.
        Fallback endpoint: client fetches IIIF image in the browser, POSTs
        raw bytes here for server-side bg removal + caching.
        Requires a valid upload token from a prior GET /api/puzzle_image 404
        for exactly the same image (fl_id, size, threshold, processed, is_cul).

        Where the result is kept: a signed-in account's upload goes to the
        shared cache (the account is recorded); a signed-out browser's is kept
        for that browser only; with neither, nothing is kept.
        """
        from shared.puzzle_image_service import (
            get_puzzle_image_service, normalize_request_params, STORED_SHARED,
        )
        from shared.background_removal import MAX_UPLOAD_PIXELS, open_jpeg_or_png, remove_background
        from web.puzzle_tokens import verify_upload_token
        from web.puzzle_image_access import browser_key_for_request, signed_in_user_id
        from nicegui import run

        MAX_BODY_SIZE = 10 * 1024 * 1024  # 10 MB

        # Rate limiting
        rate_resp = _check_puzzle_rate_limit(request)
        if rate_resp:
            return rate_resp

        fl_id = request.query_params.get('fl_id', '')
        # Validate fl_id: an NLI FL ID (digits, optionally prefixed FL)
        if not _PUZZLE_FL_ID_RE.match(fl_id):
            return Response(content="Invalid fl_id", status_code=400)

        is_cul = request.query_params.get('is_cul', 'false').lower() == 'true'
        processed = request.query_params.get('processed', 'true').lower() == 'true'
        # Normalize BEFORE the token check, so the token is checked against
        # the cache entry that would actually be written.
        size, threshold = normalize_request_params(
            request.query_params.get('size', 800),
            request.query_params.get('threshold', 30),
        )

        # Verify upload token
        upload_token = request.headers.get('X-Puzzle-Upload-Token', '')
        if not verify_upload_token(upload_token, fl_id, size=size, threshold=threshold,
                                   processed=processed, is_cul=is_cul):
            return Response(content="Invalid or expired upload token", status_code=403)

        # Resolve who is uploading in the request context
        user_id = signed_in_user_id()
        browser_key = browser_key_for_request(request)

        # Check cache first (shared, then this browser's own)
        service = get_puzzle_image_service()
        cached = service.read_cached(fl_id, size, threshold, processed, is_cul,
                                     browser_key=browser_key)
        if cached is not None:
            return _puzzle_image_response(*cached)

        # Read and validate client-uploaded image bytes
        content_length = int(request.headers.get('content-length', 0))
        if content_length > MAX_BODY_SIZE:
            return Response(content="Image too large", status_code=413)

        raw_bytes = await request.body()
        if not raw_bytes or len(raw_bytes) > MAX_BODY_SIZE:
            return Response(content="No image data or too large", status_code=400)

        # Validate it's actually an image (JPEG or PNG magic bytes)
        is_jpeg = raw_bytes[:2] == b'\xff\xd8'
        is_png = raw_bytes[:4] == b'\x89PNG'
        if not is_jpeg and not is_png:
            return Response(content="Invalid image format", status_code=400)

        def _verify_process_and_store():
            # Up to seconds of CPU at 2000 px, plus a disk write: in a worker
            # thread, not on the event loop that serves every visitor.
            # Verify Pillow can open it (prevents crafted payloads)
            try:
                open_jpeg_or_png(raw_bytes, MAX_UPLOAD_PIXELS).verify()
            except Exception:
                return Response(content="Corrupt image data", status_code=400)  # Request processing failed; return error response

            if not processed:
                # Keep the original (validated as a real image) and return it
                result_bytes = raw_bytes
            else:
                # Apply background removal
                try:
                    result_bytes = remove_background(raw_bytes, threshold=threshold, is_cul=is_cul)
                except Exception:
                    result_bytes = raw_bytes  # Image processing failed; serve original bytes
                if result_bytes[:4] != b'\x89PNG':
                    # Only a processed PNG belongs under a processed-image name.
                    return _puzzle_image_response(result_bytes, True)

            stored = service.store_upload(fl_id, size, threshold, processed, is_cul, result_bytes,
                                          user_id=user_id, browser_key=browser_key)
            return _puzzle_image_response(result_bytes, stored != STORED_SHARED)

        resp = await run.io_bound(_verify_process_and_store)
        if resp is None:
            # NiceGUI's answer while the app stops or the wait is cancelled;
            # the upload may or may not have been stored.
            return Response(content="Image processing unavailable", status_code=503)
        return resp

    def _fetch_provider_image(provider: str, sys_id: str, page: int):
        """Fetch raw image bytes from a library-specific IIIF source.

        Delegates to the existing per-provider proxy endpoint functions.
        Returns the Response object from the proxy, or a 404 Response if provider unknown.
        """
        if provider == 'cambridge':
            return cambridge_image.sync(sys_id=sys_id, page=page)
        elif provider == 'manchester':
            return manchester_image.sync(sys_id=sys_id, page=page)
        elif provider == 'jts':
            return jts_image.sync(sys_id=sys_id, page=page)
        elif provider == 'katz':
            return katz_image.sync(sys_id=sys_id, page=page)
        elif provider == 'oxford':
            return oxford_image.sync(sys_id=sys_id, page=page)
        else:
            return Response(content=f"Unknown provider: {provider}", status_code=400)

    @target_app.get('/api/puzzle_ext_image')
    @host_admitted(provider_upstream)
    def puzzle_ext_image(sys_id: str, page: int = 0, provider: str = '',
                         threshold: float = 30.0, size: int = 800,
                         processed: bool = True):
        """Serve processed external library image for puzzle canvas.

        Fetches raw image from the library-specific proxy (cambridge_image,
        manchester_image, jts_image, oxford_image), applies BG removal server-side,
        caches the processed result, and returns processed PNG.

        No HMAC token needed (same-origin only). BG removal uses the same HSV
        pipeline as NLI images (default threshold=30.0 for external libraries).
        """
        from shared.puzzle_image_service import (
            get_puzzle_image_service, normalize_request_params, _write_new_file,
        )
        from shared.background_removal import remove_background

        size, threshold = normalize_request_params(size, threshold)
        if not provider or not sys_id:
            return Response(content="Missing provider or sys_id", status_code=400)

        valid_providers = ('cambridge', 'manchester', 'jts', 'oxford', 'katz')
        if provider not in valid_providers:
            return Response(content=f"Unknown provider: {provider}", status_code=400)

        # Cache key: includes provider to avoid collisions between libraries sharing sys_ids.
        # This cache is on disk and outlives restarts, so a Cambridge entry is also keyed
        # by the CUDL item the record's decision names (shared/cudl_identity.py): when the
        # decision moves, the old item's image is never served from here again.
        # ("_leaf": Manchester's list is in the leaves' order now; "_page" was by the images' names.)
        cache_id = f"{provider}_{sys_id}_{'leaf' if provider == 'manchester' else 'page'}{page}"
        cam_entry = None
        disk_cache = True
        if provider == 'cambridge':
            # The name of the disk copy and the image in it come from ONE cache entry
            # (_external_entry); only a final decision names a disk copy at all.
            from shared.cudl_identity import RESOLVER_REVISION, entry_decision_stale
            cam_entry = _external_entry(sys_id)
            _cam = cam_entry.get('cambridge_resolution') or {}
            disk_cache = not entry_decision_stale(state.meta_mgr, cam_entry)
            cache_id = (f"cambridge_{sys_id}_r{RESOLVER_REVISION}_{_cam.get('label') or 'nocudl'}"
                        f"_image{page}")          # "_page": kept when this was a page of the record
        service = get_puzzle_image_service()
        cache_path = service.get_cache_path(cache_id, size, threshold, processed, is_cul=False)

        # Return cached if exists
        if disk_cache and cache_path.exists():
            try:
                cached = cache_path.read_bytes()
                content_type = 'image/png' if cached[:4] == b'\x89PNG' else 'image/jpeg'
                return Response(content=cached, media_type=content_type,
                                headers={"Cache-Control": "public, max-age=3600"})
            except (FileNotFoundError, OSError):
                pass

        # Delegate to existing provider-specific proxy to fetch raw image bytes
        if provider == 'cambridge':
            proxy_resp = _cambridge_image(sys_id, page, entry=cam_entry, in_list=True)
        else:
            proxy_resp = _fetch_provider_image(provider, sys_id, page)
        if proxy_resp.status_code != 200:
            return proxy_resp  # Pass through error

        raw_bytes = proxy_resp.body
        if not raw_bytes or len(raw_bytes) < 100:
            return Response(content="Empty image from proxy", status_code=502)

        # Apply BG removal if requested
        if processed:
            try:
                result_bytes = remove_background(raw_bytes, threshold=threshold)
            except Exception:
                result_bytes = raw_bytes  # fallback to original
        else:
            result_bytes = raw_bytes

        # Cache result (create only: an existing file is kept)
        if disk_cache:
            try:
                _write_new_file(cache_path, result_bytes)
            except OSError:
                pass

        content_type = 'image/png' if result_bytes[:4] == b'\x89PNG' else 'image/jpeg'
        # A provisional Cambridge decision is kept nowhere -- not on disk, not by the browser.
        return Response(content=result_bytes, media_type=content_type,
                        headers={"Cache-Control": "public, max-age=3600" if disk_cache else "no-store"})

    @target_app.get('/api/puzzle_folios/{sys_id}')
    def puzzle_folios(sys_id: str):
        """Get ordered folio list for a manuscript (for prev/next navigation).

        Another library's own images where the puzzle shows those, as the page that added the
        fragment does (web/puzzle_folios.py); else NLI's, from the manuscript's IIIF manifest.
        """
        from web.puzzle_folios import folios_of_last_resort, library_folios
        ext_data = None
        if state.meta_mgr:
            try:
                ext_data = state.meta_mgr.enrich_metadata(sys_id)
                folios = library_folios(state.meta_mgr, sys_id, ext_data)
                if folios is not None:
                    return folios
            except Exception as e:
                logger.warning(f"puzzle_folios enrich_metadata failed for {sys_id}: {e}")

        # NLI path: use IIIF manifest FL IDs
        fl_ids = fetch_fl_ids_from_nli(sys_id)
        if fl_ids:
            return [{'fl_id': fid, 'label': f'{(i // 2) + 1}{"r" if i % 2 == 0 else "v"}'}
                    for i, fid in enumerate(fl_ids)]
        return folios_of_last_resort(ext_data)

    @target_app.get('/api/puzzle_photo_size/{sys_id}')
    def puzzle_photo_size(sys_id: str, fl_id: str = '', provider: str = '', page: int = 0):
        """How many millimetres the photograph covers that the puzzle canvas asks for, named as
        its loader names it: an NLI image id, or a place in another library's list."""
        from web.components.puzzle_true_size import answer
        return answer(sys_id, fl_id, provider, page, fl_ids_of=fetch_fl_ids_from_nli, images_of=_ensure_images_ext)

    @target_app.get('/api/puzzle_lines/{sys_id}')
    def puzzle_lines(sys_id: str, fl_id: str = '', provider: str = '', page: int = 0):
        """The lines of writing on the photograph the puzzle canvas shows, named as above."""
        from web.components.puzzle_line_guides import answer
        return answer(sys_id, fl_id, provider, page, fl_ids_of=fetch_fl_ids_from_nli, images_of=_ensure_images_ext,
                      pages_of=lambda sid: state.searcher.page_count(sid))

    # === Puzzle Export
    # Saved joins are read and written only by the Fragment Puzzle page,
    # through web/saved_joins.py (kept per visitor); there are no document
    # routes here.

    # Each fragment costs about a second of CPU at export size; the web Puzzle
    # page exports through its own path, so only outside callers meet this.
    _PUZZLE_EXPORT_MAX_FRAGMENTS = 20

    @target_app.post('/api/puzzle_export')
    async def puzzle_export(request: Request):
        """Export composite PNG from fragment data."""
        from shared.puzzle_model import PuzzleFragment
        from shared.puzzle_image_service import get_puzzle_image_service
        from starlette.responses import JSONResponse
        from nicegui import run
        import io

        # Anonymous and expensive: the same per-IP limit as the uploads.
        rate_resp = _check_puzzle_rate_limit(request)
        if rate_resp:
            return rate_resp

        try:
            body = await request.json()
            raw_fragments = body.get('fragments', [])
            if len(raw_fragments) > _PUZZLE_EXPORT_MAX_FRAGMENTS:
                return JSONResponse({'error': 'too many fragments'}, status_code=413)
            fragments = [PuzzleFragment(**f) for f in raw_fragments]
        except (ValueError, TypeError, AttributeError):
            # Not JSON, not an object, or a fragment with fields the model lacks.
            return JSONResponse({'error': 'invalid fragments'}, status_code=400)
        if not fragments:
            return JSONResponse({'error': 'no fragments'}, status_code=400)

        from web.puzzle_image_access import browser_key_for_request
        browser_key = browser_key_for_request(request)

        def _compose_png():
            # Seconds of CPU (and a fetch on a cache miss): in a worker thread,
            # not on the event loop that serves every visitor.
            from shared.puzzle_export import compose_puzzle_export
            from shared.puzzle_image_ids import refresh_fragment_ids
            # A saved join's ids from before NLI renumbered its images (the Reading
            # Desk sends them as saved): found again by their page (GS-318).
            refresh_fragment_ids(fragments, state.searcher, browser_key=browser_key)
            img_svc = get_puzzle_image_service().for_browser(browser_key)
            result = compose_puzzle_export(fragments, img_svc, export_size=3000, margin=20)
            if result is None:
                return None
            buf = io.BytesIO()
            result.save(buf, 'PNG')
            return buf.getvalue()

        png_bytes = await run.io_bound(_compose_png)
        if png_bytes is None:
            return JSONResponse({'error': 'export failed'}, status_code=500)

        return Response(
            content=png_bytes,
            media_type='image/png',
            headers={'Content-Disposition': 'attachment; filename="puzzle_export.png"',
                     'Cache-Control': 'private, no-store'}
        )

    def _proxy_url_allowed(candidate: str) -> bool:
        """An http(s) URL whose host is one of ALLOWED_IMAGE_DOMAINS, other than the
        Bodleian's: a redirect there is never followed, its images come only through
        shared/bodleian_images.py."""
        try:
            parsed = urlparse(candidate)
        except ValueError:
            return False
        return (parsed.scheme in ('http', 'https') and parsed.netloc in ALLOWED_IMAGE_DOMAINS
                and parsed.netloc != bodleian_images.BODLEIAN_IMAGE_HOST)

    @target_app.get('/api/proxy_image')
    @host_admitted(proxied_upstream)
    def proxy_image(url: str):
        """
        Proxy image requests to the allowed library image hosts (ALLOWED_IMAGE_DOMAINS).
        The request carries a browser User-Agent and an nli.org.il Referer.
        """
        if not url:
            return Response(status_code=400)

        # Validate URL format and domain to prevent SSRF attacks
        try:
            parsed = urlparse(url)
            if parsed.scheme not in ('http', 'https'):
                return Response(content="Invalid URL scheme", status_code=400)
            if not parsed.netloc:
                return Response(content="Invalid URL", status_code=400)
            if parsed.netloc not in ALLOWED_IMAGE_DOMAINS:
                return Response(content="Domain not allowed", status_code=403)
        except Exception:
            return Response(content="Invalid URL format", status_code=400)  # Request processing failed; return error response

        # The Bodleian: its images through the one Bodleian client, nothing else of its host.
        if parsed.netloc == bodleian_images.BODLEIAN_IMAGE_HOST:
            bodleian = bodleian_images.parse_image_url(url)
            if not bodleian:
                return Response(content="Domain not allowed", status_code=403)
            return _bodleian_response(bodleian_images.default_fetcher().get(*bodleian))

        # Circuit check ONLY for NLI / Rosetta hosts. Cambridge,
        # Manchester, Oxford etc. do not share the NLI failure mode.
        nli_hosts = ('iiif.nli.org.il', 'rosetta.nli.org.il')
        is_nli_host = parsed.netloc in nli_hosts
        if is_nli_host and _nli_circuit_is_open():
            return _nli_not_answering()

        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
            'Referer': 'https://www.nli.org.il/',
            'Accept': 'image/avif,image/webp,image/apng,image/svg+xml,image/*,*/*;q=0.8',
        }

        try:
            # NLI hosts: NLI's image timeout and breaker. Library hosts: the split image
            # timeout and their own breaker (shared/upstream_fetch.py, GS-111).
            timeout = (NLI_CONNECT_TIMEOUT, NLI_IMAGE_READ_TIMEOUT) if is_nli_host else IMAGE_TIMEOUT
            # Each redirect hop must stay on the allowed image domains.
            from shared.puzzle_image_service import get_with_checked_redirects
            fetch = guarded(get_with_checked_redirects, 'proxy_image')  # NLI hosts pass through uncounted
            resp = fetch(
                url, allowed=_proxy_url_allowed,
                headers=headers, timeout=timeout, verify=True,
            )
            if resp.status_code == 200:
                if is_nli_host:
                    _nli_record_success(path='proxy_image')
                return Response(
                    content=resp.content,
                    media_type=resp.headers.get('Content-Type', 'image/jpeg')
                )
            else:
                logger.info(f"Proxy got status {resp.status_code} for URL: {url}")
                if is_nli_host:
                    if resp.status_code == 429:
                        _nli_record_failure(failure_type='429', path='proxy_image')
                    elif 500 <= resp.status_code < 600 and not nli_refused(resp):
                        _nli_record_failure(failure_type='5xx', path='proxy_image')
                return Response(status_code=resp.status_code)
        except HostUnavailable as exc:
            return unavailable_response(exc)
        except requests.Timeout:
            logger.error(f"Proxy timeout for URL: {url}")
            if is_nli_host:
                _nli_record_failure(failure_type='timeout', path='proxy_image')
            return Response(content="Request timeout", status_code=504)
        except requests.exceptions.ConnectionError as e:
            logger.error(f"Proxy connection error for {url}: {e}")
            if is_nli_host:
                _nli_record_failure(failure_type='connection_error', path='proxy_image')
            return Response(status_code=502)
        except Exception as e:
            logger.error(f"Proxy error for {url}: {e}")
            return Response(status_code=500)

    # ── Visual Similarity Suggestions ─────────────────────────────
    # NOTE: /version route MUST come before /{sys_id} to avoid wildcard capture

    @target_app.get('/api/visual_suggestions/version')
    def visual_suggestions_version():
        """Return VS database version metadata for cache staleness detection.

        FROZEN CONTRACT (Wave 2 depends on this):
        Returns {version: str, import_date: str, pair_count: str, manuscript_count: str}
        """
        from shared.visual_similarity_service import get_vs_service
        svc = get_vs_service(thread_safe=True)
        if not svc.is_available():
            return {'version': '', 'import_date': '', 'pair_count': '0', 'manuscript_count': '0'}
        return svc.get_db_version()

    @target_app.post('/api/visual_suggestions/batch_check')
    async def visual_suggestions_batch_check(request: Request):
        """Check which sys_ids have visual suggestions.
        Body: {"sys_ids": [...]} -- max 500 IDs per request.

        FROZEN CONTRACT: Returns {sys_id: bool, ...}
        """
        from shared.visual_similarity_service import get_vs_service
        body = await request.body()
        data = json.loads(body)
        sys_ids = data.get('sys_ids', [])[:500]  # Enforce limit per review feedback
        svc = get_vs_service(thread_safe=True)
        if not svc.is_available():
            return {sid: False for sid in sys_ids}
        return svc.batch_has_suggestions(sys_ids)

    @target_app.get('/api/visual_suggestions/{sys_id}')
    def visual_suggestions_api(sys_id: str, limit: int = 200):
        """Return ranked visual similarity suggestions for a manuscript.

        FROZEN CONTRACT (Wave 2 depends on this):
        Returns list of dicts: {alma_id: str, rank: int, svm_score: float,
                                shelfmark: str, library_code: str, domain: str}
        """
        from shared.visual_similarity_service import get_vs_service
        svc = get_vs_service(thread_safe=True)
        if not svc.is_available():
            return []
        suggestions = svc.get_suggestions(sys_id, limit=limit)
        if not suggestions:
            return []

        # Enrich with shelfmark and library_code from csv_bank
        csv_bank = state.meta_mgr.csv_bank if state.meta_mgr else None
        if csv_bank:
            for s in suggestions:
                meta = csv_bank.get(s['alma_id'])
                if meta:
                    s['shelfmark'] = meta.get('shelfmark', '')
                    s['library_code'] = meta.get('library_code', '')
                else:
                    s['shelfmark'] = ''
                    s['library_code'] = ''
        else:
            for s in suggestions:
                s['shelfmark'] = ''
                s['library_code'] = ''

        # Enrich with domain from FJMS
        try:
            from shared.fjms_service import get_fjms_service
            fjms = get_fjms_service(thread_safe=True)
            if fjms.is_available():
                for s in suggestions:
                    domains = fjms.get_domains(s['alma_id'])
                    s['domain'] = domains[0]['name'] if domains else ''
            else:
                for s in suggestions:
                    s['domain'] = ''
        except Exception:
            for s in suggestions:  # Enrichment failed; populate empty defaults
                s.setdefault('domain', '')

        return suggestions

    @target_app.get('/api/export/excel')
    def export_excel():
        """Export search results to Excel format using unified export service."""
        # Reads per-session payload via web.export_state.
        # Why per-session: the old AppState mirror fields (since deleted)
        # leaked User A's query name into User B's xlsx filename
        # across separate devices. There are no
        # singleton mirrors now; export state is per-session via
        # app.storage.user routed through web.safe_storage.
        from web.export_state import get_search_export
        payload = get_search_export()
        if not payload or not payload.get('results'):
            return Response("No results to export", status_code=400)

        all_results = payload['results']
        query = payload.get('query') or ''
        _sel = payload.get('selected_uids')
        # Matched by uid, else manuscript: a metadata-only row's uid is ''.
        from web.export_state import selected_export_rows
        _results = selected_export_rows(all_results, _sel)

        # Enrichment signals from session payload.
        _transcription_sys_ids = set(payload.get('transcription_sys_ids') or [])
        _printed_ids = set(payload.get('printed_ids') or [])
        _result_domains = payload.get('result_domains') or {}
        # Credits-info-sheet
        # metadata + Hebrew domain substitution. ``mode`` / ``gap`` came
        # from set_search_export's kwargs; ``domain_name_map`` is
        # the Hebrew-domain substitution map.
        _search_mode = payload.get('mode')
        _search_gap = payload.get('gap')
        _domain_name_map = payload.get('domain_name_map') or {}

        # UI lang controls the sheet view direction and the workbook's
        # language (titles, headers, library names, domains).
        # Read the canonical per-user UI lang from the
        # safe_storage chokepoint (web/main.py:832-834, 1001-1002) — NOT
        # from the module-global get_language() in the translations module,
        # which may not reflect the current per-request user state under
        # the multitenant architecture.
        # No saved choice: the browser's language, as the page itself uses
        # (web/main.py::_resolve_ui_language).
        from web.safe_storage import safe_user_get
        from web.translations import visitor_language
        _ui_lang = visitor_language(safe_user_get('ui_language'))

        try:
            export_svc = get_export_service(state.meta_mgr)
            content, filename = export_svc.export_search_results_excel(
                _results, query,
                transcription_sys_ids=_transcription_sys_ids,
                printed_ids=_printed_ids,
                result_domains=_result_domains,
                lang=_ui_lang,
                # A selection is counted as selected; a whole cut-off list says "N+".
                result_count_capped=(not _sel and 'results-cut-off' in (payload.get('warnings') or [])),
                search_mode=_search_mode,
                search_gap=_search_gap,
                domain_name_map=_domain_name_map,
            )
            if _sel and len(_results) < len(all_results):
                root, _, ext = filename.rpartition('.')
                filename = f"{root}-selected-{len(_results)}.{ext}" if root else filename
            return Response(
                content=content,
                media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                headers={"Content-Disposition": encode_filename_for_header(filename)}
            )
        except ValueError as e:
            return _export_bad_request(e)
        except Exception as e:
            logger.error(f"Export Excel error: {e}")
            return Response("Export failed", status_code=500)

    def _export_public_base_url() -> str:
        """The canonical origin for links inside an exported workbook.

        Read from `GENIZAH_PUBLIC_BASE_URL`, defaulting to the live site, and
        validated to be an http(s) origin. Deliberately NOT taken from the
        request: see the call site.
        """
        raw = (os.environ.get('GENIZAH_PUBLIC_BASE_URL')
               or 'https://genizahsearch.com').strip().rstrip('/')
        if not raw.startswith(('http://', 'https://')):
            logger.warning(
                "GENIZAH_PUBLIC_BASE_URL is not an http(s) origin; exporting "
                "relative links instead")
            return ''
        return raw

    def _export_generated_at() -> str:
        """UTC, to the second, for the export's provenance sheet."""
        from datetime import datetime, timezone
        return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    @target_app.get('/api/export/computed-identifications')
    async def export_computed_identifications(
        request: Request,
        unit: str = 'identification',
        bucket: str = 'main',
        sort: str = 'band_rank',
        novelty: Optional[str] = None,
        domain: Optional[str] = None,
        author: Optional[str] = None,
        work_id: Optional[str] = None,
        locus_from: Optional[int] = None,
        locus_to: Optional[int] = None,
        sys_id: Optional[str] = None,
        lang: Optional[str] = None,
        dl: Optional[str] = None,
    ):
        """The findings page's result set as an .xlsx (EXPORT-01, phase 136.2).

        STATELESS BY CONSTRUCTION. Every filter arrives as a query parameter
        rather than being read back out of the session. That is a deliberate
        departure from `/api/export/excel` directly above, which reads a
        per-session payload: the pre-Phase-88 version of that pattern leaked
        one reader's query name into another reader's filename across separate
        devices, and while the chokepoint fixed the leak, a request that
        carries its own inputs cannot have the bug at all. It also makes an
        export URL reproducible and shareable, which is what a researcher
        actually wants from a citation.

        ASYNC, and the whole walk runs off the event loop on the export budget.
        This server runs a SINGLE uvicorn worker: a ~50-second synchronous walk
        on the loop would stall every concurrent request, static files
        included, while burning no CPU.

        FAILS LOUDLY, NEVER SHORT. Each non-`ok` envelope status maps to its own
        HTTP status; none of them produces a partial workbook. A truncated
        spreadsheet is indistinguishable from a small result set once it has
        been downloaded.
        """

        # NESTED so every exit -- the 400s, the 503, the 504, the workbook --
        # goes through one place that stamps the completion cookie. Funnelling
        # seven `return Response(...)` statements by hand is seven chances to
        # miss one, and the one that gets missed is a failure path, which is
        # exactly where a stuck spinner is worst.
        async def _build() -> Response:
            from web.discovery_assets import discovery_available, discovery_sidecar_version
            # The novelty vocabulary comes from its OWN module, not from
            # `web.discovery`, which does not re-export it -- the same frozen set
            # `findings_rows.novelty_badge` validates against.
            from shared.discovery_novelty import NOVELTY_STATUSES
            from web.discovery import (
                FINDINGS_BUCKETS,
                FINDINGS_SORTS,
                FINDINGS_UNITS,
                collect_and_build_export,
                suppressed_identification_ids,
            )
            from web.discovery_export_service import (
                build_findings_workbook,
                workbook_filename,
            )

            if not discovery_available():
                # The same clean hide every other discovery surface performs: the
                # feature is not "broken" when the flag is off or the sidecar did
                # not load, it is ABSENT.
                return Response("Not found", status_code=404)

            # VALIDATED AGAINST THE CLOSED VOCABULARIES BEFORE ANYTHING ELSE.
            # `unit`, `sort` and `bucket` raise inside the service and are caught
            # below, but `novelty` did not: it was split on commas and each piece
            # became its own SQL placeholder, so a caller could send an unbounded
            # list of junk shades and have the predicate built from it.
            # A closed enum is checked here, at the edge.
            if unit not in FINDINGS_UNITS:
                return Response(f"unknown unit: {unit}", status_code=400)
            if sort not in FINDINGS_SORTS:
                return Response(f"unknown sort: {sort}", status_code=400)
            if bucket not in FINDINGS_BUCKETS:
                return Response(f"unknown bucket: {bucket}", status_code=400)
            raw_shades = [v for v in (novelty or '').split(',') if v]
            unknown = [v for v in raw_shades if v not in NOVELTY_STATUSES]
            if unknown:
                return Response(f"unknown novelty shade(s): {','.join(unknown)}",
                                status_code=400)
            # DEDUPLICATED, and therefore bounded by the vocabulary itself. Checking
            # membership alone left the CARDINALITY open: repeating one valid shade
            # a thousand times built a thousand SQL placeholders and a thousand-item
            # cell in the About sheet. Order is
            # preserved so the same request always produces the same predicate.
            shades = tuple(dict.fromkeys(raw_shades)) or None
            ui_lang = 'he' if str(lang or 'en').lower().startswith('he') else 'en'

            try:
                suppressed = tuple(await suppressed_identification_ids())
            except Exception:  # pragma: no cover - the accessor fails open itself
                suppressed = ()

            base = _export_public_base_url()

            # THE CATALOGUE'S OWN TITLE, injected from the same in-memory
            # `csv_bank` the findings page reads (`state.meta_mgr.csv_bank` is a
            # plain dict, so a miss costs one lookup). The builder renders and does
            # not read, exactly like the row component it mirrors.
            def _catalogue_title(item):
                key = str(item.get('sys_id') or '')
                if not key or state.meta_mgr is None:
                    return ''
                row = state.meta_mgr.csv_bank.get(key)
                return (row or {}).get('title') or ''

            filters = {
                'unit': unit, 'bucket': bucket, 'sort': sort,
                'novelty': ','.join(shades) if shades else None,
                'domain filter': ('applied' if domain else None),
                'author filter': ('applied' if author else None),
                'work filter': ('applied' if work_id else None),
                'manuscript filter': ('applied' if sys_id else None),
                'citation range': ('applied' if (locus_from is not None
                                                 or locus_to is not None) else None),
            }

            try:
                envelope = await collect_and_build_export(
                    build_findings_workbook,
                    build_kwargs=dict(
                        lang=ui_lang, filters=filters,
                        generated_at=_export_generated_at(),
                        page_url=((base + '/computed-identifications')
                                  if base else None),
                        base_url=base, catalogue_title=_catalogue_title),
                    unit=unit, bucket=bucket, novelty=shades,
                    domain=domain, author=author, work_id=work_id,
                    locus_from=locus_from, locus_to=locus_to, sort=sort,
                    suppressed=suppressed, sys_id=sys_id)
            except ValueError as e:
                # The closed vocabularies (unit / sort / bucket) raise rather than
                # returning an outage envelope, because an unknown value there is a
                # bad REQUEST and not a service state -- so it must not be dressed
                # up as one.
                return _export_bad_request(e)

            status = envelope.get('status')
            if status == 'busy':
                return Response(
                    "The export service is busy. Try again shortly.",
                    status_code=503, headers={"Retry-After": "60"})
            if status == 'timeout':
                return Response(
                    "The export took too long to build. Narrow the filters and "
                    "try again.", status_code=504)
            if status != 'ok':
                return Response("Computed identifications are unavailable.",
                                status_code=503)

            meta = envelope.get('meta') or {}
            content = envelope.get('content')
            if content is None:
                # `collect_and_build_export` returns content only for an `ok`
                # envelope, so this is unreachable unless the contract changes --
                # and if it does, an empty download is the one outcome that must
                # not happen silently.
                logger.error("Computed-identifications export produced no content "
                             "for an ok envelope")
                return Response("Export failed", status_code=500)

            filename = workbook_filename(
                {'sidecar_version': meta.get('sidecar_version')
                 or discovery_sidecar_version()})
            return Response(
                content=content,
                media_type=(
                    "application/vnd.openxmlformats-officedocument"
                    ".spreadsheetml.sheet"),
                headers={"Content-Disposition": encode_filename_for_header(filename)},
            )

        # EVERY EXIT PASSES THE STAMP, including the ones nobody planned.
        # The handshake was reached only on the paths that RETURN, so an
        # unexpected SQLite, projection or openpyxl error produced an
        # unstamped 500 and left the page waiting out its full timeout
        # with the progress card up. A
        # handshake that only fires on success has the same shape as the
        # spinner defect it was written to fix.
        try:
            built = await _build()
        except Exception:
            logger.exception(
                'Computed-identifications export failed unexpectedly')
            built = Response('Export failed', status_code=500)
        return stamp_download_done(built, dl)

    @target_app.get('/api/export/word')
    def export_word():
        """Export search results to Word format using unified export service."""
        from web.export_state import get_search_export
        payload = get_search_export()
        if not payload or not payload.get('results'):
            return Response("No results to export", status_code=400)

        all_results = payload['results']
        query = payload.get('query') or ''
        _sel = payload.get('selected_uids')
        # Matched by uid, else manuscript: a metadata-only row's uid is ''.
        from web.export_state import selected_export_rows
        _results = selected_export_rows(all_results, _sel)

        try:
            export_svc = get_export_service(state.meta_mgr)
            content, filename = export_svc.export_search_results_word(
                _results, query
            )
            if _sel and len(_results) < len(all_results):
                root, _, ext = filename.rpartition('.')
                filename = f"{root}-selected-{len(_results)}.{ext}" if root else filename
            return Response(
                content=content,
                media_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                headers={"Content-Disposition": encode_filename_for_header(filename)}
            )
        except ValueError as e:
            return _export_bad_request(e)
        except Exception as e:
            logger.error(f"Export Word error: {e}")
            return Response("Export failed", status_code=500)

    @target_app.get('/api/export/parallels/excel')
    def export_parallels_excel():
        """Export parallels results to Excel using unified export service."""
        from web.export_state import get_parallels_export, parallels_stage_groups

        session_payload = get_parallels_export() or {}
        parallels_results = session_payload.get('results') or []
        filtered_results = session_payload.get('filtered') or []
        stage_groups = parallels_stage_groups(session_payload)
        meta = session_payload.get('meta') or {}
        # source_text reads exclusively from per-session meta.
        # Legacy app.storage.user key fallback removed; writer at parallels.py
        # populates meta['source_text'] on every completion path.
        source_text = meta.get('source_text') or ''

        if not parallels_results and not filtered_results and not stage_groups:
            return Response("No parallels results to export", status_code=400)

        try:
            export_svc = get_export_service(state.meta_mgr)
            content, filename = export_svc.export_parallels_excel(
                parallels_results, filtered_results, source_text=source_text,
                witnesses=meta.get('witnesses') or None, stage_groups=stage_groups,
            )
            return Response(
                content=content,
                media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                headers={"Content-Disposition": encode_filename_for_header(filename)}
            )
        except ValueError as e:
            return _export_bad_request(e)
        except Exception as e:
            logger.error(f"Export Parallels Excel error: {e}")
            return Response("Export failed", status_code=500)

    @target_app.get('/api/export/parallels/word')
    def export_parallels_word():
        """Export parallels results to Word using unified export service."""
        from web.export_state import get_parallels_export, parallels_stage_groups

        session_payload = get_parallels_export() or {}
        parallels_results = session_payload.get('results') or []
        filtered_results = session_payload.get('filtered') or []
        stage_groups = parallels_stage_groups(session_payload)
        meta = session_payload.get('meta') or {}
        # source_text reads exclusively from per-session meta.
        # Legacy app.storage.user key fallback removed.
        source_text = meta.get('source_text') or ''

        if not parallels_results and not filtered_results and not stage_groups:
            return Response("No parallels results to export", status_code=400)

        try:
            export_svc = get_export_service(state.meta_mgr)
            content, filename = export_svc.export_parallels_word(
                parallels_results, filtered_results, source_text=source_text,
                witnesses=meta.get('witnesses') or None, stage_groups=stage_groups,
            )
            return Response(
                content=content,
                media_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                headers={"Content-Disposition": encode_filename_for_header(filename)}
            )
        except ValueError as e:
            return _export_bad_request(e)
        except Exception as e:
            logger.error(f"Export Parallels Word error: {e}")
            return Response("Export failed", status_code=500)

    @target_app.get('/api/export/json')
    def export_json():
        """Phase 77 EXPORT-01/03/04: search results as Claude-friendly JSON.

        Stateful download (mirrors existing /api/export/excel pattern). Reads
        per-session payload from web.export_state (formerly state.* singleton,
        which leaked across users — 2026-05-12). Phase 78 /api/search is the
        stateless POST counterpart.
        """
        from starlette.responses import JSONResponse
        from shared.search_serializer import (
            serialize_search_payload, build_search_filename,
        )
        from shared.export_dossier import credits_lines
        from web.export_state import get_search_export

        session_payload = get_search_export()
        if not session_payload or not session_payload.get('results'):
            return Response("No results to export", status_code=400)

        all_results = session_payload['results']
        _sel = session_payload.get('selected_uids')
        # Matched by uid, else manuscript: a metadata-only row's uid is ''.
        from web.export_state import selected_export_rows
        _results = selected_export_rows(all_results, _sel)
        # The stored rows keep no text: each excerpt is read again, an edition's from the
        # edition, a page's from the index.
        from web.export_service import with_excerpts
        _results = with_excerpts(_results)

        try:
            payload = serialize_search_payload(
                _results,
                meta_mgr=state.meta_mgr,
                query=session_payload.get('query') or '',
                mode=session_payload.get('mode') or 'text',
                gap=session_payload.get('gap'),
                filters=session_payload.get('filters'),
                warnings=session_payload.get('warnings') or [],
                # Pass enrichment sets so per-item
                # has_pgp / is_printed are populated correctly (opt-in path
                # -- public /api/search at search_api.py
                # does NOT pass these, preserving its prior response shape).
                transcription_sys_ids=set(session_payload.get('transcription_sys_ids') or []),
                printed_sys_ids=set(session_payload.get('printed_ids') or []),
                # Short-circuit FJMS round-trip -- the
                # session payload already has up-to-date domains.
                result_domains=session_payload.get('result_domains') or {},
            )
            payload['credits'] = credits_lines('en', rows=_results)
            filename = build_search_filename()
            if _sel and len(_results) < len(all_results):
                root, _, ext = filename.rpartition('.')
                filename = f"{root}-selected-{len(_results)}.{ext}" if root else filename
            return JSONResponse(
                payload,
                headers={"Content-Disposition": encode_filename_for_header(filename)}
            )
        except ValueError as e:
            return _export_bad_request(e)
        except Exception as e:
            logger.exception(f"Export JSON error: {e}")
            return Response("Export failed", status_code=500)

    @target_app.get('/api/export/parallels/json')
    def export_parallels_json():
        """Phase 77 EXPORT-02/03/04: parallels results as Claude-friendly JSON.

        Stateful download (mirrors existing /api/export/parallels/excel pattern).
        Reads per-session payload from web.export_state (formerly state.* singleton,
        which leaked across users — 2026-05-12). Phase 80 /api/parallels is the
        stateless POST counterpart.
        """
        from starlette.responses import JSONResponse
        from shared.search_serializer import (
            serialize_parallels_payload, build_parallels_filename,
        )
        from shared.export_dossier import credits_lines
        from web.export_state import get_parallels_export, parallels_stage_groups

        session_payload = get_parallels_export() or {}
        parallels_results = session_payload.get('results') or []
        filtered_results = session_payload.get('filtered') or []
        stage_groups = parallels_stage_groups(session_payload)

        # Empty-state check first - avoids touching storage when there's nothing
        # to export. source_text reads exclusively from meta.
        if not parallels_results and not filtered_results and not stage_groups:
            return Response("No parallels results to export", status_code=400)

        meta = session_payload.get('meta') or {}
        source_text = meta.get('source_text') or ''

        try:
            # A multi-witness export must present the fused ranking, not a
            # re-rank by raw matched letters: the file would list the same
            # manuscripts in a different order than the page that produced it,
            # with nothing to explain the difference.
            _multi = bool(meta.get('multi_witness'))
            payload = serialize_parallels_payload(
                parallels_results,
                filtered_results,
                meta_mgr=state.meta_mgr,
                source_text=source_text,
                chunk_size=meta.get('chunk_size', 5),
                mode=meta.get('mode', 'exact') or 'exact',
                max_freq=meta.get('max_freq'),
                boundary_options=meta.get('boundary_options'),
                warnings=meta.get('warnings') or [],
                order_key='fusion_score' if _multi else None,
                with_witness_fusion=_multi,
            )
            if stage_groups:
                # "Also very short passages": its own key, so the
                # envelope /api/parallels shares keeps its shape.
                def _groups(main, filtered):
                    return serialize_parallels_payload(
                        main, filtered, meta_mgr=state.meta_mgr, source_text=source_text,
                        order_key='fusion_score' if _multi else None,
                        with_witness_fusion=_multi)
                found = _groups(stage_groups.get('main') or [], stage_groups.get('filtered') or [])
                further = _groups(stage_groups.get('evidence') or [],
                                  stage_groups.get('evidence_filtered') or [])
                payload['very_short_passages'] = {
                    'status': stage_groups.get('status'),
                    'found_only': found['results'], 'found_only_filtered': found['filtered'],
                    'further': further['results'], 'further_filtered': further['filtered'],
                }
            payload['credits'] = credits_lines('en')     # it searches MiDRASH's transcriptions alone
            filename = build_parallels_filename()
            return JSONResponse(
                payload,
                headers={"Content-Disposition": encode_filename_for_header(filename)}
            )
        except ValueError as e:
            return _export_bad_request(e)
        except Exception as e:
            logger.exception(f"Export Parallels JSON error: {e}")
            return Response("Export failed", status_code=500)

    @target_app.get('/api/export/browse/word')
    def export_browse_word():
        """Export current browse page to Word using unified export service."""
        # Routed through safe_user_get so prune_user_storage races
        # don't surface as 500.
        from web.safe_storage import safe_user_get
        browse_data = safe_user_get('browse_export_data')
        if not browse_data:
            return Response("No browse data to export", status_code=400)

        try:
            export_svc = get_export_service(state.meta_mgr)
            content, filename = export_svc.export_browse_word(browse_data)
            return Response(
                content=content,
                media_type="application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                headers={"Content-Disposition": encode_filename_for_header(filename)}
            )
        except ValueError as e:
            return _export_bad_request(e)
        except Exception as e:
            logger.error(f"Export Browse Word error: {e}")
            return Response("Export failed", status_code=500)

    #: The most rows one export of chosen rows names (a list holds far fewer in practice).
    LIST_EXPORT_MAX_CHOSEN = 5000

    def _list_excel_response(list_id: str, wanted: Optional[set]):
        """The Excel file of a list: every row, or only those named in ``wanted`` (item ids
        as My Lists shows them). Signed-in only, checked before touching state.lists_mgr
        (sweep C2). Called from sync routes, run in anyio's threadpool, which copies
        contextvars, so the request-scoped session resolves here."""
        from web.auth_state import GlobalAuthState
        if not GlobalAuthState.is_logged_in():
            return Response("Login required", status_code=401)
        if not state.lists_mgr:
            return Response("Lists manager not available", status_code=400)

        list_data = state.lists_mgr.data.get('lists', {}).get(list_id)
        if not list_data:
            return Response("List not found", status_code=404)

        items = state.lists_mgr.get_items_in_list_sync(list_id)
        if wanted is not None and items:
            # An ordinary list's rows are named by 'id', the recent list's by 'item_id'.
            items = [item for item in items
                     if str(item.get('id')) in wanted or str(item.get('item_id')) in wanted]
        if not items:
            return Response("List is empty", status_code=400)

        try:
            export_svc = get_export_service(state.meta_mgr)
            content, filename = export_svc.export_list_excel(
                list_id, list_data.get('name', 'list'), items
            )
            return Response(
                content=content,
                media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                headers={"Content-Disposition": encode_filename_for_header(filename)}
            )
        except ValueError as e:
            return _export_bad_request(e)
        except Exception as e:
            logger.error(f"Export List Excel error: {e}")
            return Response("Export failed", status_code=500)

    @target_app.get('/api/export/list/{list_id}/excel')
    def export_list_excel(list_id: str):
        """Export a whole list to Excel."""
        return _list_excel_response(list_id, None)

    @target_app.post('/api/export/list/{list_id}/excel')
    def export_list_excel_chosen(list_id: str, payload: dict = Body(...)):
        """Export only the rows chosen on My Lists: ``{"items": [item ids]}`` in the body, not
        the address, which a long choice would take past the proxy's request-line limit."""
        chosen = payload.get('items') if isinstance(payload, dict) else None
        if not isinstance(chosen, list):
            return Response("Bad items", status_code=400)
        wanted = {str(part).strip() for part in chosen if str(part).strip()}
        if not wanted or len(wanted) > LIST_EXPORT_MAX_CHOSEN:
            return Response("Bad items", status_code=400)
        return _list_excel_response(list_id, wanted)

