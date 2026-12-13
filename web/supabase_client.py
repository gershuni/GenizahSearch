# -*- coding: utf-8 -*-
"""
Supabase Client for GenizahSearch

This module provides the Supabase client and helper functions for:
- Authentication (sign up, sign in, sign out)
- User profile management
- Lists and items CRUD operations
- Corrections, comments, discoveries, and joins

Replaces the former standalone `genizah-backend` data service (removed Jan
2026) for data operations — NOT FastAPI the framework, which still serves
the in-process `/api/*` routes.
"""

import asyncio as _asyncio_memo
import logging
import os
import threading
import time
import weakref as _weakref_memo
from contextvars import ContextVar
from typing import Optional, Dict, List, Set, Tuple
from supabase import create_client, Client
from supabase_auth.errors import AuthApiError
from shared.supabase_provider import get_url, get_anon_key

logger = logging.getLogger(__name__)

# ============= Lists perf instrumentation =============
# Dormant unless GS_LISTS_PERF_INSTRUMENTATION=1 is set in environment.
# Per-task isolation via ContextVar:
#   - One ContextVar value per asyncio.Task (= per NiceGUI HTTP request)
#   - No threading.Lock needed — ContextVar.set() writes to the current
#     context only; concurrent requests in the same process cannot
#     contaminate each other's counters.
#   - Safe under pytest -n auto parallel runners (Gemini-MEDIUM).

_INSTRUMENTATION_ENABLED: bool = os.getenv('GS_LISTS_PERF_INSTRUMENTATION') == '1'
_inst_query_count: ContextVar[int] = ContextVar('_inst_query_count', default=0)
_inst_client_build_count: ContextVar[int] = ContextVar('_inst_client_build_count', default=0)
_inst_query_latencies_ms: ContextVar[tuple] = ContextVar(
    '_inst_query_latencies_ms',
    default=(),
)
# Per-request correlation ID set by the ASGI
# middleware (web/main.py _ListsPerfRouteTimingMiddleware) at the start of
# each /lists request; consumed by the sidebar decomposition log (lists.py)
# and any later log emissions that need to be paired with the canonical
# wall-clock record. Without this, pairing log lines by timestamp
# proximity silently fails under any concurrency (multiple browser tabs
# hitting /lists at the same moment, or pytest -n auto).
_inst_request_id: ContextVar[str] = ContextVar('_inst_request_id', default='')


def _inst_set_request_id(rid: str) -> None:
    """Set the per-request correlation ID. Called by the ASGI middleware
    at request entry; the value is then read by `_inst_request_id.get()`
    from every downstream emitter in the same task."""
    if not _INSTRUMENTATION_ENABLED:
        return
    _inst_request_id.set(rid or '')


def _inst_reset() -> None:
    """Reset all instrumentation counters for the current task context."""
    if not _INSTRUMENTATION_ENABLED:
        return
    _inst_query_count.set(0)
    _inst_client_build_count.set(0)
    _inst_query_latencies_ms.set(())
    _inst_request_id.set('')


def _inst_record_query(latency_ms: float) -> None:
    """Record a Supabase query with its latency in milliseconds."""
    if not _INSTRUMENTATION_ENABLED:
        return
    _inst_query_count.set(_inst_query_count.get() + 1)
    _inst_query_latencies_ms.set(_inst_query_latencies_ms.get() + (float(latency_ms),))


def _inst_record_client_build() -> None:
    """Record that a new authenticated Client was built (create_client call)."""
    if not _INSTRUMENTATION_ENABLED:
        return
    _inst_client_build_count.set(_inst_client_build_count.get() + 1)


def _inst_snapshot() -> Dict:
    """Return a snapshot dict of current instrumentation counters for this task."""
    latencies = sorted(_inst_query_latencies_ms.get())
    n = len(latencies)

    def _pct(p: float) -> float:
        if n == 0:
            return 0.0
        idx = min(n - 1, round((n - 1) * p))
        return float(latencies[idx])

    return {
        'query_count': _inst_query_count.get(),
        'client_build_count': _inst_client_build_count.get(),
        'p50_query_latency_ms': _pct(0.50),
        'p95_query_latency_ms': _pct(0.95),
        'max_query_latency_ms': max(latencies) if latencies else 0.0,
        'request_id': _inst_request_id.get(),
    }

# ============= END Lists perf instrumentation =============

# ============================================================================
# Task-scoped get_user_client() memo
# ============================================================================
# WHY: Per-render /lists fanout was building ~30 Clients per request (the
# reader migration moved 12 readers to get_user_client()). Each build
# costs 50-100ms (create_client + _apply_user_auth_to_client headers).
#
# WHAT: A weakref.WeakKeyDictionary keyed by asyncio.current_task(). The
# value is a dict keyed by (_session_uuid, access_token). When the task
# finishes (= when the /lists request completes in NiceGUI), Python GC
# reclaims the entry. The memo CANNOT survive across requests — that is
# the "no cross-request caching" invariant, preserved by
# construction here.
#
# WHY NOT nicegui.context.client:
# NiceGUI Client is per-page (per-tab), not per-request. Memoizing on it
# would create a per-tab long-lived cache — directly reopens the cross-request caching hole.
#
# KEY COMPOSITION:
# (get_persisted_session_uuid(), access_token). get_persisted_session_uuid()
# is the strict UUID-validating accessor — it refuses malformed UUIDs and
# never mints. This prevents the memo from being poisoned by a malformed
# or absent session_uuid (which would otherwise key the dict on None or a
# garbage string).
#
# NOTE ON CACHING:
# This module deliberately deleted _client_cache + _CLIENT_CACHE_TTL +
# _prune_session_client_cache from this file to close the multitenant
# safety hole. This is the FIRST re-introduction of any caching in
# get_user_client(). It is permitted because WeakKeyDictionary keyed
# by asyncio.Task makes the cache lifetime equal to the request
# lifetime in NiceGUI — Python GC enforces the invariant rather than
# explicit eviction. Future contributors: do NOT widen this to a
# cross-request cache; the multitenant safety hole reopens immediately.
_user_client_memo: '_weakref_memo.WeakKeyDictionary' = _weakref_memo.WeakKeyDictionary()

# ============= Refresh-only locks keyed by _session_uuid.
# _refresh_locks does NOT cache any Client objects -- it serializes refresh
# ROTATIONS only, so the one-time-use refresh token never races concurrent
# consumption. Lock-dict growth is bounded by distinct
# session uuids ever seen; we deliberately do NOT prune on sign_out (a
# held lock + pop = a second lock for the same uuid = defeated
# serialization). Process restart prunes naturally. Same trade-off as
# the lists factory.
_refresh_locks: Dict[str, threading.Lock] = {}
_refresh_locks_guard = threading.Lock()
REFRESH_SKEW_SEC = 60  # refresh within last minute of token validity

# ============================================================================
# CONFIGURATION
# ============================================================================

# Load from centralized provider (reads from environment variables)
SUPABASE_URL = get_url()
SUPABASE_ANON_KEY = get_anon_key()

# ============= Request timeouts for every client built in this module
# The libraries' own bounds (supabase==2.28.0): PostgREST 120 s
# (postgrest.constants.DEFAULT_POSTGREST_CLIENT_TIMEOUT), Storage 20 s,
# Functions 5 s, and GoTrue none of its own: it builds a plain httpx.Client,
# whose default is 5 s. httpx applies a number to each phase separately
# (connect, each write, each gap between bytes read, pool), not to the call.
#
# 120 s was the problem: during a Supabase slowdown every call parked a worker
# thread of NiceGUI's shared pool for two minutes, and a call still made on the
# event loop froze the whole site for as long.
#
# POSTGREST_TIMEOUT_S: Supabase cancels a statement after 8 s for the
# `authenticated` role (3 s for `anon`; the project defaults, set per role), so
# after about 8 s plus the transatlantic round trip a client is only waiting
# for an error. 15 s covers that with room for the longest legitimate calls:
# one insert of up to 2000 list items (the shelf picker's LIST_ADD_MAX; the
# search page's bulk add is one insert of the selected results), the item
# counts RPC, 1000-row pages, and a slow link. If the project ever raises its
# statement timeout, raise this with it.
POSTGREST_TIMEOUT_S = 15
# STORAGE_TIMEOUT_S: the published puzzle's full-size PNG upload is the longest
# storage call; the bound is per chunk written, not for the whole file. The
# library default, stated here so an upgrade cannot change it unseen.
STORAGE_TIMEOUT_S = 20
# GoTrue (sign-in, sign-up, refresh, reset mails, OAuth exchange) cannot be given
# a timeout without `httpx_client`, which ClientOptions would hand to PostgREST,
# Storage and Functions as well -- one shared session whose headers the per-user
# auth mutation below would then write for all three. Its httpx default of 5 s
# per phase is already a bound; tests/test_supabase_client_timeouts.py fails if
# an upgrade removes it.


def _client_options():
    """Options for one new client: the timeouts above, everything else the library default.

    A fresh object every time: the options carry the GoTrue session storage
    (``storage=field(default_factory=SyncMemoryStorage)``), and one shared object
    would share sessions and PKCE verifiers between throwaway clients and users.
    """
    from supabase.lib.client_options import SyncClientOptions
    return SyncClientOptions(
        postgrest_client_timeout=POSTGREST_TIMEOUT_S,
        storage_client_timeout=STORAGE_TIMEOUT_S,
    )


# Singleton client instance
_client: Optional[Client] = None


def get_client() -> Client:
    """Get or create the Supabase client singleton."""
    global _client
    if _client is None:
        if not SUPABASE_URL:
            raise ValueError(
                "SUPABASE_URL not set! "
                "Set it in environment variables or .env file."
            )
        if not SUPABASE_ANON_KEY:
            raise ValueError(
                "SUPABASE_ANON_KEY not set! "
                "Set it in environment variables or .env file."
            )
        _client = create_client(SUPABASE_URL, SUPABASE_ANON_KEY, options=_client_options())
    return _client


def reset_client():
    """Reset the singleton client (e.g., after JWT expiry)."""
    global _client
    _client = None


# PostgREST timeout (seconds) for the public reads below. The library default
# is 120 s; these reads run in NiceGUI's shared thread pool, so during a
# Supabase outage a long timeout would park pool threads for minutes and starve
# every other run.io_bound on the site. Shorter than POSTGREST_TIMEOUT_S: these
# are small anonymous reads, which Supabase stops after 3 s anyway.
PUBLIC_READ_TIMEOUT_S = 5

_public_read_client: Optional[Client] = None
_public_read_client_lock = threading.Lock()


def get_public_read_client() -> Client:
    """Anonymous client with a short PostgREST timeout, for PUBLIC reads only.

    Use it for tables whose SELECT policy is ``USING (true)`` (fragment_joins,
    profiles, published_joins / published_join_fragments), where the result
    does not depend on who is asking. It reads no per-user storage, so it gives
    the same answer on the event loop and in a worker thread. Never use it for
    writes, or for per-user tables (lists, corrections, comments): there the
    anonymous role silently gets 0 rows.
    """
    global _public_read_client
    if _public_read_client is None:
        with _public_read_client_lock:
            if _public_read_client is None:
                if not SUPABASE_URL or not SUPABASE_ANON_KEY:
                    raise ValueError(
                        "SUPABASE_URL / SUPABASE_ANON_KEY not set! "
                        "Set them in environment variables or .env file."
                    )
                from supabase.lib.client_options import SyncClientOptions
                _public_read_client = create_client(
                    SUPABASE_URL, SUPABASE_ANON_KEY,
                    options=SyncClientOptions(postgrest_client_timeout=PUBLIC_READ_TIMEOUT_S),
                )
    return _public_read_client


def _is_jwt_expired(error) -> bool:
    """Check if a Supabase error is a JWT expiry."""
    msg = str(error)
    return 'JWT expired' in msg or 'PGRST303' in msg


def _apply_user_auth_to_client(client: Client, access_token: str) -> None:
    """Authenticate a supabase Client by LOCAL header mutation across all
    three sub-clients (PostgREST + functions + storage).

    We deliberately avoid the GoTrue
    session-setting helper at `gotrue_client.py:713` because it is
    networked (it calls `get_user` or `_refresh_access_token`). Local
    header mutation is sufficient for every authenticated read/write/
    upload path in the codebase:
      - PostgREST  -> `client.postgrest.auth(token)` (postgrest/base_client.py:37-54, local-only).
      - Functions  -> `client.functions.set_auth(token)` (supabase_functions/_sync/functions_client.py:111, local-only).
      - Storage    -> direct header mutation; no supabase-py helper exists.
                     The token must go into the storage client's own header
                     set (`client.storage._headers`): `from_()` hands it to
                     every bucket, and storage3 sends it with each request,
                     where it overrides the session's default headers. Setting
                     only `client.storage.session.headers` (as this once did)
                     left every upload and removal on the anon
                     key, so Storage refused publishing (a row-level policy
                     error). Authenticated uploads:
                     shared/puzzle_publish_service.py publish_join /
                     unpublish_join; tests/test_puzzle_publish_storage_auth.py
                     checks the header that reaches the wire.

    Storage path completeness: the original
    proposal of "PostgREST + functions covers everything" was false -- the
    puzzle publish flow uploads to authenticated storage.
    """
    bearer = f"Bearer {access_token}"
    client.postgrest.auth(access_token)
    client.functions.set_auth(access_token)
    storage = client.storage
    storage._headers["Authorization"] = bearer
    storage.session.headers["Authorization"] = bearer


def _access_token_near_expiry(access_token: str, skew_sec: int = REFRESH_SKEW_SEC) -> bool:
    """Return True if the JWT's `exp` claim is within `skew_sec` of now.

    Decodes the JWT payload via base64 -- NO signature verification (we
    trust supabase's tokens locally; a forged JWT with a future `exp`
    would just delay refresh until the server returns 401, at which point
    the reactive defense-in-depth retry path takes over). Returns True
    on any decode/parse failure so refresh fires loudly rather than
    silently skipping.
    """
    import base64
    import json
    try:
        parts = access_token.split('.')
        if len(parts) != 3:
            return True  # malformed -> treat as expired
        payload_b64 = parts[1]
        # JWT base64url uses no padding; restore for stdlib decoder.
        padding = '=' * (-len(payload_b64) % 4)
        payload_bytes = base64.urlsafe_b64decode(payload_b64 + padding)
        payload = json.loads(payload_bytes)
        exp = payload.get('exp')
        if not isinstance(exp, (int, float)):
            return True
        return (exp - time.time()) < skew_sec
    except Exception:
        return True  # any failure -> refresh defensively


def _refresh_user_session(stale_refresh_token: Optional[str] = None) -> bool:
    """Refresh tokens. Lock by persisted _session_uuid.

    Post-lock re-read MUST include both an
    expiry check AND a stale-snapshot comparison to prevent a second
    thread from burning the just-rotated refresh token.

    Keys by ``get_persisted_session_uuid()``
    (returns None under prune), NOT ``get_session_uuid()`` (mints
    ephemeral). Ephemeral UUIDs would defeat the per-session
    serialization invariant. When persistence is unavailable, refresh
    is skipped and the caller falls back to the anonymous singleton --
    safer than racing.

    On known terminal refresh failures
    (invalid/consumed/expired refresh token), local auth keys are
    popped so the UI stops believing the user is logged in. Since
    the previous stale-auth cleanup hook is gone, nothing
    else cleans up `auth_session` from storage; without this branch
    the UI would keep retrying refresh forever against a server that
    will always return 400.
    """
    from web.safe_storage import (
        safe_user_get, safe_user_set, safe_user_pop, get_persisted_session_uuid,
    )
    from supabase_auth.errors import AuthApiError
    auth_session = safe_user_get('auth_session') or {}
    if not auth_session.get('refresh_token'):
        return False
    session_uuid = get_persisted_session_uuid()
    if session_uuid is None:
        # No persisted UUID (prune race or first-request before
        # ensure_session_uuid). Skip refresh -- caller will fall back
        # to the anonymous singleton. Better than minting an
        # ephemeral UUID that would defeat per-session serialization.
        logger.debug("_refresh_user_session: no persisted _session_uuid; skipping refresh")
        return False
    with _refresh_locks_guard:
        lock = _refresh_locks.setdefault(session_uuid, threading.Lock())
    with lock:
        # Re-read inside lock -- another thread may have rotated.
        auth_session = safe_user_get('auth_session') or {}
        access_token = auth_session.get('access_token')
        refresh_token = auth_session.get('refresh_token')
        if not refresh_token:
            return False
        # Check 1: access token no longer expired -> another thread refreshed.
        if access_token and not _access_token_near_expiry(access_token):
            return True
        # Check 2: refresh token rotated since caller's snapshot -> done.
        if stale_refresh_token is not None and refresh_token != stale_refresh_token:
            return True
        # We are the rotator.
        try:
            throwaway = create_client(SUPABASE_URL, SUPABASE_ANON_KEY, options=_client_options())
            resp = throwaway.auth.refresh_session(refresh_token)
            if resp and resp.session:
                safe_user_set('auth_session', {
                    'access_token': resp.session.access_token,
                    'refresh_token': resp.session.refresh_token,
                })
                return True
            return False
        except AuthApiError as e:
            # Known terminal refresh failures
            # mean the refresh token is invalid/consumed/expired on
            # the server side. Match on message substrings (covers
            # older GoTrue versions without a `code` attribute), the
            # `code` attribute itself, AND HTTP 400 (Supabase's
            # canonical response for consumed/missing refresh tokens
            # at /auth/v1/token?grant_type=refresh_token).
            msg = str(e).lower()
            code = (getattr(e, 'code', '') or '').lower() if getattr(e, 'code', None) is not None else ''
            status = getattr(e, 'status', 0)
            terminal = (
                'refresh_token_not_found' in msg or
                'refresh token not found' in msg or
                'invalid refresh token' in msg or
                code in {'refresh_token_not_found', 'invalid_refresh_token'} or
                status == 400
            )
            if terminal:
                logger.warning(
                    "_refresh_user_session: terminal refresh failure (%s, code=%r, status=%r) - clearing local auth keys",
                    e, code, status,
                )
                safe_user_pop('auth_session', None)
                safe_user_pop('auth_user', None)
                safe_user_pop('auth_profile', None)
            else:
                logger.warning("_refresh_user_session: refresh failed (non-terminal): %s", e)
            return False
        except Exception as e:
            # Transient errors (network, 5xx) - do NOT clear auth
            # keys. The next proactive-refresh attempt will retry.
            logger.warning(f"_refresh_user_session: refresh failed: {e}")
            return False


def get_user_client() -> Client:
    """Return a freshly-built, fully-authenticated supabase Client for the
    current user. Stable signature -- all 30+ call sites use this verbatim.

    Request-scoped strategy:
      1. Read tokens via safe_user_get('auth_session') -- routes through the
         storage chokepoint (replaces the old captured-handle pattern
         `storage = _app.storage.user`, since removed, which was unsafe:
         FilePersistentDict can be GC'd mid-flight
         when prune_user_storage fires).
      2. No tokens -> return the anonymous module singleton get_client()
         (existing fallback semantics preserved).
      3. Proactively check `_access_token_near_expiry(access_token)`; if
         True, call `_refresh_user_session(stale_refresh_token=...)` which
         rotates under a `_session_uuid`-keyed lock with stale-snapshot
         short-circuit. Re-read tokens post-refresh.
      4. Build a fresh request-scoped client via `create_client(...)`.
      5. Apply user auth by LOCAL header mutation via
         `_apply_user_auth_to_client(client, access_token)` -- sets all
         three sub-clients (PostgREST, functions, storage) without any
         network call.
      6. Return the fresh client. NO caching across requests.

    Why we do NOT invoke the GoTrue session-setting helper
    on the client here -- verified at
    `supabase_auth/_sync/gotrue_client.py:713`: that helper is NETWORKED
    (it calls `get_user(access_token)` when JWT is valid, or
    `_refresh_access_token(refresh_token)` when expired). Calling it on
    every authenticated request would add a round-trip per call, and
    burning the one-time-use refresh token concurrently across requests
    would log users out. Local header mutation is sufficient for
    every PostgREST/functions/storage path in this codebase; GoTrue's
    `auth.update_user(...)` is the one exception, handled by the dedicated
    `change_password(...)` REST helper.

    Singleton-anonymous-only invariant: all five bootstrap
    helpers (sign_in / sign_up / set_session_from_url /
    exchange_code_for_session / get_oauth_url) use throwaway clients --
    they never touch the singleton's auth state. This prevents the
    supabase event-listener leak at
    `supabase/_sync/client.py:338-346` from authenticating get_client()
    with the most-recently-signed-in user's token.
    """
    try:
        from web.safe_storage import safe_user_get
        auth_session = safe_user_get('auth_session') or {}
        access_token = auth_session.get('access_token')
        refresh_token = auth_session.get('refresh_token')

        if not access_token or not refresh_token:
            # DEBUG: every signed-out visitor's community read passes here (62K lines in
            # 4.6 hours on the live server, 2026-12-13); it is the ordinary path, not news.
            logger.debug("[get_user_client] No auth_session tokens — returning anonymous singleton")
            return get_client()

        # Proactive refresh: if access_token is near expiry, rotate
        # BEFORE building the client. Stale-snapshot comparison inside
        # _refresh_user_session prevents concurrent burn.
        #
        # R3-M1 fix: honor _refresh_user_session's return value. False
        # means either no persisted UUID (prune race) OR a terminal
        # refresh failure cleared auth_session. Either way, fall back
        # to the anonymous singleton -- do NOT build an authenticated
        # client with a stale token.
        if _access_token_near_expiry(access_token):
            refreshed = _refresh_user_session(stale_refresh_token=refresh_token)
            if not refreshed:
                logger.info(
                    "[get_user_client] Refresh failed/skipped (no persisted "
                    "UUID or terminal refresh error cleared auth_session) -- "
                    "returning anonymous singleton"
                )
                return get_client()
            # Re-read after refresh attempt -- _refresh_user_session may
            # have rotated tokens AND/OR popped auth_session entirely on
            # terminal failure.
            # Reading post-refresh observes whichever side effect won.
            auth_session = safe_user_get('auth_session') or {}
            access_token = auth_session.get('access_token')
            if not access_token:
                logger.info("[get_user_client] Refresh attempt left no access_token — returning anonymous")
                return get_client()

        # Task-scoped memo:
        # use the validated get_persisted_session_uuid() accessor;
        # this is the SOLE _session_uuid read in get_user_client() — no redundancy
        # by construction because get_user_client() did NOT previously read
        # _session_uuid at all; it reads auth_session via safe_user_get at the top).
        from web.safe_storage import get_persisted_session_uuid as _gp_uuid
        session_uuid = _gp_uuid()  # validated; returns None for malformed/missing

        memo_task = None
        memo_key = None
        if session_uuid:
            try:
                memo_task = _asyncio_memo.current_task()
            except RuntimeError:
                memo_task = None
            if memo_task is not None:
                memo_key = (session_uuid, access_token)
                task_memo = _user_client_memo.get(memo_task)
                if task_memo is not None:
                    cached = task_memo.get(memo_key)
                    if cached is not None:
                        logger.debug(
                            "[get_user_client] memo hit for task=%s key=(uuid=%s..., tok=%s...)",
                            id(memo_task), session_uuid[:8], access_token[:8] if access_token else None,
                        )
                        return cached

        user_client = create_client(SUPABASE_URL, SUPABASE_ANON_KEY, options=_client_options())
        _inst_record_client_build()  # Count authenticated client builds
        _apply_user_auth_to_client(user_client, access_token)

        # Store in memo if task scope is available (asyncio.current_task() is not None).
        # When called from run.io_bound / asyncio.to_thread,
        # asyncio.current_task() returns None and we correctly fall through to "no memo
        # entry written" — fresh client built each call. Test 8 verifies.
        if memo_task is not None and memo_key is not None:
            task_memo = _user_client_memo.get(memo_task)
            if task_memo is None:
                task_memo = {}
                _user_client_memo[memo_task] = task_memo
            task_memo[memo_key] = user_client

        return user_client
    except Exception as e:
        logger.error(f"[get_user_client] Error building per-user client: {e}")
        return get_client()


# ============================================================================
# AUTHENTICATION
# ============================================================================

def sign_up(email: str, password: str, metadata: Dict = None) -> Dict:
    """Register a new user via a throwaway client.

    Does NOT touch the
    module singleton get_client(). Supabase fires SIGNED_IN under auto-
    confirm mode, which causes the event listener at
    supabase/_sync/client.py:338-346 to mutate the singleton's
    Authorization header -- identical F3 leak vector as sign_in.

    Args:
        email: User's email
        password: User's password
        metadata: Optional user metadata (full_name, affiliation, etc.)

    Returns:
        Dict with 'user' and 'session' on success, or 'error' on failure
    """
    try:
        throwaway = create_client(SUPABASE_URL, SUPABASE_ANON_KEY, options=_client_options())
        options = {'data': metadata} if metadata else {}
        response = throwaway.auth.sign_up({
            'email': email,
            'password': password,
            'options': options if options else None
        })
        if response and response.user:
            # With email confirmation on (production), an address that already
            # has an account gets a stand-in user with no identities and no
            # session, not an error. For the server log only: telling the
            # visitor would say which addresses are registered.
            identities = getattr(response.user, 'identities', None)
            return {
                'success': True,
                'user': _user_to_dict(response.user),
                'session': _session_to_dict(response.session) if response.session else None,
                'already_registered': identities is not None and len(identities) == 0,
            }
        return {'error': 'Registration failed - no user returned'}
    except AuthApiError as e:
        return {'error': str(e)}
    except Exception as e:
        return {'error': f'Registration error: {str(e)}'}


def sign_in(email: str, password: str) -> Dict:
    """Sign in an existing user via a throwaway client.

    Does NOT touch the module singleton
    get_client(). The supabase event listener at
    supabase/_sync/client.py:338-346 mutates the singleton's
    Authorization header on SIGNED_IN -- using the singleton here would
    leave it authenticated as this user for subsequent unrelated
    callers, a cross-user leak path that survives even after
    the prior singleton client cache is deleted.
    """
    try:
        throwaway = create_client(SUPABASE_URL, SUPABASE_ANON_KEY, options=_client_options())
        response = throwaway.auth.sign_in_with_password({
            'email': email,
            'password': password
        })
        if response.user:
            return {
                'success': True,
                'user': _user_to_dict(response.user),
                'session': _session_to_dict(response.session)
            }
        return {'error': 'Login failed'}
    except AuthApiError as e:
        return {
            'error': str(e),
            'error_code': getattr(e, 'code', ''),
            'status_code': getattr(e, 'status', ''),
        }
    except Exception as e:
        return {'error': f'Login error: {str(e)}'}


def sign_out(access_token: Optional[str] = None) -> Dict:
    """Revoke the user's session server-side via admin-scoped global logout.

    We
    cannot rely on get_client() being authenticated -- it is
    provably anonymous-only. We build a throwaway client and invoke
    the admin namespace's scoped logout directly, supplying the
    user's JWT and the "global" scope. This bypasses GoTrue's
    high-level sign_out() entirely (see body comment for the
    gotrue_client.py:789-793 rationale).
    Token is passed as a parameter so clear_auth can revoke BEFORE
    popping auth_session from storage (atomic local cleanup).
    """
    if access_token is None:
        # Fall back to reading from storage (covers callers other than
        # clear_auth, though there are none in production today).
        from web.safe_storage import safe_user_get
        auth_session = safe_user_get('auth_session') or {}
        access_token = auth_session.get('access_token')
    if not access_token:
        return {'success': True, 'note': 'no active session to revoke'}
    try:
        throwaway = create_client(SUPABASE_URL, SUPABASE_ANON_KEY, options=_client_options())
        # Do NOT call the high-level auth-namespace logout
        # on the throwaway. GoTrue's high-level sign_out() reads
        # self.get_session() first (gotrue_client.py:789-793) and only
        # invokes admin.sign_out when a LOCAL session exists. Since
        # this codebase forbids the GoTrue session-setting helper, the
        # throwaway never has a local session -- so the high-level path
        # degenerates to a no-op on the network side. The admin namespace
        # (gotrue_admin_api.py:69-79) exposes the raw
        # POST /auth/v1/logout?scope=global call which carries the
        # JWT directly -- that IS the actual revocation we need.
        throwaway.auth.admin.sign_out(access_token, "global")
        return {'success': True}
    except Exception as e:
        return {'error': f'Logout error: {str(e)}'}


def request_password_reset(email: str) -> Dict:
    """Send a Supabase password-recovery email via a throwaway client.

    Deliberately
    does NOT pass ``options={'redirect_to': ...}``. Supabase silently
    downgrades any ``redirect_to`` target that is not in the project's
    Redirect URLs allowlist to the Site URL (confirmed via the
    dashboard read-back -- only ``/auth/callback`` variants are allowlisted,
    NOT ``/reset-password``). Omitting ``redirect_to`` altogether makes the
    recovery link land on the bare Site URL root, which is exactly what
    ``web/main.py``'s ``/`` route (``dashboard_page``) is now built to
    intercept via its ``#access_token=...&type=recovery`` fragment handler.

    This mirrors the desktop app's ``request_password_reset`` in
    ``supabase_corrections_client.py`` (also no ``redirect_to``) so the
    web- and desktop-originated recovery emails land on the exact same
    tested consumer path -- ONE recovery code path, not two.

    Args:
        email: The account email to send the recovery link to.

    Returns:
        Dict with 'success': True on success, or 'error': message on failure.
    """
    try:
        throwaway = create_client(SUPABASE_URL, SUPABASE_ANON_KEY, options=_client_options())
        throwaway.auth.reset_password_for_email(email)
        return {'success': True}
    except AuthApiError as e:
        return {'error': str(e)}
    except Exception as e:
        return {'error': f'Failed to send reset email: {str(e)}'}


def resend_confirmation_email(email: str) -> Dict:
    """Ask Supabase to send the sign-up confirmation mail again (throwaway client).

    The caller shows the same neutral message whatever this returns, so the
    button cannot be used to learn which addresses are registered.
    """
    try:
        throwaway = create_client(SUPABASE_URL, SUPABASE_ANON_KEY, options=_client_options())
        throwaway.auth.resend({'type': 'signup', 'email': email})
        return {'success': True}
    except AuthApiError as e:
        return {'error': str(e), 'error_code': getattr(e, 'code', '')}
    except Exception as e:
        return {'error': f'Failed to resend confirmation email: {str(e)}'}


def change_password(new_password: str, access_token: Optional[str] = None) -> Dict:
    """Change current user's password without GoTrue's local-session requirement.

    ``access_token``: pass the caller's user-scope JWT explicitly when this
    function is invoked OFF the NiceGUI event-loop thread (e.g. via
    ``run.io_bound``). There is a pitfall here:
    ``nicegui.storage.Storage.user`` reads ``request_contextvar``, and
    ``run.io_bound`` -> ``loop.run_in_executor`` does NOT propagate
    contextvars into the worker thread, so the ``safe_user_get`` fallback
    below silently degrades to ``{}`` (a documented, expected degradation --
    see web/safe_storage.py's own "inside a run.io_bound worker thread"
    note) and this function returned ``{'error': 'Not logged in'}`` on EVERY
    attempt. The caller must therefore read ``auth_session`` on the event
    loop and hand the token in. Left defaulting to None so the pre-existing
    synchronous caller (web/pages/profile.py, which calls this directly on
    the event-loop thread where the UI context IS available) keeps working
    byte-for-byte unchanged.

    Direct PUT to /auth/v1/user with explicit headers:
    the GoTrue base client (gotrue_base_api.py:54-58) merges instance
    headers (apikey + Content-Type) with per-call headers (Authorization).
    When we bypass GoTrue entirely we lose that merge, so we must supply
    all four explicitly. The 4-header tetrad below matches what GoTrue's
    own client sends when update_user runs normally -- without `apikey`,
    Supabase's gateway rejects the request and change_password would
    always return an error in production.

    Replaces the old `client.auth.update_user({'password': ...})` call at
    profile.py:149-150 -- GoTrue's update_user requires a LOCAL session
    (gotrue_client.py:690 via get_session()), which we explicitly avoid
    creating to honor the no-local-session rule. Header mutation alone cannot satisfy
    update_user's contract; bypass GoTrue entirely.
    """
    import httpx
    if not access_token:
        # No token handed in -> we must be on the event-loop thread (the
        # profile.py path). Reading storage from a worker thread yields {}
        # here, which is exactly the BLOCKER described in the docstring.
        from web.safe_storage import safe_user_get
        auth_session = safe_user_get('auth_session') or {}
        access_token = auth_session.get('access_token')
    if not access_token:
        return {'error': 'Not logged in'}
    url = f"{SUPABASE_URL}/auth/v1/user"
    headers = {
        'apikey': SUPABASE_ANON_KEY,                # project-scope API key
        'Authorization': f'Bearer {access_token}',  # user-scope JWT
        'Content-Type': 'application/json',         # request body type
        'Accept': 'application/json',               # explicit response type
    }
    try:
        resp = httpx.put(
            url, headers=headers,
            json={'password': new_password},        # JSON body
            timeout=30.0,
        )
        if resp.status_code == 200:
            return {'success': True, 'user': resp.json()}
        # Surface server error message when available
        try:
            return {'error': resp.json().get('msg') or resp.text}
        except Exception:
            return {'error': resp.text}
    except Exception as e:
        return {'error': str(e)}


def get_current_user() -> Optional[Dict]:
    """Get the currently authenticated user."""
    try:
        # Uses get_client(): GoTrue auth-API inspection of the
        # anonymous singleton (NOT a table read). Migrating to get_user_client
        # would build a fresh Client just to read its auth state -- wasteful
        # and pointless. Singleton stays anonymous-only by design.
        client = get_client()
        response = client.auth.get_user()
        if response and response.user:
            return _user_to_dict(response.user)
        return None
    except Exception:
        return None  # Operation failed; use fallback value


def get_session() -> Optional[Dict]:
    """Get the current session."""
    try:
        # Uses get_client(): same rationale as get_current_user above
        # -- auth-API inspection of the singleton, not a table read.
        client = get_client()
        session = client.auth.get_session()
        if session:
            return _session_to_dict(session)
        return None
    except Exception:
        return None  # Operation failed; use fallback value


def get_oauth_url(provider: str = 'google', redirect_to: str = None) -> Dict:
    """Get OAuth URL for social login via a throwaway client
    AND persist the PKCE code verifier per NiceGUI session.

    Does NOT touch the
    module singleton get_client(). While sign_in_with_oauth in practice
    returns a URL without firing SIGNED_IN, the static AST scanner
    installed for this module categorically bans sign_in_with_oauth on
    the singleton -- refactoring to a throwaway here aligns
    implementation with the scanner's declared invariant.

    PKCE code verifier persistence.
    sign_in_with_oauth generates the verifier and stashes it in the
    throwaway's in-memory storage at `{storage_key}-code-verifier`
    (gotrue_client.py:_get_url_for_provider, "PKCE storage stash").
    The throwaway is GC'd when this function returns -- without
    explicit persistence the verifier is LOST and the subsequent
    exchange_code_for_session() call cannot recover it. We extract
    it from the throwaway's storage and re-persist via safe_user_set
    so exchange_code_for_session can read it back and pass it
    explicitly as the `code_verifier` parameter.

    Args:
        provider: OAuth provider ('google', 'github', etc.)
        redirect_to: URL to redirect after auth

    Returns:
        Dict with 'url' on success, or 'error' on failure
    """
    try:
        from web.safe_storage import safe_user_set
        # The dict-options form raises AttributeError
        # at runtime (create_client expects Optional[SyncClientOptions],
        # not dict -- see supabase/_sync/client.py:108). The default
        # flow_type in SyncClientOptions is already 'pkce' (verified
        # via `python -c "from supabase.lib.client_options import
        # SyncClientOptions; print(SyncClientOptions().flow_type)"` ->
        # 'pkce'), so the bare 2-arg form is equivalent AND simpler.
        throwaway = create_client(SUPABASE_URL, SUPABASE_ANON_KEY, options=_client_options())
        options_dict = {}
        if redirect_to:
            options_dict['redirect_to'] = redirect_to
        response = throwaway.auth.sign_in_with_oauth({
            'provider': provider,
            'options': options_dict,
        })
        if response and response.url:
            # Extract the PKCE verifier from
            # the throwaway's storage and persist it per-session.
            # GoTrue stores it at `{storage_key}-code-verifier`; the
            # default storage_key is supabase_auth.constants.STORAGE_KEY
            # ("supabase.auth.token"). Read via the private storage
            # accessor on the auth client -- this is the stable
            # contract verified at gotrue_client.py:1063-1078 (set)
            # and gotrue_client.py:exchange_code_for_session (get).
            try:
                storage = throwaway.auth._storage
                storage_key = throwaway.auth._storage_key
                verifier = storage.get_item(f"{storage_key}-code-verifier")
                if verifier:
                    safe_user_set('oauth_code_verifier', verifier)
                else:
                    logger.warning(
                        "get_oauth_url: PKCE verifier missing from throwaway storage "
                        "(key=%s-code-verifier) -- OAuth callback will fail with "
                        "'Code verifier and code challenge do not match'",
                        storage_key,
                    )
            except Exception as e:
                logger.warning(
                    "get_oauth_url: PKCE verifier extraction failed: %s "
                    "-- OAuth callback may fail", e,
                )
            return {'success': True, 'url': response.url}
        return {'error': 'Failed to generate OAuth URL'}
    except Exception as e:
        return {'error': f'OAuth error: {str(e)}'}


def set_session_from_url(access_token: str, refresh_token: str) -> Dict:
    """Set session from OAuth callback tokens via throwaway client.

    Legitimate bootstrap use of set_session -- this is
    the ONLY place `set_session` is allowed by the static AST
    scanner (Class A allowlist: enclosing function name must match
    `set_session_from_url`). Throwaway prevents the singleton-leak path
    described in sign_in.

    Args:
        access_token: The access token from URL
        refresh_token: The refresh token from URL

    Returns:
        Dict with 'user' and 'session' on success, or 'error' on failure
    """
    try:
        throwaway = create_client(SUPABASE_URL, SUPABASE_ANON_KEY, options=_client_options())
        response = throwaway.auth.set_session(access_token, refresh_token)
        if response and response.user:
            return {
                'success': True,
                'user': _user_to_dict(response.user),
                'session': _session_to_dict(response.session)
            }
        return {'error': 'Failed to set session'}
    except Exception as e:
        return {'error': f'Session error: {str(e)}'}


def exchange_code_for_session(code: str) -> Dict:
    """Exchange OAuth code for session via throwaway client with
    explicit PKCE code verifier round-trip.

    PKCE bootstrap -- this is the ONLY function
    allowed to call `auth.exchange_code_for_session` per the
    static AST scanner (Class A allowlist: enclosing function name
    must match `exchange_code_for_session`).

    The code_verifier is read from
    `safe_user_get('oauth_code_verifier')` (set by get_oauth_url
    Step 1.6 above) and passed explicitly as the `code_verifier`
    parameter to GoTrue's exchange_code_for_session. The verifier
    cannot be retrieved from the throwaway's own in-memory storage
    because that storage is fresh on every throwaway construction --
    the verifier set by the EARLIER throwaway in get_oauth_url is
    gone. We pop after read so the verifier isn't reusable across
    OAuth attempts (defense in depth -- verifier should be one-shot).

    Args:
        code: The authorization code from URL query parameter

    Returns:
        Dict with 'user' and 'session' on success, or 'error' on failure
    """
    try:
        from web.safe_storage import safe_user_pop
        # Pop the PKCE verifier persisted by get_oauth_url (Step 1.6).
        # Pop (not get) so one verifier serves one OAuth round-trip.
        code_verifier = safe_user_pop('oauth_code_verifier', None)
        if not code_verifier:
            # No verifier in storage -- either the user came directly to
            # the callback without going through get_oauth_url, or the
            # NiceGUI session was pruned between the URL request and the
            # callback. The exchange will fail; surface a clearer error
            # than GoTrue's "Code verifier and code challenge do not match".
            logger.warning(
                "exchange_code_for_session: no PKCE code_verifier in storage -- "
                "OAuth round-trip lost the verifier (session prune or direct callback)"
            )
            return {'error': 'OAuth verifier missing -- please retry login'}
        # The dict-options form raises AttributeError
        # at runtime; default flow_type in SyncClientOptions is already
        # 'pkce'. Bare 2-arg form is equivalent and simpler.
        throwaway = create_client(SUPABASE_URL, SUPABASE_ANON_KEY, options=_client_options())
        response = throwaway.auth.exchange_code_for_session({
            'auth_code': code,
            'code_verifier': code_verifier,  # H1: explicit verifier round-trip
        })
        if response and response.user:
            return {
                'success': True,
                'user': _user_to_dict(response.user),
                'session': _session_to_dict(response.session)
            }
        return {'error': 'Failed to exchange code for session'}
    except Exception as e:
        return {'error': f'Code exchange error: {str(e)}'}


def _user_to_dict(user) -> Dict:
    """Convert Supabase user object to dictionary."""
    return {
        'id': str(user.id),
        'email': user.email,
        'created_at': user.created_at,
        'updated_at': user.updated_at,
        'user_metadata': user.user_metadata or {}
    }


def _session_to_dict(session) -> Dict:
    """Convert Supabase session object to dictionary."""
    if not session:
        return None
    return {
        'access_token': session.access_token,
        'refresh_token': session.refresh_token,
        'expires_at': session.expires_at,
        'token_type': session.token_type
    }


# ============================================================================
# PROFILE OPERATIONS
# ============================================================================

def get_profile(user_id: str) -> Optional[Dict]:
    """Get a user's profile."""
    try:
        # Uses get_client(): TO public fields only. MUST migrate to
        # get_user_client if private fields (e.g., email, settings) are ever added
        # to this SELECT. Today the profiles SELECT is `TO public USING (true)`;
        # the anon singleton returns rows correctly. Migrating would build a fresh
        # authenticated Client (refresh check + header mutation) on every authenticated
        # profile read for zero correctness gain. get_profile is called from
        # page-render fast paths (/me, /lists, /admin badge).
        # See PLAN 92.1-01 reader_disposition_table.
        client = get_client()
        response = client.table('profiles').select('*').eq('id', user_id).single().execute()
        return response.data
    except Exception:
        return None  # Operation failed; use fallback value


def get_user_corrections_count(user_id: str) -> int:
    """Get count of approved corrections for a user."""
    try:
        # Uses get_client(): TO public fields only (query is approved-only,
        # TO public branch suffices). MUST migrate to get_user_client if extended to
        # count non-approved-self or any other user-private filter. Current query is
        # `.eq('status', 'approved')` -- the corrections `TO public USING (status='approved')`
        # RLS branch handles anon and authenticated identically. Anon already returns the
        # correct count.
        client = get_client()
        response = client.table('corrections').select('id', count='exact').eq('author_id', user_id).eq('status', 'approved').execute()
        return response.count if response.count is not None else 0
    except Exception:
        return 0  # Operation failed; use fallback value


def update_profile(user_id: str, data: Dict, *, client=None) -> Dict:
    """Update a user's profile.

    `client` (keyword-only, default None = unchanged behaviour): see
    `get_corrections`. The profiles UPDATE policy is `auth.uid() = id`, so an
    anonymous client (any off-loop call without one) updates 0 rows and this
    returns 'Update failed'.
    """
    try:
        if client is None:
            client = get_user_client()
        response = client.table('profiles').update(data).eq('id', user_id).execute()
        if response.data:
            return {'success': True, 'profile': response.data[0]}
        return {'error': 'Update failed'}
    except Exception as e:
        return {'error': str(e)}


# ============================================================================
# LISTS OPERATIONS
# ============================================================================

def get_list_item_counts(*, client=None) -> Dict[int, int]:
    """Batched item-count lookup for the authenticated caller's lists.

    Replaces the per-list
    `_get_list_item_count` fanout with ONE RPC call. The RPC
    `get_list_item_counts_for_user()` is `security invoker` so the
    caller's auth.uid() applies to the inner user_lists RLS policy.
    Zero-arg signature — identity derived from JWT inside the function
    (eliminates the `p_user_id` anti-pattern).

    Returns:
        Dict[int, int] mapping list_id to item_count. Lists with zero
        items are absent from the result; callers should default to 0
        via `counts.get(list_id, 0)`. Empty dict means "no rows" (a
        valid batched result for a user with no items) — NOT an error
        indicator.

    Raises:
        Exception: re-raises any non-JWT-expired error so the caller's
            `counts=None` fallback path is reachable.
            The previous design swallowed all errors to `{}` which broke
            the fallback semantics — `counts={}` reads as "0 items for
            every list" instead of "per-list legacy fetch needed."

    `client` (keyword-only, default None = unchanged behaviour): a client built
    on the loop, for a call from a worker (``web/lists_reads.py``). With one, an
    expired JWT is raised, not retried: the retry would rebuild the client from
    storage a worker cannot read, and run anonymously.
    """
    passed = client

    def _execute() -> Dict[int, int]:
        response = (passed or get_user_client()).rpc('get_list_item_counts_for_user', {}).execute()
        rows = response.data or []
        counts: Dict[int, int] = {}
        for row in rows:
            if 'list_id' not in row:
                continue
            counts[int(row['list_id'])] = int(row.get('item_count') or 0)
        return counts

    try:
        return _execute()
    except Exception as e:
        if _is_jwt_expired(e) and passed is None:
            logger.warning("JWT expired in get_list_item_counts, refreshing session and retrying")
            if _refresh_user_session():
                return _execute()
        logger.error("Error getting list item counts: %s", e)
        raise


def get_user_lists(user_id: str, include_deleted: bool = False, *, client=None,
                   strict: bool = False) -> List[Dict]:
    """Get all lists for a user.

    Args:
        user_id: The user's UUID
        include_deleted: If True, include soft-deleted lists (for trash view)
        client: (keyword-only, default None = unchanged behaviour)
            see `get_corrections`. Anon reads 0 rows here, so an off-loop call
            without one tells a signed-in user they have no lists.
        strict: (keyword-only, default False = unchanged behaviour) raise the
            error instead of answering [] -- for a caller that must tell a failed
            read from "no lists" (``web/lists_reads.py``). An expired JWT is
            raised too, not retried with a client rebuilt from storage.
    """
    try:
        # user_lists SELECT RLS is `TO authenticated`;
        # anon singleton returns 0 rows.
        client = client or get_user_client()
        query = client.table('user_lists').select('*').eq('user_id', user_id)
        if not include_deleted:
            query = query.is_('deleted_at', 'null')
        _t = time.perf_counter()
        response = query.order('created_at').execute()
        _inst_record_query((time.perf_counter() - _t) * 1000.0)
        return response.data or []
    except Exception as e:
        # Fallback if deleted_at column doesn't exist yet
        if 'deleted_at' in str(e):
            try:
                # same migration as main path -- fallback when
                # deleted_at column doesn't exist yet.
                client = client or get_user_client()
                response = client.table('user_lists').select('*').eq('user_id', user_id).order('created_at').execute()
                return response.data or []
            except Exception as e2:
                logger.error(f"Error getting lists (fallback): {e2}")
                return []
        if strict:
            raise
        if _is_jwt_expired(e):
            logger.warning("JWT expired in get_user_lists, refreshing session and retrying")
            _refresh_user_session()
            try:
                # No client=: a passed one still carries the expired token.
                return get_user_lists(user_id=user_id, include_deleted=include_deleted)
            except Exception as e2:
                logger.error(f"Error getting lists (retry): {e2}")
                return []
        logger.error(f"Error getting lists: {e}")
        return []


def get_deleted_lists(user_id: str, *, client=None, strict: bool = False) -> List[Dict]:
    """Get soft-deleted lists for a user (trash view). `client`, `strict`: see `get_user_lists`."""
    try:
        # same RLS policy as user_lists; trash view broken when anon.
        client = client or get_user_client()
        response = client.table('user_lists').select('*').eq('user_id', user_id).not_.is_('deleted_at', 'null').order('deleted_at', desc=True).execute()
        return response.data or []
    except Exception as e:
        # Return empty if deleted_at column doesn't exist yet
        if 'deleted_at' in str(e):
            return []  # No trash feature until migration is run
        if strict:
            raise
        logger.error(f"Error getting deleted lists: {e}")
        return []


def create_list(user_id: str, name: str, name_en: str = None, color: str = '#FFD700',
                project_id: int = None, is_default: bool = False, *, client=None) -> Dict:
    """Create a new list.

    `client` (keyword-only, default None = unchanged behaviour): see
    `add_recent_item`. The list, project, correction and comment writers below
    all take it, because UserListsManager, the comment dialog and the browse
    correction editor now run them in a worker thread, where `get_user_client()`
    would hand back the anonymous client and RLS would refuse the row silently.
    """
    try:
        if client is None:
            client = get_user_client()
        data = {
            'user_id': user_id,
            'name': name,
            'name_en': name_en or name,
            'color': color,
            'is_default': is_default,
            'is_system': False
        }
        if project_id:
            data['project_id'] = project_id

        response = client.table('user_lists').insert(data).execute()
        if response.data:
            return {'success': True, 'list': response.data[0]}
        return {'error': 'Failed to create list'}
    except Exception as e:
        return {'error': str(e)}


def update_list(list_id: int, data: Dict, *, client=None) -> Dict:
    """Update a list. `client`: see `create_list`."""
    try:
        if client is None:
            client = get_user_client()
        response = client.table('user_lists').update(data).eq('id', list_id).execute()
        if response.data:
            return {'success': True, 'list': response.data[0]}
        return {'error': 'Update failed'}
    except Exception as e:
        return {'error': str(e)}


def delete_list(list_id: int, permanent: bool = False, *, client=None) -> Dict:
    """Soft-delete a list (move to trash).

    Args:
        list_id: The list ID
        permanent: If True, permanently delete (no recovery). Default is soft delete.
        client: see `create_list`.

    Returns ``{'success': True}`` only when a row was changed; 0 rows (the list
    is already gone, or RLS filtered it) is ``{'error': ..., 'no_rows': True}``.
    """
    try:
        if client is None:
            client = get_user_client()
        if permanent:
            # Permanent delete - also deletes items via CASCADE
            response = client.table('user_lists').delete().eq('id', list_id).execute()
        else:
            # Soft delete - set deleted_at timestamp
            from datetime import datetime, timezone
            try:
                response = client.table('user_lists').update({
                    'deleted_at': datetime.now(timezone.utc).isoformat()
                }).eq('id', list_id).execute()
            except Exception as soft_err:
                # Fallback to hard delete if deleted_at column doesn't exist
                if 'deleted_at' in str(soft_err):
                    response = client.table('user_lists').delete().eq('id', list_id).execute()
                else:
                    raise soft_err
        if response.data:
            return {'success': True}
        return {'error': 'Nothing was deleted', 'no_rows': True}
    except Exception as e:
        return {'error': str(e)}


def restore_list(list_id: int, *, client=None) -> Dict:
    """Restore a soft-deleted list from trash. `client`: see `create_list`."""
    try:
        if client is None:
            client = get_user_client()
        response = client.table('user_lists').update({
            'deleted_at': None
        }).eq('id', list_id).execute()
        if response.data:
            return {'success': True, 'list': response.data[0]}
        return {'error': 'Restore failed'}
    except Exception as e:
        # If deleted_at column doesn't exist, trash feature is not available
        if 'deleted_at' in str(e):
            return {'error': 'Trash feature not available - run migration first'}
        return {'error': str(e)}


def empty_trash(user_id: str, *, client=None) -> Dict:
    """Permanently delete all soft-deleted lists for a user.

    Reads the trash itself rather than through ``get_deleted_lists``, which
    turns a read error into ``[]``: a failed read must not look like an empty
    trash. ``deleted_count`` counts only the rows really deleted; if any
    listed row was not deleted (RLS, or already gone) the result is an error
    that still carries the count. `client`: see `create_list`.
    """
    try:
        if client is None:
            client = get_user_client()
        listed = client.table('user_lists').select('id').eq('user_id', user_id).not_.is_(
            'deleted_at', 'null').execute().data or []
        deleted = 0
        for lst in listed:
            response = client.table('user_lists').delete().eq('id', lst['id']).execute()
            if response.data:
                deleted += 1
        if deleted < len(listed):
            return {'error': 'Some lists were not deleted', 'deleted_count': deleted}
        return {'success': True, 'deleted_count': deleted}
    except Exception as e:
        return {'error': str(e)}


# ============================================================================
# LIST ITEMS OPERATIONS
# ============================================================================

def get_list_item_sys_ids(list_id: int, *, client=None, page_size: int = 1000) -> Optional[set]:
    """Every ``sys_id`` one list holds, read page by page (one response is capped), or None when a
    read failed: the caller must never take a failed read for an empty list (the shelf picker's
    "Add from the shelf" skips what a list holds, and ``list_items`` has no unique key).
    `client`: see `get_list_items`."""
    try:
        if client is None:
            client = get_user_client()
        found: set = set()
        start = 0
        while True:
            response = (client.table('list_items').select('id,sys_id').eq('list_id', list_id)
                        .order('id').range(start, start + page_size - 1).execute())
            rows = response.data or []
            found.update(str(row['sys_id']) for row in rows if row.get('sys_id'))
            if len(rows) < page_size:
                return found
            start += page_size
    except Exception as e:
        logger.error(f"Error reading the manuscripts of list {list_id}: {e}")
        return None


def get_list_items(list_id: int, *, client=None) -> List[Dict]:
    """Get all items in a list.

    `client` (keyword-only, default None = unchanged behaviour): see
    `get_corrections`. `list_items` is `TO authenticated`; anon returns 0 rows,
    so an off-loop call without an explicit client silently shows an empty list.
    """
    try:
        # list_items SELECT RLS is `TO authenticated`; anon returns 0 rows.
        if client is None:
            client = get_user_client()
        _t = time.perf_counter()
        response = client.table('list_items').select('*').eq('list_id', list_id).order('added_at', desc=True).execute()
        _inst_record_query((time.perf_counter() - _t) * 1000.0)
        return response.data or []
    except Exception as e:
        logger.error(f"Error getting list items: {e}")
        return []


def get_items_for_lists(list_ids, *, client, page_size: int = 1000) -> Dict[int, List[Dict]]:
    """The items of several lists in one paged read: ``{list_id: [rows]}``, every id asked
    for present (``[]`` for an empty list), rows newest first as in `get_list_items`.

    RAISES on any failure, so no caller can take a failed read for empty lists.
    The pages ask ``list_id IN (...)`` ordered by (added_at, id), so the number of
    round trips follows the number of rows (one per ``page_size``), not the
    number of lists: the "Add from List" dialogs and the /lists page used one
    `get_list_items` per list. `client` is required: ``list_items`` is
    ``TO authenticated`` and the caller runs in a worker (``web/lists_reads.py``).
    """
    ids = list(dict.fromkeys(int(i) for i in list_ids))
    found: Dict[int, List[Dict]] = {i: [] for i in ids}
    if not ids:
        return found
    start = 0
    while True:
        _t = time.perf_counter()
        response = (client.table('list_items').select('*').in_('list_id', ids)
                    .order('added_at', desc=True).order('id', desc=True)
                    .range(start, start + page_size - 1).execute())
        _inst_record_query((time.perf_counter() - _t) * 1000.0)
        rows = response.data or []
        for row in rows:
            found.setdefault(int(row['list_id']), []).append(row)
        if len(rows) < page_size:
            return found
        start += page_size


def add_list_item(list_id: int, sys_id: str, shelfmark: str = None, title: str = None,
                  fl_id: str = None, note: str = '', tags: List[str] = None, *, client=None) -> Dict:
    """Add an item to a list. `client`: see `create_list`."""
    try:
        if client is None:
            client = get_user_client()
        data = {
            'list_id': list_id,
            'sys_id': sys_id,
            'shelfmark': shelfmark,
            'title': title,
            'fl_id': fl_id,
            'note': note or '',
            'tags': tags or []
        }
        response = client.table('list_items').insert(data).execute()
        if response.data:
            return {'success': True, 'item': response.data[0]}
        return {'error': 'Failed to add item'}
    except Exception as e:
        return {'error': str(e)}


def add_list_items(list_id: int, rows: List[Dict], *, client=None) -> Dict:
    """Add several items to one list in ONE insert (the search page's bulk add).

    ``rows``: one dict per item with ``sys_id`` and, optionally, ``shelfmark``,
    ``title``, ``fl_id``, ``note`` and ``tags`` -- the same seven columns
    ``add_list_item`` writes (``page`` stays NULL). PostgREST runs the batch as
    one statement, so it is all or nothing: ``{'success': True, 'added': n}``
    or ``{'error': ...}``. RLS is checked per row and ``list_items`` has no
    UNIQUE constraint, so a batch is never partly refused. An empty batch adds
    0 without a round trip. `client`: see `create_list`.
    """
    try:
        data = [{
            'list_id': list_id,
            'sys_id': row.get('sys_id'),
            'shelfmark': row.get('shelfmark'),
            'title': row.get('title'),
            'fl_id': row.get('fl_id'),
            'note': row.get('note') or '',
            'tags': row.get('tags') or [],
        } for row in rows]
        if not data:
            return {'success': True, 'added': 0}
        if client is None:
            client = get_user_client()
        response = client.table('list_items').insert(data).execute()
        if response.data:
            return {'success': True, 'added': len(response.data)}
        return {'error': 'Failed to add items'}
    except Exception as e:
        return {'error': str(e)}


def update_list_item(item_id: int, data: Dict, *, client=None) -> Dict:
    """Update a list item. `client`: see `create_list`."""
    try:
        if client is None:
            client = get_user_client()
        response = client.table('list_items').update(data).eq('id', item_id).execute()
        if response.data:
            return {'success': True, 'item': response.data[0]}
        return {'error': 'Update failed'}
    except Exception as e:
        return {'error': str(e)}


def delete_list_item(item_id: int, *, client=None) -> Dict:
    """Delete a list item; 0 deleted rows is ``{'error': ..., 'no_rows': True}``, never success.

    `client`: see `create_list`.
    """
    try:
        if client is None:
            client = get_user_client()
        response = client.table('list_items').delete().eq('id', item_id).execute()
        if response.data:
            return {'success': True}
        return {'error': 'Nothing was deleted', 'no_rows': True}
    except Exception as e:
        return {'error': str(e)}


# ============================================================================
# RECENT ITEMS OPERATIONS
# ============================================================================

def get_recent_items(user_id: str, limit: int = 50, *, client=None) -> List[Dict]:
    """Get recent items for a user.

    `client` (keyword-only, default None = unchanged behaviour): see
    `get_corrections`. `recent_items` is `TO authenticated` and user-scoped, so
    the anonymous degradation in a worker thread returns ZERO rows -- an empty
    "Recently viewed" for a logged-in user. Pass a client built on the loop.
    """
    try:
        # recent_items is user-scoped `TO authenticated`.
        if client is None:
            client = get_user_client()
        _t = time.perf_counter()
        response = client.table('recent_items').select('*').eq('user_id', user_id).order('viewed_at', desc=True).limit(limit).execute()
        _inst_record_query((time.perf_counter() - _t) * 1000.0)
        return response.data or []
    except Exception as e:
        logger.error(f"Error getting recent items: {e}")
        return []


def add_recent_item(user_id: str, sys_id: str, shelfmark: str = None,
                    title: str = None, fl_id: str = None, *, client=None) -> Dict:
    """Add an item to recent history.

    `client` (keyword-only, default None = unchanged behaviour): see
    `get_recent_items`. Off the loop without one, every statement runs
    anonymously: the insert is refused and the deletes change nothing.
    """
    try:
        if client is None:
            client = get_user_client()

        # Remove existing entry for this sys_id (to move it to top)
        client.table('recent_items').delete().eq('user_id', user_id).eq('sys_id', sys_id).execute()

        # Add new entry
        data = {
            'user_id': user_id,
            'sys_id': sys_id,
            'shelfmark': shelfmark,
            'title': title,
            'fl_id': fl_id
        }
        response = client.table('recent_items').insert(data).execute()

        # Cleanup: keep only last 50 items
        all_recent = client.table('recent_items').select('id').eq('user_id', user_id).order('viewed_at', desc=True).execute()
        if all_recent.data and len(all_recent.data) > 50:
            ids_to_delete = [item['id'] for item in all_recent.data[50:]]
            if ids_to_delete:
                client.table('recent_items').delete().in_('id', ids_to_delete).execute()

        return {'success': True}
    except Exception as e:
        return {'error': str(e)}


# ============================================================================
# PROJECTS OPERATIONS
# ============================================================================

def get_projects(user_id: str, *, client=None, strict: bool = False) -> List[Dict]:
    """Get all projects for a user.

    `client` (keyword-only, default None = unchanged behaviour): see
    `get_user_lists`. The JWT-expiry retry below deliberately builds a fresh
    client: a passed one still carries the expired token. In a `run.io_bound`
    worker the refresh cannot read the visitor's session, so the retry reads as
    anonymous and returns [] (the WARNING below still names the expiry); the
    loop-side `get_user_client()` refreshes a token near expiry before handing
    the client over, which keeps that window small. `strict`: see `get_user_lists`.
    """
    try:
        # projects SELECT RLS is `TO authenticated`; projects panel
        # was empty for logged-in users before this migration (same bug class as user_lists).
        if client is None:
            client = get_user_client()
        _t = time.perf_counter()
        response = client.table('projects').select('*').eq('user_id', user_id).order('created_at').execute()
        _inst_record_query((time.perf_counter() - _t) * 1000.0)
        return response.data or []
    except Exception as e:
        if strict:
            raise
        if _is_jwt_expired(e):
            logger.warning("JWT expired in get_projects, refreshing session and retrying")
            _refresh_user_session()
            try:
                # retry path -- after _refresh_user_session rotates
                # tokens, get_user_client reads the fresh tokens from safe_storage.
                client = get_user_client()
                return client.table('projects').select('*').eq('user_id', user_id).order('created_at').execute().data or []
            except Exception as e2:
                logger.error(f"Error getting projects (retry): {e2}")
                return []
        logger.error(f"Error getting projects: {e}")
        return []


def create_project(user_id: str, name: str, color: str = '#4CAF50', *, client=None) -> Dict:
    """Create a new project. `client`: see `create_list`."""
    try:
        if client is None:
            client = get_user_client()
        data = {
            'user_id': user_id,
            'name': name,
            'color': color
        }
        response = client.table('projects').insert(data).execute()
        if response.data:
            return {'success': True, 'project': response.data[0]}
        return {'error': 'Failed to create project'}
    except Exception as e:
        return {'error': str(e)}


def update_project(project_id: int, data: Dict, *, client=None) -> Dict:
    """Update a project. `client`: see `create_list`."""
    try:
        if client is None:
            client = get_user_client()
        response = client.table('projects').update(data).eq('id', project_id).execute()
        if response.data:
            return {'success': True, 'project': response.data[0]}
        return {'error': 'Update failed'}
    except Exception as e:
        return {'error': str(e)}


def delete_project(project_id: int, *, client=None) -> Dict:
    """Delete a project; 0 deleted rows (already gone, or RLS) is ``{'error': ..., 'no_rows': True}``.

    `client`: see `create_list`.
    """
    try:
        if client is None:
            client = get_user_client()
        response = client.table('projects').delete().eq('id', project_id).execute()
        if response.data:
            return {'success': True}
        return {'error': 'Nothing was deleted', 'no_rows': True}
    except Exception as e:
        return {'error': str(e)}


# ============================================================================
# CORRECTIONS OPERATIONS
# ============================================================================

def get_corrections(sys_id: str = None, author_id: str = None, status: str = None, ie_id: str = None,
                    *, client=None) -> List[Dict]:
    """Get corrections with optional filters, including author profile data.

    `client` (keyword-only, default None = unchanged behaviour): an
    already-built Supabase client for the caller to supply. Required to run this
    reader OFF the NiceGUI event loop: `run.io_bound` dispatches through
    `loop.run_in_executor`, which does NOT propagate contextvars, so
    `get_user_client()` called inside a worker thread finds no UI context, and
    `safe_user_get('auth_session')` deliberately degrades to anonymous (see
    web/safe_storage.py). Since corrections RLS is dual (`TO public` approved +
    `TO authenticated` own-any-status), that degradation would silently drop the
    user's own PENDING corrections. Build the client on the event loop and pass
    it in instead.
    """
    try:
        # corrections has dual RLS (`TO public` for approved AND
        # `TO authenticated` for own-any-status). Anon path missed user's own pending. When not
        # logged in, get_user_client falls back to anon singleton (`TO public` still works).
        if client is None:
            client = get_user_client()
        # Fetch corrections (profile data is fetched separately below)
        query = client.table('corrections').select('*')

        if sys_id:
            query = query.eq('sys_id', sys_id)
        if author_id:
            query = query.eq('author_id', author_id)
        if status:
            query = query.eq('status', status)
        if ie_id:
            query = query.or_(f"ie_id.eq.{ie_id},ie_id.is.null")

        response = query.order('created_at', desc=True).execute()
        corrections = response.data or []

        # Fetch profile data for authors
        if corrections:
            user_ids = set(c.get('author_id') for c in corrections if c.get('author_id'))
            if user_ids:
                profiles_response = client.table('profiles').select(
                    'id, full_name, username'
                ).in_('id', list(user_ids)).execute()
                profiles_map = {p['id']: p for p in (profiles_response.data or [])}

                # Merge profile data into corrections
                for c in corrections:
                    aid = c.get('author_id')
                    if aid and aid in profiles_map:
                        c['profiles'] = profiles_map[aid]
                    else:
                        c['profiles'] = {}

        return corrections
    except Exception as e:
        logger.error(f"Error getting corrections: {e}")
        return []


def create_correction(author_id: str, sys_id: str, shelfmark: str, page_number: int,
                      original_text: str, corrected_text: str, notes: str = '',
                      status: str = 'pending', ie_id: str = None, *, client=None) -> Dict:
    """Create a new correction. `client`: see `create_list`."""
    try:
        if client is None:
            client = get_user_client()
        data = {
            'author_id': author_id,
            'sys_id': sys_id,
            'shelfmark': shelfmark,
            'page_number': page_number,
            'original_text': original_text,
            'corrected_text': corrected_text,
            'notes': notes,
            'status': status
        }
        if ie_id:
            data['ie_id'] = ie_id
        response = client.table('corrections').insert(data).execute()
        if response.data:
            return {'success': True, 'correction': response.data[0]}
        return {'error': 'Failed to create correction'}
    except Exception as e:
        return {'error': str(e)}


def update_correction(correction_id: int, data: Dict, *, client=None) -> Dict:
    """Update a correction. `client`: see `create_list`."""
    try:
        if client is None:
            client = get_user_client()
        response = client.table('corrections').update(data).eq('id', correction_id).execute()
        if response.data:
            return {'success': True, 'correction': response.data[0]}
        return {'error': 'Update failed'}
    except Exception as e:
        return {'error': str(e)}


def update_comment(comment_id: int, content: str) -> Dict:
    """Update a comment's text as the logged-in user.

    Uses ``get_user_client()``, so call it ON the event loop (it reads the
    user's tokens from storage; in a worker thread it silently degrades to the
    anonymous client). 0 changed rows -- RLS rejected the edit -- is reported as
    ``{'error': ..., 'no_rows': True}``, never as success.
    """
    try:
        client = get_user_client()
        response = client.table('comments').update({'content': content}).eq('id', comment_id).execute()
        if response.data:
            return {'success': True, 'comment': response.data[0]}
        return {'error': 'Update failed', 'no_rows': True}
    except Exception as e:
        return {'error': str(e)}


# ============================================================================
# COMMENTS OPERATIONS
# ============================================================================

def _enrich_with_profiles(client, rows: List[Dict], id_field: str = 'author_id') -> List[Dict]:
    """Batch-resolve user IDs to profile data and attach as 'profiles' key."""
    if not rows:
        return rows
    user_ids = set(r.get(id_field) for r in rows if r.get(id_field))
    if not user_ids:
        return rows
    try:
        profiles_response = client.table('profiles').select(
            'id, full_name, username'
        ).in_('id', list(user_ids)).execute()
        profiles_map = {p['id']: p for p in (profiles_response.data or [])}
    except Exception:
        profiles_map = {}  # Lookup failed; use empty dict
    for r in rows:
        aid = r.get(id_field)
        r['profiles'] = profiles_map.get(aid, {}) if aid else {}
    return rows


def get_comments(sys_id: str = None, author_id: str = None, is_public: bool = True, ie_id: str = None,
                 *, client=None) -> List[Dict]:
    """Get comments with optional filters.

    `client` (keyword-only, default None = unchanged behaviour): see
    `get_corrections`. Needed to call this off the event loop without the
    anonymous degradation, which here would silently drop the user's own PRIVATE
    comments (`TO authenticated` branch of the dual RLS).

    NOTE on the JWT-expiry retry below: when an explicit `client` is supplied we
    do NOT refresh and retry. `_refresh_user_session()` persists the new tokens
    through `safe_user_set`, which needs the UI context the worker thread does
    not have -- so a refresh attempted off-loop cannot be saved and would just
    burn a round trip. An expired token therefore returns [] here and is
    refreshed by the next on-loop call.
    """
    try:
        # comments has dual RLS (`TO public` for is_public=true,
        # `TO authenticated` for own private). Anonymous path missed user's own private comments.
        explicit_client = client is not None
        if client is None:
            client = get_user_client()
        query = client.table('comments').select('*')

        if sys_id:
            query = query.eq('sys_id', sys_id)
        if author_id:
            query = query.eq('author_id', author_id)
        if is_public is not None:
            query = query.eq('is_public', is_public)
        if ie_id:
            query = query.or_(f"ie_id.eq.{ie_id},ie_id.is.null")

        response = query.order('created_at', desc=True).execute()
        comments = response.data or []
        return _enrich_with_profiles(client, comments)
    except Exception as e:
        if _is_jwt_expired(e) and explicit_client:
            # Off-loop caller: a refresh cannot be persisted from a worker thread
            # (safe_user_set needs the UI context), so do not attempt it.
            logger.warning("JWT expired in get_comments with an explicit client; "
                           "skipping off-loop refresh, next on-loop call will refresh")
            return []
        if _is_jwt_expired(e):
            logger.warning("JWT expired in get_comments, refreshing session and retrying")
            _refresh_user_session()
            try:
                # retry path after refresh -- same dual-RLS rationale.
                client = get_user_client()
                query = client.table('comments').select('*')
                if sys_id:
                    query = query.eq('sys_id', sys_id)
                if author_id:
                    query = query.eq('author_id', author_id)
                if is_public is not None:
                    query = query.eq('is_public', is_public)
                if ie_id:
                    query = query.or_(f"ie_id.eq.{ie_id},ie_id.is.null")
                comments = query.order('created_at', desc=True).execute().data or []
                return _enrich_with_profiles(client, comments)
            except Exception as e2:
                logger.error(f"Error getting comments (retry): {e2}")
                return []
        logger.error(f"Error getting comments: {e}")
        return []


def create_comment(author_id: str, sys_id: str, content: str, shelfmark: str = None,
                   page_number: int = None, scope: str = 'page', is_public: bool = True,
                   parent_id: int = None, ie_id: str = None, *, client=None) -> Dict:
    """Create a new comment. `client`: see `create_list`."""
    try:
        if client is None:
            client = get_user_client()
        data = {
            'author_id': author_id,
            'sys_id': sys_id,
            'shelfmark': shelfmark,
            'page_number': page_number,
            'content': content,
            'scope': scope,
            'is_public': is_public,
            'parent_id': parent_id
        }
        if ie_id:
            data['ie_id'] = ie_id
        response = client.table('comments').insert(data).execute()
        if response.data:
            return {'success': True, 'comment': response.data[0]}
        return {'error': 'Failed to create comment'}
    except Exception as e:
        return {'error': str(e)}


# ============================================================================
# DISCOVERIES OPERATIONS
# ============================================================================

def get_discoveries(user_id: str = None, type: str = None, status: str = None) -> List[Dict]:
    """Get discoveries with optional filters."""
    try:
        # SELECT is `TO public` (is_hidden=false) but auth client
        # carries auth.uid() context for downstream votes / ownership checks.
        client = get_user_client()
        query = client.table('discoveries').select('*')

        if user_id:
            query = query.eq('user_id', user_id)
        if type:
            query = query.eq('type', type)
        if status:
            query = query.eq('status', status)

        response = query.order('created_at', desc=True).execute()
        return response.data or []
    except Exception as e:
        logger.error(f"Error getting discoveries: {e}")
        return []


def create_discovery(user_id: str, title: str, content: str, type: str = 'discovery',
                     document_id: str = None, shelfmark: str = None, page_number: int = None,
                     is_anonymous: bool = False, additional_shelfmarks: List[Dict] = None,
                     related_manuscripts: List[Dict] = None) -> Dict:
    """Create a new discovery.

    Note: The database schema uses a 'shelfmarks' JSONB array field.
    The document_id, shelfmark, page_number and additional entries are
    stored in this array.
    """
    try:
        client = get_user_client()

        # Build shelfmarks array from the various inputs
        shelfmarks = []

        # Add primary shelfmark/document if provided
        if document_id or shelfmark:
            primary = {}
            if document_id:
                primary['document_id'] = document_id
            if shelfmark:
                primary['shelfmark'] = shelfmark
            if page_number is not None:
                primary['page_number'] = page_number
            if primary:
                shelfmarks.append(primary)

        # Add additional shelfmarks
        if additional_shelfmarks:
            shelfmarks.extend(additional_shelfmarks)

        # Add related manuscripts
        if related_manuscripts:
            shelfmarks.extend(related_manuscripts)

        data = {
            'user_id': user_id,
            'title': title,
            'content': content,
            'type': type,
            'is_anonymous': is_anonymous,
            'shelfmarks': shelfmarks
        }

        response = client.table('discoveries').insert(data).execute()
        if response.data:
            return {'success': True, 'discovery': response.data[0]}
        return {'error': 'Failed to create discovery'}
    except Exception as e:
        return {'error': str(e)}


# ============================================================================
# FRAGMENT JOINS OPERATIONS
# ============================================================================

def get_fragment_joins(user_id: str = None, fragment_sys_id: str = None,
                       status: str = None) -> List[Dict]:
    """Get fragment joins with optional filters. BLOCKING network I/O.

    Reads through ``get_public_read_client()`` (anonymous, 5 s PostgREST
    timeout). fragment_joins and profiles are publicly readable -- "Anyone can
    view joins" ``FOR SELECT USING (true)`` and profiles ``SELECT USING (true)``
    in supabase_setup.sql; the creator-only policy was replaced in March 2026 --
    so every viewer gets the same rows, and the result is identical whether
    this runs on the event loop or in a worker thread (every caller now runs it
    in a worker). No user token is read and no token refresh can happen here.
    """
    try:
        client = get_public_read_client()
        query = client.table('fragment_joins').select('*')

        if user_id:
            query = query.eq('user_id', user_id)
        if fragment_sys_id:
            query = query.or_(f'fragment_a_sys_id.eq.{fragment_sys_id},fragment_b_sys_id.eq.{fragment_sys_id}')
        if status:
            query = query.eq('status', status)

        response = query.order('created_at', desc=True).execute()
        rows = response.data or []

        # Batch-resolve user_ids to display names via profiles table
        uid_set = {r.get('user_id') for r in rows if r.get('user_id')}
        profiles_map = {}
        if uid_set:
            try:
                profiles_resp = client.table('profiles').select('id, full_name, username').in_('id', list(uid_set)).execute()
                for p in (profiles_resp.data or []):
                    profiles_map[p['id']] = p.get('full_name') or p.get('username') or ''
            except Exception:
                pass  # Render/display failed; continue
        for row in rows:
            row['created_by_username'] = profiles_map.get(row.get('user_id'), '')
        return rows
    except Exception as e:
        # No JWT-expiry retry: the read client carries no user token.
        logger.error(f"Error getting joins: {e}")
        return []


def _fragment_join_row(user_id: str, fragment_a_sys_id: str, fragment_a_shelfmark: str,
                       fragment_b_sys_id: str, fragment_b_shelfmark: str, join_type: str,
                       confidence: str, notes: str, evidence: str) -> Dict:
    """One ``fragment_joins`` row as the form gives it."""
    # Map UI join type values to DB CHECK constraint values
    # DB allows: 'physical', 'content', 'uncertain'
    join_type_map = {
        'physical_join': 'physical',
        'same_composition': 'content',
    }
    db_join_type = join_type_map.get(join_type, join_type) or 'uncertain'
    return {
        'user_id': user_id,
        'fragment_a_sys_id': fragment_a_sys_id,
        'fragment_a_shelfmark': fragment_a_shelfmark,
        'fragment_b_sys_id': fragment_b_sys_id,
        'fragment_b_shelfmark': fragment_b_shelfmark,
        'join_type': db_join_type,
        'confidence': confidence,
        'notes': notes,
        'evidence': evidence
    }


def create_fragment_join(user_id: str, fragment_a_sys_id: str, fragment_a_shelfmark: str,
                         fragment_b_sys_id: str, fragment_b_shelfmark: str,
                         join_type: str = 'uncertain', confidence: str = 'possible',
                         notes: str = '', evidence: str = '') -> Dict:
    """Create a new fragment join."""
    try:
        client = get_user_client()
        data = _fragment_join_row(user_id, fragment_a_sys_id, fragment_a_shelfmark, fragment_b_sys_id,
                                  fragment_b_shelfmark, join_type, confidence, notes, evidence)
        response = client.table('fragment_joins').insert(data).execute()
        if response.data:
            return {'success': True, 'join': response.data[0]}
        return {'error': 'Failed to create join'}
    except Exception as e:
        return {'error': str(e)}


def create_fragment_joins(user_id: str, fragment_a_sys_id: str, fragment_a_shelfmark: str,
                          fragments_b: List[Tuple[str, str]], join_type: str = 'uncertain',
                          confidence: str = 'possible', notes: str = '', evidence: str = '') -> Dict:
    """Join one fragment to several (a join of many fragments is this fragment joined to each).

    ``fragments_b``: ``(sys_id, shelfmark)`` pairs. One insert of all the rows, so either every
    join is made or none is: ``{'success': True, 'joins': [...]}`` or ``{'error': ...}``."""
    if not fragments_b:
        return {'error': 'No fragments to join'}
    try:
        client = get_user_client()
        rows = [_fragment_join_row(user_id, fragment_a_sys_id, fragment_a_shelfmark, sys_id, shelfmark,
                                   join_type, confidence, notes, evidence)
                for sys_id, shelfmark in fragments_b]
        response = client.table('fragment_joins').insert(rows).execute()
        if response.data and len(response.data) == len(rows):
            return {'success': True, 'joins': response.data}
        return {'error': 'Failed to create joins'}
    except Exception as e:
        return {'error': str(e)}


def delete_fragment_join(join_id: int) -> Dict:
    """Delete a fragment join.

    Returns ``{'success': True}`` only when a row was actually deleted. RLS
    filters a delete the caller may not make to 0 rows and PostgREST answers
    200 with ``[]``, so an empty ``response.data`` is reported as
    ``{'error': ..., 'no_rows': True}``. The error strings are English and for
    logs; pages show their own translated message.
    """
    try:
        client = get_user_client()
        response = client.table('fragment_joins').delete().eq('id', join_id).execute()
        if response.data:
            return {'success': True}
        return {'error': 'Nothing was deleted', 'no_rows': True}
    except Exception as e:
        return {'error': str(e)}


# ============================================================================
# DELETE OPERATIONS
# ============================================================================

def delete_comment(comment_id: int) -> Dict:
    """Delete a comment.

    Returns ``{'success': True}`` only when a row was actually deleted. RLS
    filters a delete the caller may not make to 0 rows and PostgREST answers
    200 with ``[]``, so an empty ``response.data`` is reported as
    ``{'error': ..., 'no_rows': True}``. The error strings are English and for
    logs; pages show their own translated message.
    """
    try:
        client = get_user_client()
        response = client.table('comments').delete().eq('id', comment_id).execute()
        if response.data:
            return {'success': True}
        return {'error': 'Nothing was deleted', 'no_rows': True}
    except Exception as e:
        return {'error': str(e)}


def delete_correction(correction_id: int) -> Dict:
    """Delete a correction.

    Returns ``{'success': True}`` only when a row was actually deleted. RLS
    filters a delete the caller may not make to 0 rows and PostgREST answers
    200 with ``[]``, so an empty ``response.data`` is reported as
    ``{'error': ..., 'no_rows': True}``. The error strings are English and for
    logs; pages show their own translated message.
    """
    try:
        client = get_user_client()
        response = client.table('corrections').delete().eq('id', correction_id).execute()
        if response.data:
            return {'success': True}
        return {'error': 'Nothing was deleted', 'no_rows': True}
    except Exception as e:
        return {'error': str(e)}


def delete_discovery(discovery_id: int) -> Dict:
    """Delete a discovery."""
    try:
        client = get_user_client()
        client.table('discoveries').delete().eq('id', discovery_id).execute()
        return {'success': True}
    except Exception as e:
        return {'error': str(e)}


def update_discovery(discovery_id: int, data: Dict) -> Dict:
    """Update a discovery."""
    try:
        client = get_user_client()
        response = client.table('discoveries').update(data).eq('id', discovery_id).execute()
        if response.data:
            return {'success': True, 'discovery': response.data[0]}
        return {'error': 'Failed to update discovery'}
    except Exception as e:
        return {'error': str(e)}


# ============================================================================
# DISCOVERY RESPONSES
# ============================================================================

# The table is created by migrations/create_discovery_responses_table.sql. Its API
# hides user_id (column grants): readers get public_user_id, NULL for an anonymous
# reply, so an anonymous author cannot be traced through the API.
DISCOVERY_RESPONSE_COLUMNS = 'id, discovery_id, public_user_id, content, is_anonymous, created_at'
DISCOVERY_RESPONSE_MAX_CHARS = 5000

# Errors that mean the table is not there, or not in the shape that migration makes:
# missing table (PostgREST PGRST205, Postgres 42P01), missing column (PGRST204, 42703),
# no grant (42501). Anything else -- a timeout, an expired token -- says nothing about
# the table.
_RESPONSES_SCHEMA_ERRORS = frozenset({'PGRST205', 'PGRST204', '42P01', '42703', '42501'})

# None until a read has answered; then True (the last read worked) or False (the last
# read hit a schema error). The page shows replies and the reply box only when True.
_discovery_responses_ready: Optional[bool] = None


def discovery_responses_ready() -> bool:
    """True when the last read of discovery_responses worked.

    The feed counts the replies and every card reads its own before it renders
    them, so this reflects the table as it is now: False until the migration is
    run, True from the first read after it.
    """
    return _discovery_responses_ready is True


def _is_responses_schema_error(e: Exception) -> bool:
    code = str(getattr(e, 'code', '') or '')
    if code in _RESPONSES_SCHEMA_ERRORS:
        return True
    text = str(e)
    return any(c in text for c in _RESPONSES_SCHEMA_ERRORS)


def _note_responses_read_failed(e: Exception, what: str) -> None:
    """Record a failed read: a schema error marks the table not ready; others change nothing."""
    global _discovery_responses_ready
    if _is_responses_schema_error(e):
        if _discovery_responses_ready is not False:
            logger.warning("discovery_responses is not usable (%s); replies are hidden until "
                           "migrations/create_discovery_responses_table.sql is run", e)
        _discovery_responses_ready = False
    else:
        logger.error(f"Error {what}: {e}")


# Rows per request when counting replies, and the most requests one count makes. The
# count follows the server's total, so a row cap lower than the page does not cut it.
_RESPONSE_COUNT_PAGE = 1000
_RESPONSE_COUNT_MAX_PAGES = 20


def count_discovery_responses(discovery_ids, *, client=None) -> Dict[int, int]:
    """Replies per discovery, for the collapsed feed cards; {} when they cannot be read.

    No column on `discoveries` keeps this count, so it is read here: one query for
    every discovery in the feed, asking only for discovery_id. Paged, and checked
    against the server's exact total. Whether the read worked is recorded for
    `discovery_responses_ready()`.
    """
    global _discovery_responses_ready
    from postgrest import CountMethod
    ids = sorted({int(i) for i in discovery_ids if i is not None})
    if not ids:
        return {}
    counts: Dict[int, int] = {}
    try:
        if client is None:
            client = get_client()
        seen = 0
        for _page in range(_RESPONSE_COUNT_MAX_PAGES):
            response = client.table('discovery_responses').select(
                'discovery_id', count=CountMethod.exact
            ).in_('discovery_id', ids).order('id').range(
                seen, seen + _RESPONSE_COUNT_PAGE - 1
            ).execute()
            rows = response.data or []
            for row in rows:
                key = row.get('discovery_id')
                counts[key] = counts.get(key, 0) + 1
            seen += len(rows)
            total = getattr(response, 'count', None)
            if not rows or total is None or seen >= total:
                break
        else:
            logger.warning("Counted only the first %d replies for %d discoveries", seen, len(ids))
        _discovery_responses_ready = True
        return counts
    except Exception as e:
        _note_responses_read_failed(e, "counting discovery responses")
        return {}


def get_discovery_responses(discovery_id: int, *, client=None) -> List[Dict]:
    """Get the replies to a discovery, oldest first.

    [] when the table is not there (a schema error, which also hides the replies
    section). Any other failure -- a timeout, an expired token -- is raised, so the
    page shows a failed load instead of "No responses yet".

    `client` (keyword-only, default None = a client for the signed-in user): see
    `get_corrections`. Lets the page build the client on the loop and read in a
    worker.

    Each row carries `profiles` for a signed reply and {} for an anonymous one.
    Whether the read worked is recorded for `discovery_responses_ready()`.
    """
    global _discovery_responses_ready
    try:
        if client is None:
            client = get_user_client()
        response = client.table('discovery_responses').select(DISCOVERY_RESPONSE_COLUMNS).eq(
            'discovery_id', discovery_id
        ).order('created_at', desc=False).execute()
        rows = response.data or []
        _discovery_responses_ready = True
        return _enrich_with_profiles(client, rows, id_field='public_user_id')
    except Exception as e:
        if not _is_responses_schema_error(e):
            raise
        _note_responses_read_failed(e, "getting discovery responses")
        return []


def create_discovery_response(discovery_id: int, user_id: str, content: str,
                               is_anonymous: bool = False) -> Dict:
    """Post a reply as `user_id`. {'success': True}, or {'error': <for the log>}.

    Inserts with returning=minimal: the API does not let the author read
    user_id back, so asking for the new row would fail after the insert.
    The error text is the database's; the page shows its own message.
    """
    from postgrest import ReturnMethod
    try:
        client = get_user_client()
        data = {
            'discovery_id': discovery_id,
            'user_id': user_id,
            'content': content,
            'is_anonymous': bool(is_anonymous),
        }
        client.table('discovery_responses').insert(
            data, returning=ReturnMethod.minimal
        ).execute()
        return {'success': True}
    except Exception as e:
        logger.warning("Posting a discovery reply failed: %s", e)
        return {'error': str(e)}


def get_my_discovery_response_ids(discovery_id: int, *, client=None) -> Set[int]:
    """The ids of the signed-in visitor's own replies to a discovery, anonymous ones included.

    Readers get public_user_id, NULL for an anonymous reply, so the page cannot tell
    which anonymous reply is the visitor's; the database function
    my_discovery_response_ids answers that for the caller only. Never raises: an empty
    set on any failure, including before the migration that adds the function is run,
    so the page then offers no delete button.

    `client` (keyword-only, default None = a client for the signed-in user): see
    `get_discovery_responses`.
    """
    try:
        if client is None:
            client = get_user_client()
        response = client.rpc('my_discovery_response_ids',
                              {'p_discovery_id': int(discovery_id)}).execute()
        return {int(row['id']) for row in (response.data or [])
                if isinstance(row, dict) and row.get('id') is not None}
    except Exception as e:
        logger.warning("Reading the visitor's own discovery replies failed: %s", e)
        return set()


def delete_discovery_response(response_id: int) -> Dict:
    """Delete one of the signed-in visitor's own replies.

    {'success': True}; {'error': ..., 'no_rows': True} when nothing was deleted (the
    reply is not theirs, or is already gone); or {'error': <for the log>}. Goes through
    the database function delete_my_discovery_response: the table has no DELETE grant,
    and the function deletes only a reply whose author is the caller. The error strings
    are English and for logs; the page shows its own message.
    """
    try:
        client = get_user_client()
        response = client.rpc('delete_my_discovery_response',
                              {'p_response_id': int(response_id)}).execute()
        if response.data is True:
            return {'success': True}
        return {'error': 'Nothing was deleted', 'no_rows': True}
    except Exception as e:
        logger.warning("Deleting a discovery reply failed: %s", e)
        return {'error': str(e)}


# ============================================================================
# DISCOVERY VOTING AND STATUS
# ============================================================================

# discovery_votes.vote holds 1 or -1 (supabase_setup.sql; the desktop app writes the
# same). The website once wrote a column vote_type that the table does not have, so
# every vote failed.
DISCOVERY_VOTE_VALUES = {'up': 1, 'down': -1}


def get_my_discovery_vote(discovery_id: int, user_id: str, *, client=None) -> Optional[int]:
    """The visitor's own vote on a discovery: 1, -1, or None for no vote.

    A failed read is raised: the page then leaves the thumbs uncoloured rather than
    claim there is no vote.
    """
    if client is None:
        client = get_user_client()
    rows = client.table('discovery_votes').select('vote').eq(
        'discovery_id', discovery_id
    ).eq('user_id', user_id).limit(1).execute().data or []
    return rows[0].get('vote') if rows else None


def vote_discovery(discovery_id: int, vote_type: str) -> Dict:
    """The signed-in visitor votes 'up' or 'down'; the same vote again takes it back.

    One call to cast_discovery_vote (migrations/add_discovery_vote_counts.sql), which
    reads and changes the caller's own vote in one transaction -- two tabs voting at
    once cannot collide -- and returns the vote afterwards with the discovery's counts,
    which a database trigger keeps. The page shows them without reloading the feed.

    Returns {'success': True, 'action': 'recorded' | 'removed', 'vote': 1 | -1 | None,
    'upvotes': int, 'downvotes': int} or {'error': str}.
    """
    value = DISCOVERY_VOTE_VALUES.get(vote_type)
    if value is None:
        return {'error': f'unknown vote {vote_type!r}'}
    try:
        rows = get_user_client().rpc('cast_discovery_vote', {
            'p_discovery_id': discovery_id, 'p_vote': value, 'p_toggle': True,
        }).execute().data or []
    except Exception as e:
        logger.warning("voting on discovery %s failed: %s", discovery_id, e)
        return {'error': str(e)}
    if not rows:
        # No row: the discovery was not visible to the caller after the vote
        logger.warning("voting on discovery %s returned no row", discovery_id)
        return {'error': 'no result'}
    row = rows[0]
    vote = row.get('my_vote')
    return {
        'success': True,
        'action': 'removed' if vote is None else 'recorded',
        'vote': vote,
        'upvotes': row.get('up_count') or 0,
        'downvotes': row.get('down_count') or 0,
    }


def toggle_discovery_answered(discovery_id: int, answered: bool) -> Dict:
    """Toggle answered status of a discovery."""
    try:
        client = get_user_client()
        response = client.table('discoveries').update({
            'is_answered': answered
        }).eq('id', discovery_id).execute()
        if response.data:
            return {'success': True}
        return {'error': 'Failed to update'}
    except Exception as e:
        return {'error': str(e)}


def toggle_discovery_pin(discovery_id: int, pinned: bool) -> Dict:
    """Toggle pinned status of a discovery."""
    try:
        client = get_user_client()
        response = client.table('discoveries').update({
            'is_pinned': pinned
        }).eq('id', discovery_id).execute()
        if response.data:
            return {'success': True}
        return {'error': 'Failed to update'}
    except Exception as e:
        return {'error': str(e)}


def toggle_discovery_hidden(discovery_id: int, hidden: bool) -> Dict:
    """Toggle hidden status of a discovery."""
    try:
        client = get_user_client()
        response = client.table('discoveries').update({
            'is_hidden': hidden
        }).eq('id', discovery_id).execute()
        if response.data:
            return {'success': True}
        return {'error': 'Failed to update'}
    except Exception as e:
        return {'error': str(e)}


# ============================================================================
# FEED OPERATIONS
# ============================================================================

def get_feed_items(item_type: str = None, period: str = None,
                   limit: int = 50, offset: int = 0, include_hidden: bool = False) -> Dict:
    """Get activity feed items combining discoveries, corrections, comments, and joins."""
    try:
        # Uses get_client(): RLS evidence
        # verified at docs/guides/SUPABASE_GUIDE.md:498-502 + scripts/fix_rls_policies.sql:60-95
        # -- the ONLY SELECT policy on `discoveries` is `TO public USING (is_hidden = false)`;
        # admin policies exist for UPDATE/DELETE only, NOT for SELECT. Hidden rows are
        # invisible to BOTH anon and authenticated client roles under RLS. The Python-side
        # `.eq('is_hidden', False)` filter at line 1587 is SKIPPED when `include_hidden=True`
        # (callers: web/pages/discoveries.py:423 + :588-593 pass `include_hidden=is_admin`),
        # but the database still filters server-side -- so get_client() and get_user_client()
        # return IDENTICAL rows for this query regardless of include_hidden. Migration would
        # NOT surface hidden rows; it would only add per-request Client build cost. The
        # corrections branch is `.eq('status', 'approved')` (line 1622) -- the TO public
        # USING (status='approved') branch handles both roles identically. The comments
        # branch is `.eq('is_public', True)` (line 1644) -- the TO public USING (is_public=true)
        # branch ditto. MUST migrate to get_user_client if a `TO authenticated USING (role=
        # 'admin')` SELECT policy is ever added to discoveries (then admin-visible hidden
        # rows would actually appear in this query when called with include_hidden=True),
        # OR if any branch is extended to return user-private rows (e.g., user's own pending
        # corrections in the feed).
        client = get_client()
        items = []

        # Get discoveries
        if not item_type or item_type in ('discovery', 'question', 'identification', 'note'):
            try:
                query = client.table('discoveries').select('*')
                if not include_hidden:
                    query = query.eq('is_hidden', False)
                if item_type:
                    query = query.eq('type', item_type)
                discoveries = query.order('created_at', desc=True).limit(limit).execute()
                reply_counts = count_discovery_responses(
                    [d.get('id') for d in (discoveries.data or [])], client=client)
                for d in (discoveries.data or []):
                    items.append({
                        'id': f"{d.get('type', 'discovery')}_{d.get('id')}",
                        'item_type': d.get('type', 'discovery'),
                        'title': d.get('title', ''),
                        'content_preview': d.get('content', '')[:500] if d.get('content') else '',
                        'document_id': d.get('document_id'),
                        'shelfmark': d.get('shelfmark'),
                        'page_number': d.get('page_number'),
                        'created_at': d.get('created_at'),
                        'is_pinned': d.get('is_pinned', False),
                        'is_featured': d.get('is_featured', False),
                        'is_answered': d.get('is_answered', False),
                        'is_hidden': d.get('is_hidden', False),
                        'upvotes': d.get('upvotes', 0),
                        'downvotes': d.get('downvotes', 0),
                        'response_count': reply_counts.get(d.get('id'), 0),
                        'additional_shelfmarks': d.get('additional_shelfmarks'),
                        'related_manuscripts': d.get('related_manuscripts'),
                        'author': {
                            'id': d.get('user_id'),
                            'is_anonymous': d.get('is_anonymous', False)
                        }
                    })
            except Exception as e:
                logger.error(f"Error loading discoveries: {e}")

        # Get corrections
        if not item_type or item_type == 'correction':
            try:
                corrections = client.table('corrections').select('*').eq(
                    'status', 'approved'
                ).order('created_at', desc=True).limit(limit).execute()
                for c in (corrections.data or []):
                    items.append({
                        'id': f"correction_{c.get('id')}",
                        'item_type': 'correction',
                        'title': '',
                        'original_text': c.get('original_text', ''),
                        'corrected_text': c.get('corrected_text', ''),
                        'document_id': c.get('sys_id'),
                        'shelfmark': c.get('shelfmark'),
                        'page_number': c.get('page_number'),
                        'created_at': c.get('created_at'),
                        'author': {'id': c.get('author_id')}  # corrections uses author_id
                    })
            except Exception as e:
                logger.error(f"Error loading corrections: {e}")

        # Get comments
        if not item_type or item_type == 'comment':
            try:
                comments = client.table('comments').select('*').eq(
                    'is_public', True
                ).order('created_at', desc=True).limit(limit).execute()
                for c in (comments.data or []):
                    items.append({
                        'id': f"comment_{c.get('id')}",
                        'item_type': 'comment',
                        'title': '',
                        'content_preview': c.get('content', '')[:500] if c.get('content') else '',
                        'document_id': c.get('sys_id'),
                        'shelfmark': c.get('shelfmark'),
                        'page_number': c.get('page_number'),
                        'created_at': c.get('created_at'),
                        'author': {'id': c.get('author_id')}  # comments uses author_id
                    })
            except Exception as e:
                logger.error(f"Error loading comments: {e}")

        # Get joins
        if not item_type or item_type == 'join':
            try:
                joins = client.table('fragment_joins').select('*').order(
                    'created_at', desc=True
                ).limit(limit).execute()
                for j in (joins.data or []):
                    # Normalize column names for consumers (author resolved in second pass below)
                    normalized_join = {
                        'id': j.get('id'),
                        'fragment_a': j.get('fragment_a_shelfmark', ''),
                        'fragment_b': j.get('fragment_b_shelfmark', ''),
                        'document_id_a': j.get('fragment_a_sys_id'),
                        'document_id_b': j.get('fragment_b_sys_id'),
                        'relationship_type': j.get('join_type'),
                        'notes': j.get('notes', ''),
                        'created_by_username': '',  # Resolved in second-pass profile lookup
                        'created_at': j.get('created_at'),
                    }
                    items.append({
                        'id': f"join_{j.get('id')}",
                        'item_type': 'join',
                        'title': f"{j.get('fragment_a_shelfmark', '')} ↔ {j.get('fragment_b_shelfmark', '')}",
                        'content_preview': j.get('notes', ''),
                        'document_id': j.get('fragment_a_sys_id'),
                        'shelfmark': j.get('fragment_a_shelfmark'),
                        'created_at': j.get('created_at'),
                        'cluster_fragments': [j.get('fragment_a_shelfmark'), j.get('fragment_b_shelfmark')],
                        'cluster_joins': [normalized_join],
                        'author': {'id': j.get('user_id')}
                    })
            except Exception as e:
                logger.error(f"Error loading joins: {e}")

        # Get published puzzle joins
        if not item_type or item_type == 'puzzle_join':
            try:
                pj_resp = client.table('published_joins').select(
                    'id, user_id, title, notes, shelfmarks, thumbnail_path, created_at'
                ).eq('is_published', True).order('created_at', desc=True).limit(limit).execute()
                for pj in (pj_resp.data or []):
                    thumb_url = ''
                    if pj.get('thumbnail_path'):
                        thumb_url = client.storage.from_('puzzle-images').get_public_url(pj['thumbnail_path'])
                    items.append({
                        'id': f"puzzle_join_{pj['id']}",
                        'item_type': 'puzzle_join',
                        'title': pj.get('title', ''),
                        'content_preview': pj.get('notes', '')[:500] if pj.get('notes') else '',
                        'shelfmarks': pj.get('shelfmarks', []),
                        'thumbnail_url': thumb_url,
                        'created_at': pj.get('created_at'),
                        'author': {'id': pj.get('user_id')},
                    })
            except Exception as e:
                logger.error(f"Error loading published puzzle joins: {e}")

        # Sort by created_at descending
        items.sort(key=lambda x: x.get('created_at', '') or '', reverse=True)

        # Apply offset and limit
        total = len(items)
        items = items[offset:offset + limit]

        # Fetch profile data for authors (to get full_name and username)
        try:
            user_ids = set()
            for item in items:
                author_id = item.get('author', {}).get('id')
                if author_id:
                    user_ids.add(author_id)

            if user_ids:
                profiles_response = client.table('profiles').select('id, full_name, username, affiliation').in_('id', list(user_ids)).execute()
                profiles_map = {p['id']: p for p in (profiles_response.data or [])}

                # Merge profile data into author dicts and cluster_joins
                for item in items:
                    author = item.get('author', {})
                    author_id = author.get('id')
                    if author_id and author_id in profiles_map:
                        profile = profiles_map[author_id]
                        author['full_name'] = profile.get('full_name')
                        author['username'] = profile.get('username')
                        author['affiliation'] = profile.get('affiliation')
                        # Propagate into cluster_joins for join feed items
                        display_name = profile.get('full_name') or profile.get('username') or ''
                        for cj in item.get('cluster_joins', []):
                            if isinstance(cj, dict) and not cj.get('created_by_username'):
                                cj['created_by_username'] = display_name
        except Exception as e:
            logger.error(f"Error fetching profiles for feed: {e}")

        return {'items': items, 'total': total}
    except Exception as e:
        logger.exception(f"Error getting feed items: {e}")
        return {'items': [], 'total': 0, 'error': str(e)}
