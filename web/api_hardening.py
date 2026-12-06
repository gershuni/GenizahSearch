"""Web-layer hardening primitives for the search-helper API.

This module is the cross-cutting hardening shell consumed by:
- POST /api/search
- GET /api/browse
- POST /api/parallels

This module no longer installs exception
handlers globally on the FastAPI app. Instead it exports `wrap_endpoint`
and `_build_envelope_response` helpers that the search endpoint uses inside
its own try/except. Legacy /api/* routes keep FastAPI's default behavior.

APIError lives in shared/api_errors.py. This module
re-exports it so legacy callers can keep `from web.api_hardening import APIError`.

R2-#4 — locked algorithm spec for _resolve_rate_limit_key (verbatim):

    Walk the X-Forwarded-For entries from right to left. Skip entries that
    are in _TRUSTED_PROXIES. Return the first non-trusted entry encountered.
    If no non-trusted entry exists, return request.client.host. If the
    direct peer is itself NOT in _TRUSTED_PROXIES, ignore the XFF header
    entirely and return the direct peer (untrusted peers cannot inject XFF
    claims).
"""

import os
import time
import math
import hmac
import hashlib
import logging
import threading
import queue
import secrets
from collections import deque
from datetime import datetime, timezone
from typing import Optional, Callable, Awaitable

from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.requests import Request
from pydantic import ValidationError as PydanticValidationError
import requests

# Concern #3: APIError lives in shared/api_errors.py; re-export for legacy import paths.
from shared.api_errors import APIError, ERROR_CODES, WARNING_CODES

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Module-level constants.
# ---------------------------------------------------------------------------

# Loopback set used by both _is_loopback_request and the trusted-proxy
# defaults. RFC1918 ranges (10.*, 192.168.*, 172.16-31.*) are deliberately
# NOT included — "localhost-only" means the box itself, not the LAN.
LOOPBACK_IPS = frozenset({'127.0.0.1', '::1'})

POSTHOG_HOST = 'https://eu.i.posthog.com'
POSTHOG_CAPTURE_URL = f'{POSTHOG_HOST}/capture'

# Concern #5: bucket eviction TTL — empty deques older than this are dropped
# on next check(). Default 1 hour; override via env for tests / tuning.
RATE_LIMIT_BUCKET_TTL = float(os.environ.get('RATE_LIMIT_BUCKET_TTL', '3600'))


# Concern #1: trusted-proxy set, env-overridable via API_TRUSTED_PROXIES.
# Single-nginx production: only loopback (request.client.host == 127.0.0.1).
def _load_trusted_proxies() -> frozenset:
    raw = os.environ.get('API_TRUSTED_PROXIES', '').strip()
    if not raw:
        return LOOPBACK_IPS
    items = {p.strip() for p in raw.split(',') if p.strip()}
    return frozenset(items | LOOPBACK_IPS)


_TRUSTED_PROXIES = _load_trusted_proxies()


# ---------------------------------------------------------------------------
# Concern #1 — TWO distinct IP-resolution helpers.
# ---------------------------------------------------------------------------

def _resolve_rate_limit_key(request: Request) -> str:
    """Return the IP used as the rate-limit bucket key.

    Behind nginx, request.client.host collapses
    to 127.0.0.1 for every external request. This helper consults
    X-Forwarded-For ONLY when the direct peer is in _TRUSTED_PROXIES. For
    untrusted peers, XFF is ignored entirely (untrusted peers cannot inject
    XFF claims).

    R2-#4 — locked algorithm (verbatim from module docstring):

        Walk the X-Forwarded-For entries from right to left. Skip entries
        that are in _TRUSTED_PROXIES. Return the first non-trusted entry
        encountered. If no non-trusted entry exists, return
        request.client.host. If the direct peer is itself NOT in
        _TRUSTED_PROXIES, ignore the XFF header entirely and return the
        direct peer.

    Concrete consequence: with the default _TRUSTED_PROXIES = LOOPBACK_IPS,
    every entry in XFF='client.ip, hop1.ip, hop2.ip' is non-trusted, so the
    right-most entry ('hop2.ip') wins.

    In production uvicorn's ProxyHeadersMiddleware (on by default under
    `ui.run`, trusting only FORWARDED_ALLOW_IPS=127.0.0.1) has ALREADY
    rewritten request.client to that same right-most non-loopback XFF entry
    -- the one nginx appended as $remote_addr -- so the "direct peer is not
    trusted" branch is the one taken. Behind Cloudflare that entry is the
    real visitor only once nginx's realip snippet is installed
    (scripts/genizah_cloudflare_realip.conf); without it, it is the edge.
    Never read CF-Connecting-IP / X-Real-IP here: a client can set
    either. Pinned for uvicorn's middleware and
    this helper, on hand-written nginx header values (nginx itself and the
    puzzle limiter are not executed), by
    tests/test_api_hardening_behind_cloudflare.py.
    """
    if not request.client or not request.client.host:
        return 'unknown'
    direct = request.client.host.strip()
    if direct not in _TRUSTED_PROXIES:
        return direct
    xff_raw = request.headers.get('x-forwarded-for', '') or ''
    if not xff_raw.strip():
        return direct
    entries = [e.strip() for e in xff_raw.split(',') if e.strip()]
    if not entries:
        return direct
    for entry in reversed(entries):
        if entry not in _TRUSTED_PROXIES:
            return entry
    return direct


def _is_loopback_request(request: Request) -> bool:
    """Return True iff request originates from the local box.

    There is no .split(',')[0] "first hop only"
    rule entirely. Every XFF entry (if present) MUST be loopback.

    Algorithm:
      - direct peer NOT in LOOPBACK_IPS → False (regardless of XFF).
      - direct peer in LOOPBACK_IPS AND no XFF → True.
      - direct peer in LOOPBACK_IPS AND XFF present → True iff EVERY entry
        in LOOPBACK_IPS.

    Spoof case (concern #4): peer=127.0.0.1, XFF='127.0.0.1, 203.0.113.5'
    MUST return False. RFC1918 ranges (10.*, 192.168.*, 172.16-31.*) are
    NOT loopback.
    """
    if not request.client or not request.client.host:
        return False
    direct = request.client.host.strip()
    if direct not in LOOPBACK_IPS:
        return False
    xff_raw = request.headers.get('x-forwarded-for', '') or ''
    if not xff_raw.strip():
        return True
    entries = [e.strip() for e in xff_raw.split(',') if e.strip()]
    return all(e in LOOPBACK_IPS for e in entries)


# ---------------------------------------------------------------------------
# RateLimiter — sliding 60s window with TTL eviction.
# ---------------------------------------------------------------------------

class RateLimiter:
    """Per-IP sliding 60s window with bucket eviction.

    Concern #5: _buckets dict had no eviction policy. This version tracks
    last_seen per bucket; check() prunes empty buckets older than
    RATE_LIMIT_BUCKET_TTL.

    check(client_ip) raises APIError('rate_limited', http_status=429,
    headers={'Retry-After': N}) when the per-IP request count in the
    trailing 60s window has reached the limit. The Retry-After value is
    computed from the oldest in-window entry — honest backpressure, NOT
    the fixed-window puzzle limiter pattern.
    """

    def __init__(self, default_limit: int = 30, env_var: str = 'SEARCH_API_RATE_LIMIT'):
        # Bucket value: (deque[float], last_seen: float).
        self._buckets: dict[str, tuple[deque, float]] = {}
        self._lock = threading.Lock()
        self._default_limit = default_limit
        # The image proxies' limiter has its own variable (web/image_proxy_limits.py).
        self._env_var = env_var

    def _current_limit(self) -> int:
        try:
            v = int(os.environ.get(self._env_var, str(self._default_limit)))
            return max(1, v)
        except ValueError:
            return self._default_limit

    def _evict_stale(self, now: float) -> None:
        """Concern #5: drop empty buckets older than RATE_LIMIT_BUCKET_TTL.

        Sweep semantics:
          1. For every bucket, prune the deque against the active 60s window
             cutoff. Buckets that haven't been touched since the last sweep
             may still hold expired timestamps — pruning them here is what
             makes the "empty AND stale" check below catch them.
          2. Evict any bucket whose deque is now empty AND whose last_seen
             is older than RATE_LIMIT_BUCKET_TTL. Active buckets (non-empty
             deque) are NEVER evicted, even if they crossed TTL.
        """
        ttl = RATE_LIMIT_BUCKET_TTL
        cutoff = now - 60.0
        stale: list[str] = []
        for ip, (dq, last_seen) in self._buckets.items():
            while dq and dq[0] < cutoff:
                dq.popleft()
            if not dq and (now - last_seen) > ttl:
                stale.append(ip)
        for ip in stale:
            del self._buckets[ip]

    def check(self, client_ip: str) -> None:
        """Record a request and raise APIError if over the limit.

        On success: appends `now` to the per-IP deque, returns None.
        On limit hit: raises APIError('rate_limited', http_status=429,
            headers={'Retry-After': str(N)}) where N >= 1.
        """
        limit = self._current_limit()
        now = time.time()
        cutoff = now - 60.0
        with self._lock:
            entry = self._buckets.get(client_ip)
            if entry is None:
                dq: deque = deque()
                self._buckets[client_ip] = (dq, now)
            else:
                dq, _ = entry
                self._buckets[client_ip] = (dq, now)
            while dq and dq[0] < cutoff:
                dq.popleft()
            self._evict_stale(now)
            if len(dq) >= limit:
                oldest = dq[0]
                retry_after = max(1, math.ceil(60.0 - (now - oldest)))
                raise APIError(
                    'rate_limited',
                    'Too many requests',
                    http_status=429,
                    headers={'Retry-After': str(retry_after)},
                )
            dq.append(now)

    def reset_for_tests(self) -> None:
        """R2-#2: clear all bucket state. Called from autouse pytest fixtures
        so tests don't observe state from prior tests' rate-limit consumption.

        NEVER call this from production code paths.
        """
        with self._lock:
            self._buckets.clear()


# ---------------------------------------------------------------------------
# DailyBudget — per-IP trailing 24 h request budget.
# ---------------------------------------------------------------------------

DAILY_BUDGET_WINDOW_SECONDS = 86400.0


class DailyBudget:
    """Per-IP request budget over a trailing 24 h window, shared by the
    search, browse and parallels endpoints (one bucket per address, whatever
    the endpoint).

    Why: the per-minute limiter stops bursts
    but not sustained pulls. One address made 8,036 requests in six hours
    at ~20/min, under the per-minute limit almost throughout, and reader
    searches queued behind its searches. This budget caps the volume one
    address can take in a day; SEARCH_API_DAILY_LIMIT sets it (default
    2,000; 0 disables).

    check(client_ip) raises APIError('daily_limit_reached', http_status=429,
    headers={'Retry-After': N}) when the address has already used its
    budget in the trailing window. N is the time until enough of the oldest
    in-window requests expire for the bucket to fall under the CURRENT
    limit (entry [len - limit]: the oldest one normally, a later one right
    after an operator lowered the limit) -- honest backpressure, as in
    RateLimiter. The
    over-budget attempt itself is NOT recorded, so a bucket never holds more
    than `limit` timestamps. Every request that passes the check is: the
    handlers call it before validation and before the concurrency budgets,
    so a request later refused as invalid (400) or busy (503) still counts
    (docs/SEARCH_API.md says so). Buckets with
    nothing in the window are dropped on the next sweep (at most once a
    minute).
    """

    def __init__(self, default_limit: int = 2000, env_var: str = 'SEARCH_API_DAILY_LIMIT',
                 message: str = ('Daily request budget for this address reached; '
                                 'see /api/capabilities limits.daily_requests_per_address')):
        # Bucket value: (deque[float], last_seen: float).
        self._buckets: dict[str, tuple[deque, float]] = {}
        self._lock = threading.Lock()
        self._default_limit = default_limit
        # A second budget (manuscript details) has its own variable and message.
        self._env_var = env_var
        self._message = message
        self._last_sweep = 0.0

    def _current_limit(self) -> int:
        """Re-read the limit's variable (SEARCH_API_DAILY_LIMIT by default) on every check,
        so no restart is needed to tune it.
        0 or negative disables the budget; an unparseable value keeps the default."""
        try:
            v = int(os.environ.get(self._env_var, str(self._default_limit)))
            return max(0, v)
        except ValueError:
            return self._default_limit

    def _evict_stale(self, now: float) -> None:
        cutoff = now - DAILY_BUDGET_WINDOW_SECONDS
        stale: list[str] = []
        for ip, (dq, _last_seen) in self._buckets.items():
            # `<=`: an entry exactly one window old is out, so a client that
            # waits exactly Retry-After seconds is admitted.
            while dq and dq[0] <= cutoff:
                dq.popleft()
            if not dq:
                stale.append(ip)
        for ip in stale:
            del self._buckets[ip]

    def check(self, client_ip: str) -> None:
        """Record a request and raise APIError if the address is over budget.

        Call AFTER the per-minute limiter: a request refused for its rate
        must not spend daily budget.
        """
        limit = self._current_limit()
        if limit <= 0:
            return
        now = time.time()
        cutoff = now - DAILY_BUDGET_WINDOW_SECONDS
        with self._lock:
            # Sweep BEFORE touching this address's bucket: a sweep after the
            # insert would evict the fresh, still-empty bucket of a new
            # address and the append below would land in an orphan deque.
            if now - self._last_sweep > 60.0:
                self._evict_stale(now)
                self._last_sweep = now
            entry = self._buckets.get(client_ip)
            if entry is None:
                dq: deque = deque()
            else:
                dq, _ = entry
            self._buckets[client_ip] = (dq, now)
            while dq and dq[0] <= cutoff:
                dq.popleft()
            if len(dq) >= limit:
                # Admissible once enough of the oldest entries have expired
                # for the bucket to hold fewer than `limit`: entry
                # [len - limit], which is [0] only while the bucket is not
                # larger than the limit. They differ right after an operator
                # lowers SEARCH_API_DAILY_LIMIT below a bucket's size:
                # waiting for [0] alone would still 429.
                blocking = dq[len(dq) - limit]
                retry_after = max(1, math.ceil(DAILY_BUDGET_WINDOW_SECONDS - (now - blocking)))
                raise APIError(
                    'daily_limit_reached',
                    self._message,
                    http_status=429,
                    headers={'Retry-After': str(retry_after)},
                )
            dq.append(now)

    def reset_for_tests(self) -> None:
        """Clear all bucket state. Called from autouse pytest fixtures.
        NEVER call this from production code paths."""
        with self._lock:
            self._buckets.clear()
            self._last_sweep = 0.0


# ---------------------------------------------------------------------------
# Mode gate — re-reads SEARCH_API_MODE per call.
# ---------------------------------------------------------------------------

def enforce_mode_gate(request: Request) -> None:
    """Raise APIError if SEARCH_API_MODE forbids this request.

    Env re-read per call so production can flip the flag without
    restart. localhost-only uses _is_loopback_request (every-XFF-entry
    must be loopback). Disabled is HTTP 503.
    """
    mode = (os.environ.get('SEARCH_API_MODE', 'open') or 'open').strip().lower()
    if mode == 'disabled':
        raise APIError('disabled', 'Search API disabled', http_status=503)
    if mode == 'localhost-only':
        if not _is_loopback_request(request):
            raise APIError(
                'localhost_only',
                'Endpoint restricted to localhost',
                http_status=403,
            )


# ---------------------------------------------------------------------------
# Concern #2 — per-endpoint envelope rendering (replaces global handlers).
# ---------------------------------------------------------------------------

def _build_envelope_response(*args) -> JSONResponse:
    """Build an error envelope from APIError or validation errors.

    Concern #2: invoked from INSIDE endpoint bodies via `wrap_endpoint`,
    NOT installed as a global FastAPI exception handler. Legacy /api/*
    routes keep their default behavior (e.g., 422 dump on validation
    failure).

    Signatures (both supported):
        _build_envelope_response(exc)
        _build_envelope_response(request, exc)

    The single-arg form is what the helper-level tests call. The two-arg
    form is what wrap_endpoint uses internally (request reserved for future
    enrichment, e.g. correlation IDs).
    """
    if len(args) == 1:
        exc = args[0]
    elif len(args) == 2:
        _request, exc = args
    else:
        raise TypeError(
            f"_build_envelope_response takes 1 or 2 positional args, got {len(args)}"
        )

    if isinstance(exc, APIError):
        body = {'error': {'code': exc.code, 'message': exc.message}}
        return JSONResponse(
            status_code=exc.http_status,
            content=body,
            headers=exc.headers or None,
        )
    if isinstance(exc, (RequestValidationError, PydanticValidationError)):
        try:
            errs = list(exc.errors() if hasattr(exc, 'errors') else [])
        except Exception:
            errs = []
        if not errs:
            errs = [{'msg': 'invalid request', 'loc': ()}]
        first = errs[0]
        message = str(first.get('msg', 'invalid request'))
        fields: list[str] = []
        for e in errs:
            loc = e.get('loc') or []
            parts = [str(p) for p in loc if p != 'body']
            if parts:
                fields.append('.'.join(parts))
        body = {'error': {
            'code': 'invalid_request',
            'message': message,
            'fields': fields,
        }}
        return JSONResponse(status_code=400, content=body)
    return JSONResponse(
        status_code=500,
        content={'error': {'code': 'internal_error', 'message': 'Internal error'}},
    )


# Which surface a request came through, for the `channel` property. The GPT facade
# marks the ASGI scope; both background-job runners set `research_job`. A scope key,
# unlike a header, cannot be set by the caller, so the label cannot be spoofed.
API_CHANNEL_SCOPE_KEY = 'genizah_api_channel'


API_CHANNELS = ('chatgpt', 'mcp')


def api_channel(request) -> str:
    """'api' | 'chatgpt' | 'mcp', with '_job' appended for a background job.

    'mcp' is set by web/mcp_server.py's private in-process wrapper, which only the
    MCP adapter can reach; the GPT facade's own marker keeps it (``_mark_chatgpt``).
    """
    scope = getattr(request, 'scope', None) or {}
    marker = scope.get(API_CHANNEL_SCOPE_KEY)
    channel = marker if marker in API_CHANNELS else 'api'
    return channel + '_job' if scope.get('research_job') is not None else channel


# The `ua_family` property: a coarse class of the caller's User-Agent, so the events can tell
# the research skill, plain scripts and AI clients apart. The raw User-Agent is never sent.
UA_FAMILIES = (
    'genizah-skill', 'claude-code', 'claude-user', 'openai-mcp', 'codex', 'chatgpt-user',
    'google-agent', 'python-requests', 'curl', 'headless', 'browser', 'other',
)

# First match wins, so the more specific token comes first: a Claude Code fetch can say
# "Claude-User (claude-code/...)", and the ChatGPT and Claude-app agents look like browsers.
_UA_TOKENS = (
    ('genizah-research-skill/', 'genizah-skill'),
    ('claude-code', 'claude-code'),
    ('claude-user', 'claude-user'),
    (' claude/', 'claude-user'),  # the Claude desktop app's own requests
    ('openai-mcp', 'openai-mcp'),
    ('codex', 'codex'),
    ('chatgpt-user', 'chatgpt-user'),
    ('google-agent', 'google-agent'),
    ('python-requests', 'python-requests'),
    ('headless', 'headless'),
)
_BROWSER_ENGINES = ('chrome/', 'firefox/', 'safari/')
_NOT_A_BROWSER = ('bot', 'crawl', 'spider', 'slurp', 'compatible;', 'http://', 'https://')

# Set by the MCP adapter on its in-process facade calls (web/mcp_server.py), which would
# otherwise be classed by the HTTP client's own User-Agent. A scope key, as with the channel.
UA_FAMILY_SCOPE_KEY = 'genizah_ua_family'


def ua_family(user_agent: Optional[str]) -> str:
    """One of UA_FAMILIES for a User-Agent string; 'other' when nothing matches."""
    ua = (user_agent or '')[:512].lower()
    for token, family in _UA_TOKENS:
        if token in ua:
            return family
    if ua.startswith('curl/'):
        return 'curl'
    if (ua.startswith('mozilla/') and any(e in ua for e in _BROWSER_ENGINES)
            and not any(t in ua for t in _NOT_A_BROWSER)):
        return 'browser'
    return 'other'


def request_ua_family(request) -> str:
    """The request's ua_family: the adapter's scope mark when present, else its User-Agent."""
    scope = getattr(request, 'scope', None) or {}
    marked = scope.get(UA_FAMILY_SCOPE_KEY)
    if marked in UA_FAMILIES:
        return marked
    try:
        return ua_family(request.headers.get('user-agent'))
    except Exception:
        return 'other'


def wrap_endpoint(*, endpoint_name: str):
    """Decorator that owns the try/except/finally + envelope + PostHog
    capture pattern shared by all search-helper endpoints.

    This version OWNS the boilerplate, so endpoints get the full structure for free.

    Usage (in web/search_api.py):

        @wrap_endpoint(endpoint_name='search')
        async def _search_body(request: Request, *, captured_state: dict):
            # Pure handler body. Raise APIError or PydanticValidationError
            # on errors. captured_state is a dict the wrapper passes in for
            # the finally-block PostHog capture (mode, result_count, etc.).
            captured_state['mode'] = req.mode
            captured_state['result_count'] = len(results)
            return envelope

    The wrapper:
      - Resolves client_ip via _resolve_rate_limit_key.
      - Catches APIError → routes through _build_envelope_response.
      - Catches RequestValidationError / PydanticValidationError → routes
        through _build_envelope_response with code='invalid_request' AND
        fires PostHog 'invalid_request' capture (R2-#6 + Concern #12).
      - Catches any other Exception → logger.exception + 500 envelope.
      - finally: capture_api_event with status_code/error_code pinned by
        the branch above.
    """
    def _decorator(handler: Callable[..., Awaitable]) -> Callable[..., Awaitable]:
        async def _wrapped(request: Request):
            t0 = time.monotonic()
            client_ip = _resolve_rate_limit_key(request)
            channel = api_channel(request)
            family = request_ua_family(request)
            captured_state: dict = {
                'mode': None,
                'result_count': None,
                # Uniform PostHog event shape across endpoints.
                # browse + parallels handlers may overwrite if they ever start
                # accepting a search_mode field; today both leave them at
                # None/0 (set explicitly in the handler bodies for clarity).
                'search_mode_value': None,
                'responsa_options_count': 0,
                # Populated by /api/search and
                # /api/browse handlers from is_synthetic_sys_id(sys_id) on the
                # response. /api/parallels INTENTIONALLY leaves None: parallels
                # takes `text`, not `sys_id`, so there is no canonical seed
                # sys_id to tag.
                'is_synthetic': None,
            }
            status_code = 200
            error_code: Optional[str] = None
            try:
                result = await handler(
                    request,
                    captured_state=captured_state,
                )
                return result
            except APIError as exc:
                status_code = exc.http_status
                error_code = exc.code
                return _build_envelope_response(request, exc)
            except (RequestValidationError, PydanticValidationError) as exc:
                status_code = 400
                error_code = 'invalid_request'
                return _build_envelope_response(request, exc)
            except Exception:
                logger.exception('%s endpoint unhandled exception', endpoint_name)
                status_code = 500
                error_code = 'internal_error'
                fallback = APIError('internal_error', 'Internal error', http_status=500)
                return _build_envelope_response(request, fallback)
            finally:
                try:
                    elapsed = time.monotonic() - t0
                    capture_api_event(
                        endpoint=endpoint_name,
                        mode=captured_state.get('mode'),
                        latency_seconds=elapsed,
                        result_count=captured_state.get('result_count'),
                        status_code=status_code,
                        error_code=error_code,
                        client_ip=client_ip,
                        # Plumb the two new properties from the
                        # captured_state contract so wrap_endpoint-decorated
                        # endpoints (browse, parallels) emit a uniform shape.
                        search_mode_value=captured_state.get('search_mode_value'),
                        responsa_options_count=captured_state.get('responsa_options_count', 0),
                        # Populated by /api/browse
                        # handler; /api/parallels intentionally leaves None.
                        is_synthetic=captured_state.get('is_synthetic'),
                        channel=channel,
                        ua_family=family,
                    )
                except Exception:
                    logger.warning(
                        'capture_api_event failed in %s finally', endpoint_name,
                    )
        return _wrapped
    return _decorator


# ---------------------------------------------------------------------------
# IP-hash with persistent salt.
# ---------------------------------------------------------------------------

def _resolve_posthog_ip_salt() -> str:
    """Read POSTHOG_IP_SALT from env. If absent, auto-generate AND persist.

    Concern #11 (Gemini LOW): on some Windows environments os.replace can
    behave inconsistently if target file is being read; os.chmod is a no-op
    on Windows. Both are documented as best-effort here. Production should
    set POSTHOG_IP_SALT explicitly so hashes survive restarts.
    """
    env_salt = os.environ.get('POSTHOG_IP_SALT', '').strip()
    if env_salt:
        return env_salt
    salt_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), '_secrets')
    salt_path = os.path.join(salt_dir, 'posthog_ip_salt')
    try:
        if os.path.exists(salt_path):
            with open(salt_path, 'r', encoding='utf-8') as f:
                v = f.read().strip()
                if v:
                    return v
        os.makedirs(salt_dir, exist_ok=True)
        new_salt = secrets.token_hex(32)
        tmp_path = salt_path + '.tmp'
        with open(tmp_path, 'w', encoding='utf-8') as f:
            f.write(new_salt)
        os.replace(tmp_path, salt_path)  # Concern #11: best-effort on Windows.
        try:
            os.chmod(salt_path, 0o600)  # Concern #11: no-op on Windows.
        except OSError:
            pass
        logger.warning(
            "POSTHOG_IP_SALT not set; auto-generated and persisted to %s. "
            "Production should set POSTHOG_IP_SALT explicitly.", salt_path,
        )
        return new_salt
    except OSError as exc:
        logger.warning(
            "POSTHOG_IP_SALT auto-persist failed (%s); using process-local salt.",
            exc,
        )
        return secrets.token_hex(32)


_POSTHOG_IP_SALT = _resolve_posthog_ip_salt()


def hash_ip(ip: str) -> str:
    """16-hex-char HMAC-SHA256 of an IP using the persistent salt."""
    if not ip:
        ip = 'unknown'
    return hmac.new(
        _POSTHOG_IP_SALT.encode('utf-8'),
        ip.encode('utf-8'),
        hashlib.sha256,
    ).hexdigest()[:16]


# ---------------------------------------------------------------------------
# Bucket helpers — verbatim string labels sent to PostHog.
# ---------------------------------------------------------------------------

def latency_bucket(elapsed_seconds: float) -> str:
    if elapsed_seconds < 0.1:
        return 'lt_100ms'
    if elapsed_seconds < 0.5:
        return 'lt_500ms'
    if elapsed_seconds < 2.0:
        return 'lt_2s'
    if elapsed_seconds < 10.0:
        return 'lt_10s'
    return 'gte_10s'


def result_count_bucket(n: int) -> str:
    if n <= 0:
        return 'zero'
    if n <= 10:
        return 'count_1_10'
    if n <= 50:
        return 'count_11_50'
    return 'count_51_200'


# ---------------------------------------------------------------------------
# PostHog server-side capture with drop counter.
# ---------------------------------------------------------------------------

_event_queue: queue.Queue = queue.Queue(maxsize=10000)
_drain_thread_started = threading.Event()
_request_counter = 0
_request_counter_lock = threading.Lock()

# Concern #9: count silent drops on queue.Full so operators can diagnose
# observability gaps under load. No public endpoint — exposed via
# get_dropped_event_count() for diagnostics / future health endpoint.
_dropped_events: int = 0
_dropped_events_lock = threading.Lock()


def get_dropped_event_count() -> int:
    """Return the number of PostHog events dropped because the queue was full.

    Without this counter, queue.Full drops are
    silent — hard to diagnose under load. This counter is monotonic; it
    does not reset across the process lifetime.
    """
    with _dropped_events_lock:
        return _dropped_events


def _drain_posthog_queue() -> None:
    """Daemon thread: drain _event_queue, POST each event to PostHog."""
    api_key = os.environ.get('POSTHOG_API_KEY', '').strip()
    while True:
        try:
            event = _event_queue.get(timeout=60)
        except queue.Empty:
            continue
        if not api_key:
            continue
        try:
            payload = {
                'api_key': api_key,
                'event': event['event'],
                'distinct_id': event['distinct_id'],
                'properties': event['properties'],
                'timestamp': event['timestamp'],
            }
            requests.post(POSTHOG_CAPTURE_URL, json=payload, timeout=2.0)
        except Exception:
            pass


def _start_drain_thread_once() -> None:
    if _drain_thread_started.is_set():
        return
    _drain_thread_started.set()
    t = threading.Thread(
        target=_drain_posthog_queue,
        name='posthog-api-drain',
        daemon=True,
    )
    t.start()


def _should_sample() -> bool:
    """Atomic-ish counter mod N. Default N=1 → every request."""
    global _request_counter
    try:
        n = max(1, int(os.environ.get('SEARCH_API_POSTHOG_SAMPLE_N', '1')))
    except ValueError:
        n = 1
    with _request_counter_lock:
        _request_counter += 1
        idx = _request_counter
    return (idx % n) == 0


def _known_ua_family(value: Optional[str]) -> Optional[str]:
    """A ua_family as sent: a value outside UA_FAMILIES (a raw User-Agent passed by mistake,
    say) goes out as 'other', never as itself."""
    if value is None:
        return None
    return value if value in UA_FAMILIES else 'other'


def capture_api_event(
    *,
    endpoint: str,
    mode: Optional[str],
    latency_seconds: float,
    result_count: Optional[int],
    status_code: int,
    error_code: Optional[str],
    client_ip: str,
    # Literal `search_mode` enum value (any key of
    # web.search_api._SEARCH_MODE_TO_INTERNAL, recorded as given; None when the
    # field is structurally absent/invalid) and count of True flags in the validated
    # ResponsaOptions (0 when search_mode != 'responsa' or options omitted).
    search_mode_value: Optional[str] = None,
    responsa_options_count: int = 0,
    # True if the request landed on a
    # synthetic sys_id (per is_synthetic_sys_id helper); False if real Alma;
    # None when the property is structurally inapplicable (/api/parallels
    # takes text not sys_id, or pre-resolution error paths).
    is_synthetic: Optional[bool] = None,
    # api_channel(request): which surface the call came through (direct API, the
    # GPT facade, or either one's background job). None only for a caller that
    # predates the property.
    channel: Optional[str] = None,
    # The plain record page (web/record_page.py): what the request came to
    # (record, redirect, candidates, suggestions, not_found, loading, unknown_sys_id,
    # shelfmark_in_path, ...),
    # how its shelfmark matched (exact, catalogue_form, alias, none), and whether every part
    # of the record was read. None on every other endpoint.
    outcome: Optional[str] = None,
    shelfmark_match: Optional[str] = None,
    record_complete: Optional[bool] = None,
    # request_ua_family(request): one of UA_FAMILIES. None only for a caller that predates it.
    ua_family: Optional[str] = None,
    # /api/search: whether the answer came from the result cache (web/search_result_cache.py)
    # rather than a search. None on every other endpoint and before the cache was looked up.
    cache_hit: Optional[bool] = None,
) -> None:
    """Enqueue a search_api_request PostHog event. Never blocks; never raises.

    Concern #9 fix: drops are counted via _dropped_events, exposed by
    get_dropped_event_count(). Best-effort observability.

    NEVER logged: query, filters, gap, response items, snippets, full text.
    """
    global _dropped_events
    _start_drain_thread_once()
    if not _should_sample():
        return
    try:
        props: dict = {
            'endpoint': endpoint,
            'mode': mode,
            'latency_bucket': latency_bucket(latency_seconds),
            'status_code': status_code,
            'error_code': error_code,
        }
        if result_count is not None:
            props['result_count_bucket'] = result_count_bucket(result_count)
        # Always present (None/0 when not applicable)
        # so PostHog dashboards see a uniform event shape across endpoints.
        props['search_mode_value'] = search_mode_value
        props['responsa_options_count'] = int(responsa_options_count or 0)
        # Uniform shape: present on /api/search and
        # /api/browse events; None on /api/parallels (parallels takes text,
        # not sys_id, so there is no canonical seed to tag).
        props['is_synthetic'] = is_synthetic
        props['channel'] = channel
        props['outcome'] = outcome
        props['shelfmark_match'] = shelfmark_match
        props['record_complete'] = record_complete
        props['ua_family'] = _known_ua_family(ua_family)
        props['cache_hit'] = cache_hit
        event = {
            'event': 'search_api_request',
            'distinct_id': hash_ip(client_ip),
            'properties': props,
            'timestamp': datetime.now(timezone.utc).isoformat(),
        }
        # NOTE: we look up _event_queue via the module attribute (not as a
        # closure) so test monkeypatch.setattr('web.api_hardening._event_queue', ...)
        # is respected. The local name binds to whatever the module currently
        # holds when this function is called.
        try:
            _event_queue.put_nowait(event)
        except queue.Full:
            with _dropped_events_lock:
                _dropped_events += 1  # Concern #9
    except Exception:
        pass


def capture_mcp_tool_event(
    *,
    tool: str,
    status_code: int,
    error_code: Optional[str],
    latency_seconds: float,
    protocol_version: Optional[str],
    client_label: Optional[str],
    client_ip: str,
    ua_family: Optional[str] = None,
) -> None:
    """Enqueue an ``mcp_tool_call`` PostHog event. Never blocks; never raises.

    One per MCP tool call, including
    calls the facade refuses before any search handler runs, which emit no
    ``search_api_request``. ``client_label`` is the caller-supplied MCP clientInfo
    name: a diagnostic label only, never an identity. NEVER logged: tool
    arguments, queries, results.
    """
    global _dropped_events
    _start_drain_thread_once()
    if not _should_sample():
        return
    try:
        event = {
            'event': 'mcp_tool_call',
            'distinct_id': hash_ip(client_ip),
            'properties': {
                'tool': tool,
                'status_code': status_code,
                'error_code': error_code,
                'latency_bucket': latency_bucket(latency_seconds),
                'protocol_version': protocol_version,
                'client_label': client_label,
                'ua_family': _known_ua_family(ua_family),
            },
            'timestamp': datetime.now(timezone.utc).isoformat(),
        }
        try:
            _event_queue.put_nowait(event)
        except queue.Full:
            with _dropped_events_lock:
                _dropped_events += 1
    except Exception:
        pass


__all__ = [
    'RateLimiter', 'DailyBudget', 'DAILY_BUDGET_WINDOW_SECONDS',
    'APIError', 'ERROR_CODES', 'WARNING_CODES',
    'enforce_mode_gate',
    '_resolve_rate_limit_key', '_is_loopback_request',
    'hash_ip', 'capture_api_event', 'capture_mcp_tool_event', 'get_dropped_event_count',
    'API_CHANNEL_SCOPE_KEY', 'API_CHANNELS', 'api_channel',
    'UA_FAMILIES', 'UA_FAMILY_SCOPE_KEY', 'ua_family', 'request_ua_family',
    'latency_bucket', 'result_count_bucket',
    'wrap_endpoint', '_build_envelope_response',
    'POSTHOG_CAPTURE_URL', 'LOOPBACK_IPS', 'RATE_LIMIT_BUCKET_TTL',
    '_TRUSTED_PROXIES',
]
