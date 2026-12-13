# -*- coding: utf-8 -*-
"""Unhandled server-side exceptions -> PostHog error tracking (`$exception`).

Browser errors already reach PostHog error tracking through posthog-js autocapture. This module
sends the web server's own unhandled Python exceptions to the same project, as `$exception`
events shaped like the ones posthog-python builds, so they group into issues beside them.

Where they are caught (``install``):
- ``ServerExceptionMiddleware``: an exception that escapes a page or an `/api/*` route (the
  mounted `/api` app included) on its way to Starlette's 500 handler. Re-raised unchanged.
- ``app.on_exception``: NiceGUI's one place for errors in UI event handlers, timers,
  ``background_tasks.create`` jobs and page code that finishes after the response.
- the asyncio loop's exception handler: a task started with ``asyncio.create_task`` whose
  exception nobody retrieved. The previous handler still runs, so the log line is unchanged.
- ``threading.excepthook``: a background thread that died. The previous hook still runs.

Delivery goes ONLY through ``shared.posthog_server.enqueue_event`` (the fire-and-forget queue
and its daemon thread), never a direct POST: an exception can arrive on any thread, and
``web/analytics.posthog_capture()`` needs a page's client.

Sent only when all of these hold:
- ``POSTHOG_API_KEY`` is set (the rule every server event follows; tests/conftest.py and
  scripts/run_local_tests.py blank it, so no test process sends);
- the process has answered a request under a public host name (``note_request_host``): the
  production server is reached as genizahsearch.com through nginx, a local run as localhost, a
  bare machine name or a private address, so a developer's run never sends -- the same line
  posthog-js draws with its localhost opt-out for the browser's errors;
- ``POSTHOG_SERVER_EXCEPTIONS`` is not ``0``/``false``/``off`` (an off switch, on by default).

Cost: each fingerprint (exception type + innermost in-app file and line) is sent at most once
per ``FINGERPRINT_COOLDOWN_SECONDS``; the next one sent carries ``suppressed_since_last``. At
most ``DAILY_CAP`` events leave per UTC day, whatever their fingerprints: a looping failure
costs at most ``DAILY_CAP`` x 31 a month, well inside the free tier shared with browser errors.

Privacy: no request body, query string, header, cookie or user identity is read. The exception
message is cut to ``VALUE_MAX_CHARS`` and scrubbed (``scrub_text``): e-mail addresses, tokens,
secrets in ``name=value`` form, URL query strings, UUIDs and Hebrew/Arabic text (a reader's
query) are replaced. File names are made relative (no server paths); no local variables.
"""

from __future__ import annotations

import asyncio
import ipaddress
import linecache
import logging
import os
import re
import threading
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

logger = logging.getLogger(__name__)

EVENT_NAME = '$exception'
DISTINCT_ID = 'web-server'
EXCEPTION_SOURCE = 'server'
LIB_NAME = 'posthog-python'
SWITCH_ENV = 'POSTHOG_SERVER_EXCEPTIONS'

FINGERPRINT_COOLDOWN_SECONDS = 600.0
DAILY_CAP = 500
MAX_FINGERPRINTS = 1000
MAX_FRAMES = 50
MAX_CHAIN = 5
VALUE_MAX_CHARS = 500
CONTEXT_LINE_MAX_CHARS = 300
PATH_MAX_CHARS = 200

REPO_ROOT = Path(__file__).resolve().parent.parent
_REPO_ROOT_STR = str(REPO_ROOT)
# Under the repository root but not our code: the server's venv lives inside the checkout.
_EXTERNAL_SEGMENTS = frozenset({'site-packages', 'dist-packages', 'venv', '.venv', 'env'})
_STDLIB_DIR = os.path.dirname(os.__file__)

# Client disconnects and shutdowns are not defects.
_IGNORED_TYPES: tuple[type[BaseException], ...] = (
    KeyboardInterrupt, SystemExit, GeneratorExit, asyncio.CancelledError,
    ConnectionResetError, ConnectionAbortedError, BrokenPipeError,
)
try:  # pragma: no branch
    from starlette.requests import ClientDisconnect
    _IGNORED_TYPES = _IGNORED_TYPES + (ClientDisconnect,)
except Exception:  # pragma: no cover - starlette is a dependency of NiceGUI
    pass

_MARK = '_genizah_error_tracked'


class ErrorTrackingCheck(RuntimeError):
    """Raised on purpose by /_internal/error-check (web/main.py) to check delivery end to end."""


# ---------------------------------------------------------------------------
# Scrubbing
# ---------------------------------------------------------------------------

_SECRET_NAMES = (
    r'access_token|refresh_token|provider_token|provider_refresh_token|token_hash|id_token|token'
    r'|api_key|apikey|password|passwd|secret|client_secret|authorization|cookie|session_id|jwt'
)
# A quoted value runs to its closing quote (spaces and delimiters included), or to the end of the
# cut message when the cut fell inside it; an unquoted value runs to the next space or delimiter.
_SECRET_KV_RE = re.compile(
    r'(?i)\b(' + _SECRET_NAMES + r')(["\']?\s*[=:]\s*)'
    r'(?:(["\'])(?:(?!\3).)*(?:\3|$)|[^\s"\'&,;})\]]+)', re.S)


def _redact_secret_value(match: re.Match) -> str:
    quote = match.group(3) or ''
    return f'{match.group(1)}{match.group(2)}{quote}[redacted]{quote}'

_BEARER_RE = re.compile(r'(?i)\b(bearer|basic)\s+[\w.~+/=-]{8,}')
_JWT_RE = re.compile(r'\beyJ[\w-]{6,}\.[\w-]{6,}(?:\.[\w-]*)?')
_API_KEY_RE = re.compile(r'\b(?:phc|phx|sk|pk|sb|ghp|gho|xox[abp])[_-][\w-]{10,}')
_EMAIL_RE = re.compile(r'[\w.+-]+@[\w-]+(?:\.[\w-]+)+')
_URL_QUERY_RE = re.compile(r'(\bhttps?://[^\s?#"\'<>]+)[?#][^\s"\'<>]*')
_UUID_RE = re.compile(
    r'\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b')
_LONG_OPAQUE_RE = re.compile(r'\b[A-Za-z0-9_-]{40,}\b')
# Hebrew and Arabic letters, with the spaces and punctuation between words of one phrase.
_SCRIPT = '֐-ۿݐ-ݿיִ-﷿ﹰ-ﻼ'
_SCRIPT_TEXT_RE = re.compile(
    '[' + _SCRIPT + '](?:[' + _SCRIPT + r'\s"\'.,:;!?()*%~\-]*[' + _SCRIPT + '])?')


def scrub_text(value: str, max_chars: int = VALUE_MAX_CHARS) -> str:
    """Cut ``value`` to ``max_chars`` (before any pattern runs), then replace personal data.

    Pure; never raises on a str.
    """
    text = value[:max_chars]
    text = _URL_QUERY_RE.sub(r'\1?[redacted]', text)
    text = _BEARER_RE.sub(r'\1 [redacted]', text)  # before name=value: `Authorization: Bearer x`
    text = _SECRET_KV_RE.sub(_redact_secret_value, text)
    text = _JWT_RE.sub('[redacted]', text)
    text = _API_KEY_RE.sub('[redacted]', text)
    text = _EMAIL_RE.sub('[email]', text)
    text = _UUID_RE.sub('[uuid]', text)
    text = _LONG_OPAQUE_RE.sub('[redacted]', text)
    text = _SCRIPT_TEXT_RE.sub('[text]', text)
    return text


# ---------------------------------------------------------------------------
# Frames and the $exception_list
# ---------------------------------------------------------------------------

def _relative_filename(abs_path: str) -> str:
    """A frame's file without the machine's directories."""
    norm = abs_path.replace('\\', '/')
    parts = norm.split('/')
    for marker in ('site-packages', 'dist-packages'):
        if marker in parts:
            return '/'.join(parts[parts.index(marker):])
    try:
        if os.path.commonpath([abs_path, _REPO_ROOT_STR]) == _REPO_ROOT_STR:
            return Path(abs_path).relative_to(REPO_ROOT).as_posix()
    except ValueError:
        pass
    try:
        if os.path.commonpath([abs_path, _STDLIB_DIR]) == _STDLIB_DIR:
            return 'stdlib/' + Path(abs_path).relative_to(_STDLIB_DIR).as_posix()
    except ValueError:
        pass
    return parts[-1] if parts else norm


def _is_in_app(abs_path: str) -> bool:
    """True for this repository's own code (web/, shared/, ...), not its venv or libraries."""
    try:
        if os.path.commonpath([abs_path, _REPO_ROOT_STR]) != _REPO_ROOT_STR:
            return False
        rel_parts = Path(abs_path).relative_to(REPO_ROOT).parts
    except ValueError:
        return False
    return not any(p.lower() in _EXTERNAL_SEGMENTS for p in rel_parts)


def _walk(exc: BaseException) -> list[tuple[Any, int]]:
    """(frame, lineno) pairs of ``exc``'s traceback, oldest call first, innermost last."""
    return list(traceback.walk_tb(exc.__traceback__))


def _frames(exc: BaseException) -> list[dict]:
    pairs = _walk(exc)[-MAX_FRAMES:]
    frames = []
    for frame, lineno in pairs:
        code = frame.f_code
        abs_path = code.co_filename or '<unknown>'
        entry = {
            'platform': 'python',
            'filename': _relative_filename(abs_path),
            'function': getattr(code, 'co_qualname', code.co_name),
            'module': frame.f_globals.get('__name__'),
            'lineno': lineno,
            'in_app': _is_in_app(abs_path),
        }
        line = linecache.getline(abs_path, lineno).strip() if lineno else ''
        if line:
            entry['context_line'] = line[:CONTEXT_LINE_MAX_CHARS]
        frames.append(entry)
    return frames


def _chain(exc: BaseException) -> list[tuple[BaseException, str | None]]:
    """``exc`` then its causes, outermost first (posthog-python's order): (exception, source)."""
    out: list[tuple[BaseException, str | None]] = []
    seen: set[int] = set()
    current: BaseException | None = exc
    source: str | None = None
    while current is not None and id(current) not in seen and len(out) < MAX_CHAIN:
        seen.add(id(current))
        out.append((current, source))
        if current.__cause__ is not None:
            current, source = current.__cause__, 'cause'
        elif current.__context__ is not None and not current.__suppress_context__:
            current, source = current.__context__, 'context'
        else:
            current = None
    return out


def _exception_entry(exc: BaseException, index: int, source: str | None) -> dict:
    exc_type = type(exc)
    if index == 0:
        mechanism = {'type': 'generic', 'handled': False, 'synthetic': False, 'exception_id': 0}
    else:
        mechanism = {'type': 'chained', 'source': source or 'context',
                     'exception_id': index, 'parent_id': index - 1}
    entry: dict = {
        'type': exc_type.__name__,
        'value': scrub_text(_safe_str(exc)),
        'mechanism': mechanism,
        'stacktrace': {'type': 'raw', 'frames': _frames(exc)},
    }
    if exc_type.__module__ not in ('builtins', '__main__'):
        entry['module'] = exc_type.__module__
    return entry


def _safe_str(exc: BaseException) -> str:
    try:
        return str(exc)
    except Exception:
        return ''


def fingerprint(exc: BaseException) -> str:
    """Rate-limit key: type and the innermost in-app frame (else the innermost frame)."""
    pairs = _walk(exc)
    chosen = None
    for frame, lineno in reversed(pairs):
        if _is_in_app(frame.f_code.co_filename):
            chosen = (frame, lineno)
            break
    if chosen is None and pairs:
        chosen = pairs[-1]
    where = ''
    if chosen is not None:
        frame, lineno = chosen
        where = f'{_relative_filename(frame.f_code.co_filename)}:{lineno}'
    return f'{type(exc).__module__}.{type(exc).__qualname__}|{where}'


def build_properties(
    exc: BaseException,
    *,
    capture_point: str,
    path: str | None = None,
    method: str | None = None,
    suppressed_since_last: int = 0,
) -> dict:
    """The `$exception` event's properties. Pure apart from reading source lines."""
    from version import APP_VERSION
    props: dict = {
        '$exception_list': [
            _exception_entry(e, i, src) for i, (e, src) in enumerate(_chain(exc))
        ],
        '$exception_level': 'error',
        '$exception_handled': False,
        '$exception_source': EXCEPTION_SOURCE,
        '$lib': LIB_NAME,
        '$process_person_profile': False,
        'platform': 'web',
        'error_source': EXCEPTION_SOURCE,
        'capture_point': capture_point,
        'app_version': APP_VERSION,
        'suppressed_since_last': suppressed_since_last,
    }
    if path:
        props['path'] = scrub_text(path, PATH_MAX_CHARS)
    if method:
        props['http_method'] = method[:10]
    return props


# ---------------------------------------------------------------------------
# Rate limit
# ---------------------------------------------------------------------------

def _utc_day() -> str:
    return datetime.now(timezone.utc).strftime('%Y-%m-%d')


class RateLimiter:
    """One event per fingerprint per cooldown, and a hard cap per UTC day. Thread-safe."""

    def __init__(
        self,
        cooldown_seconds: float = FINGERPRINT_COOLDOWN_SECONDS,
        daily_cap: int = DAILY_CAP,
        *,
        monotonic: Callable[[], float] = time.monotonic,
        utc_day: Callable[[], str] = _utc_day,
    ) -> None:
        self.cooldown_seconds = cooldown_seconds
        self.daily_cap = daily_cap
        self._monotonic = monotonic
        self._utc_day = utc_day
        self._lock = threading.Lock()
        self._last_sent: dict[str, float] = {}
        self._suppressed: dict[str, int] = {}
        self._day: str | None = None
        self._sent_today = 0
        self._cap_logged = False

    def admit(self, key: str) -> int | None:
        """None when ``key`` must not be sent now; else how many were held back before it."""
        with self._lock:
            day = self._utc_day()
            if day != self._day:
                self._day, self._sent_today, self._cap_logged = day, 0, False
            now = self._monotonic()
            last = self._last_sent.get(key)
            if last is not None and now - last < self.cooldown_seconds:
                self._count_suppressed(key)
                return None
            if self._sent_today >= self.daily_cap:
                self._count_suppressed(key)
                if not self._cap_logged:
                    self._cap_logged = True
                    logger.warning('error_tracking: %d server exceptions sent today (UTC); '
                                   'no more are sent until tomorrow', self.daily_cap)
                return None
            self._sent_today += 1
            self._last_sent[key] = now
            held = self._suppressed.pop(key, 0)
            if len(self._last_sent) > MAX_FINGERPRINTS:
                stale = [k for k, t in self._last_sent.items()
                         if now - t >= self.cooldown_seconds]
                for k in stale:
                    del self._last_sent[k]
                    self._suppressed.pop(k, None)
                if len(self._last_sent) > MAX_FINGERPRINTS:
                    self._last_sent.clear()
            return held

    def _count_suppressed(self, key: str) -> None:
        if key not in self._suppressed and len(self._suppressed) >= MAX_FINGERPRINTS:
            return
        self._suppressed[key] = self._suppressed.get(key, 0) + 1

    @property
    def sent_today(self) -> int:
        with self._lock:
            return self._sent_today


_limiter = RateLimiter()


# ---------------------------------------------------------------------------
# Production or not
# ---------------------------------------------------------------------------

_public_host_seen = False
_LOCAL_SUFFIXES = ('.localhost', '.local', '.test', '.internal', '.lan', '.home',
                   '.example', '.invalid', '.localdomain')


def is_local_host(host: str) -> bool:
    """True for a Host header a developer's run answers to: localhost, a bare machine name, a
    private or loopback address, a reserved test domain. Empty counts as local."""
    name = (host or '').strip().lower()
    if not name:
        return True
    if name.startswith('['):
        end = name.find(']')
        name = name[1:end] if end != -1 else name[1:]
    elif name.count(':') == 1:
        name = name.split(':', 1)[0]
    name = name.rstrip('.')
    try:
        return not ipaddress.ip_address(name).is_global
    except ValueError:
        pass
    if '.' not in name:
        return True
    return name.endswith(_LOCAL_SUFFIXES)


def note_request_host(host: str | None) -> None:
    """Remember that this process serves the public site, once a request names a public host."""
    global _public_host_seen
    if not _public_host_seen and host and not is_local_host(host):
        _public_host_seen = True


def _switch_on() -> bool:
    return os.environ.get(SWITCH_ENV, '1').strip().lower() not in ('0', 'false', 'off', 'no')


def delivery_allowed() -> bool:
    return (_switch_on()
            and bool(os.environ.get('POSTHOG_API_KEY', '').strip())
            and _public_host_seen)


# ---------------------------------------------------------------------------
# Capture
# ---------------------------------------------------------------------------

def capture_exception(
    exc: BaseException,
    *,
    capture_point: str,
    path: str | None = None,
    method: str | None = None,
) -> bool:
    """Queue ``exc`` as a `$exception` event if allowed and under the rate limit.

    Each exception object is considered once, whichever hook sees it first. Never raises;
    returns True when an event was queued.
    """
    try:
        if exc is None or isinstance(exc, _IGNORED_TYPES):
            return False
        if getattr(exc, _MARK, False):
            return False
        try:
            setattr(exc, _MARK, True)
        except Exception:
            pass
        if not delivery_allowed():
            return False
        held = _limiter.admit(fingerprint(exc))
        if held is None:
            return False
        props = build_properties(exc, capture_point=capture_point, path=path, method=method,
                                 suppressed_since_last=held)
        from shared.posthog_server import enqueue_event
        enqueue_event(EVENT_NAME, props, distinct_id=DISTINCT_ID)
        return True
    except Exception:
        logger.debug('error_tracking: capture dropped', exc_info=True)
        return False


def _header(scope: dict, name: bytes) -> str | None:
    for key, value in scope.get('headers') or ():
        if key == name:
            try:
                return value.decode('latin-1')
            except Exception:
                return None
    return None


def _route_path(scope: dict) -> str | None:
    """The matched route's template (``/manuscript/{sys_id}``), else the request path."""
    route = scope.get('route')
    template = getattr(route, 'path_format', None) or getattr(route, 'path', None)
    if isinstance(template, str) and template:
        root = scope.get('root_path') or ''
        return template if template.startswith(root) else root + template
    path = scope.get('path')
    return path if isinstance(path, str) else None


class ServerExceptionMiddleware:
    """Pure ASGI: note the Host, and capture an exception escaping the app, then re-raise it."""

    def __init__(self, app) -> None:
        self.app = app

    async def __call__(self, scope, receive, send):
        kind = scope.get('type')
        if kind in ('http', 'websocket') and not _public_host_seen:
            note_request_host(_header(scope, b'host'))
        if kind != 'http':
            return await self.app(scope, receive, send)
        try:
            await self.app(scope, receive, send)
        except Exception as exc:
            capture_exception(exc, capture_point='http', path=_route_path(scope),
                              method=scope.get('method'))
            raise


def _nicegui_page_path() -> str | None:
    """The page template of the client whose code raised, if a slot is current."""
    try:
        from nicegui.slot import Slot
        for slot in reversed(Slot.get_stack()):
            try:
                return slot.parent.client.page.path
            except RuntimeError:
                continue
    except Exception:
        pass
    return None


def on_nicegui_exception(exc: BaseException) -> None:
    """``app.on_exception`` handler (NiceGUI still logs it with its own handler)."""
    capture_exception(exc, capture_point='nicegui', path=_nicegui_page_path())


def _loop_exception_handler(previous):
    def handler(loop, context):
        exc = context.get('exception')
        if isinstance(exc, BaseException):
            capture_exception(exc, capture_point='asyncio')
        if previous is not None:
            previous(loop, context)
        else:
            loop.default_exception_handler(context)
    handler._genizah_error_tracking = True
    return handler


def install_loop_handler() -> None:
    """Startup hook: wrap the running loop's exception handler (once per loop)."""
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        return
    previous = loop.get_exception_handler()
    if getattr(previous, '_genizah_error_tracking', False):
        return
    loop.set_exception_handler(_loop_exception_handler(previous))


_installed = False
_previous_thread_hook = None


def _thread_excepthook(args) -> None:
    capture_exception(args.exc_value, capture_point='thread')
    hook = _previous_thread_hook or threading.__excepthook__
    hook(args)


def install(app) -> None:
    """Wire every capture point into the NiceGUI/FastAPI ``app``. Idempotent."""
    global _installed, _previous_thread_hook
    if _installed:
        return
    _installed = True
    app.add_middleware(ServerExceptionMiddleware)
    app.on_exception(on_nicegui_exception)
    app.on_startup(install_loop_handler)
    if threading.excepthook is not _thread_excepthook:
        _previous_thread_hook = threading.excepthook
        threading.excepthook = _thread_excepthook


def _reset_for_tests() -> None:
    """Test seam: forget the public host and the rate-limit state."""
    global _public_host_seen, _limiter
    _public_host_seen = False
    _limiter = RateLimiter()


__all__ = [
    'DAILY_CAP', 'ErrorTrackingCheck', 'FINGERPRINT_COOLDOWN_SECONDS', 'RateLimiter',
    'ServerExceptionMiddleware', 'build_properties', 'capture_exception', 'delivery_allowed',
    'fingerprint', 'install', 'install_loop_handler', 'is_local_host', 'note_request_host',
    'on_nicegui_exception', 'scrub_text',
]
