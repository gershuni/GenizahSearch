"""Reconnect backoff: the browser side that keeps a restart from becoming a reload storm.

When the website restarts, every open tab's socket drops; socket.io retries on a
rigid 5 s cadence, and when the server is back each tab's implicit handshake
carries a client id the server no longer has, is refused, and nicegui.js reloads
the page at once -- every tab inside one 5 s window, each a full page build on
the one event loop, and the saturated server's late answers ("timeout") reload
them again. nicegui.js is served at an immutable cached URL and
``window.location.reload`` cannot be overridden, so the fix runs in ``<head>``
before the deferred socket.io.min.js: web/static/js/reconnect_backoff.js wraps
``window.io`` to delay NiceGUI's reload for a refused handshake or a (second)
timeout by an exponential, jittered backoff (per tab, in sessionStorage; hidden
tabs wait to be viewed). NiceGUI's FIRST timeout is its switch to long polling,
not a reload, and passes at once: delaying it sent the next attempt out on the
hanging websocket again and turned the fallback into a reload loop (review,
Chromium). A handshake refusal is never dropped (socket.io destroys that socket,
so the reload is the page's only way back), and a reconnect cancels a pending
timeout reload. socket.io's own reconnection schedule (1-5 s) is left alone
unless RECONNECT_DELAY_MAX_MS is set: a 30 s maximum equals the server's 30 s
``reconnect_timeout``, so after an ordinary 15-25 s outage the first retry often
came after the server had deleted the client, and a page that used to resume
seamlessly reloaded. The refused handshakes are cheap; the reloads are what is
spread.

Wake (2026-12-11): a visitor who comes back to a tab whose connection dropped
(a laptop that slept, a phone, a network that changed) waited out socket.io's
schedule, up to 5 s, behind NiceGUI's "Connection lost" notice. The script now
retries at once when the tab is viewed again or the browser reports the network
back, and starts the notice's delay over (web/static/common.css shows it after
5 s), so a return that reconnects shows no notice. Only a socket that has been
connected is woken, never one whose handshake was refused, and at most once in
2 s. Measured in Chromium against the app: up to 3.4 s before, under 0.1 s
after; behind an attempt left hanging on a websocket that never answers, 20.3 s
before. The page it reconnects to is kept by the server for
RECONNECT_PAGE_KEEP_SECONDS (web/framework_patches.py::_patch_page_keep).

``head_html`` INLINES the script: a ``src`` with ``defer`` would run after
socket.io.min.js, and a parser-blocking fetch is worse than ~5 KB inline. It is
added once for every page with ``ui.add_head_html(..., shared=True)`` in
web/main.py, so ``/privacy-extension`` and ``/reset-hints`` are covered too.
The server side counts the handshakes it refuses:
``web/framework_patches.py::_patch_handshake_counter`` (``/_internal/memstat``,
``handshakes``).

Env (docs/guides/ENV_VARS.md): RECONNECT_BACKOFF_ENABLED (default on; '0' turns
the whole script off), RECONNECT_BACKOFF_BASE_MS, RECONNECT_BACKOFF_CAP_MS (the
reload backoff), RECONNECT_DELAY_MAX_MS (socket.io's reconnectionDelayMax; unset
or 0 keeps socket.io's 5 s -- keep any value well below the time a page is kept)
and RECONNECT_WAKE_ENABLED (default on; '0' leaves the retry to socket.io).
Independent of POSTHOG_API_KEY: the backoff is not analytics.
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path

logger = logging.getLogger(__name__)

_JS_PATH = Path(__file__).resolve().parent / 'static' / 'js' / 'reconnect_backoff.js'

DEFAULT_BASE_MS = 1500        # first reload wait (doubles per consecutive reload)
DEFAULT_CAP_MS = 60000        # the exponential's cap (the jitter spreads around it)
DEFAULT_DELAY_MAX_MS = 0      # socket.io's reconnectionDelayMax; 0 = leave socket.io's 5000


_OFF = ('0', 'false', 'no', 'off')


def enabled() -> bool:
    return os.environ.get('RECONNECT_BACKOFF_ENABLED', '1').strip().lower() not in _OFF


def wake_enabled() -> bool:
    """Retry at once when the tab is viewed again or the network is back."""
    return os.environ.get('RECONNECT_WAKE_ENABLED', '1').strip().lower() not in _OFF


def _positive_int_env(name: str, default: int) -> int:
    try:
        value = int(os.environ.get(name, '').strip() or default)
    except ValueError:
        return default
    return value if value > 0 else default


def _non_negative_int_env(name: str, default: int) -> int:
    try:
        value = int(os.environ.get(name, '').strip() or default)
    except ValueError:
        return default
    return value if value >= 0 else default


def config() -> dict:
    """What the browser reads from ``window.GS_RECONNECT``."""
    return {
        'base_ms': _positive_int_env('RECONNECT_BACKOFF_BASE_MS', DEFAULT_BASE_MS),
        'cap_ms': _positive_int_env('RECONNECT_BACKOFF_CAP_MS', DEFAULT_CAP_MS),
        'delay_max_ms': _non_negative_int_env('RECONNECT_DELAY_MAX_MS', DEFAULT_DELAY_MAX_MS),
        'wake': wake_enabled(),
    }


def head_html() -> str:
    """The <head> snippet: the config, then the script inlined. '' when switched off."""
    if not enabled():
        return ''
    try:
        script = _JS_PATH.read_text(encoding='utf-8')
    except OSError:
        logger.warning('reconnect_backoff: %s is missing; reloads are not spread', _JS_PATH)
        return ''
    return (f'<script>window.GS_RECONNECT={json.dumps(config())};</script>\n'
            f'<script>\n{script}</script>\n')
