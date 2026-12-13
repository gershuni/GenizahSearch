"""Circuit breakers keyed by upstream host.

One breaker per host (``breaker_for(url)``), so a failing Cambridge image server never blanks
NLI, and a failing NLI never blanks Cambridge. Every NLI host (``*.nli.org.il``) is the single
key ``"nli"``, and that key is the one breaker ``shared/nli_circuit_breaker.py`` keeps, with its
own threshold, window and telemetry: there is one NLI state, never two.

The rules of every breaker are NLI's:

- ``threshold`` consecutive failures open it for ``window`` seconds (``time.monotonic()``);
- no half-open state: once the window passes it is closed, and the counter is NOT reset, so the
  next failure opens it again at once (a host that flaps is found faster the second time);
- a success resets the counter and closes it;
- callbacks on opening and closing run outside the lock and never raise into the caller.

Other hosts open after ``HOST_CIRCUIT_THRESHOLD`` (5) failures in a row for
``HOST_CIRCUIT_WINDOW`` (60) seconds. The threshold is above NLI's 3 because a key is one host:
three readers on one broken canvas answering 5xx should not blank a whole library for a minute,
and any 200 resets the count. Their opening and closing are logged at WARNING; the counts are in
``stats()`` (the web's runtime stats). What counts as a failure is decided by the caller
(``shared/upstream_fetch.py::guarded_get``).

The registry holds at most ``MAX_KEYS`` hosts; past that, closed hosts with no failures are
dropped first, so the hosts a process ever sees cannot grow it without bound.
"""
from __future__ import annotations

import logging
import math
import os
import threading
import time
from typing import Callable, Optional
from urllib.parse import urlparse

logger = logging.getLogger(__name__)

HOST_CIRCUIT_THRESHOLD = max(1, int(os.environ.get('HOST_CIRCUIT_THRESHOLD', '5')))
HOST_CIRCUIT_WINDOW = max(1, int(os.environ.get('HOST_CIRCUIT_WINDOW', '60')))

#: The key of every NLI host.
NLI_KEY = 'nli'
#: Most hosts the registry keeps.
MAX_KEYS = 64

_NLI_SUFFIX = 'nli.org.il'


class HostBreaker:
    """One host's breaker. Thread-safe; process-local."""

    def __init__(self, key: str, threshold: int, window: int,
                 on_open: Optional[Callable[[int, str, str], None]] = None,
                 on_close: Optional[Callable[[float, str], None]] = None,
                 lock_of: Optional[Callable[[], object]] = None):
        """``lock_of``: where to find the lock at each use (NLI's module keeps its ``_lock``
        there, where its tests instrument it); by default the breaker's own."""
        self.key = key
        self.threshold = threshold
        self.window = window
        self._on_open = on_open
        self._on_close = on_close
        own = threading.Lock()
        self._lock_of = lock_of or (lambda: own)
        self._failures = 0
        self._open_until = 0.0
        self._opened_at = 0.0

    def is_open(self) -> bool:
        with self._lock_of():
            if self._open_until <= 0.0:
                return False
            return time.monotonic() < self._open_until

    def retry_after(self) -> int:
        """Whole seconds left in the open window (0 when closed), never more than the window.

        ``left`` is rounded to the microsecond before it is rounded up: ``now + window`` is
        rounded when it is stored, so with an unchanged clock ``left`` can come out a hair
        over the window (60.000000000000014), and ``ceil`` would make that 61."""
        with self._lock_of():
            left = self._open_until - time.monotonic()
        return max(1, math.ceil(round(left, 6))) if left > 0 else 0

    def record_failure(self, failure_type: str, path: str) -> None:
        just_opened = False
        failures = 0
        with self._lock_of():
            self._failures += 1
            now = time.monotonic()
            if self._failures >= self.threshold and self._open_until <= now:
                self._open_until = now + self.window
                self._opened_at = now
                just_opened = True
                failures = self._failures
        if just_opened:
            self._call(self._on_open, failures, path, failure_type)

    def record_success(self, path: str = '') -> None:
        was_open = False
        opened_at = 0.0
        with self._lock_of():
            if self._open_until > time.monotonic():
                was_open = True
                opened_at = self._opened_at
            self._failures = 0
            self._open_until = 0.0
            self._opened_at = 0.0
        if was_open:
            self._call(self._on_close, max(0.0, time.monotonic() - opened_at), path)

    def snapshot(self) -> dict:
        with self._lock_of():
            return {
                'consecutive_failures': self._failures,
                'open_until_monotonic': self._open_until,
                'opened_at_monotonic': self._opened_at,
                'is_open_now': self._open_until > time.monotonic(),
                'threshold': self.threshold,
                'window_seconds': self.window,
            }

    def reset(self) -> None:
        with self._lock_of():
            self._failures = 0
            self._open_until = 0.0
            self._opened_at = 0.0

    def _idle(self) -> bool:
        with self._lock_of():
            return self._failures == 0 and self._open_until <= time.monotonic()

    def _call(self, callback, *args) -> None:
        if callback is None:
            return
        try:
            callback(*args)
        except Exception:
            logger.debug('host breaker callback for %s suppressed', self.key, exc_info=True)


def _log_opened(key: str):
    def _opened(failures: int, path: str, failure_type: str) -> None:
        logger.warning('Upstream host %s unavailable: breaker open for %ss after %d failures '
                       '(last: %s at %s)', key, HOST_CIRCUIT_WINDOW, failures, failure_type, path)
    return _opened


def _log_closed(key: str):
    def _closed(downtime: float, path: str) -> None:
        logger.warning('Upstream host %s answering again after %.1fs (%s)', key, downtime,
                       path or '<unspecified>')
    return _closed


def host_key(url: str) -> str:
    """The breaker key of ``url``: its lowercased hostname, or ``"nli"`` for any NLI host;
    ``''`` when ``url`` has no hostname."""
    try:
        host = (urlparse(str(url)).hostname or '').lower().rstrip('.')
    except ValueError:
        return ''
    if host == _NLI_SUFFIX or host.endswith('.' + _NLI_SUFFIX):
        return NLI_KEY
    return host


_registry: dict[str, HostBreaker] = {}
_registry_lock = threading.Lock()


def breaker_for(url_or_key: str) -> HostBreaker:
    """The breaker of a URL's host, or of a key (``"nli"``, a hostname)."""
    text = str(url_or_key or '')
    key = host_key(text) if '://' in text else text.lower()
    if key == NLI_KEY:
        from shared import nli_circuit_breaker
        return nli_circuit_breaker._breaker
    with _registry_lock:
        breaker = _registry.get(key)
        if breaker is None:
            if len(_registry) >= MAX_KEYS:
                for idle in [k for k, b in _registry.items() if b._idle()]:
                    del _registry[idle]
                    if len(_registry) < MAX_KEYS:
                        break
            breaker = HostBreaker(key, HOST_CIRCUIT_THRESHOLD, HOST_CIRCUIT_WINDOW,
                                  on_open=_log_opened(key), on_close=_log_closed(key))
            _registry[key] = breaker
        return breaker


def stats() -> dict:
    """Each non-NLI host's breaker, for the runtime stats."""
    with _registry_lock:
        items = list(_registry.items())
    out = {}
    for key, breaker in items:
        snap = breaker.snapshot()
        out[key] = {
            'open': snap['is_open_now'],
            'consecutive_failures': snap['consecutive_failures'],
            'retry_after': breaker.retry_after(),
        }
    return out


def _reset_for_tests() -> None:
    """Forget every non-NLI host. For TESTS only."""
    with _registry_lock:
        _registry.clear()
