"""Shared NLI circuit breaker (one process-wide instance).

Trips after N consecutive failures across ANY NLI call site; short-circuits
further calls for `NLI_CIRCUIT_WINDOW` seconds. Process-local.

Decisions encoded:
- single global "NLI" breaker key: every NLI host is the key "nli" of
  shared/host_circuit_breaker.py, whose other hosts have breakers of their own
- shared global state across all call sites: the one HostBreaker below
- threading.Lock-guarded state (inside HostBreaker)
- time.monotonic() (NEVER time.time())
- Timeout / ConnectionError / 5xx / 429 trip the breaker
- 404 and empty-manifest do NOT trip (caller responsibility)
- record_success resets counter
- env-driven thresholds + read timeouts
- fire-and-forget PostHog telemetry on state transitions

Auto-recovery semantics (RESEARCH Open Question 2):
- When `_open_until` elapses WITHOUT explicit record_success, the counter is
  NOT reset. The next failure re-trips after 1 additional increment.
- Rationale: flapping NLI should be detected faster on the second outage.
- Trade-off: a single transient failure post-recovery re-trips immediately;
  acceptable per CONTEXT (flat 60s window, no half-open state).

Usage from any NLI call site:

    from shared.nli_circuit_breaker import (
        is_open, record_failure, record_success,
        NLI_CONNECT_TIMEOUT, NLI_IIIF_READ_TIMEOUT,
    )

    if is_open():
        return []  # short-circuit
    try:
        resp = session.get(url, timeout=(NLI_CONNECT_TIMEOUT, NLI_IIIF_READ_TIMEOUT))
        if resp.status_code == 200:
            record_success(path='my_call_site')
            return ...
        elif resp.status_code == 429 or 500 <= resp.status_code < 600:
            failure_type = '429' if resp.status_code == 429 else '5xx'
            record_failure(failure_type=failure_type, path='my_call_site')
        # 404 / empty -> per-sys_id negative cache only; do NOT call record_failure
    except requests.exceptions.Timeout:
        record_failure(failure_type='timeout', path='my_call_site')
    except requests.exceptions.ConnectionError:
        record_failure(failure_type='connection_error', path='my_call_site')
"""

import contextlib
import logging
import os
import threading
import time  # noqa: F401  -- the breaker reads time.monotonic(); tests patch it through here
from typing import Literal

from shared.host_circuit_breaker import NLI_KEY, HostBreaker

logger = logging.getLogger(__name__)

# -----------------------------------------------------------------------------
# Env-driven configuration. Read at module import. max(1, ...) defends
# against malformed values per V5 input validation (Security Domain).
# -----------------------------------------------------------------------------
NLI_CIRCUIT_THRESHOLD = max(1, int(os.environ.get('NLI_CIRCUIT_THRESHOLD', '3')))
NLI_CIRCUIT_WINDOW = max(1, int(os.environ.get('NLI_CIRCUIT_WINDOW', '60')))

# Read-timeout knobs — exported as module-level constants so callers in
# web/api.py, shared/puzzle_image_service.py, web/pages/puzzle.py, and
# genizah_core.py all import from here (single source of truth).
NLI_IIIF_READ_TIMEOUT = max(1, int(os.environ.get('NLI_IIIF_READ_TIMEOUT', '5')))
NLI_MARC_READ_TIMEOUT = max(1, int(os.environ.get('NLI_MARC_READ_TIMEOUT', '3')))
NLI_IMAGE_READ_TIMEOUT = max(1, int(os.environ.get('NLI_IMAGE_READ_TIMEOUT', '5')))
NLI_CONNECT_TIMEOUT = max(1, int(os.environ.get('NLI_CONNECT_TIMEOUT', '3')))

# -----------------------------------------------------------------------------
# State: one HostBreaker (shared/host_circuit_breaker.py), the breaker of the key
# "nli" there. Every NLI host maps to it, so the keyed breakers and this module
# share one counter. Process-local; thread-safe.
# -----------------------------------------------------------------------------

_lock = threading.Lock()  # the breaker's lock, looked up here at each use

# Type alias for failure-typing
FailureType = Literal['timeout', 'connection_error', '5xx', '429']


def is_open() -> bool:
    """True iff the breaker has tripped and callers should short-circuit.

    Auto-recovers when monotonic time passes the end of the window. Auto-recovery
    does NOT reset the failure counter — see module docstring for rationale.
    Cheap O(1) under lock. An open answer is noted as trouble (``watch_trouble``).
    """
    opened = _breaker.is_open()
    if opened:
        note_trouble()
    return opened


def is_failing() -> bool:
    """True while the breaker is open, or the last call that told anything of NLI failed."""
    return _breaker.is_open() or _breaker.snapshot()['consecutive_failures'] > 0


def retry_after() -> int:
    """Whole seconds left in the open window, 0 while the breaker is closed."""
    return _breaker.retry_after()


# -----------------------------------------------------------------------------
# Trouble met by one request. The image routes answer "no image" in two cases a reader
# must tell apart: NLI has no such image (404), or NLI did not answer -- the breaker
# turned the call away, a request timed out, a 5xx, a 429 (503). Every NLI call site
# already reports the second case here (``record_failure``) or asks ``is_open``, so a
# route learns it by watching its own thread while it works, and no helper has to pass
# a flag back up. Only a thread inside ``watch_trouble`` keeps a note.
# -----------------------------------------------------------------------------
_trouble = threading.local()


class Trouble:
    """``seen``: NLI failed, or the breaker turned a call away, inside the watch."""
    __slots__ = ('seen',)

    def __init__(self):
        self.seen = False


@contextlib.contextmanager
def watch_trouble():
    """Yield a ``Trouble`` that notes the NLI trouble this thread meets inside the block.

    Watches nest: what an inner watch saw, the outer one has seen too."""
    outer = getattr(_trouble, 'current', None)
    mine = Trouble()
    _trouble.current = mine
    try:
        yield mine
    finally:
        _trouble.current = outer
        if outer is not None and mine.seen:
            outer.seen = True


def note_trouble() -> None:
    """Note NLI trouble for the watch this thread is in, if any. Also for trouble that
    is no failure of its own: a semaphore wait that timed out, an outage remembered."""
    current = getattr(_trouble, 'current', None)
    if current is not None:
        current.seen = True


def record_failure(failure_type: FailureType, path: str) -> None:
    """Count an NLI failure. Trips the breaker when threshold reached.

    Args:
        failure_type: one of 'timeout' | 'connection_error' | '5xx' | '429'
        path: short identifier of the calling code site (e.g. 'fetch_fl_ids_from_nli');
              used in PostHog telemetry only

    When the count reaches THRESHOLD and the breaker is currently CLOSED, it opens
    for WINDOW seconds and emits `nli_breaker_opened` (outside the lock).
    """
    note_trouble()
    _breaker.record_failure(failure_type, path)


def record_success(path: str = '') -> None:
    """Reset the consecutive-failure counter on any successful NLI fetch.

    If the breaker was OPEN, emits `nli_breaker_closed` (outside the lock) with
    the downtime_seconds property.
    """
    _breaker.record_success(path)


# -----------------------------------------------------------------------------
# Test seams. _reset_for_tests is called by the autouse fixture in
# tests/conftest.py. _state_snapshot lets tests assert internal state
# without grabbing the lock manually.
# -----------------------------------------------------------------------------
def _state_snapshot() -> dict:
    """Return a snapshot of breaker state. For TESTS only."""
    return _breaker.snapshot()


def _reset_for_tests() -> None:
    """Reset all module state to fresh-import values. For TESTS only."""
    _breaker.reset()


# -----------------------------------------------------------------------------
# Telemetry. NEVER raises into caller; logs at DEBUG on failure.
# Imports the shared posthog_server module — NOT web/analytics.
# -----------------------------------------------------------------------------
def _safe_emit_opened(failures: int, path: str, failure_type: str) -> None:
    try:
        from shared.posthog_server import enqueue_event
        enqueue_event(
            event='nli_breaker_opened',
            properties={
                'consecutive_failures': failures,
                'triggering_path': path,
                'failure_type': failure_type,
                'threshold': NLI_CIRCUIT_THRESHOLD,
                'window_seconds': NLI_CIRCUIT_WINDOW,
            },
        )
    except Exception:
        logger.debug('nli_breaker_opened telemetry suppressed', exc_info=True)


def _safe_emit_closed(downtime_seconds: float, path: str) -> None:
    try:
        from shared.posthog_server import enqueue_event
        enqueue_event(
            event='nli_breaker_closed',
            properties={
                'downtime_seconds': round(downtime_seconds, 3),
                'closed_by_path': path or '<unspecified>',
            },
        )
    except Exception:
        logger.debug('nli_breaker_closed telemetry suppressed', exc_info=True)


_breaker = HostBreaker(NLI_KEY, NLI_CIRCUIT_THRESHOLD, NLI_CIRCUIT_WINDOW,
                       on_open=lambda failures, path, failure_type:
                           _safe_emit_opened(failures, path, failure_type),
                       on_close=lambda downtime, path: _safe_emit_closed(downtime, path),
                       lock_of=lambda: _lock)


__all__ = [
    # Public API
    'is_open',
    'record_failure',
    'record_success',
    'retry_after',
    'watch_trouble',
    'note_trouble',
    'Trouble',
    # Env-driven timeout constants for callers
    'NLI_CIRCUIT_THRESHOLD',
    'NLI_CIRCUIT_WINDOW',
    'NLI_CONNECT_TIMEOUT',
    'NLI_IIIF_READ_TIMEOUT',
    'NLI_MARC_READ_TIMEOUT',
    'NLI_IMAGE_READ_TIMEOUT',
    # Test seams (private by convention but exported for explicit access)
    '_state_snapshot',
    '_reset_for_tests',
]
