"""Fetches from a library host other than NLI, counted by that host's circuit breaker.

``guarded_get(url, path=..., getter=..., **kwargs)`` asks the host's breaker
(``shared/host_circuit_breaker.py``) first. With the breaker open it raises ``HostUnavailable``
at once, so no thread waits on a host that is known to be down. Otherwise it calls ``getter``
and counts the outcome the way the NLI call sites count theirs:

- a timeout, a connection error, a 5xx or a 429 is a failure;
- a 200 is a success (it closes the breaker and resets the count);
- anything else (404, other 4xx, a redirect that was not followed) is neither: the host
  answered, about one image.

``getter`` is passed in (``get_with_checked_redirects``, a session's ``get``,
``MetadataManager._library_get``), so redirect checks stay where they are. An NLI URL is
fetched without any counting here: NLI's call sites keep their own breaker checks, timeouts
and telemetry (a ``www.nli.org.il`` URL through ``/api/proxy_image`` counts as it did before).

The timeouts are (connect, read) pairs. requests' read timeout is the longest gap between
bytes, so it bounds a server's render of an image before its first byte, and any stall, but
not the transfer of a large image:

- ``IMAGE_TIMEOUT`` (3, 15) for IIIF images up to 2000 px wide. The desktop has fetched the
  same images from the same hosts with (3, 10); 15 leaves room for a server under load. The
  old single 30 s also meant 30 s to connect to a host that was down, which is what holds a
  worker thread when a host fails.
- ``MANIFEST_TIMEOUT`` (3, 5) for a library's IIIF manifest (JSON), whose read limit was
  already 5 s.
"""
from __future__ import annotations

import os

import requests

from shared.host_circuit_breaker import NLI_KEY, breaker_for

UPSTREAM_CONNECT_TIMEOUT = max(1, int(os.environ.get('UPSTREAM_CONNECT_TIMEOUT', '3')))
UPSTREAM_IMAGE_READ_TIMEOUT = max(1, int(os.environ.get('UPSTREAM_IMAGE_READ_TIMEOUT', '15')))
UPSTREAM_MANIFEST_READ_TIMEOUT = max(1, int(os.environ.get('UPSTREAM_MANIFEST_READ_TIMEOUT', '5')))

IMAGE_TIMEOUT = (UPSTREAM_CONNECT_TIMEOUT, UPSTREAM_IMAGE_READ_TIMEOUT)
MANIFEST_TIMEOUT = (UPSTREAM_CONNECT_TIMEOUT, UPSTREAM_MANIFEST_READ_TIMEOUT)


class HostUnavailable(requests.exceptions.RequestException):
    """The host's breaker is open: nothing was requested."""

    def __init__(self, host: str, retry_after: int):
        super().__init__(f'upstream host {host} unavailable; retry after {retry_after}s')
        self.host = host
        self.retry_after = retry_after


def guarded_get(url, *, path: str, getter, read_body: bool = False, **kwargs):
    """``getter(url, **kwargs)``, refused while the host's breaker is open, and counted.

    Raises ``HostUnavailable`` when the breaker is open; re-raises whatever ``getter`` raises.
    ``path`` names the calling site in the breaker's log lines.

    ``read_body``: for a streamed request (``stream=True``), read a 200's body here, so that a
    transfer that stalls or breaks after the headers counts as the host's failure, and the
    success is counted only once the body is in (``resp.content`` then returns it).
    """
    breaker = breaker_for(url)
    if breaker.key == NLI_KEY:
        return getter(url, **kwargs)     # NLI's call sites count NLI's outcomes themselves
    if breaker.is_open():
        raise HostUnavailable(breaker.key, breaker.retry_after())
    try:
        resp = getter(url, **kwargs)
        status = getattr(resp, 'status_code', 0)
        if read_body and status == 200:
            resp.content  # noqa: B018 -- reads and keeps the body; a broken transfer raises here
    except requests.exceptions.Timeout:
        breaker.record_failure('timeout', path)
        raise
    except (requests.exceptions.ConnectionError, requests.exceptions.ChunkedEncodingError):
        breaker.record_failure('connection_error', path)
        raise
    if status == 200:
        breaker.record_success(path)
    elif status == 429:
        breaker.record_failure('429', path)
    elif 500 <= status < 600:
        breaker.record_failure('5xx', path)
    return resp


def guarded(getter, path: str):
    """``guarded_get`` with its getter and path bound: a drop-in for ``getter``."""
    def _get(url, **kwargs):
        return guarded_get(url, path=path, getter=getter, **kwargs)
    return _get
