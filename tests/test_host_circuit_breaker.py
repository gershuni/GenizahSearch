# -*- coding: utf-8 -*-
"""Circuit breakers keyed by upstream host (shared/host_circuit_breaker.py), and the
guarded fetch that keeps their counts (shared/upstream_fetch.py::guarded_get).

Pins:
- one breaker per host: Cambridge failing never opens NLI's, and NLI failing never opens
  Cambridge's;
- every NLI host is the one NLI breaker that shared/nli_circuit_breaker.py has always kept
  (same counter, same window, same telemetry);
- a host breaker opens after HOST_CIRCUIT_THRESHOLD consecutive failures for
  HOST_CIRCUIT_WINDOW seconds, with no half-open state, and recovery by time does not reset
  the counter (NLI's rules);
- guarded_get counts timeouts, connection errors, 5xx and 429 as failures, a 200 as success,
  and anything else as neither; with the breaker open it raises HostUnavailable without
  calling the getter, carrying the seconds left in the window;
- the registry holds a bounded number of hosts.

No network: every getter is a fake.
"""
from __future__ import annotations

import time
from unittest.mock import patch

import pytest
import requests

import shared.nli_circuit_breaker as nli
from shared import host_circuit_breaker as hcb
from shared import upstream_fetch as uf

CAM = 'https://images.lib.cam.ac.uk/iiif/MS-TS-00001/full/2000,/0/default.jpg'
MAN = 'https://luna.manchester.ac.uk/iiif/x/full/2000,/0/default.jpg'


class _Resp:
    def __init__(self, status):
        self.status_code = status


def _failing(exc):
    def getter(url, **kwargs):
        raise exc
    return getter


def _answering(status, calls=None):
    def getter(url, **kwargs):
        if calls is not None:
            calls.append((url, kwargs))
        return _Resp(status)
    return getter


def _trip(url):
    for _ in range(hcb.HOST_CIRCUIT_THRESHOLD):
        with pytest.raises(requests.exceptions.Timeout):
            uf.guarded_get(url, path='t', getter=_failing(requests.exceptions.Timeout('slow')))


# --- keys -----------------------------------------------------------------------------

def test_host_key_is_the_lowercased_hostname_and_every_nli_host_is_one_key():
    assert hcb.host_key('https://Images.Lib.Cam.ac.uk/x') == 'images.lib.cam.ac.uk'
    for url in ('https://iiif.nli.org.il/IIIFv21/FL1/full/2000,/0/default.jpg',
                'https://rosetta.nli.org.il/delivery/x', 'https://www.nli.org.il/x'):
        assert hcb.host_key(url) == hcb.NLI_KEY
    assert hcb.host_key('not a url') == ''


def test_the_nli_key_is_the_nli_breaker_itself():
    """One state, never two: a failure counted through the facade is the keyed breaker's."""
    breaker = hcb.breaker_for('https://iiif.nli.org.il/IIIFv21/FL1/manifest')
    assert breaker is hcb.breaker_for(hcb.NLI_KEY)
    for _ in range(nli.NLI_CIRCUIT_THRESHOLD):
        nli.record_failure('timeout', 'x')
    assert breaker.is_open()
    assert nli._state_snapshot()['consecutive_failures'] == breaker.snapshot()['consecutive_failures']
    nli.record_success('x')
    assert not breaker.is_open()


def test_nli_keeps_its_own_threshold_and_window():
    breaker = hcb.breaker_for(hcb.NLI_KEY)
    assert breaker.threshold == nli.NLI_CIRCUIT_THRESHOLD == 3
    assert breaker.window == nli.NLI_CIRCUIT_WINDOW == 60


# --- independence ---------------------------------------------------------------------

def test_cambridge_failing_does_not_open_nli_or_manchester():
    _trip(CAM)
    assert hcb.breaker_for(CAM).is_open()
    assert not nli.is_open()
    assert not hcb.breaker_for(MAN).is_open()


def test_nli_failing_does_not_open_cambridge():
    for _ in range(nli.NLI_CIRCUIT_THRESHOLD):
        nli.record_failure('timeout', 'x')
    assert nli.is_open()
    assert not hcb.breaker_for(CAM).is_open()
    calls = []
    uf.guarded_get(CAM, path='t', getter=_answering(200, calls))
    assert len(calls) == 1


# --- thresholds and window ------------------------------------------------------------

def test_defaults():
    assert hcb.HOST_CIRCUIT_THRESHOLD == 5
    assert hcb.HOST_CIRCUIT_WINDOW == 60


def test_opens_only_at_the_threshold_and_a_success_resets_the_count():
    getter = _failing(requests.exceptions.ConnectionError('refused'))
    for _ in range(hcb.HOST_CIRCUIT_THRESHOLD - 1):
        with pytest.raises(requests.exceptions.ConnectionError):
            uf.guarded_get(CAM, path='t', getter=getter)
    assert not hcb.breaker_for(CAM).is_open()
    uf.guarded_get(CAM, path='t', getter=_answering(200))
    assert hcb.breaker_for(CAM).snapshot()['consecutive_failures'] == 0
    for _ in range(hcb.HOST_CIRCUIT_THRESHOLD - 1):
        with pytest.raises(requests.exceptions.ConnectionError):
            uf.guarded_get(CAM, path='t', getter=getter)
    assert not hcb.breaker_for(CAM).is_open()


def test_window_elapses_without_resetting_the_counter():
    _trip(CAM)
    breaker = hcb.breaker_for(CAM)
    later = time.monotonic() + hcb.HOST_CIRCUIT_WINDOW + 1
    with patch('shared.host_circuit_breaker.time.monotonic', return_value=later):
        assert not breaker.is_open()
        assert breaker.snapshot()['consecutive_failures'] == hcb.HOST_CIRCUIT_THRESHOLD
        breaker.record_failure('timeout', 'x')      # one more failure re-opens it
        assert breaker.is_open()


def test_retry_after_is_the_time_left_in_the_window():
    _trip(CAM)
    breaker = hcb.breaker_for(CAM)
    assert breaker.retry_after() == hcb.HOST_CIRCUIT_WINDOW
    now = time.monotonic()
    with patch('shared.host_circuit_breaker.time.monotonic', return_value=now + 45.5):
        assert breaker.retry_after() in (14, 15)
    assert hcb.breaker_for(MAN).retry_after() == 0


# A monotonic reading where ``(now + 60) - now`` comes out a hair over 60: the sum crosses a
# power of two (128 to 256) and is rounded up. Windows' coarse clock often gives the same
# reading again for ``retry_after``, so this is what a fresh runner sees.
_ROUNDS_UP = 100.3


def test_retry_after_never_exceeds_the_window_when_the_clock_has_not_moved():
    window = hcb.HOST_CIRCUIT_WINDOW
    assert (_ROUNDS_UP + window) - _ROUNDS_UP > window     # the reading still rounds up
    with patch('shared.host_circuit_breaker.time.monotonic', return_value=_ROUNDS_UP):
        _trip(CAM)
        assert hcb.breaker_for(CAM).retry_after() == window
        with pytest.raises(uf.HostUnavailable) as caught:
            uf.guarded_get(CAM, path='t', getter=_answering(200))
    assert caught.value.retry_after == window


# --- guarded_get classification -------------------------------------------------------

@pytest.mark.parametrize('status', [500, 502, 503, 504, 429])
def test_5xx_and_429_are_failures(status):
    for _ in range(hcb.HOST_CIRCUIT_THRESHOLD):
        uf.guarded_get(CAM, path='t', getter=_answering(status))
    assert hcb.breaker_for(CAM).is_open()


@pytest.mark.parametrize('status', [404, 403, 400, 301, 0])
def test_other_answers_are_neither_failure_nor_success(status):
    breaker = hcb.breaker_for(CAM)
    breaker.record_failure('timeout', 'x')
    for _ in range(hcb.HOST_CIRCUIT_THRESHOLD * 2):
        uf.guarded_get(CAM, path='t', getter=_answering(status))
    assert breaker.snapshot()['consecutive_failures'] == 1
    assert not breaker.is_open()


def test_a_refused_redirect_is_not_a_failure():
    from shared.puzzle_image_service import RedirectNotFollowed
    for _ in range(hcb.HOST_CIRCUIT_THRESHOLD * 2):
        with pytest.raises(RedirectNotFollowed):
            uf.guarded_get(CAM, path='t', getter=_failing(RedirectNotFollowed('off host')))
    assert not hcb.breaker_for(CAM).is_open()


def test_open_breaker_raises_host_unavailable_without_calling_the_getter():
    _trip(CAM)
    calls = []
    with pytest.raises(uf.HostUnavailable) as caught:
        uf.guarded_get(CAM, path='t', getter=_answering(200, calls))
    assert calls == []
    assert caught.value.host == 'images.lib.cam.ac.uk'
    assert caught.value.retry_after == hcb.HOST_CIRCUIT_WINDOW
    assert isinstance(caught.value, requests.exceptions.RequestException)


def test_keyword_arguments_reach_the_getter():
    calls = []
    uf.guarded_get(CAM, path='t', getter=_answering(200, calls), timeout=uf.IMAGE_TIMEOUT, verify=True)
    assert calls == [(CAM, {'timeout': uf.IMAGE_TIMEOUT, 'verify': True})]


def test_timeouts_are_split_connect_and_read():
    assert uf.IMAGE_TIMEOUT == (3, 15)
    assert uf.MANIFEST_TIMEOUT == (3, 5)


# --- guarded_get refuses a non-public address (py/full-ssrf) --------------------------

@pytest.mark.parametrize('url', [
    'http://127.0.0.1/secret',
    'http://169.254.169.254/latest/meta-data/',       # cloud instance-metadata address
    'https://10.0.0.5/internal',
    'https://192.168.1.1/',
    'http://[::1]/',
    'file:///etc/passwd',
    'not a url at all',
    'http://2130706433/',                             # 127.0.0.1 as a decimal integer
    'http://0x7f000001/',                             # 127.0.0.1 in hex
    'http://017700000001/',                           # 127.0.0.1 in octal
    'http://127.1/',                                  # shorthand dotted form
    'http://224.0.0.1/',                              # multicast -- not "private", still refused
    'http://[fec0::1]/',                              # deprecated IPv6 site-local
    'https://evil.example/?u=nli.org.il',             # a listed host as a query value, not the host
    'https://nli.org.il.evil.example/x.jpg',          # a listed host as a text PREFIX, not a suffix
    'https://nli.org.il@evil.example/x.jpg',          # a listed host as userinfo, not the host
    'https://evil.example/',                          # a plain, unlisted domain
    'http://evil.example\\@nli.org.il/x.jpg',         # a listed host to urlparse; requests connects
                                                       # to evil.example (a backslash in the authority)
    'ftp://example.org:invalid/x',                    # a port requests leaves unrejected,
                                                       # that int() cannot read -- must refuse, not raise
    'ftp://[broken/x',                                # an unterminated IPv6-literal host
])
def test_guarded_get_refuses_an_unlisted_host_without_calling_the_getter(url):
    calls = []
    with pytest.raises(uf.UnsafeUpstreamURL):
        uf.guarded_get(url, path='t', getter=_answering(200, calls))
    assert calls == []
    assert isinstance(uf.UnsafeUpstreamURL(url), requests.exceptions.RequestException)


@pytest.mark.parametrize('url', [
    CAM, MAN,
    'https://www.nli.org.il/x.jpg',
    'https://iiif.nli.org.il/IIIFv21/FL1/full/400,/0/default.jpg',
    'https://hebrew.bodleian.ox.ac.uk/fragments/full/x.jpg',
    'https://figgy.princeton.edu/concern/x',
    'https://iiif-images.library.upenn.edu/x',
])
def test_guarded_get_still_allows_every_ordinary_library_host(url):
    calls = []
    uf.guarded_get(url, path='t', getter=_answering(200, calls))
    assert calls == [(url, {})]


# --- registry -------------------------------------------------------------------------

def test_registry_is_bounded_and_drops_closed_hosts_first():
    _trip(CAM)
    for n in range(hcb.MAX_KEYS * 2):
        hcb.breaker_for(f'https://host{n}.example.org/x')
    keys = hcb.stats().keys()
    assert len(keys) <= hcb.MAX_KEYS
    assert 'images.lib.cam.ac.uk' in keys          # an open breaker is kept
    assert hcb.breaker_for(CAM).is_open()


def test_stats_name_each_host():
    _trip(CAM)
    stats = hcb.stats()
    assert stats['images.lib.cam.ac.uk']['open'] is True
    assert stats['images.lib.cam.ac.uk']['consecutive_failures'] == hcb.HOST_CIRCUIT_THRESHOLD


def test_nli_urls_pass_through_uncounted():
    """NLI's call sites count NLI themselves; guarded_get never adds to NLI's counter."""
    url = 'https://www.nli.org.il/x'
    for _ in range(nli.NLI_CIRCUIT_THRESHOLD * 2):
        uf.guarded_get(url, path='t', getter=_answering(503))
    assert nli._state_snapshot()['consecutive_failures'] == 0


class _BodyResp:
    status_code = 200

    def __init__(self, error=None, seen=None):
        self._error = error
        self._seen = seen

    @property
    def content(self):
        if self._seen is not None:
            self._seen.append(hcb.breaker_for(CAM).snapshot()['consecutive_failures'])
        if self._error:
            raise self._error
        return b'body'


@pytest.mark.parametrize('error', [requests.exceptions.ChunkedEncodingError('cut'),
                                   requests.exceptions.ConnectionError('reset'),
                                   requests.exceptions.ReadTimeout('stalled')])
def test_read_body_counts_a_broken_transfer_as_a_failure(error):
    for _ in range(hcb.HOST_CIRCUIT_THRESHOLD):
        with pytest.raises(type(error)):
            uf.guarded_get(CAM, path='t', getter=lambda u, **k: _BodyResp(error), read_body=True)
    assert hcb.breaker_for(CAM).is_open()


def test_read_body_counts_the_success_after_the_body():
    breaker = hcb.breaker_for(CAM)
    breaker.record_failure('timeout', 't')
    seen = []
    resp = uf.guarded_get(CAM, path='t', getter=lambda u, **k: _BodyResp(seen=seen), read_body=True)
    assert seen == [1]                           # still counted as failing while the body was read
    assert breaker.snapshot()['consecutive_failures'] == 0
    assert resp.content == b'body'


def test_read_body_is_not_passed_to_the_getter():
    calls = []
    uf.guarded_get(CAM, path='t', getter=_answering(404, calls), read_body=True, stream=True)
    assert calls == [(CAM, {'stream': True})]
