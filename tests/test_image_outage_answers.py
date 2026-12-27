# -*- coding: utf-8 -*-
"""A library that does not answer is not a missing image.

On 2026-12-12 a reader opened an NLI manuscript (sys_id 990000862190205171, 7 pages) while NLI
was not answering. With NLI's breaker open, /api/nli_image and /api/nli_image_by_sysid answered
404 "Image not found", so the viewer (manuscript_viewer.js, handleImageError) ran out of
fallbacks and said "Image not available" for good. Two days later every page loads.

Now, through web/api.py's own routes (TestClient on init_api_routes, NLI's hosts faked):

- NLI's breaker open, a timeout, a 5xx: 503 with Retry-After (the breaker's time left, or its
  window while it is still closed), never kept by a browser or Cloudflare;
- an image NLI does not have: 404, as before;
- a manuscript NLI did not answer for is remembered as an outage (503) for as long as it is
  remembered at all, and one NLI has no images for as a miss (404);
- the same for Cambridge's fallback to NLI's image, and for /api/proxy_image on NLI's hosts;
- a small image NLI does not give, for either reason, is Cambridge's own where it has the page;
- a library host (Cambridge, Manchester, JTS, Katz) that times out answers 503 with
  Retry-After, as it does once its breaker is open (it was 500, or 502 for Katz);
- shared/nli_circuit_breaker.py notes, per thread, the trouble a request met (watch_trouble).
"""
from __future__ import annotations

import threading
from types import SimpleNamespace

import pytest
import requests
from fastapi import FastAPI
from fastapi.testclient import TestClient

import shared.nli_circuit_breaker as breaker
from shared import host_circuit_breaker as hcb
from web import api

SYS = '990000000077705171'
PLACEHOLDER = b'\x89PNG\r\n\x1a\n' + b'\x00' * 1500     # Rosetta's "no image" (~1615 bytes)
CANVAS = {
    'cambridge': 'https://images.lib.cam.ac.uk/iiif/MS-TS-00001-00001-000-00001.jp2',
    'manchester': 'https://luna.manchester.ac.uk/iiif/x',
    'jts': 'https://iiif-cloud.princeton.edu/iiif/2/ab%2Fcd',
    'katz': 'https://iiif-images.library.upenn.edu/iiif/2/x',
}


class _Resp:
    def __init__(self, status, content_type='text/plain', content=b''):
        self.status_code = status
        self.headers = {'Content-Type': content_type}
        self.content = content
        self.text = content.decode('latin-1')
        self.is_redirect = False
        self.next = None

    def json(self):
        return {}

    def close(self):
        pass


@pytest.fixture
def entries():
    return {}


@pytest.fixture
def client(monkeypatch, entries):
    meta = SimpleNamespace(nli_cache={}, get_meta_for_id=lambda sys_id: ('', ''))
    monkeypatch.setattr(api.state, 'meta_mgr', meta)
    monkeypatch.setattr('shared.cudl_identity.fresh_external_entry',
                        lambda mm, sys_id: entries.get('entry', {}))
    monkeypatch.setattr('shared.cudl_identity.entry_decision_stale', lambda mm, entry: False)
    monkeypatch.setattr('shared.nli_crossref_service.resolve_cambridge_canvas_for_page',
                        lambda *a, **k: {'degraded': True})
    monkeypatch.setattr('shared.nli_crossref_service.katz_viewer_url', lambda sys_id: 'https://x')
    app = FastAPI()
    api.init_api_routes(app_override=app)
    with TestClient(app, follow_redirects=False) as test_client:
        yield test_client


def _hosts_answer(monkeypatch, answer):
    """Every library host (NLI's IIIF, manifests, MARC, Rosetta; the others) answers ``answer``:
    a response, a function of the URL, or an exception raised. Returns the URLs asked."""
    calls = []

    def fetch(url, *args, **kwargs):
        calls.append(url)
        if isinstance(answer, BaseException):
            raise answer
        return answer(url) if callable(answer) else answer
    monkeypatch.setattr('shared.puzzle_image_service.get_with_checked_redirects', fetch)
    monkeypatch.setattr('web.api.nli_image_get', fetch)
    return calls


def _open_nli():
    for _ in range(breaker.NLI_CIRCUIT_THRESHOLD):
        breaker.record_failure('timeout', 'test')
    assert breaker.is_open()


def _is_outage(resp, *, wait=None):
    assert resp.status_code == 503, (resp.status_code, resp.text)
    assert resp.headers['cache-control'] == 'no-store'
    retry = int(resp.headers['retry-after'])
    if wait is None:
        assert 1 <= retry <= breaker.NLI_CIRCUIT_WINDOW
    else:
        assert retry == wait


# --- NLI's own routes --------------------------------------------------------------------------

def test_an_open_nli_breaker_is_503_not_404(client, monkeypatch):
    calls = _hosts_answer(monkeypatch, AssertionError('nothing is asked of NLI while it is closed off'))
    _open_nli()
    _is_outage(client.get('/api/nli_image/FL123456789'))
    _is_outage(client.get(f'/api/nli_image_by_sysid/{SYS}?page=3'))
    _is_outage(client.get(f'/api/nli_image_by_sysid/{SYS}?middle=1'))
    assert calls == []


def test_an_nli_timeout_is_503_for_the_breakers_window(client, monkeypatch):
    # One request: IIIF and Rosetta time out (two failures), the breaker is still closed.
    _hosts_answer(monkeypatch, requests.exceptions.ReadTimeout('NLI is slow'))
    resp = client.get('/api/nli_image/FL123456789')
    if breaker.NLI_CIRCUIT_THRESHOLD > 2:
        assert not breaker.is_open()
        _is_outage(resp, wait=breaker.NLI_CIRCUIT_WINDOW)
    else:
        _is_outage(resp)


def test_a_bare_5xx_is_an_outage_too(client, monkeypatch):
    _hosts_answer(monkeypatch, _Resp(502, 'text/html', b'Bad Gateway'))
    _is_outage(client.get('/api/nli_image/FL123456789'))


def test_an_image_nli_does_not_have_is_still_404(client, monkeypatch):
    def nli(url):
        return _Resp(200, 'image/png', PLACEHOLDER) if 'rosetta' in url else _Resp(404)
    _hosts_answer(monkeypatch, nli)
    resp = client.get('/api/nli_image/FL123456789')
    assert resp.status_code == 404 and resp.headers['cache-control'] == 'no-store'
    assert 'retry-after' not in resp.headers
    assert not breaker.is_open()


def test_a_manuscript_nli_did_not_answer_for_stays_503_while_it_is_remembered(client, monkeypatch):
    """Its manifest timed out (and MARC): the next request reads the memory, not NLI. It said 404."""
    calls = _hosts_answer(monkeypatch, requests.exceptions.ConnectTimeout('NLI is down'))
    first = client.get(f'/api/nli_image_by_sysid/{SYS}?page=0')
    asked = len(calls)
    breaker._reset_for_tests()                     # the breaker closed again; the memory holds
    second = client.get(f'/api/nli_image_by_sysid/{SYS}?page=0')
    _is_outage(first)
    _is_outage(second, wait=breaker.NLI_CIRCUIT_WINDOW)
    assert asked >= 1 and len(calls) == asked     # the second was answered from memory


def test_a_manuscript_nli_has_no_images_for_stays_404(client, monkeypatch):
    calls = _hosts_answer(monkeypatch, _Resp(404))
    first = client.get(f'/api/nli_image_by_sysid/{SYS}?page=0')
    asked = len(calls)
    second = client.get(f'/api/nli_image_by_sysid/{SYS}?page=0')
    assert first.status_code == 404 and second.status_code == 404
    assert len(calls) == asked


def test_cambridges_fallback_to_nli_says_503_when_nli_is_down(client, monkeypatch, entries):
    entries['entry'] = {}                          # no CUDL canvas: the route shows NLI's image
    _hosts_answer(monkeypatch, AssertionError('nothing is asked of NLI while it is closed off'))
    _open_nli()
    _is_outage(client.get(f'/api/cambridge_image/{SYS}?page=0'))


def test_cambridges_fallback_to_nli_is_404_when_nli_has_none(client, monkeypatch, entries):
    entries['entry'] = {}
    _hosts_answer(monkeypatch, _Resp(404))
    assert client.get(f'/api/cambridge_image/{SYS}?page=0').status_code == 404


#: NLI's answer of 2026-12-26 for images it has.
NO_RECORD = _Resp(500, 'text/xml', b'<error><parameter>identifier</parameter><text>The referenced record does not '
                                   b'exist in our database</text></error>')


@pytest.fixture
def held_by(monkeypatch, client):
    def set_library(code):
        monkeypatch.setattr(api.state.meta_mgr, 'csv_bank', {SYS: {'library_code': code}}, raising=False)
    return set_library


def _nli_knows_the_page_but_not_its_image(url):
    if 'manifest' in url:
        manifest = _Resp(200, 'application/json')
        manifest.json = lambda: {'sequences': [{'canvases': [{'images': [{'resource': {'service': {
            '@id': 'https://iiif.nli.org.il/IIIFv21/FL123456789'}}}]}]}]}
        return manifest
    if 'cam.ac.uk' in url:
        return _Resp(200, 'image/jpeg', b'\xff\xd8' + b'c' * 6000)
    return _Resp(403) if 'rosetta' in url else NO_RECORD


def test_a_small_image_nli_does_not_give_is_cambridges(client, monkeypatch, entries, held_by):
    held_by('CUL')
    entries['entry'] = {'images_ext': [{'url': CANVAS['cambridge']}]}
    _hosts_answer(monkeypatch, _nli_knows_the_page_but_not_its_image)
    asked = client.get(f'/api/nli_image_by_sysid/{SYS}?page=0&width=300')
    assert asked.status_code == 307 and asked.headers['cache-control'] == 'no-store'
    there = asked.headers['location']
    assert there == f'/api/cambridge_image/{SYS}?page=0&width=300&nli=false'
    image = client.get(there)
    assert image.status_code == 200 and image.content.endswith(b'c')

    # A large image is shown as NLI's: it is never another library's; and no other library is asked for one
    assert client.get(f'/api/nli_image_by_sysid/{SYS}?page=0&width=2000').status_code == 404
    held_by('RNL')
    assert client.get(f'/api/nli_image_by_sysid/{SYS}?page=0&width=300').status_code == 404


def test_the_preview_of_an_image_named_as_nlis_is_never_another_librarys(client, monkeypatch, entries, held_by):
    """Browse and Quick View draw a small image first and say whose it is; a card of the Community page does not."""
    from shared.community import Place
    from web.components.image_resolution import preview_url
    from web.pages import community_parts
    from web.pages.search_results import _quick_view_thumb_url

    held_by('CUL')
    entries['entry'] = {'images_ext': [{'url': CANVAS['cambridge']}]}
    _hosts_answer(monkeypatch, _nli_knows_the_page_but_not_its_image)
    image = f'/api/nli_image_by_sysid/{SYS}?page=0'
    for small in (preview_url(image), _quick_view_thumb_url(image)):
        assert small != image and client.get(small).status_code == 404
    monkeypatch.setattr(community_parts, 'describe', lambda sys_id: ('', '', 'CUL'))
    monkeypatch.setattr(community_parts, 'build_thumbnail_url', lambda sys_id, page, mark, code, width: f'{image}&width={width}')
    assert client.get(community_parts.picture_url(Place(sys_id=SYS, page=1))).status_code == 307


def test_a_small_image_is_cambridges_while_nli_is_closed_off(client, monkeypatch, held_by):
    held_by('CUL')
    _hosts_answer(monkeypatch, AssertionError('nothing is asked of NLI while it is closed off'))
    _open_nli()
    assert client.get(f'/api/nli_image_by_sysid/{SYS}?page=0&width=300').status_code == 307
    _is_outage(client.get(f'/api/nli_image_by_sysid/{SYS}?page=0&width=300&suffix=2'))   # another volume's page


def test_cambridge_does_not_send_a_small_image_back_to_nli(client, monkeypatch, entries):
    calls = _hosts_answer(monkeypatch, _Resp(404))
    entries['entry'] = {}
    assert client.get(f'/api/cambridge_image/{SYS}?page=0&width=300&nli=false').status_code == 404
    entries['entry'] = {'images_ext': [{'url': CANVAS['cambridge']}]}
    monkeypatch.setattr('shared.nli_crossref_service.resolve_cambridge_canvas_for_page', lambda *a, **k: None)
    assert client.get(f'/api/cambridge_image/{SYS}?page=0&width=300&nli=false').status_code == 404
    assert calls == []


def test_proxy_image_names_its_wait_for_nli(client, monkeypatch):
    _hosts_answer(monkeypatch, AssertionError('nothing is asked of NLI while it is closed off'))
    _open_nli()
    url = 'https://iiif.nli.org.il/IIIFv21/FL1/full/400,/0/default.jpg'
    _is_outage(client.get('/api/proxy_image', params={'url': url}))


# --- the other libraries ------------------------------------------------------------------------

@pytest.mark.parametrize('provider', ['cambridge', 'manchester', 'jts', 'katz'])
def test_a_library_that_times_out_is_503_with_its_wait(client, monkeypatch, entries, provider):
    entry = {'images_ext': [{'url': CANVAS[provider], 'fl_id': 'f1'}]}
    if provider == 'katz':
        entry['external_provider'] = 'katz'
    entries['entry'] = entry
    _hosts_answer(monkeypatch, requests.exceptions.ReadTimeout('slow'))
    resp = client.get(f'/api/{provider}_image/{SYS}?page=0')
    assert resp.status_code == 503, resp.status_code
    assert resp.headers['cache-control'] == 'no-store'
    assert 1 <= int(resp.headers['retry-after']) <= hcb.HOST_CIRCUIT_WINDOW


# --- the breaker's note of a request's trouble ---------------------------------------------------

def test_a_watch_notes_a_failure_and_an_open_breaker_in_its_own_thread():
    with breaker.watch_trouble() as quiet:
        breaker.record_success('test')
        assert breaker.is_open() is False
    assert quiet.seen is False
    with breaker.watch_trouble() as failed:
        breaker.record_failure('5xx', 'test')
    assert failed.seen is True
    _open_nli()
    with breaker.watch_trouble() as turned_away:
        assert breaker.is_open()
    assert turned_away.seen is True
    assert 1 <= breaker.retry_after() <= breaker.NLI_CIRCUIT_WINDOW


def test_watches_nest_and_other_threads_are_not_seen():
    with breaker.watch_trouble() as outer:
        with breaker.watch_trouble() as inner:
            breaker.note_trouble()
        assert inner.seen and outer.seen
    with breaker.watch_trouble() as mine:
        other = threading.Thread(target=breaker.record_failure, args=('timeout', 'other thread'))
        other.start()
        other.join()
    assert mine.seen is False
    breaker.note_trouble()                           # outside any watch: nothing to note, no error
    assert breaker.retry_after() == 0 or breaker.is_open()
