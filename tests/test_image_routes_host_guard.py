# -*- coding: utf-8 -*-
"""The library image proxies other than NLI's, guarded per host (GS-111).

Through web/api.py's own routes (TestClient on init_api_routes, the fetch replaced by a fake):

- /api/cambridge_image, /api/manchester_image, /api/jts_image and /api/katz_image count their
  host's failures, and once the host's breaker is open answer 503 with Retry-After and
  Cache-Control no-store without fetching;
- /api/proxy_image does the same for a library host, and leaves NLI hosts to NLI's breaker;
- /api/oxford_image keeps sending the browser to the library (307) when its host is open;
- an open Cambridge breaker changes nothing for /api/nli_image;
- each guarded fetch uses the split (connect, read) image timeout, never a single number;
- the guarded routes are admitted per upstream (async endpoints with the function kept as
  ``.sync``); NLI's own routes are left as they were.
"""
from __future__ import annotations

import inspect
from types import SimpleNamespace

import pytest
import requests
from fastapi import FastAPI
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient

from shared import host_circuit_breaker as hcb
from shared import upstream_fetch as uf
from web import api

SYS = '990000000000205171'
CANVAS = {
    'cambridge': 'https://images.lib.cam.ac.uk/iiif/MS-TS-00001-00001-000-00001.jp2',
    'manchester': 'https://luna.manchester.ac.uk/iiif/x',
    'jts': 'https://iiif-cloud.princeton.edu/iiif/2/ab%2Fcd',
    'katz': 'https://iiif-images.library.upenn.edu/iiif/2/x',
}
BODLEIAN = 'https://hebrew.bodleian.ox.ac.uk/fragments/full/MS_HEB_f_21_21a.jpg'
IMAGE = SimpleNamespace(status_code=200, headers={'Content-Type': 'image/jpeg'}, content=b'j' * 6000)


class _Codico:
    _loaded = True
    part_metadata = {}

    def get_part_for_folio(self, sys_id):
        return 'MS. Heb. f. 21/1'

    def parse_part_identifier(self, shelfmark):
        return None, False

    def get_part_images(self, part_id):
        return [{'folio_num': 21, 'full_url': BODLEIAN, 'thumb_url': ''}]


@pytest.fixture
def entries():
    return {}


@pytest.fixture
def client(monkeypatch, entries):
    meta = SimpleNamespace(nli_cache={}, codico_mgr=_Codico(),
                           get_meta_for_id=lambda sys_id: ('MS heb. f.21/21', ''))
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


def _use_library(entries, provider):
    entry = {'images_ext': [{'url': CANVAS[provider], 'fl_id': 'f1'}]}
    if provider == 'katz':
        entry['external_provider'] = 'katz'
    entries['entry'] = entry


def _fetch(monkeypatch, outcome):
    calls = []

    def fetch(url, **kwargs):
        calls.append((url, kwargs))
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome
    monkeypatch.setattr('shared.puzzle_image_service.get_with_checked_redirects', fetch)
    return calls


@pytest.mark.parametrize('provider', ['cambridge', 'manchester', 'jts', 'katz'])
def test_an_open_host_is_answered_503_without_fetching(client, monkeypatch, entries, provider):
    _use_library(entries, provider)
    calls = _fetch(monkeypatch, requests.exceptions.ConnectTimeout('down'))
    for n in range(hcb.HOST_CIRCUIT_THRESHOLD):
        resp = client.get(f'/api/{provider}_image/{SYS}?page=0&width={400 + n}')
        assert resp.status_code != 200
    assert len(calls) == hcb.HOST_CIRCUIT_THRESHOLD
    resp = client.get(f'/api/{provider}_image/{SYS}?page=0&width=900')
    assert resp.status_code == 503
    assert 1 <= int(resp.headers['retry-after']) <= hcb.HOST_CIRCUIT_WINDOW
    assert resp.headers['cache-control'] == 'no-store'
    assert len(calls) == hcb.HOST_CIRCUIT_THRESHOLD     # nothing more was fetched


@pytest.mark.parametrize('provider', ['cambridge', 'manchester', 'jts', 'katz'])
def test_image_fetches_use_the_split_timeout(client, monkeypatch, entries, provider):
    _use_library(entries, provider)
    calls = _fetch(monkeypatch, IMAGE)
    resp = client.get(f'/api/{provider}_image/{SYS}?page=0')
    assert resp.status_code == 200
    assert calls and calls[0][1]['timeout'] == uf.IMAGE_TIMEOUT == (3, 15)


@pytest.mark.parametrize('provider', ['cambridge', 'manchester', 'jts'])
def test_a_success_closes_the_breaker(client, monkeypatch, entries, provider):
    _use_library(entries, provider)
    host = hcb.host_key(CANVAS[provider])
    breaker = hcb.breaker_for(host)
    for _ in range(hcb.HOST_CIRCUIT_THRESHOLD - 1):
        breaker.record_failure('timeout', 't')
    _fetch(monkeypatch, IMAGE)
    assert client.get(f'/api/{provider}_image/{SYS}?page=0').status_code == 200
    assert breaker.snapshot()['consecutive_failures'] == 0


def test_proxy_image_guards_a_library_host_and_leaves_nli_alone(client, monkeypatch):
    url = 'https://luna.manchester.ac.uk/iiif/x/full/400,/0/default.jpg'
    calls = _fetch(monkeypatch, requests.exceptions.ConnectionError('refused'))
    for _ in range(hcb.HOST_CIRCUIT_THRESHOLD):
        assert client.get('/api/proxy_image', params={'url': url}).status_code == 502
    resp = client.get('/api/proxy_image', params={'url': url})
    assert resp.status_code == 503
    assert resp.headers['retry-after'] and resp.headers['cache-control'] == 'no-store'
    assert len(calls) == hcb.HOST_CIRCUIT_THRESHOLD
    assert calls[0][1]['timeout'] == uf.IMAGE_TIMEOUT
    # NLI's host: its own breaker, its own timeout, untouched by Manchester's.
    calls[:] = []
    monkeypatch.setattr('shared.puzzle_image_service.get_with_checked_redirects',
                        lambda u, **kw: calls.append((u, kw)) or IMAGE)
    nli_url = 'https://iiif.nli.org.il/IIIFv21/FL1/full/400,/0/default.jpg'
    assert client.get('/api/proxy_image', params={'url': nli_url}).status_code == 200
    assert calls[0][1]['timeout'] == (api.NLI_CONNECT_TIMEOUT, api.NLI_IMAGE_READ_TIMEOUT)


@pytest.mark.parametrize('provider', ['cambridge', 'manchester', 'jts'])
def test_a_library_route_never_asks_the_bodleian_for_an_oxford_manuscript(client, monkeypatch, entries,
                                                                          provider):
    """An Oxford manuscript's images are the Bodleian's: asked for at another library's route (as
    /api/puzzle_ext_image?provider=... can), it is not found, and nothing is fetched (GS-255)."""
    entries['entry'] = {'images_ext': [{'url': BODLEIAN, 'fl_id': 'f1'}]}
    calls = []
    monkeypatch.setattr(requests, 'get', lambda url, **kw: calls.append(url))
    resp = client.get(f'/api/{provider}_image/{SYS}?page=0')
    assert resp.status_code == 404
    assert calls == []


def test_an_open_bodleian_breaker_answers_503_and_never_sends_the_browser_there(client, monkeypatch):
    """GS-255: the reader is never redirected to the Bodleian (its bot check, and one more
    unnamed client); the viewer says the library is not answering, with the Bodleian link."""
    breaker = hcb.breaker_for(BODLEIAN)
    for _ in range(hcb.HOST_CIRCUIT_THRESHOLD):
        breaker.record_failure('timeout', 't')
    calls = _fetch(monkeypatch, IMAGE)
    resp = client.get(f'/api/oxford_image/{SYS}?page=0')
    assert resp.status_code == 503
    assert 'location' not in resp.headers
    assert resp.headers['cache-control'] == 'no-store'
    assert calls == []


def test_an_open_cambridge_breaker_does_not_touch_nli_images(client, monkeypatch, entries):
    breaker = hcb.breaker_for(CANVAS['cambridge'])
    for _ in range(hcb.HOST_CIRCUIT_THRESHOLD):
        breaker.record_failure('timeout', 't')
    calls = _fetch(monkeypatch, IMAGE)
    assert client.get('/api/nli_image/FL1234567').status_code == 200
    assert len(calls) == 1


def _endpoint(path):
    app = FastAPI()
    api.init_api_routes(app_override=app)
    for route in app.routes:
        if isinstance(route, APIRoute) and route.path == path:
            return route.endpoint
    raise AssertionError(path)


@pytest.mark.parametrize('path', [
    '/api/cambridge_image/{sys_id}', '/api/manchester_image/{sys_id}', '/api/jts_image/{sys_id}',
    '/api/katz_image/{sys_id}', '/api/oxford_image/{sys_id}', '/api/proxy_image',
    '/api/puzzle_ext_image',
])
def test_library_routes_are_admitted_per_upstream(path):
    endpoint = _endpoint(path)
    assert inspect.iscoroutinefunction(endpoint)
    assert callable(getattr(endpoint, 'sync', None))


@pytest.mark.parametrize('path', ['/api/nli_image/{fl_id}', '/api/nli_image_by_sysid/{sys_id}'])
def test_nli_routes_are_left_as_they_were(path):
    assert not inspect.iscoroutinefunction(_endpoint(path))


def test_no_library_image_fetch_passes_a_bare_number_timeout():
    """Every get_with_checked_redirects / guarded_get call in web/api.py passes a (connect, read)
    pair (a tuple or a named constant), never a single number of seconds."""
    import ast
    tree = ast.parse(open(api.__file__, encoding='utf-8').read())
    offenders = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        name = getattr(node.func, 'id', getattr(node.func, 'attr', ''))
        if name not in ('get_with_checked_redirects', 'guarded_get', 'fetch'):
            continue
        for kw in node.keywords:
            if kw.arg == 'timeout' and isinstance(kw.value, ast.Constant):
                offenders.append(node.lineno)
    assert offenders == []
