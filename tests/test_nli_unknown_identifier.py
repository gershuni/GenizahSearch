# -*- coding: utf-8 -*-
"""NLI's answer for an image id it does not know is not an NLI outage.

NLI renumbered its image ids (on 2026-11-28 none of 93 sampled search-index locator ids was
in NLI's current manifests). For an id it no longer knows NLI's IIIF server answers at once
with HTTP 500 and an XML error naming the parameter ``identifier``:

    <error>
        <parameter>identifier</parameter>
        <text>Error, while get info for identifier FL167754066</text>
    </error>

The host answered, so the answer is a refusal of that id (``shared.nli_fetch.nli_refused``),
like ``<parameter>unauthorized</parameter>``. It used to count toward the shared NLI circuit
breaker (shared/nli_circuit_breaker.py: three failures in a row close NLI off for 60 s, for
every reader of the site), so three requests for stale ids shut out every NLI image.
"""
from __future__ import annotations

from unittest.mock import patch

import pytest
from fastapi import FastAPI

import shared.nli_circuit_breaker as breaker
from shared.nli_fetch import nli_refused

UNKNOWN = (b'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>\n<error>\n'
           b'    <parameter>identifier</parameter>\n'
           b'    <text>Error, while get info for identifier FL167754066</text>\n</error>')
PLACEHOLDER = b'\x89PNG\r\n\x1a\n' + b'\x00' * 1500   # Rosetta's "no image" (~1615 bytes)
SID = '990052311600205171'


class _Resp:
    def __init__(self, status, content_type='text/xml', content=b'', json_data=None):
        self.status_code = status
        self.headers = {'Content-Type': content_type}
        self.content = content
        self.text = content.decode('latin-1')
        self._json = json_data
        self.is_redirect = False
        self.next = None

    def json(self):
        return self._json

    def close(self):
        pass


def _manifest(fl_ids):
    return _Resp(200, 'application/json', json_data={'sequences': [{'canvases': [
        {'images': [{'resource': {'service': {'@id': f'https://iiif.nli.org.il/IIIFv21/FL{fl}'}}}]}
        for fl in fl_ids]}]})


def test_an_unknown_identifier_is_a_refusal():
    assert nli_refused(_Resp(500, content=UNKNOWN))
    assert nli_refused(_Resp(503, content=UNKNOWN))
    assert not nli_refused(_Resp(404, content=UNKNOWN))       # only a 5xx is in question
    assert not nli_refused(_Resp(200, content=UNKNOWN))
    assert not nli_refused(_Resp(500, content=b'<error/>'))  # a bare 5xx is still an outage
    assert not nli_refused(_Resp(500, content=b'<parameter>quality</parameter>'))


@pytest.fixture()
def client():
    from fastapi.testclient import TestClient
    import web.api as api
    app = FastAPI()
    api.init_api_routes(app_override=app)
    return TestClient(app), api._api_test_seam


def _nli(body):
    """IIIF answers every image ``body``; the manifest lists five ids; Rosetta answers its
    placeholder (which is neither a success nor a failure)."""
    def iiif(url, *a, **kw):
        if url.endswith('/manifest'):
            return _manifest(['801', '802', '803', '804', '805'])
        return _Resp(500, content=body)

    def rosetta(url, *a, **kw):
        return _Resp(200, 'image/png', PLACEHOLDER)
    return (patch('shared.puzzle_image_service.get_with_checked_redirects', side_effect=iiif),
            patch('web.api.nli_image_get', side_effect=rosetta))


def test_requests_for_stale_ids_leave_the_breaker_closed(client):
    http, _seam = client
    p1, p2 = _nli(UNKNOWN)
    with p1, p2:
        for fl in ('166942792', '168653008', '167754066', '159127394'):
            assert http.get(f'/api/nli_image/{fl}').status_code == 404
    assert breaker._state_snapshot()['consecutive_failures'] == 0
    assert not breaker.is_open()


def test_a_stale_id_in_the_page_loop_is_not_an_outage_either(client):
    _http, seam = client
    p1, p2 = _nli(UNKNOWN)
    with p1, p2:
        for page in range(4):
            assert seam['_fetch_nli_image_bytes'](SID, page) is None
    assert breaker._state_snapshot()['consecutive_failures'] == 0


def test_a_bare_5xx_still_opens_the_breaker(client):
    # The control: the same requests, answered with a 5xx that names nothing, are an outage.
    http, _seam = client
    p1, p2 = _nli(b'<error/>')
    with p1, p2:
        for fl in ('166942792', '168653008', '167754066'):
            http.get(f'/api/nli_image/{fl}')
    assert breaker.is_open()
