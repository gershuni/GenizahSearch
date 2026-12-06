# -*- coding: utf-8 -*-
"""A library's IIIF manifest fetch (CUDL, Figgy, LUNA) is counted by its host's breaker (GS-111).

``MetadataManager._fetch_external_iiif_data`` runs inside the web's image routes (through
enrich_metadata) and on the desktop. Pins: the split (connect, read) manifest timeout; timeouts
open the manifest host's breaker; while it is open no request is made and the answer is the
failure answer (no canvases), which ``fetch_external_iiif_data`` does not keep; NLI's breaker is
untouched. No network: the session is a fake.
"""
from __future__ import annotations

from types import SimpleNamespace

import requests

import shared.nli_circuit_breaker as nli
from shared import host_circuit_breaker as hcb
from shared import upstream_fetch as uf
from shared.metadata_manager import EXTERNAL_IIIF_HTTP_TIMEOUT, MetadataManager

VIEW = 'https://cudl.lib.cam.ac.uk/view/MS-TS-00001-00001/1'
MANIFEST = 'https://cudl.lib.cam.ac.uk/iiif/MS-TS-00001-00001'


class _Session:
    def __init__(self, outcome):
        self.outcome = outcome
        self.calls = []

    def get(self, url, **kwargs):
        self.calls.append((url, kwargs))
        if isinstance(self.outcome, BaseException):
            raise self.outcome
        return self.outcome


def _manager(session):
    mm = MetadataManager.__new__(MetadataManager)
    mm._make_session = lambda: session
    return mm


MANIFEST_JSON = {
    'label': 'T-S 1.1',
    'sequences': [{'canvases': [{'label': '1r', 'images': [{'resource': {
        'service': {'@id': 'https://images.lib.cam.ac.uk/iiif/x.jp2'}}}]}]}],
}


def test_the_manifest_timeout_is_split():
    assert EXTERNAL_IIIF_HTTP_TIMEOUT == uf.MANIFEST_TIMEOUT == (3, 5)


def test_timeouts_open_the_manifest_hosts_breaker_and_then_nothing_is_requested():
    session = _Session(requests.exceptions.ReadTimeout('slow'))
    mm = _manager(session)
    for _ in range(hcb.HOST_CIRCUIT_THRESHOLD):
        assert mm.fetch_external_iiif_data(VIEW)['canvases'] == []
    assert hcb.breaker_for(MANIFEST).is_open()
    assert not nli.is_open()
    calls = len(session.calls)
    result = mm.fetch_external_iiif_data(VIEW)
    assert result['canvases'] == []
    assert len(session.calls) == calls
    assert mm._external_iiif_cached(VIEW) is None          # a refused fetch is not kept


def test_a_manifest_still_arrives_and_closes_the_breaker():
    session = _Session(SimpleNamespace(status_code=200, json=lambda: MANIFEST_JSON))
    breaker = hcb.breaker_for(MANIFEST)
    breaker.record_failure('timeout', 't')
    result = _manager(session).fetch_external_iiif_data(VIEW)
    assert [c['label'] for c in result['canvases']] == ['1r']
    assert session.calls[0] == (MANIFEST, {'timeout': EXTERNAL_IIIF_HTTP_TIMEOUT})
    assert breaker.snapshot()['consecutive_failures'] == 0
