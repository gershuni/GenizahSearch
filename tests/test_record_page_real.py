# -*- coding: utf-8 -*-
"""The plain record page for the sample manuscript, on the real data (local-data lane).

L-G Bib.VII.37 (sys_id 990053928670205171) is the fragment an agent searched for about 3,000
times: its catalogue records give no date of copying, and nothing on the site said so. Its
record page must hold, as visible text, the shelfmark, the library, the material, the
vocalization, the dimensions (which are in its full text, not its size field), the no-date
sentence, a bibliography row and its page list. Needs libraries.csv, the Tantivy index and its
browse map, and the FJMS, PGP and NLI cross-reference sidecars (tests/needs_local_data.py).
"""
from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from tests.test_record_page import NO_DATE, UNREAD, visible

SID = '990053928670205171'


def _sidecars_or_skip():
    from shared.document_service import get_pgp_service
    from shared.fgp_service import get_fgp_service
    from shared.fjms_service import get_fjms_service
    from shared.nli_crossref_service import get_nli_crossref_service
    missing = [name for name, service in (('FJMS', get_fjms_service(thread_safe=True)),
                                          ('PGP', get_pgp_service(thread_safe=True)),
                                          ('FGP', get_fgp_service(thread_safe=True)),
                                          ('NLI cross-reference', get_nli_crossref_service(thread_safe=True)))
               if not service.is_available()]
    if missing:
        pytest.skip('sidecars not found where the services look: ' + ', '.join(missing))


def test_the_sample_manuscripts_record_page(real_web_state):
    _sidecars_or_skip()
    from web.record_page import RecordPool, register_record_routes
    # The cold loads are not this test's subject: the browse map, and the resolver's indexes
    # (its first call builds them, longer than the lookup's deadline, which then answers 503
    # with Retry-After while the build finishes in its place in the pool).
    real_web_state.searcher._load_browse_map()
    # real_web_state reads the catalogue as the desktop does, leaving the CUDL alias index to
    # be built on first need, never on the main thread; the website builds it at load.
    from shared.shelfmark_bridge import ensure_alias_index
    ensure_alias_index()
    from web.services import resolve_shelfmark
    warm = resolve_shelfmark('L-G Bib.VII.37')
    assert (warm.kind, [m.sys_id for m in warm.manuscripts]) == ('exact', [SID])
    pool = RecordPool(places=12)
    app = FastAPI()
    register_record_routes(app, pool=pool)
    try:
        with TestClient(app) as client:
            response = client.get(f'/manuscript/{SID}')
            lookup = client.get('/manuscript', params={'shelfmark': 'L-G Bib.VII.37'}, follow_redirects=False)
    finally:
        pool.shutdown()
    assert response.status_code == 200
    text = visible(response.text)
    for fact in ('L-G Bib.VII.37', 'Cambridge University Library', 'Vellum', 'Babylonian', '22.7',
                 NO_DATE, 'Kahle, Paul', 'Transcribed pages', 'IE168665369_P000001_FL168665371',
                 'Images recorded', '1r'):
        assert fact in text, fact
    assert UNREAD not in text
    assert lookup.status_code == 302 and lookup.headers['location'] == f'/manuscript/{SID}'
