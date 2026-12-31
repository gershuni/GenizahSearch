# -*- coding: utf-8 -*-
"""/api/browse's PGP group as pgp.db holds it: the languages as names, and a join's fragments.

An AI agent's trial of the public API found two things wrong in
`metadata.pgp`:

- `languages_primary` and `languages_secondary` came back as single letters
  (`["H","e","b","r","e","w",",", ...]`). pgp.db stores each as one string,
  `"Hebrew, Judaeo-Arabic"`, and `list()` split it into its characters.
- Nothing said that a `pgp_transcription` is the text of a PGP document made of several
  fragments (a join), which can hold what is written on the others. The plain pages say so
  (`web/transcription_page.py::scope_html`); the JSON now has `metadata.pgp.fragments`, and
  the MCP tool's `how_to_cite.scope` says it in a sentence.

These tests run the real `shared/browse_service.py::_pgp_sync` over a stand-in for the PGP
service that answers in pgp.db's own shapes, through the endpoint, and the MCP citation over
the envelope the endpoint returned.
"""
from __future__ import annotations

import sqlite3

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import web.mcp_server as mcp_server
from shared.search_serializer import _build_pgp_subset
from web.search_api import _browse_rate_limiter, _rate_limiter, init_search_api
from web.services import BrowsePage, get_service

# PGP document 8779 is one document on two fragments (the trial's example).
JOIN_A = {'shelfmark': 'T-S AS 151.33', 'sys_id': '990052164620205171'}
JOIN_B = {'shelfmark': 'T-S NS J384', 'sys_id': '990051753060205171'}
PGP_URL = 'https://geniza.princeton.edu/en/documents/8779/'
TODAY = '2026-11-29'


def pgp_doc(**overrides) -> dict:
    """A document as `get_document_for_fragment` returns it from pgp.db: the language columns
    are TEXT, one string each; tags are decoded JSON."""
    doc = {
        'pgpid': 8779, 'description': 'Letter concerning payments.', 'tags': ['letter'],
        'document_type': 'Letter', 'languages_primary': 'Hebrew, Judaeo-Arabic',
        'languages_secondary': 'Arabic,Greek/Coptic Numerals', 'doc_date_original': None,
        'doc_date_standard': None, 'inferred_date_display': None, 'pgp_url': PGP_URL,
        'transcription_source': 'PGP', 'doc_relation': 'Digital Edition',
        'transcription': 'שורה ראשונה של המכתב', '_fragment_page_info': None,
    }
    doc.update(overrides)
    return doc


class FakePgpService:
    """`get_fragments_for_document` as pgp.db answers it: rows in `sequence_order`."""

    def __init__(self, fragments=None, fail=False):
        self.fragments = fragments or {}
        self.fail = fail
        self.calls = []

    def is_available(self):
        return True

    def get_fragments_for_document(self, pgpid, *, strict=False):
        self.calls.append((pgpid, strict))
        if self.fail:
            raise sqlite3.OperationalError('disk I/O error')
        return [dict(row, sequence_order=i) for i, row in enumerate(self.fragments.get(pgpid, []), 1)]


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv('SEARCH_API_MODE', 'open')
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '30')
    monkeypatch.setenv('SEARCH_API_POSTHOG_SAMPLE_N', '999999')
    monkeypatch.setenv('SEARCH_API_BROWSE_TIMEOUT', '2.0')
    monkeypatch.setenv('SEARCH_API_BROWSE_CORE_TIMEOUT', '2.0')
    _rate_limiter.reset_for_tests()
    _browse_rate_limiter.reset_for_tests()
    page = BrowsePage(uid='IE1_P1_FL1', p_num=1, text='טקסט אוטומטי', full_header='',
                      total_pages=2, current_idx=0, sys_id=JOIN_B['sys_id'], fl_id='FL1',
                      shelfmark=JOIN_B['shelfmark'], library_code='CUL',
                      library_name='Cambridge University Library', volume_ie='IE1',
                      volumes=[{'ie_id': 'IE1', 'suffix': 1, 'page_count': 2}])
    service = get_service()
    monkeypatch.setattr(service, 'get_browse_page', lambda *a, **k: page)
    monkeypatch.setattr(service, 'get_browse_page_by_fl', lambda *a, **k: page)
    monkeypatch.setattr('shared.browse_service._fjms_sync', lambda *a, **k: None)
    monkeypatch.setattr('shared.browse_service._nli_sync', lambda *a, **k: None)
    app = FastAPI()
    init_search_api(app_override=app)
    return TestClient(app)


def serve(monkeypatch, doc, pgp_service):
    monkeypatch.setattr('shared.document_service.get_document_for_fragment', lambda *a, **k: doc)
    monkeypatch.setattr('shared.document_service.get_pgp_service', lambda *a, **k: pgp_service)


def browse(client):
    response = client.get(f"/api/browse?sys_id={JOIN_B['sys_id']}&p_num=1")
    assert response.status_code == 200, response.text
    return response.json()


# --- the languages ------------------------------------------------------------------------

def test_the_languages_are_names_not_letters(client, monkeypatch):
    serve(monkeypatch, pgp_doc(), FakePgpService({8779: [JOIN_B]}))
    pgp = browse(client)['metadata']['pgp']
    assert pgp['languages_primary'] == ['Hebrew', 'Judaeo-Arabic']
    assert pgp['languages_secondary'] == ['Arabic', 'Greek/Coptic Numerals']
    assert pgp['tags'] == ['letter']


def test_no_language_is_an_empty_list(client, monkeypatch):
    serve(monkeypatch, pgp_doc(languages_primary=None, languages_secondary=''), FakePgpService({8779: [JOIN_B]}))
    pgp = browse(client)['metadata']['pgp']
    assert pgp['languages_primary'] == [] and pgp['languages_secondary'] == []


@pytest.mark.parametrize('stored, names', [
    (None, []),
    ('', []),
    ('Hebrew', ['Hebrew']),
    ('Hebrew, Judaeo-Arabic', ['Hebrew', 'Judaeo-Arabic']),
    ('Arabic,Greek/Coptic Numerals', ['Arabic', 'Greek/Coptic Numerals']),   # no space; a slash in a name
    ('Unidentified (Latin script), Hebrew', ['Unidentified (Latin script)', 'Hebrew']),
    ('Hebrew, ', ['Hebrew']),
    (['Hebrew', ' Aramaic '], ['Hebrew', 'Aramaic']),                          # a list stays a list
    (42, []),
])
def test_split_pgp_languages(stored, names):
    from shared.document_service import split_pgp_languages
    assert split_pgp_languages(stored) == names


def test_the_serializer_reads_a_stored_string_as_names_too():
    subset = _build_pgp_subset({'languages_primary': 'Hebrew, Aramaic', 'languages_secondary': 'Arabic'})
    assert subset['languages_primary'] == ['Hebrew', 'Aramaic']
    assert subset['languages_secondary'] == ['Arabic']


def test_the_dossier_export_splits_as_the_api_does():
    from shared.document_service import split_pgp_languages
    from shared.export_dossier import _split_pgp_languages
    for stored in ('Hebrew, Judaeo-Arabic', 'Arabic,Greek/Coptic Numerals', ['Hebrew'], None, ''):
        assert _split_pgp_languages(stored) == split_pgp_languages(stored)


# --- a join's fragments -------------------------------------------------------------------

def test_a_join_names_its_fragments_in_pgp_order(client, monkeypatch):
    pgp_service = FakePgpService({8779: [JOIN_A, JOIN_B]})
    serve(monkeypatch, pgp_doc(), pgp_service)
    body = browse(client)
    assert body['text_source'] == 'pgp_transcription'
    assert body['metadata']['pgp']['fragments'] == [JOIN_A, JOIN_B]
    # Strict, once: a failed lookup is never "one fragment". (A joins panel's thread that an earlier test left asks the same
    # service, never strictly.)
    assert [call for call in pgp_service.calls if call[1]] == [(8779, True)]


def test_a_document_of_one_fragment_names_it_alone(client, monkeypatch):
    serve(monkeypatch, pgp_doc(), FakePgpService({8779: [JOIN_B]}))
    assert browse(client)['metadata']['pgp']['fragments'] == [JOIN_B]


def test_a_fragment_with_no_record_here_has_no_sys_id(client, monkeypatch):
    elsewhere = {'shelfmark': 'ENA 1234.5', 'sys_id': None}
    serve(monkeypatch, pgp_doc(), FakePgpService({8779: [JOIN_B, elsewhere]}))
    assert browse(client)['metadata']['pgp']['fragments'] == [JOIN_B, elsewhere]


def test_a_failed_fragment_lookup_fails_the_pgp_group_visibly(client, monkeypatch):
    serve(monkeypatch, pgp_doc(), FakePgpService(fail=True))
    body = browse(client)
    assert body['metadata']['pgp'] is None
    assert {'code': 'enrichment_failed', 'source': 'pgp'} in body['warnings']


# --- the MCP tool's citation --------------------------------------------------------------

def test_the_mcp_citation_says_a_joins_text_is_the_documents(client, monkeypatch):
    serve(monkeypatch, pgp_doc(), FakePgpService({8779: [JOIN_A, JOIN_B]}))
    cite = mcp_server.how_to_cite(browse(client), TODAY)
    assert cite['kind'] == 'pgp'
    assert cite['scope'] == (
        'The Princeton Geniza Project gives this text for one document made of 2 fragments: '
        'T-S AS 151.33 + T-S NS J384. It is the text of the document, and may include what is '
        'written on the other fragments.')


def test_the_mcp_citation_says_nothing_of_a_document_of_one_fragment(client, monkeypatch):
    serve(monkeypatch, pgp_doc(), FakePgpService({8779: [JOIN_B]}))
    assert 'scope' not in mcp_server.how_to_cite(browse(client), TODAY)


def test_the_mcp_citation_says_nothing_of_a_join_when_the_text_is_not_pgps(client, monkeypatch):
    # No PGP text for this page: the text served is the automatic transcription.
    serve(monkeypatch, pgp_doc(transcription=None), FakePgpService({8779: [JOIN_A, JOIN_B]}))
    body = browse(client)
    assert body['text_source'] == 'snippet'
    assert body['metadata']['pgp']['fragments'] == [JOIN_A, JOIN_B]
    assert 'scope' not in mcp_server.how_to_cite(body, TODAY)


# --- a PGP edition read by its version ---------------------------

EDITION = 'pgp:1738'


def serve_edition(monkeypatch, fragments_of_edition_document, pgpid=8779):
    """`version=pgp:1738` opens an edition of PGP document *pgpid*, as the editions index and
    pgp.db's document_sources answer it."""
    from web import editions_assets
    entry = {'page_uid': 'IE1_P1_FL1'}
    resolved = {'kind': 'pgp', 'id': '1738', 'version': EDITION, 'original': 'נוסח המהדורה',
                'credit': {'en': 'Scholar', 'he': 'Scholar'}, 'pgpid': pgpid}
    monkeypatch.setattr(editions_assets, 'served_to_api', lambda: True)
    monkeypatch.setattr(editions_assets, 'edition_for_page', lambda sys_id, version: (entry, dict(resolved)))
    return fragments_of_edition_document


def browse_edition(client):
    response = client.get(f"/api/browse?sys_id={JOIN_B['sys_id']}&p_num=1&version={EDITION}")
    assert response.status_code == 200, response.text
    return response.json()


def test_a_pgp_edition_of_a_join_names_its_documents_fragments(client, monkeypatch):
    serve_edition(monkeypatch, None)
    serve(monkeypatch, pgp_doc(), FakePgpService({8779: [JOIN_A, JOIN_B]}))
    body = browse_edition(client)
    assert body['text_source'] == 'pgp_edition'
    assert body['edition']['fragments'] == [JOIN_A, JOIN_B]
    assert 'one document made of 2 fragments: T-S AS 151.33 + T-S NS J384' in \
        mcp_server.how_to_cite(body, TODAY)['scope']


def test_a_pgp_edition_is_scoped_by_its_own_document_not_the_pages(client, monkeypatch):
    # The page's PGP document (8779) is a join, the edition's document (4321) is not: no scope.
    serve_edition(monkeypatch, None, pgpid=4321)
    serve(monkeypatch, pgp_doc(), FakePgpService({8779: [JOIN_A, JOIN_B], 4321: [JOIN_B]}))
    body = browse_edition(client)
    assert body['metadata']['pgp']['fragments'] == [JOIN_A, JOIN_B]
    assert body['edition']['fragments'] == [JOIN_B]
    assert 'scope' not in mcp_server.how_to_cite(body, TODAY)
    # And the other way round: a join's edition on a page whose document is one fragment.
    serve_edition(monkeypatch, None, pgpid=4321)
    serve(monkeypatch, pgp_doc(), FakePgpService({8779: [JOIN_B], 4321: [JOIN_A, JOIN_B]}))
    assert 'scope' in mcp_server.how_to_cite(browse_edition(client), TODAY)


def test_a_failed_lookup_of_an_editions_fragments_is_said(client, monkeypatch):
    serve_edition(monkeypatch, None)
    serve(monkeypatch, pgp_doc(), FakePgpService(fail=True))
    body = browse_edition(client)
    assert body['text_source'] == 'pgp_edition'
    assert body['edition']['fragments'] is None
    assert {'code': 'enrichment_failed', 'source': 'edition'} in body['warnings']
    assert 'scope' not in mcp_server.how_to_cite(body, TODAY)


def test_an_fgp_edition_has_no_fragments():
    from shared.search_serializer import serialize_browse_payload
    page = BrowsePage(uid='IE1_P1_FL1', p_num=1, text='', full_header='', total_pages=1, current_idx=0,
                      sys_id=JOIN_B['sys_id'], fl_id='FL1', shelfmark=JOIN_B['shelfmark'], library_code='CUL')
    edition = {'entry': {'page_uid': 'IE1_P1_FL1'},
               'resolved': {'kind': 'fgp', 'id': '7', 'version': 'fgp:7', 'original': 'x',
                            'credit': {'en': 'FGP', 'he': 'FGP'}}}
    body = serialize_browse_payload(page=page, pgp=None, fjms=None, nli=None, edition=edition)
    assert body['text_source'] == 'fgp_edition' and 'fragments' not in body['edition']
