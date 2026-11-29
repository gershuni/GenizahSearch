# -*- coding: utf-8 -*-
"""The public Search API and MCP with the translations (translations plan, private repository):
the two more source choices, the edition record's relation and language, the browse endpoint
reading a translation, and the answers where the index holds no translations.

The real engine on tests/test_translations_search.py's small world, called in process."""
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

pytest.importorskip("tantivy")

from tests.test_translations_search import MS1, MS2, P11, P21, world  # noqa: E402,F401

TRANSLATED = {"fgp:3", "fgp:5", "pgp:11"}


@pytest.fixture(autouse=True)
def _api_env(monkeypatch):
    monkeypatch.setenv('SEARCH_API_POSTHOG_SAMPLE_N', '999999')
    monkeypatch.setenv('SEARCH_API_MODE', 'open')
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '9999')
    from web.search_api import _browse_rate_limiter, _daily_budget, _rate_limiter
    for limiter in (_rate_limiter, _daily_budget, _browse_rate_limiter):
        limiter.reset_for_tests()


class _Resolver:
    """The sidecars' texts, as EditionResolver.resolve answers (its own tests read real files)."""
    def resolve(self, version):
        kind, eid = version.split(':')
        translation = version in TRANSLATED
        return {'kind': kind, 'id': eid, 'version': version, 'original': f'text {version}',
                'credit': {'en': 'Sidecar', 'he': 'Sidecar'},
                'relation': 'translation' if translation else 'edition',
                'language': 'English' if version in ('fgp:3', 'pgp:11') else ('Hebrew' if translation else None)}


def _client(engine, monkeypatch):
    from web import editions_assets
    from web.search_api import init_search_api
    from web.state import state
    monkeypatch.setattr(state, 'searcher', engine)
    meta = engine.meta_mgr
    monkeypatch.setattr(meta, 'get_meta_for_id', lambda sid: (f'MS {sid[-6:]}', ''), raising=False)
    monkeypatch.setattr(meta, 'get_library_for_id', lambda sid: 'CUL', raising=False)
    monkeypatch.setattr(state, 'meta_mgr', meta)
    monkeypatch.setattr(editions_assets, '_resolver', _Resolver())
    monkeypatch.setenv('EDITIONS_SEARCH_ENABLED', '1')
    bare = FastAPI()
    init_search_api(app_override=bare)
    return TestClient(bare)


@pytest.fixture
def client(world, monkeypatch):  # noqa: F811 -- the imported fixture
    return _client(world['translations'], monkeypatch)


@pytest.fixture
def client_without(world, monkeypatch):  # noqa: F811
    return _client(world['editions'], monkeypatch)


def _search(client, **body):
    body.setdefault('search_mode', 'exact')
    r = client.post('/api/search', json=body)
    return r.status_code, r.json()


def test_translations_only(client):
    status, env = _search(client, query='שלום עליכם', sources='translations')
    assert status == 200, env
    assert env['request']['sources_effective'] == 'translations'
    [item] = env['results']
    assert item['uid'] == P11 and item['sources'] == ['fgp_translation']
    assert item['edition']['relation'] == 'translation' and item['edition']['language'] == 'Hebrew'
    assert item['members'][0]['source'] == 'fgp_translation'


def test_editions_and_translations(client):
    status, env = _search(client, query='שלום עליכם', sources='editions_translations')
    assert status == 200, env
    [item] = env['results']
    assert item['sources'] == ['fgp_edition', 'fgp_translation']
    assert item['edition']['version'] == 'fgp:1' and item['edition']['relation'] == 'edition'
    assert [m['edition']['relation'] for m in item['members']] == ['edition', 'translation']


def test_english_is_found_in_the_translations(client):
    status, env = _search(client, query='dowry', sources='translations')
    assert status == 200, env
    assert [i['uid'] for i in env['results']] == [P21]
    assert env['results'][0]['edition'] == {
        'kind': 'pgp', 'id': '11', 'version': 'pgp:11', 'sys_id': MS2, 'located': True, 'cross_page': False,
        'credit': {'en': 'Team 11', 'he': 'Team 11'}, 'relation': 'translation', 'language': 'English'}


def test_all_reads_the_translations(client):
    """The default, "All", reads the translations too (the owner, 2026-11-29)."""
    status, env = _search(client, query='שלום עליכם')
    assert status == 200 and env['request']['sources_effective'] == 'all'
    item = next(i for i in env['results'] if i['uid'] == P11)
    assert item['sources'] == ['automatic', 'fgp_edition', 'fgp_translation']
    assert item['edition'] is None                     # the page's own text leads
    status, env = _search(client, query='dowry')
    assert status == 200 and [i['sources'] for i in env['results']] == [['pgp_translation']]


def test_all_where_the_index_holds_no_translations_warns_of_nothing(client_without):
    status, env = _search(client_without, query='שלום עליכם')
    assert status == 200, env
    codes = {w if isinstance(w, str) else w.get('code') for w in env['warnings']}
    assert not codes & {'translations_unavailable', 'editions_unavailable', 'editions_skipped'}, codes


def test_where_the_index_holds_no_translations(client_without):
    status, env = _search(client_without, query='שלום עליכם', sources='translations')
    assert status == 400 and env['error']['code'] == 'translations_unavailable', env
    status, env = _search(client_without, query='שלום עליכם', sources='editions_translations')
    assert status == 200, env
    assert 'translations_unavailable' in env['warnings']
    assert env['request']['sources_effective'] == 'editions'
    assert [i['sources'] for i in env['results']] == [['fgp_edition']]


def test_where_the_editions_are_not_searched(client, monkeypatch):
    monkeypatch.setenv('EDITIONS_SEARCH_ENABLED', '0')
    for sources in ('translations', 'editions_translations'):
        status, env = _search(client, query='שלום עליכם', sources=sources)
        assert status == 400 and env['error']['code'] == 'editions_unavailable', env


def test_browse_reads_a_translation(client):
    r = client.get('/api/browse', params={'sys_id': MS2, 'version': 'pgp:11'})
    env = r.json()
    assert r.status_code == 200, env
    assert env['text_source'] == 'pgp_translation'
    assert env['text'] == 'text pgp:11'
    assert env['edition']['relation'] == 'translation' and env['edition']['language'] == 'English'
    r = client.get('/api/browse', params={'sys_id': MS1, 'version': 'fgp:1'})
    assert r.json()['text_source'] == 'fgp_edition'


def test_mcp_cites_a_translation_as_a_translation():
    import web.mcp_server as mcp_server
    for source, kind in (('pgp_translation', 'pgp'), ('fgp_translation', 'fgp')):
        page = {'text_source': source, 'text': 'The Dowry', 'locator': {'sys_id': MS2},
                'shelfmark': 'T-S 1', 'library': {'name': 'CUL'},
                'edition': {'kind': kind, 'credit': {'en': 'M. R. Cohen', 'he': 'M. R. Cohen'},
                            'relation': 'translation', 'language': 'English'}}
        cite = mcp_server.how_to_cite(page, '2026-12-01')
        assert cite['kind'] == 'translation', (source, cite)
        assert 'M. R. Cohen' in cite['en'] and 'MiDRASH' not in cite['en']
        assert 'English' in cite['en'] and 'Transcription' not in cite['en']
