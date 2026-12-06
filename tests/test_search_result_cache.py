# -*- coding: utf-8 -*-
"""The /api/search result cache, the generation token and the cursor
(web/search_result_cache.py, web/search_paging.py), without an index.

Guarded: the cache's three bounds (age, bytes, entries) and its order of eviction; that the
generation token follows every file it watches and the process epoch; that a cursor is only
ever one this server signed; that the request key ignores what does not change results; and that
no error, timeout or degraded answer is ever stored.
"""
import os
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from shared.api_errors import APIError
from web import search_paging, search_result_cache
from web.search_result_cache import CachedSearch, ResultCache


@pytest.fixture(autouse=True)
def _env(monkeypatch):
    for name in ('SEARCH_API_CACHE_TTL', 'SEARCH_API_CACHE_MAX_BYTES', 'SEARCH_API_CACHE_MAX_ENTRIES',
                 'SEARCH_API_MAX_DEPTH'):
        monkeypatch.delenv(name, raising=False)
    search_result_cache.search_cache.clear()
    yield
    search_result_cache.search_cache.clear()


class Clock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def _entry(n=1, item_bytes=10, total=None):
    return CachedSearch(items=[b'x' * item_bytes] * n, total=total if total is not None else n,
                        warnings=[])


# --- The cache ---------------------------------------------------------------------------------

def test_an_entry_lives_for_its_ttl():
    clock = Clock()
    cache = ResultCache(clock)
    assert cache.put('k', 'g', _entry())
    clock.now += 299
    assert cache.get('k', 'g') is not None
    clock.now += 2
    assert cache.get('k', 'g') is None
    assert len(cache) == 0 and cache.bytes_used == 0


def test_a_ttl_of_zero_turns_the_cache_off(monkeypatch):
    monkeypatch.setenv('SEARCH_API_CACHE_TTL', '0')
    cache = ResultCache()
    assert not cache.put('k', 'g', _entry())
    assert cache.get('k', 'g') is None


def test_the_byte_bound_evicts_the_least_recently_used(monkeypatch):
    size = search_result_cache.entry_size([b'x' * 1000])
    # Room for eight such entries (an entry may take at most an eighth of the bound).
    monkeypatch.setenv('SEARCH_API_CACHE_MAX_BYTES', str(size * 8))
    cache = ResultCache()
    for k in 'abcdefgh':
        assert cache.put(k, 'g', _entry(1, 1000))
    assert len(cache) == 8
    cache.get('a', 'g')                       # a is now the most recently used
    assert cache.put('i', 'g', _entry(1, 1000))
    assert cache.get('b', 'g') is None        # b went first
    assert cache.get('a', 'g') is not None
    assert cache.bytes_used <= size * 8


def test_an_entry_over_an_eighth_of_the_bound_is_not_stored(monkeypatch):
    monkeypatch.setenv('SEARCH_API_CACHE_MAX_BYTES', '8000')
    cache = ResultCache()
    assert not cache.put('k', 'g', _entry(1, 2000))
    assert cache.put('k', 'g', _entry(1, 100))


def test_the_entry_bound(monkeypatch):
    monkeypatch.setenv('SEARCH_API_CACHE_MAX_ENTRIES', '2')
    cache = ResultCache()
    for k in 'abc':
        cache.put(k, 'g', _entry())
    assert len(cache) == 2 and cache.get('a', 'g') is None


def test_another_generations_entries_are_dropped():
    cache = ResultCache()
    cache.put('a', 'old', _entry())
    cache.put('b', 'new', _entry())
    assert cache.get('a', 'old') is None and len(cache) == 1


def test_replacing_an_entry_keeps_the_byte_count():
    cache = ResultCache()
    cache.put('a', 'g', _entry(1, 100))
    cache.put('a', 'g', _entry(3, 100))
    assert cache.bytes_used == search_result_cache.entry_size([b'x' * 100] * 3)


def test_covers():
    entry = _entry(n=5, total=50)
    assert entry.covers(5) and not entry.covers(6)
    assert _entry(n=3, total=3).covers(100)    # every item there is


# --- The generation token ----------------------------------------------------------------------

@pytest.fixture
def watched(tmp_path, monkeypatch):
    """A main index, an editions generation and three sidecars under *tmp_path*."""
    from shared.config import Config
    from shared.editions_indexer import DB_DIRNAME, META_FILENAME
    from shared.index_format import INDEX_FORMAT_FILE
    from web.state import state
    main = tmp_path / 'index' / 'tantivy_db'
    editions = tmp_path / 'Editions'
    (editions / DB_DIRNAME).mkdir(parents=True)
    main.mkdir(parents=True)
    files = [main / 'meta.json', main / INDEX_FORMAT_FILE, editions / DB_DIRNAME / 'meta.json',
             editions / META_FILENAME, tmp_path / 'fjms.db', tmp_path / 'crossref.db', tmp_path / 'catalog.db']
    for f in files:
        f.write_text('{}')
    monkeypatch.setattr(Config, 'INDEX_DIR', str(tmp_path / 'index'))
    monkeypatch.setenv('GENIZAH_EDITIONS_DIR', str(editions))
    monkeypatch.setattr(state, 'searcher', None)
    monkeypatch.setattr(search_result_cache, '_sidecar_paths', lambda: [str(f) for f in files[4:]])
    return files


def test_the_token_follows_every_watched_file(watched):
    assert [os.path.normpath(p) for p in search_result_cache.watched_paths()] == \
        [os.path.normpath(str(f)) for f in watched]
    token = search_result_cache.generation_token()
    assert token == search_result_cache.generation_token()
    for f in watched:
        st = os.stat(f)
        os.utime(f, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))
        changed = search_result_cache.generation_token()
        assert changed != token, f
        token = changed
    watched[0].write_text('{"a longer commit": 1}')
    assert search_result_cache.generation_token() != token


def test_a_missing_file_is_part_of_the_token(watched):
    token = search_result_cache.generation_token()
    watched[3].unlink()
    assert search_result_cache.generation_token() != token


def test_the_token_changes_with_the_process(watched, monkeypatch):
    token = search_result_cache.generation_token()
    monkeypatch.setattr(search_result_cache, '_EPOCH', 'another process')
    assert search_result_cache.generation_token() != token


# --- The cursor --------------------------------------------------------------------------------

def test_a_cursor_round_trips(monkeypatch):
    monkeypatch.setenv('GENIZAH_STORAGE_SECRET', 's' * 40)
    cursor = search_paging.encode_cursor('ab' * 32, 'gen', 100)
    assert len(cursor) <= search_paging.CURSOR_MAX_CHARS
    assert search_paging.decode_cursor(cursor) == ('ab' * 8, 'gen', 100)


def test_a_cursor_signed_with_another_secret_is_refused(monkeypatch):
    monkeypatch.setenv('GENIZAH_STORAGE_SECRET', 's' * 40)
    cursor = search_paging.encode_cursor('ab' * 32, 'gen', 100)
    monkeypatch.setenv('GENIZAH_STORAGE_SECRET', 't' * 40)
    with pytest.raises(APIError) as exc:
        search_paging.decode_cursor(cursor)
    assert exc.value.code == 'invalid_cursor'


def test_the_signing_key_is_its_own_derivation(monkeypatch):
    """Never the storage secret itself, which signs the website's session cookies."""
    monkeypatch.setenv('GENIZAH_STORAGE_SECRET', 's' * 40)
    assert search_paging._signing_key() != ('s' * 40).encode()
    assert len(search_paging._signing_key()) == 32


@pytest.mark.parametrize('cursor', [None, '', 'abc', 'a.b.c', 'é.é', 'a' * 201])
def test_malformed_cursors(cursor):
    with pytest.raises(APIError) as exc:
        search_paging.decode_cursor(cursor)
    assert exc.value.code == 'invalid_cursor'


def test_a_signed_cursor_with_a_bad_offset_is_refused(monkeypatch):
    monkeypatch.setenv('GENIZAH_STORAGE_SECRET', 's' * 40)
    with pytest.raises(APIError):
        search_paging.decode_cursor(search_paging.encode_cursor('ab' * 32, 'gen', 0))


# --- The request key ---------------------------------------------------------------------------

def _req(**kw):
    kw.setdefault('search_mode', 'exact')
    kw.setdefault('gap', 0)
    kw.setdefault('responsa_options', None)
    return SimpleNamespace(**kw)


def test_the_key_ignores_what_does_not_change_results():
    key = search_paging.request_key
    base = key(_req(), 'שלום', {'library': ['CUL', 'JTS']}, None, None)
    assert key(_req(), 'שלום', {'library': ['JTS', 'CUL']}, None, None) == base
    assert key(_req(limit=5, cursor='x'), 'שלום', {'library': ['CUL', 'JTS']}, None, None) == base
    assert key(_req(), 'שלום', {'library': ['CUL']}, None, None) != base
    assert key(_req(), 'שלומ', {'library': ['CUL', 'JTS']}, None, None) != base
    assert key(_req(gap=1), 'שלום', {'library': ['CUL', 'JTS']}, None, None) != base
    assert key(_req(), 'שלום', {'library': ['CUL', 'JTS']}, 'all', None) != base
    assert key(_req(search_mode='fuzzy'), 'שלום', {'library': ['CUL', 'JTS']}, None, None) != base


def test_omitted_and_all_false_responsa_options_are_one_search():
    from web.search_api import ResponsaOptions
    key = search_paging.request_key
    none = key(_req(search_mode='responsa'), 'q', None, None, None)
    false = key(_req(search_mode='responsa', responsa_options=ResponsaOptions()), 'q', None, None, None)
    ja = key(_req(search_mode='responsa', responsa_options=ResponsaOptions(ja=True)), 'q', None, None, None)
    assert none == false != ja


# --- What is never stored ----------------------------------------------------------------------

def _paging(**kw):
    values = dict(key='k' * 64, generation='g', offset=0, page_size=2, depth=1000,
                  continuation=False, hit=None, build_rows=2)
    values.update(kw)
    return search_paging.Paging(**values)


def _serialize(rows, total, warnings):
    return {'results': [dict(r) for r in rows], 'total': total, 'warnings': warnings, 'count': len(rows),
            'request': {}}


def _respond(cache, **kw):
    args = dict(total=3, warnings=[], request_warnings=[], request_at=0, cascade_meta=None,
                search_cutoff={}, editions_skipped=False, searched=True, serialize=_serialize, cache=cache)
    args.update(kw)
    return search_paging.respond(_paging(), [{'uid': 'a'}, {'uid': 'b'}], **args)


def test_a_result_built_without_the_catalogue_enrichment_is_not_stored(monkeypatch):
    monkeypatch.setattr(search_result_cache, 'generation_token', lambda: 'g')
    cache = ResultCache()
    monkeypatch.setattr(search_paging, 'enrichment_available', lambda: False)
    env = _respond(cache)
    assert env['next_cursor'] and len(cache) == 0        # still paged, just not kept
    monkeypatch.setattr(search_paging, 'enrichment_available', lambda: True)
    _respond(cache)
    assert len(cache) == 1


def test_a_search_that_did_not_run_is_not_stored(monkeypatch):
    monkeypatch.setattr(search_result_cache, 'generation_token', lambda: 'g')
    monkeypatch.setattr(search_paging, 'enrichment_available', lambda: True)
    cache = ResultCache()
    _respond(cache, searched=False)
    assert len(cache) == 0


@pytest.mark.parametrize('cutoff,skipped,stored', [
    ({'capped': True}, False, True),
    ({'interrupted': True}, False, False),
    ({'partial': True}, False, False),
    ({'limited': True}, False, False),
    ({}, True, False),
])
def test_only_a_complete_order_is_stored_or_paged(monkeypatch, cutoff, skipped, stored):
    monkeypatch.setattr(search_result_cache, 'generation_token', lambda: 'g')
    monkeypatch.setattr(search_paging, 'enrichment_available', lambda: True)
    cache = ResultCache()
    env = _respond(cache, search_cutoff=cutoff, editions_skipped=skipped)
    assert len(cache) == (1 if stored else 0)
    assert bool(env['next_cursor']) == stored


@pytest.fixture
def api(monkeypatch):
    monkeypatch.setenv('SEARCH_API_POSTHOG_SAMPLE_N', '999999')
    monkeypatch.setenv('SEARCH_API_MODE', 'open')
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '9999')
    from web.search_api import _daily_budget, _rate_limiter, init_search_api
    from web.state import state
    for limiter in (_rate_limiter, _daily_budget):
        limiter.reset_for_tests()
    monkeypatch.setattr(search_paging, 'enrichment_available', lambda: True)
    meta = MagicMock()
    meta.get_meta_for_id.return_value = ('T-S 12.345', 'Test')
    meta.parse_full_id_components.return_value = {'sys_id': '9912345678901234', 'ie_id': 'IE99',
                                                  'p_num': '7', 'fl_id': None}
    engine = MagicMock()
    monkeypatch.setattr(state, 'searcher', engine)
    monkeypatch.setattr(state, 'meta_mgr', meta)
    bare = FastAPI()
    init_search_api(app_override=bare)
    return TestClient(bare), engine


ROW = {'uid': 'uid_001', 'display': {'shelfmark': 'T-S 12.345', 'title': 'Test', 'id': '9912345678901234',
                                     'library_code': 'CUL'},
       'raw_header': 'header_9912345678901234_IE99_P7', 'snippet': 'a *match*', 'full_text': 'x',
       'sort_score': 0.5}


@pytest.mark.parametrize('failure,status,code', [
    ('budget', 504, 'core_timeout'),
    ('worker', 503, 'research_worker_stopped'),
    ('crash', 500, 'internal_error'),
])
def test_an_error_is_never_stored(api, failure, status, code):
    from shared.search_regex import SearchBudgetExceeded
    from web.research_jobs import ResearchJobError
    client, engine = api
    engine.execute_search.side_effect = {'budget': SearchBudgetExceeded,
                                         'worker': lambda *a, **k: (_ for _ in ()).throw(ResearchJobError('stopped')),
                                         'crash': RuntimeError('boom')}[failure]
    for _ in range(2):
        r = client.post('/api/search', json={'query': 'שלום', 'search_mode': 'exact'})
        assert r.status_code == status and r.json()['error']['code'] == code
    assert engine.execute_search.call_count == 2
    assert len(search_result_cache.search_cache) == 0


def test_a_success_after_an_error_is_stored(api):
    client, engine = api
    engine.execute_search.side_effect = [RuntimeError('boom'), [dict(ROW)], [dict(ROW)]]
    assert client.post('/api/search', json={'query': 'שלום', 'search_mode': 'exact'}).status_code == 500
    for _ in range(2):
        r = client.post('/api/search', json={'query': 'שלום', 'search_mode': 'exact'})
        assert r.status_code == 200 and r.json()['count'] == 1
    assert engine.execute_search.call_count == 2


def test_only_the_runs_warnings_are_stored_and_a_hit_puts_its_own_back(monkeypatch):
    monkeypatch.setattr(search_result_cache, 'generation_token', lambda: 'g')
    monkeypatch.setattr(search_paging, 'enrichment_available', lambda: True)
    cache = ResultCache()
    miss = _respond(cache, warnings=['results_cut_off', 'editions_unavailable', 'query_downgraded: x'],
                    request_warnings=['editions_unavailable'], request_at=1)
    assert miss['warnings'] == ['results_cut_off', 'editions_unavailable', 'query_downgraded: x']
    stored = cache.get('k' * 64, 'g')
    assert stored.warnings == ['results_cut_off', 'query_downgraded: x'] and stored.request_at == 1

    def hit(own):
        return search_paging.respond(_paging(hit=stored, build_rows=0), [], total=3, warnings=['ignored'],
                                     request_warnings=own, request_at=0, cascade_meta=None,
                                     search_cutoff={}, editions_skipped=False, searched=False,
                                     serialize=_serialize, cache=cache)['warnings']
    assert hit([]) == ['results_cut_off', 'query_downgraded: x']
    assert hit(['translations_unavailable']) == ['results_cut_off', 'translations_unavailable',
                                                 'query_downgraded: x']


def test_warnings_that_cannot_be_told_apart_are_not_stored(monkeypatch):
    monkeypatch.setattr(search_result_cache, 'generation_token', lambda: 'g')
    monkeypatch.setattr(search_paging, 'enrichment_available', lambda: True)
    cache = ResultCache()
    _respond(cache, warnings=['results_cut_off'], request_warnings=['editions_unavailable'], request_at=0)
    assert len(cache) == 0
