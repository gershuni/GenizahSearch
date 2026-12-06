# -*- coding: utf-8 -*-
"""Paging /api/search past its first page, and the result cache behind it.

The real engine on the small main index and editions generation of tests/test_editions_search.py
(``world``), called in process as tests/test_editions_api.py does. What is guarded:

- following ``next_cursor`` gives exactly the list one request gives: no row twice, none
  skipped, in every mode and with and without the editions;
- a cursor is bound to its request and to the index generation, which is read before the
  search and again after it;
- only a result whose order is complete and stable is paged or cached (``capped`` is: its
  candidate cap is deterministic);
- a cached answer still counts against the rate limits and runs no search;
- the depth limit.
"""
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

pytest.importorskip("tantivy")

from tests.test_editions_search import world  # noqa: E402,F401


@pytest.fixture(autouse=True)
def _api_env(monkeypatch):
    monkeypatch.setenv('SEARCH_API_POSTHOG_SAMPLE_N', '999999')
    monkeypatch.setenv('SEARCH_API_MODE', 'open')
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '9999')
    monkeypatch.delenv('SEARCH_API_MAX_DEPTH', raising=False)
    monkeypatch.delenv('SEARCH_API_CACHE_TTL', raising=False)
    from web.search_api import _daily_budget, _rate_limiter
    for limiter in (_rate_limiter, _daily_budget):
        limiter.reset_for_tests()
    from web import search_paging
    from web.search_result_cache import search_cache
    # The fixture has no FJMS catalogue; the enrichment check is search_paging's own test.
    monkeypatch.setattr(search_paging, 'enrichment_available', lambda: True)
    search_cache.clear()
    yield
    search_cache.clear()


@pytest.fixture
def client(world, monkeypatch):  # noqa: F811 -- the imported fixture
    from web.search_api import init_search_api
    from web.state import state
    monkeypatch.setattr(state, 'searcher', world['eng'])
    meta = world['eng'].meta_mgr
    monkeypatch.setattr(meta, 'get_meta_for_id', lambda sid: (f'MS {sid[-6:]}', ''), raising=False)
    monkeypatch.setattr(meta, 'get_library_for_id', lambda sid: 'CUL', raising=False)
    monkeypatch.setattr(state, 'meta_mgr', meta)
    monkeypatch.setenv('EDITIONS_SEARCH_ENABLED', '1')
    bare = FastAPI()
    init_search_api(app_override=bare)
    return TestClient(bare)


@pytest.fixture
def engine_calls(world, monkeypatch):  # noqa: F811 -- the imported fixture
    """How many times the engine ran a search."""
    calls = []
    real = world['eng'].execute_search

    def counted(*a, **kw):
        calls.append(kw.get('max_rows'))
        return real(*a, **kw)
    monkeypatch.setattr(world['eng'], 'execute_search', counted)
    return calls


def _post(client, **body):
    body.setdefault('search_mode', 'exact')
    r = client.post('/api/search', json=body)
    return r.status_code, r.json()


def _walk(client, page_size, **body):
    """Every page, following next_cursor; the envelopes in order."""
    pages = []
    status, env = _post(client, limit=page_size, **body)
    assert status == 200, env
    pages.append(env)
    while env['next_cursor']:
        assert len(pages) < 50, 'next_cursor never ran out'
        status, env = _post(client, limit=page_size, cursor=env['next_cursor'], **body)
        assert status == 200, env
        pages.append(env)
    return pages


def _uids(envs):
    return [item['uid'] for env in envs for item in env['results']]


CASES = [
    dict(query='שלום'),                                   # editions: one result per page, fused
    dict(query='ד*', search_mode='responsa', sources='automatic'),
    dict(query='שלום עליכם', sources='editions'),
    dict(query='ברכה'),
    dict(query='שלום', search_mode='fuzzy'),
    dict(query='שלום', search_mode='responsa'),
    dict(query='שלום*', search_mode='responsa'),          # all-star: ordered by matches
]


@pytest.mark.parametrize('cache', ['on', 'off'])
@pytest.mark.parametrize('body', CASES, ids=lambda b: '-'.join(str(v) for v in b.values()))
def test_pages_rebuild_the_whole_list(client, monkeypatch, body, cache):
    if cache == 'off':
        # Every page then runs its own search, built to its own end: the engine's rule that
        # the first max_rows rows are the whole list's first rows is what keeps pages in step.
        monkeypatch.setenv('SEARCH_API_CACHE_TTL', '0')
    status, whole = _post(client, limit=100, **body)
    assert status == 200, whole
    assert whole['next_cursor'] is None and whole['request']['offset'] == 0
    assert len(whole['results']) >= 2, 'the case must have something to page'
    pages = _walk(client, 1, **body)
    assert _uids(pages) == _uids([whole])
    assert [env['request']['offset'] for env in pages] == list(range(len(pages)))
    assert {env['total'] for env in pages} == {whole['total']}
    assert all(env['count'] == 1 for env in pages)
    full = [i for env in pages for i in env['results']]
    assert full == whole['results']


def test_the_same_search_twice_gives_the_same_order(client, monkeypatch):
    monkeypatch.setenv('SEARCH_API_CACHE_TTL', '0')
    for body in CASES:
        first = _post(client, limit=100, **body)[1]
        second = _post(client, limit=100, **body)[1]
        assert _uids([first]) == _uids([second]), body


def test_page_size_may_change_between_pages(client):
    _, first = _post(client, query='שלום', limit=1)
    _, rest = _post(client, query='שלום', limit=100, cursor=first['next_cursor'])
    _, whole = _post(client, query='שלום', limit=100)
    assert _uids([first, rest]) == _uids([whole])
    assert rest['next_cursor'] is None


@pytest.mark.parametrize('change', [
    dict(query='ברכה'), dict(search_mode='fuzzy'), dict(sources='automatic'), dict(gap=1),
    dict(filters={'library': ['CUL']}),
])
def test_a_cursor_is_bound_to_its_request(client, change):
    _, first = _post(client, query='שלום', limit=1)
    body = dict(query='שלום', limit=1, cursor=first['next_cursor'])
    body.update(change)
    status, env = _post(client, **body)
    assert status == 400 and env['error']['code'] == 'cursor_mismatch', env


@pytest.mark.parametrize('cursor', ['', 'x', 'not.a.cursor', 'A' * 300])
def test_a_malformed_cursor_is_refused(client, cursor):
    status, env = _post(client, query='שלום', cursor=cursor)
    assert status == 400 and env['error']['code'] in ('invalid_cursor', 'invalid_request'), env


def test_a_tampered_cursor_is_refused(client):
    import base64
    import json
    _, first = _post(client, query='שלום', limit=1)
    body, sig = first['next_cursor'].split('.')
    payload = json.loads(base64.urlsafe_b64decode(body + '=' * (-len(body) % 4)))
    payload['o'] = 0
    forged = base64.urlsafe_b64encode(json.dumps(payload).encode()).decode().rstrip('=') + '.' + sig
    status, env = _post(client, query='שלום', limit=1, cursor=forged)
    assert status == 400 and env['error']['code'] == 'invalid_cursor', env


def test_a_cursor_from_another_generation_expires(client, monkeypatch):
    from web import search_result_cache
    _, first = _post(client, query='שלום', limit=1)
    monkeypatch.setattr(search_result_cache, 'generation_token', lambda: 'another')
    status, env = _post(client, query='שלום', limit=1, cursor=first['next_cursor'])
    assert status == 409 and env['error']['code'] == 'cursor_expired', env


def test_a_restart_expires_every_cursor(client, monkeypatch):
    from web import search_result_cache
    _, first = _post(client, query='שלום', limit=1)
    monkeypatch.setattr(search_result_cache, '_EPOCH', 'a-later-process')
    status, env = _post(client, query='שלום', limit=1, cursor=first['next_cursor'])
    assert status == 409 and env['error']['code'] == 'cursor_expired', env


def _swap_after(monkeypatch, calls_before_swap):
    """The generation token reads 'old' for its first calls, then 'new': the index changed
    while the search ran."""
    from web import search_result_cache
    seen = []

    def token():
        seen.append(1)
        return 'old' if len(seen) <= calls_before_swap else 'new'
    monkeypatch.setattr(search_result_cache, 'generation_token', token)


def test_a_generation_change_during_a_first_page_gives_no_cursor(client, monkeypatch):
    from web.search_result_cache import search_cache
    _swap_after(monkeypatch, 1)
    status, env = _post(client, query='שלום', limit=1)
    assert status == 200 and env['results'], env
    assert env['next_cursor'] is None
    assert len(search_cache) == 0


def test_a_generation_change_during_a_continuation_expires_it(client, monkeypatch):
    from web import search_result_cache
    from web.search_result_cache import search_cache
    monkeypatch.setattr(search_result_cache, 'generation_token', lambda: 'old')
    monkeypatch.setenv('SEARCH_API_CACHE_TTL', '0')     # page 2 must run its own search
    _, first = _post(client, query='שלום', limit=1)
    monkeypatch.delenv('SEARCH_API_CACHE_TTL')
    _swap_after(monkeypatch, 1)                          # the cursor check passes; the run does not
    status, env = _post(client, query='שלום', limit=1, cursor=first['next_cursor'])
    assert status == 409 and env['error']['code'] == 'cursor_expired', env
    assert len(search_cache) == 0


def test_a_first_page_without_its_editions_gives_no_cursor(client, monkeypatch):
    import web.research_jobs
    from web.search_result_cache import search_cache
    monkeypatch.setattr(web.research_jobs, 'consume_editions_skipped', lambda: True)
    status, env = _post(client, query='שלום', limit=1)
    assert status == 200 and 'editions_skipped' in env['warnings']
    assert env['next_cursor'] is None
    assert len(search_cache) == 0


@pytest.mark.parametrize('flag', ['partial', 'limited', 'interrupted'])
def test_a_continuation_that_comes_back_incomplete_is_refused(client, monkeypatch, flag):
    import shared.search_engine
    from web.search_result_cache import search_cache
    monkeypatch.setenv('SEARCH_API_CACHE_TTL', '0')
    _, first = _post(client, query='שלום', limit=1)
    monkeypatch.delenv('SEARCH_API_CACHE_TTL')
    monkeypatch.setattr(shared.search_engine, 'consume_last_search_cutoff',
                        lambda: {'capped': False, 'interrupted': flag == 'interrupted', flag: True})
    status, env = _post(client, query='שלום', limit=1, cursor=first['next_cursor'])
    assert status == 503 and env['error']['code'] == 'paging_interrupted', env
    assert len(search_cache) == 0


@pytest.mark.parametrize('flag', ['partial', 'limited', 'interrupted'])
def test_an_incomplete_first_page_gives_no_cursor(client, monkeypatch, flag):
    import shared.search_engine
    from web.search_result_cache import search_cache
    monkeypatch.setattr(shared.search_engine, 'consume_last_search_cutoff',
                        lambda: {'capped': False, 'interrupted': flag == 'interrupted', flag: True})
    status, env = _post(client, query='שלום', limit=1)
    assert status == 200 and env['next_cursor'] is None
    assert len(search_cache) == 0


def test_a_capped_result_pages_and_is_cached_with_its_warning(client, monkeypatch, engine_calls):
    import shared.search_engine
    monkeypatch.setattr(shared.search_engine, 'consume_last_search_cutoff',
                        lambda: {'capped': True, 'interrupted': False})
    pages = _walk(client, 1, query='שלום')
    assert len(pages) >= 2
    assert all('results_cut_off' in env['warnings'] for env in pages)
    _, again = _post(client, query='שלום', limit=1)
    assert 'results_cut_off' in again['warnings']


def test_a_repeated_search_is_answered_from_the_cache(client, engine_calls, monkeypatch):
    import web.search_api
    events = []
    monkeypatch.setattr(web.search_api, 'capture_api_event', lambda **kw: events.append(kw))
    _, first = _post(client, query='שלום', limit=2)
    _, second = _post(client, query='שלום', limit=2)
    assert len(engine_calls) == 1
    strip = lambda env: {k: v for k, v in env.items() if k != 'generated_at'}  # noqa: E731
    assert strip(first) == strip(second)
    assert [e['cache_hit'] for e in events] == [False, True]


def test_pages_grow_the_cached_list_geometrically(client, engine_calls):
    pages = _walk(client, 1, query='שלום')
    assert len(pages) >= 3
    # Page 1 builds what it shows; a search for a later page builds at least twice its
    # position, so the pages after it come from the cache.
    assert engine_calls[:3] == [1, 2, 4]
    calls = len(engine_calls)
    assert _uids(_walk(client, 1, query='שלום')) == _uids(pages)
    assert len(engine_calls) == calls       # read again: every page from the cache


@pytest.mark.parametrize('cache', ['on', 'off'])
def test_every_search_a_page_runs_reads_the_genizah_corpus_only(client, world, monkeypatch, cache):  # noqa: F811
    """The website's search passes corpus_scope='genizah', and so does the API, on page 1 and on
    every page a cursor runs. With the engine's default 'all', a My Library index beside the main
    one had its rows built and then dropped from the response: a page came back short, and
    without its next_cursor."""
    if cache == 'off':
        monkeypatch.setenv('SEARCH_API_CACHE_TTL', '0')   # every page runs its own search
    scopes = []
    real = world['eng'].execute_search

    def recorded(*a, **kw):
        scopes.append(kw.get('corpus_scope'))
        return real(*a, **kw)
    monkeypatch.setattr(world['eng'], 'execute_search', recorded)
    pages = _walk(client, 1, query='שלום')
    assert len(pages) >= 3 and len(scopes) >= 2, (len(pages), scopes)
    assert set(scopes) == {'genizah'}


def test_a_first_page_builds_only_its_own_rows(client, engine_calls):
    _post(client, query='שלום', limit=2)
    assert engine_calls == [2]


def test_a_cached_answer_still_counts_against_the_rate_limit(client, monkeypatch, engine_calls):
    monkeypatch.setenv('SEARCH_API_RATE_LIMIT', '2')
    assert _post(client, query='שלום', limit=1)[0] == 200
    assert _post(client, query='שלום', limit=1)[0] == 200
    status, env = _post(client, query='שלום', limit=1)
    assert status == 429 and env['error']['code'] == 'rate_limited'
    assert len(engine_calls) == 1


def test_a_cached_answer_spends_the_daily_budget(client, monkeypatch, engine_calls):
    monkeypatch.setenv('SEARCH_API_DAILY_LIMIT', '2')
    _post(client, query='שלום', limit=1)
    _post(client, query='שלום', limit=1)
    status, env = _post(client, query='שלום', limit=1)
    assert status == 429 and env['error']['code'] == 'daily_limit_reached'


def test_the_depth_limit_is_never_below_a_modes_own_ceiling(client, monkeypatch):
    from web.search_paging import max_depth
    monkeypatch.setenv('SEARCH_API_MAX_DEPTH', '2')
    assert max_depth('exact', 100) == 100 and max_depth('fuzzy', 500) == 500
    monkeypatch.setenv('SEARCH_API_MAX_DEPTH', '5000')
    assert max_depth('exact', 100) == 5000
    monkeypatch.setenv('SEARCH_API_MAX_DEPTH', '9000')
    assert max_depth('catalog', 100) == 5000        # the catalogue search keeps 5,000 rows
    monkeypatch.delenv('SEARCH_API_MAX_DEPTH')
    assert max_depth('exact', 100) == 1000


def test_the_depth_limit(client, monkeypatch):
    import web.search_api
    # The small index has a handful of results: a ceiling of one a request lets a depth of
    # two be reached.
    monkeypatch.setattr(web.search_api, 'MAX_LIMIT', 1)
    monkeypatch.setenv('SEARCH_API_MAX_DEPTH', '2')
    monkeypatch.setenv('SEARCH_API_CACHE_TTL', '0')
    _, whole = _post(client, query='שלום', limit=1)
    assert whole['total'] > 2
    pages = _walk(client, 1, query='שלום')
    assert len(pages) == 2
    assert 'paging_depth_reached' not in pages[0]['warnings']
    assert 'paging_depth_reached' in pages[1]['warnings']


def test_an_unpaged_response_keeps_its_shape(client, monkeypatch):
    """A request without a cursor answers as before, with two keys added: next_cursor and
    request.offset. The rows are the same with the cache on and off."""
    _, cached = _post(client, query='שלום', limit=2)
    monkeypatch.setenv('SEARCH_API_CACHE_TTL', '0')
    _, plain = _post(client, query='שלום', limit=2)
    assert set(plain) == {'schema_version', 'source', 'query', 'mode', 'gap', 'filters', 'count',
                          'total', 'warnings', 'generated_at', 'results', 'request', 'next_cursor'}
    assert plain['results'] == cached['results'] and plain['count'] == 2
    assert plain['request']['offset'] == 0


def test_a_search_with_no_match_has_no_cursor(client):
    status, env = _post(client, query='אאאאאאא')
    assert status == 200 and env['results'] == [] and env['next_cursor'] is None


def test_capabilities_report_the_depth_and_the_cache(client, monkeypatch):
    monkeypatch.setenv('SEARCH_API_MAX_DEPTH', '750')
    monkeypatch.setenv('SEARCH_API_CACHE_TTL', '120')
    limits = client.get('/api/capabilities').json()['limits']
    assert limits['search_max_depth'] == 750
    assert limits['search_cache_ttl_seconds'] == 120


def test_with_the_editions_score_is_not_the_order(client):
    """What docs/SEARCH_API.md's 'Order and score' says: with the editions, results are ordered by
    rank fusion of two indexes and each keeps its own index's score, so score can rise down the
    list. The order is the server's either way; paging keeps it."""
    _, env = _post(client, query='שלום', limit=100)
    scores = [item['score'] for item in env['results']]
    assert any(b > a for a, b in zip(scores, scores[1:])), scores
    _, alone = _post(client, query='דבר', sources='automatic', limit=100)
    assert alone['results'] and alone['request']['sources_effective'] == 'automatic'


# --- Warnings: this request's own, and the run's ----------------------------------------------
# Two requests can be one search (the same key) yet warn differently: where the editions index
# holds no translations, 'editions' and 'editions_translations' both search the editions, and
# only the second says translations_unavailable; where the editions are not served, 'automatic'
# and 'all' both search the automatic transcriptions, and only 'all' says editions_unavailable.
# A cache hit keeps the run's warnings and adds this request's own.

@pytest.fixture
def no_translations(monkeypatch):
    from web import editions_assets
    monkeypatch.setattr(editions_assets, 'translations_ready', lambda: False)


@pytest.mark.parametrize('first,second', [('editions', 'editions_translations'),
                                          ('editions_translations', 'editions')])
def test_a_hit_keeps_this_requests_translations_warning(client, no_translations, engine_calls, first, second):
    def warned(sources):
        return 'translations_unavailable' in _post(client, query='שלום', limit=1, sources=sources)[1]['warnings']
    assert warned(first) == (first == 'editions_translations')
    assert warned(second) == (second == 'editions_translations')
    assert len(engine_calls) == 1                 # the second was a cache hit
    for sources in (first, second):
        pages = _walk(client, 1, query='שלום', sources=sources)
        assert len(pages) >= 2
        assert all(('translations_unavailable' in env['warnings']) == (sources == 'editions_translations')
                   for env in pages), sources


@pytest.mark.parametrize('first,second', [('automatic', 'all'), ('all', 'automatic')])
def test_a_hit_keeps_this_requests_editions_warning(client, monkeypatch, engine_calls, first, second):
    monkeypatch.setenv('EDITIONS_SEARCH_ENABLED', '0')
    for sources in (first, second):
        _, env = _post(client, query='דבר', limit=1, sources=sources)
        assert ('editions_unavailable' in env['warnings']) == (sources == 'all'), (sources, env['warnings'])
    assert len(engine_calls) == 1


def test_a_hit_gives_the_warnings_a_miss_gives_in_the_same_order(client, monkeypatch):
    """The run's cut-off warning comes before this request's own, on a miss and on a hit alike."""
    import shared.search_engine
    monkeypatch.setenv('EDITIONS_SEARCH_ENABLED', '0')
    monkeypatch.setattr(shared.search_engine, 'consume_last_search_cutoff',
                        lambda: {'capped': True, 'interrupted': False})
    monkeypatch.setenv('SEARCH_API_CACHE_TTL', '0')
    _, fresh = _post(client, query='דבר', limit=1, sources='all')
    assert fresh['warnings'] == ['results_cut_off', 'editions_unavailable']
    monkeypatch.delenv('SEARCH_API_CACHE_TTL')
    _post(client, query='דבר', limit=1, sources='automatic')        # fills the cache, unwarned
    _, hit = _post(client, query='דבר', limit=1, sources='all')
    assert hit['warnings'] == fresh['warnings']
    _, automatic = _post(client, query='דבר', limit=1, sources='automatic')
    assert automatic['warnings'] == ['results_cut_off']
