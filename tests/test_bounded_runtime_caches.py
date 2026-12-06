# -*- coding: utf-8 -*-
"""The two process-wide caches a /browse visit fills are bounded and reported.

``web/pages/browse_state.py::_crossref_cache`` was a plain dict, one entry per
manuscript browsed, never evicted. ``web/components/joins_panel.py::_joins_cache``
checked its TTL only on read, so an expired entry stayed for good. A crawler
walking the sitemap's ~255,000 /browse URLs grew both until the next restart.
"""
from __future__ import annotations

import inspect
import time

import pytest

import web.api as api
import web.components.joins_panel as joins_panel
import web.pages.browse_enrichment as browse_enrichment
import web.pages.browse_state as browse_state


# ---------------------------------------------------------------------------
# The crossref cache
# ---------------------------------------------------------------------------

def test_the_crossref_cache_is_a_bounded_lru_ttl_cache():
    cache = browse_state._crossref_cache
    assert isinstance(cache, api._TTLMemoryCache)
    stats = cache.stats()
    assert 0 < stats['max_entries'] <= 20000
    assert 0 < stats['max_bytes'] <= 64 * 1024 * 1024
    assert 0 < stats['ttl_seconds']


def test_a_crawl_cannot_grow_the_crossref_cache_past_its_bound():
    cache = api._TTLMemoryCache('t', ttl_seconds=browse_state.CROSSREF_CACHE_TTL_S,
                                max_entries=50, max_bytes=browse_state.CROSSREF_CACHE_MAX_BYTES)
    for n in range(1000):
        cache.set(f'99{n}', {'title': 'x' * 40, 'folios': n})
    assert cache.stats()['entries'] == 50
    assert cache.get('99999') is not None, 'the newest entry was evicted'
    assert cache.get('990') is None, 'the oldest entry was kept'


def test_an_empty_crossref_answer_is_still_a_hit():
    """A manuscript with no crossref answers {}: cached, so it is not read again."""
    cache = api._TTLMemoryCache('t', ttl_seconds=60, max_entries=10, max_bytes=10_000)
    cache.set('99001', {})
    assert cache.get('99001') == {}


def test_the_browse_page_uses_the_cache_through_get_and_set():
    src = inspect.getsource(browse_enrichment)
    assert '_crossref_cache.get(' in src and '_crossref_cache.set(' in src
    assert '_crossref_cache[' not in src and 'in _crossref_cache' not in src


def test_the_crossref_cache_is_in_memstat():
    stats = api.get_runtime_cache_stats()
    assert 'browse_crossref' in stats and 'entries' in stats['browse_crossref']


# ---------------------------------------------------------------------------
# The joins cache
# ---------------------------------------------------------------------------

@pytest.fixture
def clean_joins_cache():
    with joins_panel._joins_cache_lock:
        saved = dict(joins_panel._joins_cache)
        joins_panel._joins_cache.clear()
    yield joins_panel._joins_cache
    with joins_panel._joins_cache_lock:
        joins_panel._joins_cache.clear()
        joins_panel._joins_cache.update(saved)


def test_a_write_drops_the_expired_entries(clean_joins_cache):
    stale = time.time() - joins_panel._CACHE_TTL - 1
    clean_joins_cache['doc:1:pgp:None'] = (stale, {'old': 1})
    clean_joins_cache['doc:2:pgp:None'] = (time.time(), {'fresh': 2})
    joins_panel._cache_put('doc:3:pgp:None', {'new': 3})
    assert set(clean_joins_cache) == {'doc:2:pgp:None', 'doc:3:pgp:None'}


def test_past_the_cap_the_oldest_go_first(clean_joins_cache, monkeypatch):
    monkeypatch.setattr(joins_panel, '_CACHE_MAX_ENTRIES', 3)
    for n in range(6):
        joins_panel._cache_put(f'shelf:T-S {n}:pgp:None', {'n': n})
    assert list(clean_joins_cache) == [f'shelf:T-S {n}:pgp:None' for n in (3, 4, 5)]


def test_a_rewritten_key_becomes_the_newest(clean_joins_cache, monkeypatch):
    monkeypatch.setattr(joins_panel, '_CACHE_MAX_ENTRIES', 2)
    joins_panel._cache_put('a', {'v': 1})
    joins_panel._cache_put('b', {'v': 2})
    joins_panel._cache_put('a', {'v': 3})
    joins_panel._cache_put('c', {'v': 4})
    assert list(clean_joins_cache) == ['a', 'c']
    assert joins_panel._cache_get_fresh('a') == {'v': 3}


def test_the_entry_just_written_survives_even_a_zero_ttl(clean_joins_cache, monkeypatch):
    """A caller waiting on the in-flight lookup reads the leader's entry right after it
    is written; eviction never takes that one."""
    monkeypatch.setattr(joins_panel, '_CACHE_TTL', 0)
    joins_panel._cache_put('doc:9:pgp:None', {'v': 9})
    assert 'doc:9:pgp:None' in clean_joins_cache


def test_every_write_in_the_module_goes_through_cache_put():
    src = inspect.getsource(joins_panel)
    body = src.replace(inspect.getsource(joins_panel._cache_put), '')
    assert '_joins_cache[cache_key] =' not in body


def test_the_joins_cache_is_in_memstat(clean_joins_cache):
    joins_panel._cache_put('doc:1:pgp:None', {})
    stats = api.get_runtime_cache_stats()['joins_panel']
    assert stats['entries'] == 1
    assert stats['max_entries'] == joins_panel._CACHE_MAX_ENTRIES
    assert stats['ttl_seconds'] == joins_panel._CACHE_TTL
