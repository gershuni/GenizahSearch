# -*- coding: utf-8 -*-
"""``MetadataManager.unique_shelfmark_sys_id`` -- the head of ``/browse?shelfmark=``.

The page's canonical address becomes the system number's only when it is certain which
manuscript Browse opens, found without the resolver's pass over every catalogue entry (the head is
written on the server's event loop). Whenever it answers, ``resolve_system_by_shelfmark`` -- what
Browse runs -- gives the same record.
"""
from __future__ import annotations

import pytest

import shared.shelfmark_bridge as bridge
from shared.browse_map_utils import normalize_shelfmark
from shared.metadata_manager import MetadataManager, _ShelfmarkSearchIndex

A, B, C = '990000000000000001', '990000000000000002', '990000000000000003'


@pytest.fixture(autouse=True)
def _no_bridge(monkeypatch):
    monkeypatch.setattr(bridge, 'lookup_cudl', lambda text: None)


def _manager(rows, loaded=True, built=True):
    mm = MetadataManager.__new__(MetadataManager)   # no csv load
    mm.csv_bank = {sys_id: dict(row) for sys_id, row in rows.items()}
    mm.nli_cache = {}
    mm._csv_bank_loaded = loaded
    mm._shelfmark_index = None
    mm._shelfmark_search_index = _ShelfmarkSearchIndex(mm.csv_bank, normalize_shelfmark) if built else None
    return mm


ROWS = {
    A: {'shelfmark': 'T-S 12.123', 'title': ''},
    B: {'shelfmark': 'T-S 12.1234', 'title': ''},
    C: {'shelfmark': 'ENA 2.5', 'title': '', 'call_numbers_raw': ['ENA 2.5', 'ENA NS 2.5']},
}


@pytest.mark.parametrize('typed', ['T-S 12.123', 't-s 12.123', '  T-S  12.123 '])
def test_one_record_is_named_and_the_resolver_agrees(typed):
    mm = _manager(ROWS)
    assert mm.unique_shelfmark_sys_id(typed) == A
    assert mm.resolve_system_by_shelfmark(typed)['sys_id'] == A


@pytest.mark.parametrize('typed', ['T-S 12', 'T-S 12.12', 'Mingana 9', '', '   ', None])
def test_a_prefix_or_an_unknown_shelfmark_names_none(typed):
    assert _manager(ROWS).unique_shelfmark_sys_id(typed) is None


def test_two_records_with_the_shelfmark_name_none():
    mm = _manager(dict(ROWS, **{'990000000000000009': {'shelfmark': 'T-S 12.123'}}))
    assert mm.unique_shelfmark_sys_id('T-S 12.123') is None


def test_another_records_call_number_names_none():
    rows = dict(ROWS, **{'990000000000000009': {'shelfmark': 'Other 1', 'call_numbers_raw': ['Other 1', 'T-S 12.123']}})
    mm = _manager(rows)
    assert mm.unique_shelfmark_sys_id('T-S 12.123') is None
    assert mm.resolve_system_by_shelfmark('T-S 12.123')['sys_id'] is None   # the resolver lists both


def test_the_nli_cache_naming_another_record_names_none():
    mm = _manager(ROWS)
    mm.nli_cache = {'990000000000000009': {'shelfmark': 'T-S 12.123'}}
    assert mm.unique_shelfmark_sys_id('T-S 12.123') is None


def test_a_bridge_entry_for_another_record_names_none(monkeypatch):
    monkeypatch.setattr(bridge, 'lookup_cudl', lambda text: {'sys_id': B})
    assert _manager(ROWS).unique_shelfmark_sys_id('T-S 12.123') is None
    monkeypatch.setattr(bridge, 'lookup_cudl', lambda text: {'sys_id': A})
    assert _manager(ROWS).unique_shelfmark_sys_id('T-S 12.123') == A


def test_a_query_without_a_dot_names_none():
    """The resolver also matches those ignoring dots, which binary searches cannot see."""
    mm = _manager({A: {'shelfmark': 'Mingana 9'}})
    assert mm.unique_shelfmark_sys_id('Mingana 9') is None


def test_a_library_name_in_front_names_none():
    assert _manager(ROWS).unique_shelfmark_sys_id('Cambridge T-S 12.123') is None


def test_before_the_catalogue_is_read_or_the_index_built_nothing_is_named():
    assert _manager(ROWS, loaded=False).unique_shelfmark_sys_id('T-S 12.123') is None
    mm = _manager(ROWS, built=False)
    assert mm.unique_shelfmark_sys_id('T-S 12.123') is None
    assert mm._shelfmark_search_index is None   # and nothing was built


def test_an_nli_entry_the_resolver_still_holds_after_eviction_names_none():
    """Browse's resolver index keeps the NLI-cache shelfmarks it was built from
    (``cached_variants``); the live cache can drop one afterwards (bounded LRU). The resolver then
    still offers both records, so the head must not name one."""
    mm = _manager(ROWS)
    mm.nli_cache = {'990000000000000009': {'shelfmark': 'T-S 12.123'}}
    mm._get_shelfmark_index()          # built while the entry is cached
    mm.nli_cache = {}                  # evicted
    assert len(mm.resolve_system_by_shelfmark('T-S 12.123')['options']) == 2
    assert mm.unique_shelfmark_sys_id('T-S 12.123') is None


def test_whenever_the_head_names_a_record_the_resolver_opens_it():
    """The rule itself, over every case above and the stored spellings of each record."""
    cases = [_manager(ROWS)]
    with_nli = _manager(ROWS)
    with_nli.nli_cache = {'990000000000000009': {'shelfmark': 'T-S 12.123', 'shelfmark_alt': 'ENA 2.5'}}
    with_nli._get_shelfmark_index()
    with_nli.nli_cache = {}
    cases.append(with_nli)
    for mm in cases:
        for row in ROWS.values():
            for typed in [row['shelfmark'], *row.get('call_numbers_raw', [])]:
                named = mm.unique_shelfmark_sys_id(typed)
                if named is not None:
                    assert mm.resolve_system_by_shelfmark(typed)['sys_id'] == named, typed


def test_a_resolver_index_from_a_partly_read_catalogue_names_none():
    """The resolver index is reused while it is not empty (``_get_shelfmark_index``), and the load's
    end resets it; a build that began on a partly read catalogue and was stored after that reset
    would be kept. Without a record the head and Browse would disagree: the search index, built
    from the whole catalogue, names A, while the kept resolver index has no A."""
    mm = _manager({B: ROWS[B]}, loaded=False)
    mm._get_shelfmark_index()                        # built while the catalogue is being read
    mm.csv_bank[A] = dict(ROWS[A])                   # the rest of the catalogue is read ...
    mm._csv_bank_loaded = True                       # ... but the index was stored after the reset
    mm._shelfmark_search_index = _ShelfmarkSearchIndex(mm.csv_bank, normalize_shelfmark)
    assert mm.resolve_system_by_shelfmark('T-S 12.123')['sys_id'] is None   # Browse cannot open A
    assert mm.unique_shelfmark_sys_id('T-S 12.123') is None


def test_the_resolver_index_is_built_while_the_catalogue_is_being_read(monkeypatch):
    """The first seconds after the program starts: rows are added on the loading thread as the index is
    built from them. It raised "dictionary changed size during iteration", out of the reader's Go to."""
    mm = _manager(ROWS, loaded=False)
    seen = []

    def one_more_row(shelf):
        seen.append(shelf)
        mm.csv_bank[f'99{len(seen):016d}'] = {'shelfmark': f'Other {len(seen)}'}
        return normalize_shelfmark(shelf)
    monkeypatch.setattr('shared.metadata_manager.normalize_shelfmark', one_more_row)
    index = mm._get_shelfmark_index()
    assert {sys_id for sys_id, *_rest in index} == set(ROWS) and mm._shelfmark_index is index


def test_an_index_the_load_ended_during_is_used_once_and_not_kept(monkeypatch):
    mm = _manager({B: ROWS[B]}, loaded=False)

    def the_load_ends(shelf):
        mm.csv_bank[A], mm._csv_bank_loaded, mm._shelfmark_index = dict(ROWS[A]), True, None
        return normalize_shelfmark(shelf)
    monkeypatch.setattr('shared.metadata_manager.normalize_shelfmark', the_load_ends)
    assert {sys_id for sys_id, *_rest in mm._get_shelfmark_index()} == {B}
    monkeypatch.undo()
    monkeypatch.setattr(bridge, 'lookup_cudl', lambda text: None)
    assert mm.resolve_system_by_shelfmark('T-S 12.123')['sys_id'] == A


def test_a_resolver_index_of_the_whole_catalogue_is_used():
    mm = _manager(ROWS)
    mm._get_shelfmark_index()
    assert mm.unique_shelfmark_sys_id('T-S 12.123') == A == mm.resolve_system_by_shelfmark('T-S 12.123')['sys_id']
    # The catalogue changes under it (another load, a row more): no answer until it is rebuilt
    mm.csv_bank['990000000000000077'] = {'shelfmark': 'Other 7.7'}
    mm._shelfmark_search_index = _ShelfmarkSearchIndex(mm.csv_bank, normalize_shelfmark)
    assert mm.unique_shelfmark_sys_id('T-S 12.123') is None
    mm._shelfmark_index = None
    mm._get_shelfmark_index()
    assert mm.unique_shelfmark_sys_id('T-S 12.123') == A
