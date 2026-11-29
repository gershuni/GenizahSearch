# -*- coding: utf-8 -*-
"""What `search_mode="shelfmark"` matches is said where a client reads it, and is true.

An AI agent's trial of the public API (2026-11-29) took every result of a Shelfmark search
for the manuscript asked for, and mixed eleven fragments: `T-S NS J22` returns T-S NS J22 and
T-S NS J220 to J229, and the OpenAPI text called the mode only a "call number lookup". The API
reference (docs/SEARCH_API.md), the OpenAPI text (web/search_api.py) and the MCP tool's modes
(web/mcp_server.py) now say that it is broad and in shelfmark order, and that
/manuscript?shelfmark= is the exact lookup. The examples they give are checked here on the
real libraries.csv, so the documentation cannot drift from what the search does.
"""
from __future__ import annotations

from pathlib import Path

import pytest

import web.mcp_server as mcp_server
from shared.search_engine import natural_sort_key
from tests.shelfmark_corpus import MIN_ROWS, load_real_manager
from web.search_api import SearchRequest

SEARCH_API_MD = (Path(__file__).resolve().parent.parent / 'docs' / 'SEARCH_API.md').read_text(encoding='utf-8')
J22 = ['T-S NS J22'] + [f'T-S NS J22{digit}' for digit in range(10)]


def _search_mode_row() -> str:
    return next(line for line in SEARCH_API_MD.splitlines() if line.startswith('| `search_mode` |'))


def test_the_api_reference_says_what_the_mode_matches():
    assert '### Shelfmark search: what it matches' in SEARCH_API_MD
    section = SEARCH_API_MD.split('### Shelfmark search: what it matches', 1)[1].split('\n### ', 1)[0]
    for said in ('not an exact one', 'begins with it', 'T-S NS J220 to T-S NS J229',
                 'shelfmark order, which is not a ranking', 'GET /manuscript?shelfmark=<shelfmark>'):
        assert said in section, said
    row = _search_mode_row()
    assert '"Shelfmark search: what it matches"' in row and '/manuscript?shelfmark=' in row


def test_the_openapi_text_says_what_the_mode_matches():
    description = SearchRequest.model_fields['search_mode'].description
    assert 'call number lookup' not in description
    for said in ('not an exact one', "'T-S NS J22' also returns T-S NS J220 to J229",
                 'in shelfmark order, not ranked', 'GET /manuscript?shelfmark= is the exact lookup'):
        assert said in description, said


def test_the_mcp_tool_says_what_the_mode_matches():
    for said in ('shelfmark = a call number', 'T-S NS J22 also returns T-S NS J220 to J229',
                 "compare each result's shelfmark"):
        assert said in mcp_server.SEARCH_MODES, said


# --- the examples, on the real catalogue --------------------------------------------------

@pytest.fixture(scope='module')
def manager(tmp_path_factory):
    mm = load_real_manager(tmp_path_factory.mktemp('catalogue'))
    if len(mm.csv_bank) < MIN_ROWS:
        pytest.skip(f'libraries.csv has {len(mm.csv_bank)} rows: not the real catalogue')
    return mm


def _found(manager, query) -> list:
    shelfmarks = (manager.csv_bank[sys_id]['shelfmark'] for sys_id in manager.search_by_meta(query, 'shelfmark'))
    return sorted(shelfmarks, key=natural_sort_key)   # the order the search returns its rows in


def test_the_documented_eleven_for_t_s_ns_j22(manager):
    assert _found(manager, 'T-S NS J22') == J22   # the shelfmark asked for first, then its longer neighbours


def test_a_shelfmark_read_loosely(manager):
    for query in ('ts12.123', 'T-S 12 123'):
        assert 'T-S 12.123' in _found(manager, query), query


def test_a_shelfmark_that_begins_with_the_query_or_holds_its_parts_in_order(manager):
    found = set(_found(manager, 'T-S 12.12'))
    assert {f'T-S 12.12{digit}' for digit in range(10)} <= found
    assert {'T-S Ar.12.12', 'T-S AS 12.12'} <= found


def test_any_part_may_begin_a_longer_one_but_a_number_before_the_last_is_whole(manager):
    # Codex review of PR #178: a part before the last may be a prefix too, not the last only.
    assert 'T-S AS 12.123' in _found(manager, 'T-S A 12.12')
    found = _found(manager, 'T-S 1.12')
    assert 'T-S 10H3.12' in found and 'T-S 12.12' not in found


def test_the_documented_rule_names_the_examples_checked_here():
    section = SEARCH_API_MD.split('### Shelfmark search: what it matches', 1)[1].split('\n### ', 1)[0]
    section = ' '.join(section.split())
    for said in ('each part may be the start of a longer one',
                 '`T-S A 12.12` finds `T-S AS 12.123`', '`T-S 1.12` finds `T-S 10H3.12`, but not `T-S 12.12`'):
        assert said in section, said
    assert "'T-S A 12.12' finds T-S AS 12.123" in SearchRequest.model_fields['search_mode'].description
    assert 'T-S A 12.12 finds T-S AS 12.123' in mcp_server.SEARCH_MODES


# Codex review of PR #178: two readings the rules above do not describe, tried when they find nothing.
FALLBACKS = {'MS-MOSSERI-III-00027-O': 'Ms. III 27O',                               # a CUDL classmark
             'Cambridge University Library, Ms. T-S K 08.026': 'T-S K8.26'}        # a catalogue's form


def test_the_fallback_readings_are_documented():
    section = SEARCH_API_MD.split('### Shelfmark search: what it matches', 1)[1].split('\n### ', 1)[0]
    section = ' '.join(section.split())
    for query, shelfmark in FALLBACKS.items():
        assert f'`{query}` finds' in section and f'`{shelfmark}`' in section, query
    assert 'need not fit the rules above' in section
    assert 'Cambridge Digital Library classmark' in SearchRequest.model_fields['search_mode'].description
    assert 'Cambridge Digital Library classmark' in mcp_server.SEARCH_MODES


def test_matches_through_the_nli_cache_are_documented():
    # Codex review of PR #178: the rules also run on the NLI cache's shelfmark of a record
    # (MetadataManager.search_by_meta; tests/test_shelfmark_search_path.py covers the matching).
    section = ' '.join(SEARCH_API_MD.split('### Shelfmark search: what it matches', 1)[1].split('\n### ', 1)[0].split())
    assert "the server's cache of NLI catalogue records" in section
    assert "shows the catalogue's shelfmark, which need not fit the rules" in section
    assert "cached NLI record" in SearchRequest.model_fields['search_mode'].description
    assert "cached NLI record" in mcp_server.SEARCH_MODES


def test_the_documented_fallback_examples_hold(manager):
    from shared.metadata_manager import _shelfmark_forms, _shelfmark_matches, _shelfmark_query
    for query, shelfmark in FALLBACKS.items():
        assert _found(manager, query) == [shelfmark], query
        # ... and the rules alone would not have found it: it is the fallback's answer.
        assert not _shelfmark_matches(_shelfmark_forms(shelfmark, manager._normalize_shelfmark),
                                      _shelfmark_query(query, manager._normalize_shelfmark)), query
