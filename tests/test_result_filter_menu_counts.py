# -*- coding: utf-8 -*-
"""Counts in the result filters' menus (the owner, 2026-11-29): the Prints, PGP, Scholarly
transcriptions and "Matched in" filters each show, beside every option but "All", how many
results it would leave -- as the Domains and library filters already do beside their own
options (web/pages/search.py::_open_domain_filter_dialog / _compute_library_facets). The base
is the same one those use: the whole result list (search_state.results), never the list
another active result filter has already narrowed, so a menu's counts answer "if this were the
only filter chosen" -- what the count line goes on to say once it is, with nothing else active.

This file covers the pure counting helpers (web/pages/search_state.py) directly; the menu
wiring itself (the ui.item_section built per option, refreshed on enrichment/results/another
filter change) is exercised live, through the real /search page, in
tests/test_scholarly_transcription_filter.py (Scholarly + PGP, reusing its enrichment fixtures)
and tests/test_web_matched_in_filter.py (Matched in, which needs no enrichment at all); this
file adds the Prints menu's own live proof, with its own FJMS sidecar stand-in.
"""
from __future__ import annotations

import asyncio
import os

os.environ.setdefault('GENIZAH_STORAGE_SECRET', 'result-filter-counts-test-secret-0123456789ab')


# --- the pure counting helpers (web/pages/search_state.py) -----------------------------------

def test_printed_counts_empty_without_results():
    from web.pages.search_state import SearchUIState, printed_filter_counts
    assert printed_filter_counts(SearchUIState()) == {}


def test_printed_counts_off_until_the_enrichment_has_checked_every_row():
    """Before state.printed_checked, nothing is shown -- never a false "0 printed" read off
    an empty printed_ids that simply has not been filled in yet."""
    from web.pages.search_state import SearchUIState, printed_filter_counts
    state = SearchUIState()
    state.results = [{'display': {'id': 'a'}}, {'display': {'id': 'b'}}]
    state.printed_ids = {'a'}
    assert printed_filter_counts(state) == {}
    state.printed_checked = True
    assert printed_filter_counts(state) == {'only_printed': 1, 'hide_printed': 1}


def test_pgp_counts_mirror_printed_counts():
    from web.pages.search_state import SearchUIState, pgp_filter_counts
    state = SearchUIState()
    state.results = [{'display': {'id': 'a'}}, {'display': {'id': 'b'}}, {'display': {'id': 'c'}}]
    state.transcription_sys_ids = {'a', 'c'}
    assert pgp_filter_counts(state) == {}
    state.pgp_checked = True
    assert pgp_filter_counts(state) == {'only_pgp': 2, 'hide_pgp': 1}


def test_scholarly_counts_key_on_uid_not_sys_id():
    from web.pages.search_state import SearchUIState, scholarly_filter_counts
    state = SearchUIState()
    state.results = [{'uid': 'u1'}, {'uid': 'u2'}, {'uid': 'u3'}]
    state.scholarly_page_uids = {'u1'}
    assert scholarly_filter_counts(state) == {}
    state.scholarly_checked = True
    assert scholarly_filter_counts(state) == {'only_scholarly': 1, 'hide_scholarly': 2}


def test_matched_in_counts_need_no_checked_flag():
    """Unlike the other three, "Matched in" reads data already on every row (sources/members):
    its counts are never gated on an enrichment flag."""
    from web.pages.search_state import SearchUIState, matched_in_filter_counts
    state = SearchUIState()
    state.results = [
        {'sources': ['automatic'], 'members': []},
        {'sources': ['pgp_translation'], 'members': []},
        {'sources': ['automatic', 'pgp_edition'], 'members': []},
    ]
    assert matched_in_filter_counts(state) == {'automatic': 2, 'scholarly': 1, 'translation': 1}


def test_matched_in_counts_empty_for_a_search_without_editions():
    from web.pages.search_state import SearchUIState, matched_in_filter_counts
    state = SearchUIState()
    state.results = [{'display': {'id': '1'}}]   # no 'members': today's search, not grouped
    assert matched_in_filter_counts(state) == {}


# --- the Prints menu, live (Scholarly + PGP are covered in test_scholarly_transcription_filter,
# Matched in needs no enrichment and is covered in test_web_matched_in_filter) -----------------

from tests.test_scholarly_transcription_filter import ED, NONE, TRANS, _answer_with_rows  # noqa: E402
from tests.test_web_variant_settings_per_visitor import (  # noqa: E402,F401  (server is a fixture)
    _element, run, server, submit, wait_for_payloads,
)

WORD = 'שלום'


def _menu_item_texts(button):
    """{bare_label: shown_text} for every item in *button*'s menu."""
    from nicegui import ui
    texts = {}
    for item in button.descendants():
        if isinstance(item, ui.menu_item):
            for c in item.descendants():
                text = getattr(c, 'text', None)
                if text is not None:
                    texts[str(text).split(' (')[0]] = str(text)
    return texts


def test_the_prints_menu_shows_its_count(server, monkeypatch):  # noqa: F811
    """Every option but All shows how many results it would leave (owner, 2026-11-29): one of
    the three rows (ED) is printed. collect_fjms_enrichment (web/pages/search.py) reads the
    singleton FjmsService through get_fjms_service(), re-imported fresh on every call, so
    patching its bound methods reaches it without a real sidecar -- every method this page's
    build also touches (e.g. measurement_filter_support) stays the real implementation."""
    import shared.fjms_service as fjms_service
    from nicegui import ui
    real_service = fjms_service.get_fjms_service()
    monkeypatch.setattr(real_service, 'is_available', lambda: True)
    monkeypatch.setattr(real_service, 'get_domains_for_sys_ids', lambda sys_ids: {})
    monkeypatch.setattr(real_service, 'get_catalog_source_counts', lambda sys_ids: {})
    monkeypatch.setattr(real_service, 'get_printed_sys_ids', lambda sys_ids: {s for s in sys_ids if s == ED})
    monkeypatch.setattr(real_service, 'get_measurement_summaries_batch', lambda sys_ids: {})
    _answer_with_rows(server, monkeypatch, scholarly_uids=set(),
                      rows=[{'uid': 'r1', 'raw_header': '', 'full_text': 'נוסח', 'snippet': '*שלום*',
                             'display': {'id': ED, 'img': '1', 'source': 'V0.8'}},
                            {'uid': 'r2', 'raw_header': '', 'full_text': 'נוסח', 'snippet': '*שלום*',
                             'display': {'id': NONE, 'img': '1', 'source': 'V0.8'}},
                            {'uid': 'r3', 'raw_header': '', 'full_text': 'נוסח', 'snippet': '*שלום*',
                             'display': {'id': TRANS, 'img': '1', 'source': 'V0.8'}}])
    seen = {}

    async def driver(a):
        await a.open('/search')
        submit(a, WORD)
        await wait_for_payloads(server.queue, 1)
        await asyncio.sleep(0.5)
        btn = _element(a, ui.button,
                       lambda e: str(e.text) in ('Prints', 'Only printed', 'Without prints'))
        with a._client:
            seen['items'] = _menu_item_texts(btn)

    run(driver, count=1)
    assert seen['items'] == {
        'All': 'All',
        'Only printed': 'Only printed (1)',
        'Without prints': 'Without prints (2)',
    }, seen['items']
