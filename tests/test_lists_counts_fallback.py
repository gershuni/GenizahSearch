# -*- coding: utf-8 -*-
"""Behavioral tests for _resolve_list_item_count.

The sidebar's counts are read with the page, in one worker call
(web/lists_reads.py::read_snapshot), and the resolver only looks them up:

- counts=None  -> None: the counts could not be read, the badge is left out, and
                  nothing is read here (this used to fall back to one Supabase read
                  per list, on the event loop)
- counts={}    -> 0 (a valid batched result: the user has no items)
- counts={5:3} -> 3

The recent list's count is put into the dict by read_snapshot
(tests/test_recently_viewed_bugs.py, W3).
"""

from web.components.project_tree import _resolve_list_item_count


def test_counts_none_shows_no_count_and_reads_nothing():
    """counts=None means 'not known': no badge, and no per-list fallback read
    (the resolver is not even handed a manager it could read through)."""
    assert _resolve_list_item_count("5", None) is None


def test_counts_empty_dict_returns_zero():
    """counts={} is a VALID batched result (user has no items)."""
    assert _resolve_list_item_count("5", {}) == 0


def test_counts_populated_returns_value():
    """counts={5: 3} returns 3 for list_id '5'."""
    assert _resolve_list_item_count("5", {5: 3}) == 3
    assert _resolve_list_item_count("not-a-number", {5: 3}) == 0
