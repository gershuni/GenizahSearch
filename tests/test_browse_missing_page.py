# -*- coding: utf-8 -*-
"""Browse by a page number the browse map does not hold.

``SearchEngine.get_browse_page`` with ``p_num`` (first loads, deep links, Go to page, and
Previous / Next when the caller has no ``absolute_index``) anchored a missing page on the page
below it and then stepped from there: with pages 1, 2, 4, 5, Previous from 3 skipped page 2 and
went to 1, and Next from 0 skipped page 1 and went to 2. A missing page now sits between its
neighbours: Previous goes to the nearest lower page, Next to the nearest higher, and the page
itself (``next_prev=0``) still lands on the nearest lower one -- the page below, as before; the
first page before the first, the last after the last. Both apps show the page number of the page
they got, so the substitution is visible.
"""
from __future__ import annotations

from types import SimpleNamespace

import pytest

from shared.search_engine import SearchEngine


def _engine(pages_by_sid, order=None):
    order = order or list(pages_by_sid)

    def adjacent(sid, direction):
        i = order.index(sid) + direction
        return order[i] if 0 <= i < len(order) else None

    return SimpleNamespace(
        _load_browse_map=lambda: pages_by_sid,
        get_full_text_by_id=lambda uid: f"text of {uid}",
        get_adjacent_sys_id_by_file_order=adjacent,
        _get_metadata_only_browse_page=lambda *a, **k: {"metadata_only": True},
    )


def _pages(sid, nums):
    return [{"uid": f"{sid}_{n}", "p_num": n, "full_header": f"{sid}_P{n}"} for n in nums]


def _p(engine, sid="S", **kw):
    page = SearchEngine.get_browse_page(engine, sid, **kw)
    return None if page is None else (page["sys_id"], page["p_num"])


GAP = {"S": _pages("S", [1, 2, 4, 5])}


@pytest.mark.parametrize("next_prev, expected", [
    (0, ("S", 2)),     # the page below, as before
    (-1, ("S", 2)),    # was 1: page 2 was skipped
    (1, ("S", 4)),
    (-2, ("S", 1)),
    (2, ("S", 5)),
    (3, None),
    (-3, None),
])
def test_a_missing_page_sits_between_its_neighbours(next_prev, expected):
    assert _p(_engine(GAP), p_num=3, next_prev=next_prev) == expected


@pytest.mark.parametrize("next_prev, expected", [
    (0, ("S", 1)),
    (1, ("S", 1)),     # was 2: page 1 was skipped
    (2, ("S", 2)),
    (-1, None),
])
def test_before_the_first_page(next_prev, expected):
    assert _p(_engine(GAP), p_num=0, next_prev=next_prev) == expected


@pytest.mark.parametrize("next_prev, expected", [
    (0, ("S", 5)),
    (-1, ("S", 5)),    # was 4: page 5 was skipped
    (-2, ("S", 4)),
    (1, None),
])
def test_after_the_last_page(next_prev, expected):
    assert _p(_engine(GAP), p_num=9, next_prev=next_prev) == expected


def test_crossing_to_the_next_or_previous_manuscript_from_beyond_the_ends():
    eng = _engine({"A": _pages("A", [1, 2]), "S": _pages("S", [2, 3]), "B": _pages("B", [1, 2])},
                  order=["A", "S", "B"])
    assert _p(eng, p_num=1, next_prev=-1, allow_cross=True) == ("A", 2)
    assert _p(eng, p_num=1, next_prev=1, allow_cross=True) == ("S", 2)
    assert _p(eng, p_num=7, next_prev=1, allow_cross=True) == ("B", 1)
    assert _p(eng, p_num=7, next_prev=-1, allow_cross=True) == ("S", 3)


@pytest.mark.parametrize("next_prev, expected", [(0, 4), (-1, 2), (1, 5)])
def test_a_page_that_is_there_is_unchanged(next_prev, expected):
    assert _p(_engine(GAP), p_num=4, next_prev=next_prev) == ("S", expected)


def test_absolute_index_wins_over_the_page_number():
    assert _p(_engine(GAP), p_num=3, absolute_index=3, next_prev=-1) == ("S", 4)


def test_the_page_number_wins_where_the_index_now_holds_another_page():
    """Pages can come and go under an index a caller kept (shared/new_pages.py)."""
    assert _p(_engine(GAP), p_num=4, absolute_index=1) == ("S", 4)
    assert _p(_engine(GAP), p_num=4, absolute_index=1, next_prev=1) == ("S", 5)
    assert _p(_engine(GAP), p_num=4, absolute_index=2, next_prev=-1) == ("S", 2)


@pytest.mark.parametrize("p_num", [None, "x"])
def test_no_or_an_unreadable_page_number_starts_at_the_first_page(p_num):
    assert _p(_engine(GAP), p_num=p_num) == ("S", 1)
    assert _p(_engine(GAP), p_num=p_num, next_prev=1) == ("S", 2)


def test_an_empty_map_or_manuscript_falls_back_to_the_metadata_page():
    assert SearchEngine.get_browse_page(_engine({}), "S", p_num=3) == {"metadata_only": True}
    assert SearchEngine.get_browse_page(_engine({"S": []}), "S", p_num=3) == {"metadata_only": True}


def test_the_return_shape_is_kept():
    page = SearchEngine.get_browse_page(_engine(GAP), "S", p_num=3, next_prev=-1)
    assert page == {
        "uid": "S_2", "p_num": 2, "full_header": "S_P2", "text": "text of S_2",
        "total_pages": 4, "current_idx": 2, "internal_index": 1, "sys_id": "S", "volume_ie": None,
        "places": [(1, None), (2, None), (4, None), (5, None)],
    }


def test_a_page_knows_its_place_where_the_numbers_have_gaps():
    """Page 5 of 1, 2, 4, 5 is the fourth of four pages: a list of the pages has four rows, and a box that takes
    a number goes up to five."""
    from shared.browse_map_utils import last_number
    from web.services import BrowsePage
    found = SearchEngine.get_browse_page(_engine(GAP), "S", p_num=5)
    assert (found["current_idx"], found["total_pages"], last_number(found)) == (4, 4, 5)
    assert found["places"] == [(1, None), (2, None), (4, None), (5, None)]
    whole = SearchEngine.get_browse_page(_engine({"S": _pages("S", [1, 2, 3])}), "S", p_num=3)
    assert whole["places"] is None and last_number(whole) == 3 and last_number({"total_pages": 0}) == 0
    shown = [BrowsePage(uid="", text="", full_header="", sys_id="S", **{k: page[k] for k in (
        "p_num", "total_pages", "current_idx", "places")}) for page in (found, whole)]
    assert [(page.place, page.last_number) for page in shown] == [(4, 5), (3, 3)]
