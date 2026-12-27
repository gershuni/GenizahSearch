# -*- coding: utf-8 -*-
"""Whether two manuscripts may be leaves of one book (shared/same_book.py). What the lab does with it:
tests/test_line_spacing.py."""
from __future__ import annotations

import pytest

from shared.same_book import similar_page, whole_pages


def _page(spacing=8.0, letters=3.0, width=10.0, lines=20, margin=1.0, flagged=False) -> dict:
    return {'lines': lines, 'written_height_cm': (spacing * (lines - 1) + letters) / 10, 'letter_height_mm': letters,
            'written_width_cm': width, 'least_margin_cm': margin, 'flagged': flagged}


def test_a_whole_page_has_paper_round_its_writing_and_another_page_that_agrees():
    assert whole_pages([_page(), _page()]) == [[8.0, 3.0, 100.0, 155.0, 20.0]], 'one for both'
    assert whole_pages([_page(margin=0.5), _page(margin=0.5)]), 'five millimetres are enough'
    assert whole_pages([_page(margin=0.4), _page(margin=0.4)]) == [], 'torn along the writing'
    assert whole_pages([_page(), _page(margin=0.4)]) == [], 'the torn one bears nothing out'
    assert whole_pages([_page()]) == []
    assert whole_pages([_page(), _page(width=12)]) == [], 'the line spacing agrees, the area does not'


@pytest.mark.parametrize('broken', [{'width': None}, {'width': 0}, {'margin': None}, {'lines': 7}, {'flagged': True}])
def test_a_page_not_well_measured_is_none(broken):
    assert whole_pages([_page(**broken)] * 2) == []


def test_a_manuscript_of_many_pages_keeps_those_that_differ():
    many = [_page(width=10 + n * 0.001) for n in range(400)]
    assert len(whole_pages(many)) == 2
    assert len(whole_pages([_page(width=w, lines=n) for w in range(5, 40) for n in range(10, 40)])) == 60


def test_pages_are_similar_only_when_all_five_agree():
    own = whole_pages([_page()] * 2)
    assert similar_page(own, own)
    assert similar_page(own, whole_pages([_page(8.3, 3.2, 10.9, 19)] * 2))
    for other in ({'spacing': 9.0, 'lines': 18}, {'letters': 3.4}, {'width': 11.2}, {'width': 8.9}, {'lines': 23}):
        assert not similar_page(own, whole_pages([_page(**other)] * 2)), other
    assert similar_page(own, whole_pages([_page(12)] * 2 + [_page()] * 2)), 'any page of the manuscript'
    assert not similar_page([], own) and not similar_page(own, [])
