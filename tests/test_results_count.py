# -*- coding: utf-8 -*-
"""The results count, worded once for both apps (shared/results_count.py).

"1 Results" was plural; the count line and the badge after Search within now say one in the
singular, while a cut-off list ("1+") stays plural and carries its "+" on both numbers.
"""
from __future__ import annotations

import pytest

from shared.genizah_translations import TRANSLATIONS
from shared.results_count import (in_shelfmarks_text, number, results_in_text, results_text,
                                  searching_within_text)

EN = str


def HE(key):
    return TRANSLATIONS[key]


def test_a_number_is_shown_with_its_cut_off_sign():
    assert number(1200) == '1200'
    assert number(1200, sep=True) == '1,200'
    assert number(1200, capped=True, sep=True) == '1,200+'


@pytest.mark.parametrize('n,capped,text', [
    (1, False, '1 Result'),
    (1, True, '1+ Results'),
    (0, False, '0 Results'),
    (133, False, '133 Results'),
    (25000, True, '25000+ Results'),
])
def test_the_results_count(n, capped, text):
    assert results_text(n, EN, capped) == text


def test_the_count_line_names_the_shelfmarks_the_results_are_in():
    assert results_in_text(133, 113, EN) == '133 Results, in 113 shelfmarks'
    assert results_in_text(1, 1, EN) == '1 Result, in 1 shelfmark'
    assert results_in_text(3, 1, EN) == '3 Results, in 1 shelfmark'
    assert results_in_text(1, 1, EN, capped=True) == '1+ Results, in 1+ shelfmarks'
    assert results_in_text(0, 0, EN) == '0 Results'                # no shelfmarks, no clause
    assert in_shelfmarks_text(0, EN) == ''


def test_the_count_line_in_hebrew():
    assert results_in_text(133, 113, HE) == '133 תוצאות, ב־113 מספרי מדף'
    assert results_in_text(1, 1, HE) == 'תוצאה אחת, במספר מדף אחד'


def test_the_badge_after_search_within():
    assert searching_within_text(113, EN, sep=True) == 'Searching within 113 shelfmarks'
    assert searching_within_text(1, EN) == 'Searching within 1 shelfmark'
    assert searching_within_text(1, EN, capped=True) == 'Searching within 1+ shelfmarks'
    assert searching_within_text(1, HE) == 'מחפש בתוך מספר מדף אחד'
    assert searching_within_text(2500, HE, sep=True) == 'מחפש בתוך 2,500 מספרי מדף'
