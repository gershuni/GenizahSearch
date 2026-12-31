# -*- coding: utf-8 -*-
"""Manchester's photographs by the ruler in each (shared/manchester_scale.py): their size, and the lengths FGP
measured on them, where its resolution is right, twice the real one, or not known."""
from __future__ import annotations

import csv
import logging

import pytest

from shared import manchester_scale
from shared.fgp_writing import photo_writing
from shared.manchester_scale import photo_dpi, right_lengths
from tests.test_fgp_writing import measured
from tests.test_image_scale import data  # noqa: F401  (the fixture)

RIGHT, DOUBLE, HALF, UNREAD, ABSENT = '41', '42', '43', '44', '45'


@pytest.fixture
def rulers(monkeypatch):
    monkeypatch.setattr(manchester_scale, '_read', lambda: {RIGHT: 612, DOUBLE: 600, HALF: 1500, UNREAD: None})


def _photo(data, number, dpi, **more):  # noqa: F811
    data.photo(number, f'x{number}__L1_S1', library='Manchester', size=(4017, 5350), dpi=dpi, page=(2.0, 3.0), **more)
    measured(data, number)


@pytest.mark.parametrize('number, given, real', [(RIGHT, 600, 612), (DOUBLE, 1200, 600), (HALF, 750, 1500)])
def test_the_ruler_says_how_large_the_photograph_is(data, rulers, number, given, real):  # noqa: F811
    _photo(data, number, given)
    assert data.size(number).width_mm == pytest.approx(25.4 * 4017 / real)


@pytest.mark.parametrize('number', [UNREAD, ABSENT])
def test_no_size_where_no_ruler_was_read(data, rulers, number):  # noqa: F811
    _photo(data, number, 600)
    assert data.size(number) is None


def test_what_fgp_flagged_stays_out(data, rulers):  # noqa: F811
    _photo(data, DOUBLE, 1200, flags=(1, 0))
    assert data.size(DOUBLE) is None


@pytest.mark.parametrize('number, given, times', [(RIGHT, 600, 1), (DOUBLE, 1200, 2), (HALF, 750, .5)])
def test_the_lengths_of_the_writing_go_with_the_resolution(data, rulers, number, given, times):  # noqa: F811
    _photo(data, number, given)
    [page] = photo_writing(number, **data.services())
    assert (page.lines, page.spacing, page.letters, page.width) == (11, pytest.approx(10 * times), 4 * times, 90 * times)


def test_a_page_whose_ruler_was_not_read_says_nothing(data, rulers):  # noqa: F811
    _photo(data, UNREAD, 600)
    assert photo_writing(UNREAD, **data.services()) == []


def test_the_line_pages_are_corrected_and_the_others_left_as_they_are(rulers):
    page = {'lines': 12, 'written_height_cm': 5.0, 'letter_height_mm': 2.0, 'written_width_cm': 4.0,
            'least_margin_cm': None, 'flagged': False, 'Text_Density_per10cm': 60.0}
    assert right_lengths(page, 'C' + DOUBLE, 1200) == {'lines': 12, 'written_height_cm': 10.0, 'letter_height_mm': 4.0,
                                                       'written_width_cm': 8.0, 'least_margin_cm': None, 'flagged': False,
                                                       'Text_Density_per10cm': 30.0}
    assert right_lengths(page, 'C' + UNREAD, 1200) == {**page, 'flagged': True}
    for fgp, given in (('C' + RIGHT, 600), ('C' + ABSENT, 1200), ('', None), (None, 600)):
        assert right_lengths(page, fgp, given) is page


def test_a_missing_file_gives_no_sizes(monkeypatch, tmp_path, caplog):
    monkeypatch.setattr(manchester_scale, '_FILE', tmp_path / 'none.csv')
    manchester_scale._read.cache_clear()
    try:
        with caplog.at_level(logging.ERROR):
            assert photo_dpi('429415') is None
        assert 'could not be read' in caplog.text
    finally:
        manchester_scale._read.cache_clear()


def test_the_file_itself():
    with open(manchester_scale._FILE, encoding='utf-8', newline='') as file:
        rows = [(row['fgp'], row['dpi']) for row in csv.DictReader(file)]
    assert len(dict(rows)) == len(rows) > 8000
    assert all(number.isdigit() and (not dpi or 250 <= int(dpi) <= 2800) for number, dpi in rows)
    assert sum(1 for _number, dpi in rows if not dpi) < .02 * len(rows)
    # Read by eye on the photographs: A 836 (given 1263), Glass 9 (960), L 137 (333), A 563 (988), B 4511 (1026)
    for number, dpi in (('429415', 640), ('443557', 485), ('437699', 646), ('444925', 695), ('424522', 1026)):
        assert photo_dpi(number) == pytest.approx(dpi, rel=.06)
