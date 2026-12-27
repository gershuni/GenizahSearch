# -*- coding: utf-8 -*-
"""What FGP measured of a page's writing (shared/fgp_writing.py), on small databases of the sidecars' own shape."""
from __future__ import annotations

import pytest

from shared.fgp_writing import Writing, page_writing, photo_writing
from tests.test_image_scale import SYS, data  # noqa: F401  (the fixture)

MEASURED = {'Num_Lines': 11, 'Avg_Line_Height_Text_mm': 4.0, 'Written_Width_cm': 9.0, 'Written_Height_cm': 10.4}


def measured(data, number, **more):  # noqa: F811
    """The row of the photograph, with FGP's figures of its writing."""
    have = {r[1] for r in data.fjms.execute('PRAGMA table_info(computed_measurements)')}
    for name in (*MEASURED, 'Flag_Negative_Margin', 'Flag_BifolioLoc_Error', 'Component_Num', 'Bifolio_Side'):
        if name not in have:
            data.fjms.execute(f'ALTER TABLE computed_measurements ADD COLUMN {name}')
    values = {**MEASURED, **more}
    data.fjms.execute(f"UPDATE computed_measurements SET {', '.join(f'{k} = ?' for k in values)} WHERE FGP = ? AND Num_Lines IS NULL",
                      (*values.values(), f'C{number}'))


def test_a_page_in_millimetres(data):  # noqa: F811
    data.photo('4', 'x__L1')
    measured(data, '4')
    assert photo_writing('4', **data.services()) == [Writing(11, pytest.approx(10.0), 4.0, 90.0, 104.0)]
    assert page_writing(SYS, 1, 1, **data.services()) == photo_writing('4', **data.services())
    assert page_writing(SYS, 1, 1, volume_suffix=2, **data.services()) == []
    assert page_writing('', 1, 1, **data.services()) == []


def test_two_pages_on_a_photograph_the_right_one_first(data):  # noqa: F811
    data.photo('4', 'x__L1')
    measured(data, '4', Bifolio_Side='Left', Num_Lines=12)
    data.fjms.execute("INSERT INTO computed_measurements (FGP, DisplayDPI, Page_Width_cm, Page_Height_cm, Flag_DPI_High, Flag_DPI_Low) "
                      "VALUES ('C4', 600, 10, 15, 0, 0)")
    measured(data, '4', Bifolio_Side='Right', Num_Lines=13)
    assert [w.lines for w in photo_writing('4', **data.services())] == [13, 12]


@pytest.mark.parametrize('dpi', [450, 453, 604])
def test_aius_lengths_are_as_fgp_has_them(data, dpi):  # noqa: F811
    """450 is the resolution of the copy they were measured on: right there, and wrong only for the whole photograph."""
    data.photo('4', 'x__L1', library='AIU', size=(5428, 7230), dpi=dpi)
    measured(data, '4')
    assert photo_writing('4', **data.services()) == [Writing(11, pytest.approx(10.0), 4.0, 90.0, 104.0)]


@pytest.mark.parametrize('more', [{'Flag_Negative_Margin': 1}, {'Flag_BifolioLoc_Error': 1}, {'Num_Lines': 0},
                                  {'Avg_Line_Height_Text_mm': None}, {'Written_Width_cm': -1.0}])
def test_nothing_from_a_flagged_or_broken_measurement(data, more):  # noqa: F811
    data.photo('4', 'x__L1')
    measured(data, '4', **more)
    assert photo_writing('4', **data.services()) == []


def test_nothing_where_the_resolution_is_not_to_be_relied_on(data):  # noqa: F811
    data.photo('4', 'x__L1', library='BL')
    measured(data, '4')
    assert photo_writing('4', **data.services()) == []


def test_one_line_has_no_spacing(data):  # noqa: F811
    data.photo('4', 'x__L1')
    measured(data, '4', Num_Lines=1)
    assert photo_writing('4', **data.services())[0].spacing is None
