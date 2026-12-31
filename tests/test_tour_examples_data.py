# -*- coding: utf-8 -*-
"""The examples of What's New show what its texts say of them, by the data of a release: the words' places and the
photographs' sizes change with it."""
from __future__ import annotations

import re

import pytest

from shared import gap_tool, image_scale
from desktop.tour_examples import MANUSCRIPT
from shared.whats_new_stops import _GAP, _READING, _TORN
from shared.word_positions_service import WordPositionsService, default_sidecar_path
from web.puzzle_add_link import EXAMPLE


@pytest.fixture(scope='module')
def places():
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv('WORD_POSITIONS_ENABLED', '1')
        service = WordPositionsService(default_sidecar_path())
        if not service.is_available():
            pytest.skip('no word positions here')
        patch.setattr(gap_tool, 'get_word_positions_service', lambda: service)
        yield service
        service.close()


def _of(address: str) -> str:
    return re.search(r'sys_id=(\d+)', address)[1]


def test_the_hole_takes_the_word_that_is_lost_and_not_two(places):
    _aspect, hand = gap_tool.page_hands(_of(_GAP), None, 1)['cambridge']
    gap = gap_tool.gap_of(hand, ((0.654, 0.660), (0.571, 0.648)))      # the hole in the ninth line, in widths of the image
    assert gap.fits('הגדול').how == 'fits'
    assert gap.fits('הגדול הטוב').how == 'long' and gap.fits('ה').how == 'short'


def test_the_letter_whose_readings_are_compared_has_been_read_by_kraken_too(places):
    assert _of(_READING) == MANUSCRIPT              # the desktop's is the same
    read = places.readings(MANUSCRIPT, None, 1)
    assert read and all(len(reading.text.split()) > 50 for _provider, _fit, reading in read)


def test_the_torn_sheet_has_both_its_parts_measured_and_read(places):
    assert _of(_TORN) == EXAMPLE[0]
    sizes = [image_scale.page_photo_size(sys_id, 1, 2) for sys_id in EXAMPLE]
    if not any(sizes):
        pytest.skip('no measurements here')
    assert all(sizes) and all(places.lines(sys_id, None, 1) for sys_id in EXAMPLE)
