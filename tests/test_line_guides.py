# -*- coding: utf-8 -*-
"""Where a page's lines of writing go on past the writing (``shared/line_guides.py``), and what Compare's
script is handed of them (``web/components/line_guides.py``). What it draws: test_image_scale_pair_browser.py."""
from __future__ import annotations

import asyncio
import json
from math import atan2, degrees
from types import SimpleNamespace

import pytest

from shared.line_guides import End, comes_to, goes_to, line_ends, turned_round
from shared.word_positions_service import PageLines
from tests.js_calls import answers
from tests.test_line_measure import box, page_of, turned, words
from web.components import image_scale, line_guides

PAGE = SimpleNamespace(sys_id='990000000010205171', volume_ie='IE1', p_num=1, total_pages=2, volume_suffix=1)


def sides(ends):
    """The ends at the page's right and at its left, from the top."""
    return ([e for e in ends if e.dx > 0], [e for e in ends if e.dx < 0])


def test_each_line_goes_on_from_both_its_ends():
    right, left = sides(line_ends(page_of([words(100, 700, 100 + 50 * n) for n in range(5)])))
    assert [(round(e.x), round(e.y)) for e in right] == [(700, 100 + 50 * n) for n in range(5)]
    assert [(round(e.x), round(e.y)) for e in left] == [(100, 100 + 50 * n) for n in range(5)]
    assert {(round(e.dx, 3), round(e.dy, 3)) for e in right + left} == {(1, 0), (-1, 0)}


@pytest.mark.parametrize('angle', [-7, 4])
def test_the_lines_of_a_page_that_slopes_go_on_along_it(angle):
    right, left = sides(line_ends(page_of([turned(words(100, 700, 100 + 50 * n), angle) for n in range(6)])))
    assert len(right) == len(left) == 6
    assert [degrees(atan2(e.dy, e.dx)) for e in right] == pytest.approx([angle] * 6, abs=0.2)
    assert [degrees(atan2(-e.dy, -e.dx)) for e in left] == pytest.approx([angle] * 6, abs=0.2)


def test_a_line_that_bends_goes_on_as_it_ends():
    """A leaf that is not flat: the lines are level for most of their way and rise at the right."""
    def bend(level):
        return lambda t: level - 80 * max(0, t - 0.6) ** 2 / 0.16
    page = page_of([words(100, 700, bend(200 + 50 * n), each=40, space=10) for n in range(6)])
    right, left = sides(line_ends(page))
    assert all(-32 < degrees(atan2(e.dy, e.dx)) < -14 for e in right), 'the whole line rises 8 degrees'
    assert all(abs(degrees(atan2(e.dy, -e.dx))) < 0.5 for e in left)


def test_a_line_that_was_read_askew_goes_on_as_those_around_it():
    lines = [words(100, 700, 100 + 50 * n) for n in range(7)]
    lines[3] = turned(words(500, 700, 250), 0)[:-1] + [box(500, 580, 262, 20)]
    right, _left = sides(line_ends(page_of(lines)))
    assert all(abs(degrees(atan2(e.dy, e.dx))) < 0.6 for e in right)


def test_of_two_columns_each_goes_on_at_its_own_side():
    right_column = [words(500, 900, 100 + 50 * n) for n in range(6)]
    left_column = [words(50, 400, 120 + 50 * n) for n in range(6)]
    right, left = sides(line_ends(page_of(right_column + left_column)))
    assert {round(e.x) for e in right} == {900} and {round(e.x) for e in left} == {50}
    assert [round(e.y) for e in left] == [120 + 50 * n for n in range(6)]


def test_an_addition_between_the_lines_has_no_guide():
    lines = [words(100, 700, 100 + 60 * n) for n in range(5)] + [[box(300, 380, 190, 12)]]
    page = page_of(lines)
    assert [line.number for line in page.lines].count(0) == 1
    assert len(line_ends(page)) == 10


def test_a_page_with_no_lines():
    assert line_ends(page_of([])) == []


def _lines(aspect=0.8):
    page = page_of([[tuple((x / 1000, y / 1000) for x, y in b) for b in words(100, 700, 100 + 50 * n)] for n in range(5)])
    return PageLines('nli', aspect, page)


def test_the_payload_is_in_shares_of_the_image():
    got = line_guides.payload(PAGE, {'src': '/x', 'from': 'nli'}, [_lines()])
    assert (got['page'], got['from'], set(got['images'])) == (image_scale.page_key(PAGE), 'nli', {'nli'})
    one = got['images']['nli']
    assert one['aspect'] == 0.8 and len(one['ends']) == 10
    assert [7000, 1000, 10000, 0] in one['ends'] and [1000, 1000, -10000, 0] in one['ends']
    x0, top, x1, bottom = one['boxes'][0]                       # down: shares of its height, 0.1 of its width
    assert 1000 <= x0 < x1 <= 7000 and top < 800 < bottom


class _Client:
    def __init__(self):
        self.ran = []

    def run_javascript(self, code):
        self.ran.append(code)


@pytest.mark.parametrize('found', ['lines', 'none', 'error'])
def test_the_script_hears_of_every_page(monkeypatch, found):
    """Also of one whose lines are not known, and when the file cannot be read: the switch says so."""
    asked = []

    def lines(*page):
        asked.append(page)
        if found == 'error':
            raise OSError('gone')
        return [_lines()] if found == 'lines' else []

    async def io_bound(call, *args):
        return call(*args)

    monkeypatch.setattr(line_guides, 'get_word_positions_service', lambda: SimpleNamespace(lines=lines))
    monkeypatch.setattr(line_guides.run, 'io_bound', io_bound)
    client = _Client()
    asyncio.run(line_guides._show(PAGE, {'src': '/x', 'from': 'nli'}, 'avc7', client))
    [code] = client.ran
    said = json.loads(code.split('window.imageScale.writing(')[1].split(');')[0])
    assert asked == [('990000000010205171', 'IE1', 1)]
    assert (said['root'], bool(said['images'])) == ('avc7', found == 'lines')


@pytest.mark.parametrize('scale, places, there', [('1', True, True), ('1', False, False), ('0', True, False)])
def test_the_switch_needs_the_scale_and_the_lines(monkeypatch, scale, places, there):
    monkeypatch.setenv('IMAGE_SCALE_ENABLED', scale)
    monkeypatch.setenv('WORD_POSITIONS_ENABLED', '1')
    monkeypatch.setattr(line_guides, 'get_word_positions_service', lambda: SimpleNamespace(is_available=lambda: places))
    assert bool(line_guides.switch_html()) is there
    assert ('word_positions.js' in line_guides.head_html()) is there


# ---- the desktop draws them itself, and across into the other image (desktop/joins_line_guides.py) ----

def test_both_apps_draw_them_on_alike():
    """An image of 800 by 600, zoomed and turned about the middle of its view; the ends in shares of its width."""
    import math
    import re
    aspect, wide, high = 800 / 600, 500, 400
    ends = [End(0.1, 0.2, -1.0, 0.0), End(0.9, 0.5, 0.96, 0.28), End(0.4, 0.7, 0.0, 1.0)]
    for turn, zoom, x, y in ((0, 1, 250, 200), (90, 0.4, 250, 200), (180, 2.5, 30, -90), (12, 0.7, 260, 180)):
        cos, sin = zoom * math.cos(math.radians(turn)), zoom * math.sin(math.radians(turn))
        view = {'x': x, 'y': y, 'w': 800, 'h': 600, 'a': cos, 'b': sin, 'c': -sin, 'd': cos}

        def there(across, down):                                # a place in shares of the width, in the view
            px, py = (across - 0.5) * 800, down * 800 - 300
            return x + cos * px - sin * py, y + sin * px + cos * py
        [path] = answers('image_scale.js', [('guidesPath', [view, [[e.x, e.y, e.dx, e.dy] for e in ends], wide, high])])
        theirs = [float(n) for n in re.findall(r'-?[\d.]+', path)]
        ours = []
        for e in ends:
            start = there(e.x, e.y)
            to = goes_to(start, there(e.x + e.dx, e.y + e.dy), wide, high)
            assert not (0 <= to[0] <= wide and 0 <= to[1] <= high), 'it is drawn past the edge'
            ours += [*start, *to]
        assert ours == pytest.approx(theirs, abs=0.06)          # the path is written to a tenth of a pixel
    [turned_there] = answers('image_scale.js', [('turnedRound', [[[e.x, e.y, e.dx, e.dy] for e in ends], aspect])])
    assert [[e.x, e.y, e.dx, e.dy] for e in turned_round(ends, aspect)] == [pytest.approx(one) for one in turned_there]


def test_a_line_goes_on_until_it_comes_to_the_other_pages_writing():
    # The other page's lines end at its right edge, which slopes, and go on to the right.
    ends = [((100.0 + 10 * n, 50.0 * n), (110.0 + 10 * n, 50.0 * n)) for n in range(4)]
    assert comes_to((300, 50), (290, 50), ends) == pytest.approx((110, 50)), 'it meets one of them'
    assert comes_to((300, 75), (290, 75), ends) == pytest.approx((115, 75)), 'or comes between two'
    assert comes_to((300, -80), (290, -80), ends) == pytest.approx((100, -80)), 'above them all'
    assert comes_to((300, 400), (290, 400), ends) == pytest.approx((130, 400)), 'under them all'
    x, y = comes_to((300, 100), (290, 95), ends)                # it slopes
    assert y == pytest.approx(100 - (300 - x) / 2) and x == pytest.approx(100 + 10 * y / 50)


def test_a_line_that_goes_the_other_way_or_past_comes_to_nothing():
    ends = [((100.0, 50.0 * n), (110.0, 50.0 * n)) for n in range(4)]
    assert comes_to((300, 50), (310, 50), ends) is None         # away from it
    assert comes_to((50, 50), (40, 50), ends) is None           # it is behind
    assert comes_to((300, 50), (290, 50), [((100, 50), (90, 50))]) is None      # the page's other side
    assert comes_to((300, 50), (290, 50), []) is None and comes_to((300, 50), (300, 50), ends) is None
    assert comes_to((300, 90), (290, 90), ends[:1]) == pytest.approx((100, 90))     # a page of one line
