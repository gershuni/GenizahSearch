# -*- coding: utf-8 -*-
"""Where a tag on an image stands (``shared/image_tag.py``): off the writing, and where the website's script
(``web/static/js/image_tag.js``) puts it too."""
from __future__ import annotations

import random
from math import cos, radians, sin

import pytest

from shared import image_tag as tag
from shared.image_tag import FOOT, LEFT, OVER, RIGHT, TOP, UNDER
from tests.js_calls import answers

ENDS, HIGH, SIZE, FRAME = ((300.0, 200.0), (420.0, 200.0)), 12.0, (120.0, 22.0), (800.0, 600.0)


def _side(words, ends=ENDS, was=-1, **more):
    return tag.tag_spot(ends, HIGH, SIZE, FRAME, words, was, **more).side


def _row(y, left=0.0, right=800.0):
    return left, y - 10, right, y + 10


def test_both_apps_put_it_in_one_place():
    rng, asked, mine, sides = random.Random(8), [], [], set()
    for _ in range(400):
        frame = rng.uniform(200, 900), rng.uniform(150, 700)
        a, way, far = (rng.uniform(-60, 960), rng.uniform(-60, 760)), radians(rng.choice([0, 180, 90, 270, rng.uniform(0, 360)])), rng.choice([0, rng.uniform(0, 300)])
        ends, high, size = (a, (a[0] + far * cos(way), a[1] + far * sin(way))), rng.uniform(7, 30), (rng.uniform(60, 190), rng.choice([22.0, 58.0]))
        words = [(x, y, x + rng.uniform(10, 120), y + rng.uniform(8, 40)) for x, y in ((rng.uniform(0, 900), rng.uniform(0, 700)) for _ in range(40))]
        was, past, away = rng.randrange(-1, 6), rng.choice([6, 12, 18]), rng.random() < 0.5
        got = tag.tag_spot(ends, high, size, frame, words, was, past, away)
        x, y = got.at
        assert 0 <= x and 0 <= y and x + size[0] <= max(frame[0], size[0] + 4) and y + size[1] <= max(frame[1], size[1] + 4)
        sides.add(got.side)
        for name, given, value in (("lineBoxes", [ends, high], tag.line_boxes(ends, high)), ("inSight", [ends, high, frame], tag.in_sight(ends, high, frame)),
                                   ("tagSpot", [ends, high, size, frame, words, was, past, away], got)):
            asked.append((name, given))
            mine.append(value)
    for (name, _), ours, theirs in zip(asked, mine, answers("image_tag.js", asked), strict=True):
        if name == "inSight":
            assert ours == theirs
        elif name == "lineBoxes":
            assert len(ours) == len(theirs) and all(one == pytest.approx(other) for one, other in zip(ours, theirs))
        else:
            assert (ours.side, ours.cost, *ours.at) == pytest.approx((theirs["side"], theirs["cost"], *theirs["at"]))
    assert sides == {OVER, UNDER, RIGHT, LEFT, TOP, FOOT}
    assert {got for (name, _), got in zip(asked, mine) if name == "inSight"} == {True, False}


def test_it_hides_the_least_writing():
    beside = [_row(200, right=295), _row(200, left=425)]
    assert _side(()) == OVER                                                        # nothing is known there
    assert _side([_row(170), *beside]) == UNDER                                     # the page's last line
    assert _side([_row(230), *beside]) == OVER                                      # its first
    assert _side([_row(170), _row(230), beside[0]]) == RIGHT                        # in the margin
    assert _side([_row(170), _row(230), beside[1]]) == LEFT
    assert _side([_row(170), _row(230), beside[1]], ENDS[::-1]) == LEFT             # either way round
    # among writing on every side the words of its own line, which are read with it, are kept in sight
    assert _side([_row(170), _row(230), *beside]) == OVER
    # it does not jump from side to side for a little
    assert [_side([_row(170 + by), _row(230), *beside], was=UNDER) for by in (-2, -20)] == [UNDER, OVER]
    # at the frame's edge it does not cover the line itself
    side, (_x, y), _cost = tag.tag_spot(((300.0, 8.0), (420.0, 8.0)), HIGH, SIZE, FRAME, ())
    assert side == UNDER and y > 20


def test_it_goes_to_the_edge_of_what_is_seen_only_when_it_may():
    page = [_row(y) for y in range(60, 560, 30)]                                    # writing everywhere but at the top and the foot
    assert _side(page) == OVER and _side(page, far=True) == TOP
    assert _side([_row(10), *page], far=True) == FOOT
    assert _side([], far=True) == OVER                                              # and not where there is room beside the line


def test_a_slanting_line_hides_only_what_it_is_on():
    ends = ((100.0, 100.0), (500.0, 500.0))
    boxes = tag.line_boxes(ends, 6)
    covered = sum((right - left) * (foot - top) for left, top, right, foot in boxes)
    assert len(boxes) > 20 and covered < 0.1 * 400 * 400
    assert len(tag.line_boxes(ENDS, 6)) == len(tag.line_boxes((ENDS[0], ENDS[0]), 6)) == 1


def test_in_sight():
    assert tag.in_sight(ENDS, 6, FRAME) and not tag.in_sight(((-300.0, 20.0), (-200.0, 20.0)), 6, FRAME)
    assert tag.in_sight((ENDS[0], ENDS[0]), 6, FRAME)                               # a line without a length
    assert not tag.in_sight(((-300.0, 100.0), (100.0, -300.0)), 6, FRAME)           # it passes by the frame's corner
