# -*- coding: utf-8 -*-
"""Where the lines of writing on a photograph would go on past the writing: for the reader who lays two pieces
of a torn leaf side by side and looks whether the lines of one meet the lines of the other.

From ``shared/line_measure.py``: a page's lines and columns. Each line goes on from where its writing ends, on
the page's right from the right-hand column and on its left from the left-hand one.

Which way it goes on: as the last third of its writing runs, taken together with the last third of the two lines
on each side of it. Tried on the automatic readings, 27 December 2026 (some 4,000 pages drawn at random): the end
of every line was cut off and the rest drawn on, and it came more than a third of a line's distance off its end

                                    a quarter cut    half cut
    the whole of the five lines         1.8%           5.2%
    the line's own last third           1.1%           5.4%
    the last third of the five          0.9%           4.2%
"""
from __future__ import annotations

from dataclasses import dataclass
from math import dist, hypot
from typing import Optional, Sequence

from shared.line_measure import Page, Point

_AROUND = 2


@dataclass(frozen=True)
class End:
    """Where a line's writing ends, and the way it goes on from there (of length 1), in the page's units."""
    x: float
    y: float
    dx: float
    dy: float


def _last_third(middle: Sequence[Point]) -> Point:
    """How far, across and down, the last third of a line goes to its end."""
    (x, y), left = middle[-1], sum(dist(a, b) for a, b in zip(middle, middle[1:])) / 3
    for a, b in zip(middle[-2::-1], middle[:0:-1]):          # from the end back
        step = dist(a, b)
        if step >= left:
            share = left / step if step else 0.0
            return x - b[0] - (a[0] - b[0]) * share, y - b[1] - (a[1] - b[1]) * share
        left -= step
    return x - middle[0][0], y - middle[0][1]


def _way(middles: Sequence[Sequence[Point]]) -> Optional[Point]:
    """Which way the lines run where they end, together: a long one counts for more."""
    ways = [_last_third(middle) for middle in middles]
    x, y = sum(way[0] for way in ways), sum(way[1] for way in ways)
    long = hypot(x, y)
    return (x / long, y / long) if long else None


def line_ends(page: Page) -> list[End]:
    """The ends of the page's lines at its two sides; an addition between lines has none."""
    ends = []
    for block, step in ((0, 1), (len(page.blocks) - 1, -1)):       # the blocks are from right to left, a line's points from left to right
        middles = [line.middle[::step] for line in page.lines if line.block == block and line.number]
        for i, middle in enumerate(middles):
            way = _way(middles[max(0, i - _AROUND):i + _AROUND + 1])
            if way:
                ends.append(End(*middle[-1], *way))
    return ends
