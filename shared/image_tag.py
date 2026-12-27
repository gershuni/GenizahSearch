# -*- coding: utf-8 -*-
"""Where a tag on a manuscript's image stands, so that it hides the least writing: the number of a gap, and what was
measured (``desktop/image_tag.py``, for ``desktop/gap_tool.py`` and ``desktop/image_measure.py``). No user interface.

The website does the same sums in the browser (``web/static/js/image_tag.js``), and ``tests/test_image_tag_shared.py``
holds the two to the same numbers. All is in pixels of what is seen of the image; a box is (left, top, right, bottom).
"""
from __future__ import annotations

from math import ceil, hypot
from typing import NamedTuple, Sequence

Place = tuple[float, float]
Box = tuple[float, float, float, float]

OVER, UNDER, RIGHT, LEFT, TOP, FOOT = range(6)      # the sides: of the line, and the frame's own edges
_EDGE = 4                                           # a tag is never nearer to the frame's edge


class Spot(NamedTuple):
    side: int
    at: Place               # its top left corner
    cost: float             # how much it hides, in pixels


def box_of(points: Sequence[Place]) -> Box:
    across, down = [p[0] for p in points], [p[1] for p in points]
    return min(across), min(down), max(across), max(down)


def _common(a: Box, b: Box) -> float:
    return max(0.0, min(a[2], b[2]) - max(a[0], b[0])) * max(0.0, min(a[3], b[3]) - max(a[1], b[1]))


def _on(p: Place, way: Place, by: float) -> Place:
    return p[0] + by * way[0], p[1] + by * way[1]


def _to_the_right(ends: Sequence[Place]) -> tuple[Place, Place, Place]:
    """The left end, the right end and the way between them, as the reader sees them."""
    a, b = ends
    x, y = b[0] - a[0], b[1] - a[1]
    far = hypot(x, y)
    way = (x / far, y / far) if far else (1.0, 0.0)
    return (a, b, way) if way[0] > 0 or (way[0] == 0 and way[1] > 0) else (b, a, (-way[0], -way[1]))


def line_boxes(ends: Sequence[Place], high: float) -> list[Box]:
    """The line as it is drawn, *high* over it and under it: one box, or, where it slants, one for each part of it."""
    a, b, way = _to_the_right(ends)
    up, across, down = (way[1], -way[0]), b[0] - a[0], b[1] - a[1]
    parts = max(1, ceil(min(abs(across), abs(down)) / (2 * high)))
    at = [(a[0] + across * n / parts, a[1] + down * n / parts) for n in range(parts + 1)]
    return [box_of([_on(end, up, by) for end in two for by in (high, -high)]) for two in zip(at, at[1:])]


def in_sight(ends: Sequence[Place], high: float, frame: Place) -> bool:
    return any(left < frame[0] and top < frame[1] and right > 0 and foot > 0 for left, top, right, foot in line_boxes(ends, high))


def tag_spot(ends: Sequence[Place], high: float, size: Place, frame: Place, words: Sequence[Box], was: int = -1,
             past: float = 6, far: bool = False) -> Spot:
    """The place where the tag of a line hides the least of the page's *words*: over the line, under it, *past* its
    right end or past its left one; and, where it may stand *far* from the line, over or under it at the frame's edge.
    *size*: the tag's own; *frame*: what is seen of the image, which it stays in. *was*: the side it stands on now,
    which it leaves only for a clearly better one."""
    a, b, way = _to_the_right(ends)
    up, middle, (wide, tall), area = (way[1], -way[0]), ((a[0] + b[0]) / 2, (a[1] + b[1]) / 2), size, size[0] * size[1]
    off = high + 6 + abs(up[0]) * wide / 2 + abs(up[1]) * tall / 2
    on = past + abs(way[0]) * wide / 2 + abs(way[1]) * tall / 2
    middles = [_on(middle, up, off), _on(middle, up, -off), _on(b, way, on), _on(a, way, -on)]
    if far:
        middles += [(middle[0], 0.0), (middle[0], frame[1])]
    own, spots, costs = line_boxes(ends, high), [], []
    for n, (x, y) in enumerate(middles):
        left = max(float(_EDGE), min(frame[0] - wide - _EDGE, x - wide / 2))
        top = max(float(_EDGE), min(frame[1] - tall - _EDGE, y - tall / 2))
        there = left, top, left + wide, top + tall
        spots.append((left, top))
        # Beside the line are the words that are read with it; far from it the tag is not where the reader looks.
        costs.append(sum(_common(there, word) for word in words) + 3 * sum(_common(there, box) for box in own)
                     + (0.0 if n < RIGHT else 0.25 if n < TOP else 0.35) * area)
    least = min(costs)
    side = was if 0 <= was < len(costs) and costs[was] <= least + 0.15 * area \
        else next(n for n, cost in enumerate(costs) if cost <= least + 0.05 * area)
    return Spot(side, spots[side], costs[side])


__all__ = ["FOOT", "LEFT", "OVER", "RIGHT", "TOP", "UNDER", "Box", "Place", "Spot", "box_of", "in_sight", "line_boxes", "tag_spot"]
