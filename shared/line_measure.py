# -*- coding: utf-8 -*-
"""How long the lines of writing on a photograph are, how far apart, and the area they cover: the geometry
only, from the outlines of lines and words that ``word_positions.db`` keeps. No page code, no database, no
millimetres: every length is in the units the outlines come in, so whoever knows what the photograph covers
(``shared/image_scale.py``) multiplies.

``measure(strips_of(reading, place))`` gives the page's lines and blocks (``WordPositionsService.lines`` does
it for a page of the site). What it decides:

* **A line** is measured along itself: its middle follows its words, so a slanted or curved line is as long
  as the writing is. It begins and ends where its outline or its words do, whichever is further out.
* **The distance to the next line** is measured across the writing, between the middles of the two, where
  one stands above the other. Never down the page, and never to a line that is beside it.
* **Two outlines on one row** are one line that a hole or a wide space broke, unless the space is a gutter: the
  rows round it have theirs at the same place too, and on the whole page hardly a line runs across it.
  What is on the two sides of a gutter, two columns or two pages, are blocks, each with its own lines, spacing
  and area. A page that is in columns only in part is one block, its rows taken whole.
* **What is not a line of the text**: an outline without words that is no longer than it is high; a small one
  that lies inside a line; and a short addition between two lines that stand at their usual distance. An
  addition can be measured, but is not counted.

The outlines are a machine's, and their height is not the height of the writing: it runs from the highest
stroke to the lowest, and on 220 photographs it was between 1.2 and 2.3 times the height of the letters. So
there is no height here: the letters are measured on the photograph itself (``web/static/js/line_measure.js``).
"""
from __future__ import annotations

from bisect import bisect_right
from dataclasses import dataclass, field
from math import hypot, inf
from statistics import median
from typing import Callable, Iterable, Optional, Sequence

from shared.word_positions import Point, Reading

_LEAST_ROWS = 3           # so many rows with a space at one place make a gutter
_MOST_ACROSS = 0.2        # of those rows: the lines that may run across it, one at least. More: a tear, or a hole
_WIDE = 1.2               # of the usual spacing: a space between words that may be a gutter
_BESIDE = 0.55            # of the usual spacing: a line has one this near in height beside it, in the next column
_SAME_ROW = 0.45          # nearer than that, two outlines are on one row
_SAME_TALL = 0.6          # and of their own height
_ADDITION = 0.45          # of the block's usual length: an addition between lines is shorter
_INSIDE = 0.4             # of a line's height: how near its middle a small outline that is a part of it lies
_CLOSE = 0.72             # of the usual spacing: an addition is nearer than that to the line above or below
_USUAL = (0.6, 1.5)       # of the median: the distances that make the average; others skip a line, or a gap
_OUT = 0.1                # of the lines: how many may reach past the written area on either side


@dataclass(frozen=True)
class Strip:
    """One outline: its words' ends, each (left, right), from the left; and the outline's height. ``read``:
    words were read in it; one without is taken as one long word."""
    words: tuple[tuple[Point, Point], ...]
    tall: float
    read: bool = True


@dataclass(frozen=True)
class Line:
    """One line of writing. ``middle``: along it, from its left end to its right. ``parts``: how many outlines
    it was found in. ``next``: the distance to the next line of its block, None after the last and for an
    addition. ``number``: its place in its block, from 1; 0 for an addition."""
    middle: tuple[Point, ...]
    tall: float
    length: float
    block: int
    number: int
    next: Optional[float] = None
    parts: int = 1


@dataclass(frozen=True)
class Block:
    """A column, or one page of two: how many lines, the average distance between them (None with one), and the
    width and height of the written area: across, what nine lines in ten keep to; down, from the first
    outline to the last."""
    lines: int
    spacing: Optional[float]
    width: float
    height: float


@dataclass(frozen=True)
class Page:
    """The lines from the top down, block by block, and the blocks from right to left, as Hebrew is read."""
    lines: tuple[Line, ...] = ()
    blocks: tuple[Block, ...] = ()


# --------------------------------------------------------------------------- from outlines to strips

def strips_of(reading: Reading, place: Callable[[float, float], Point] = lambda x, y: (x, y)) -> list[Strip]:
    """The strips of a reading, each point put through *place* (from the photograph's pixels to units that are
    as long across as down). For Kraken's readings, their words made even (``word_positions.straightened``).
    Not for the editors' (origin ``fgp``): their lines and words are drawn over what is torn away as well, past
    the paper's edge on 3 of 12 photographs looked at. None where nothing was read: stains, on a page
    without writing, are found as lines too."""
    signs = [[c for c in (reading.text or "")[line.start:line.end] if c.isalnum()] for line in reading.lines]
    if not any(len(s) > 1 for s in signs):
        return []
    words: dict[int, list[list[Point]]] = {}
    for w in reading.words:
        words.setdefault(w.line, []).append([place(x, y) for x, y in w.polygon])
    way = _way(list(words.values())) or _unit(*(b - a for a, b in zip(place(0, 0), place(1, 0)))) or (1.0, 0.0)
    strange = _strange(signs)
    out = []
    for n, line in enumerate(reading.lines):
        if n in strange:
            continue
        outline = [place(x, y) for x, y in line.polygon or ()]
        strip = _of_words(words[n], outline, way) if n in words else _of_outline(outline, way)
        if strip:
            out.append(strip)
    return out


def _strange(lines: Sequence[Sequence[str]]) -> set[int]:
    """The lines, each its letters and digits, that are not the manuscript's: a shelfmark in pencil, the
    ruler's label. They are read as Latin letters and numbers, on a page of Hebrew or Arabic ones. On a page
    with many such lines, which may be in Latin letters itself, only those with a number."""
    def ours(signs: Sequence[str]) -> int:
        return sum("\u05d0" <= c <= "\u05ea" or "\u0620" <= c <= "\u06d3" for c in signs)
    out = {n for n, signs in enumerate(lines) if len(signs) > 1 and 2 * ours(signs) < len(signs)}
    return out if 4 * len(out) < len(lines) else {n for n in out if sum(c.isdigit() for c in lines[n]) > 1}


def _middle(points: Sequence[Point]) -> Point:
    return sum(p[0] for p in points) / len(points), sum(p[1] for p in points) / len(points)


def _unit(x: float, y: float) -> Optional[Point]:
    size = hypot(x, y)
    return (x / size, y / size) if size else None


def _way(lines: Sequence[Sequence[Sequence[Point]]]) -> Optional[Point]:
    """Which way is right on the page: from each word to the one before it, as Hebrew and Arabic are written."""
    x = y = 0.0
    for boxes in lines:
        at = [_middle(b) for b in boxes]
        for before, after in zip(at, at[1:]):
            x += before[0] - after[0]
            y += before[1] - after[1]
    return _unit(x, y)


def _ends(box: Sequence[Point], way: Point) -> tuple[Point, Point, float]:
    """A word's left end and right end, in the middle of its height, and its height."""
    x, y = way
    if len(box) == 4:       # the two sides across the line are its ends
        a, b, c, d = box
        first, second = (_middle((a, b)), _middle((c, d))), (_middle((b, c)), _middle((d, a)))
        ends = max((first, second), key=lambda e: abs((e[1][0] - e[0][0]) * x + (e[1][1] - e[0][1]) * y))
        far = (ends[1][0] - ends[0][0]) * x + (ends[1][1] - ends[0][1]) * y
        long = hypot(ends[1][0] - ends[0][0], ends[1][1] - ends[0][1])
        return (*(ends if far > 0 else ends[::-1]), _area(box) / long if long else 0.0)
    u = [px * x + py * y for px, py in box]
    cx, cy = _middle(box)
    at = cx * x + cy * y
    ends = tuple((cx + (e - at) * x, cy + (e - at) * y) for e in (min(u), max(u)))
    return ends[0], ends[1], _area(box) / ((max(u) - min(u)) or 1.0)


def _area(points: Sequence[Point]) -> float:
    return abs(sum(a[0] * b[1] - b[0] * a[1] for a, b in zip(points, (*points[1:], points[0])))) / 2


def _of_words(boxes: Sequence[Sequence[Point]], outline: Sequence[Point], way: Point) -> Optional[Strip]:
    x, y = way
    ends = sorted((_ends(b, way) for b in boxes), key=lambda e: (e[0][0] + e[1][0]) * x + (e[0][1] + e[1][1]) * y)
    words = [(left, right) for left, right, _ in ends if left != right]
    if not words:
        return None
    # Words at an end may not have been read: the outline goes on.
    for at, side in ((0, 0), (-1, 1)):
        a, b = words[at]
        far = _unit(b[0] - a[0], b[1] - a[1])
        end = words[at][side]
        sign = 1 if side else -1
        more = max((((px - end[0]) * far[0] + (py - end[1]) * far[1]) * sign for px, py in outline), default=0.0)
        if more > 0:
            end = end[0] + sign * more * far[0], end[1] + sign * more * far[1]
            words[at] = (a, end) if side else (end, b)
    return Strip(tuple(words), median(e[2] for e in ends))


def _of_outline(outline: Sequence[Point], way: Point) -> Optional[Strip]:
    """An outline without words, taken as straight, the way its page is written."""
    if len(outline) < 3:
        return None
    x, y = way
    flat = [px * x + py * y for px, py in outline]
    left, right = min(flat), max(flat)
    if right <= left:
        return None
    level = sum(py * x - px * y for px, py in outline) / len(outline)
    a, b = ((u * x - level * y, u * y + level * x) for u in (left, right))
    return Strip(((a, b),), _area(outline) / (right - left), False)


# --------------------------------------------------------------------------- lines and blocks

@dataclass
class _Row:
    """A line on its way: its middle in the page's own directions, along (u) and down (v)."""
    path: list[Point]
    tall: float
    parts: int = 1
    block: int = -1
    addition: bool = False
    next: Optional[float] = None
    us: list[float] = field(init=False)

    def __post_init__(self) -> None:
        self.us = [u for u, _ in self.path]

    @property
    def left(self) -> float:
        return self.path[0][0]

    @property
    def right(self) -> float:
        return self.path[-1][0]

    @property
    def long(self) -> float:
        return sum(hypot(b[0] - a[0], b[1] - a[1]) for a, b in zip(self.path, self.path[1:]))

    @property
    def level(self) -> float:
        return self.at((self.left + self.right) / 2)

    def at(self, u: float) -> float:
        """How far down the line is at *u*; past an end it goes on as it ran over its last third."""
        if self.left <= u <= self.right:
            i = min(max(bisect_right(self.us, u), 1), len(self.path) - 1)
            (u0, v0), (u1, v1) = self.path[i - 1], self.path[i]
            return v0 + (v1 - v0) * ((u - u0) / (u1 - u0) if u1 > u0 else 0.0)
        end, sign = (self.left, 1) if u < self.left else (self.right, -1)
        reach = (self.right - self.left) / 3
        if not reach:
            return self.path[0][1]
        slope = (self.at(end + sign * reach) - self.at(end)) / (sign * reach)
        return self.at(end) + max(-0.3, min(0.3, slope)) * (u - end)


def measure(strips: Iterable[Strip]) -> Page:
    """The page's lines and blocks. See the module docstring."""
    strips = [s for s in strips if s.read or _long(s) > 2 * s.tall]
    ways = [(s.words[-1][1][0] - s.words[0][0][0], s.words[-1][1][1] - s.words[0][0][1]) for s in strips]
    way = _unit(sum(w[0] for w in ways), sum(w[1] for w in ways))
    if not way:
        return Page()
    x, y = way
    turned = [([tuple((px * x + py * y, py * x - px * y) for px, py in word) for word in s.words], s.tall) for s in strips]
    whole = [r for words, tall in turned if (r := _row(words, tall))]
    if not whole:
        return Page()
    spacing = _usual_spacing(whole) or 2 * median(r.tall for r in whole)
    pieces = [r for words, tall in turned for piece in _cut(words, _WIDE * spacing) if (r := _row(piece, tall))]
    rows, gutters = _put_together([r for r in pieces if not any(_part_of(r, o) for o in pieces)], spacing)
    lines: list[Line] = []
    figures = []
    for number, block in enumerate(_blocks(rows, gutters)):
        block.sort(key=lambda r: r.level)
        main = _number(block, spacing)
        at = {id(r): n for n, r in enumerate(main, 1)}
        lines += [Line(tuple((u * x - v * y, u * y + v * x) for u, v in r.path), r.tall, r.long, number,
                       at.get(id(r), 0), r.next, r.parts) for r in block]
        figures.append(_figures(main))
    return Page(tuple(lines), tuple(figures))


def _long(strip: Strip) -> float:
    (ax, ay), (bx, by) = strip.words[0][0], strip.words[-1][1]
    return hypot(bx - ax, by - ay)


def _cut(words: Sequence[tuple[Point, Point]], wide: float) -> list[list[tuple[Point, Point]]]:
    """A strip's words, in as many pieces as wide spaces leave."""
    pieces = [[words[0]]]
    for before, word in zip(words, words[1:]):
        if word[0][0] - before[1][0] > wide:
            pieces.append([])
        pieces[-1].append(word)
    return pieces


def _row(words: Sequence[tuple[Point, Point]], tall: float) -> Optional[_Row]:
    """The middle bends at each word's middle and ends with the line."""
    middles = [((a[0] + b[0]) / 2, (a[1] + b[1]) / 2) for a, b in words] if len(words) > 1 else []
    path: list[Point] = []
    for p in [words[0][0], *middles, words[-1][1]]:
        if not path or p[0] > path[-1][0]:
            path.append(p)
    return _Row(path, tall) if len(path) > 1 else None


def _shared(a: _Row, b: _Row) -> float:
    """How much of the shorter one's length the two have above one another."""
    return (min(a.right, b.right) - max(a.left, b.left)) / min(a.right - a.left, b.right - b.left)


def _part_of(a: _Row, b: _Row) -> bool:
    """Is *a* a small outline inside the line *b*: a letter or a stroke of it found twice?"""
    if a is b or a.tall > b.tall or a.right - a.left > (b.right - b.left) / 2:
        return False
    u = (a.left + a.right) / 2
    return b.left <= u <= b.right and abs(a.at(u) - b.at(u)) < _INSIDE * b.tall


def _apart(a: _Row, b: _Row) -> float:
    """How far *b* is below *a*, across the writing: where they stand above one another, else between
    their near ends."""
    lo, hi = max(a.left, b.left), min(a.right, b.right)
    if lo > hi:
        lo = hi = (lo + hi) / 2
    total = 0.0
    step = (hi - lo) / 6 or min(a.right - a.left, b.right - b.left) / 6
    for k in range(5):
        u = lo + (hi - lo) * (k + 0.5) / 5
        slope = ((a.at(u + step) - a.at(u - step)) + (b.at(u + step) - b.at(u - step))) / (4 * step)
        total += (b.at(u) - a.at(u)) / hypot(1.0, slope)
    return total / 5


def _usual_spacing(rows: Sequence[_Row]) -> Optional[float]:
    """The median distance from an outline to the nearest one that stands under it."""
    gaps = []
    for a in rows:
        best, near = None, inf
        for b in rows:
            u = (max(a.left, b.left) + min(a.right, b.right)) / 2
            if b is not a and 0.5 * a.tall < b.at(u) - a.at(u) < near and _shared(a, b) > 0.3:
                best, near = b, b.at(u) - a.at(u)
        if best:
            gaps.append(_apart(a, best))
    return median(gaps) if gaps else None


def _beside(rows: Sequence[_Row], near: Callable[[_Row, _Row], float]) -> list[tuple[_Row, _Row, float]]:
    """Each row, the nearest to the right of it that is no further from it in height than *near* says, and
    the middle of the space between the two."""
    out = []
    for a in rows:
        best = None
        for b in rows:
            if b is a or b.left + b.right <= a.left + a.right or _shared(a, b) > 0.2 or (best and b.left >= best.left):
                continue
            u = (a.right + b.left) / 2
            if abs(a.at(u) - b.at(u)) < near(a, b):
                best = b
        if best:
            out.append((a, best, (a.right + best.left) / 2))
    return out


def _put_together(rows: list[_Row], spacing: float) -> tuple[list[_Row], list[float]]:
    """The rows with their broken lines joined, and where the gutters are."""
    gutters: list[float] = []
    left = _beside(rows, lambda a, b: _BESIDE * spacing)       # the lines of two columns may stand at different heights
    while left:
        u, held = max(((s[2], [t for t in left if t[0].right <= s[2] <= t[1].left]) for s in left),
                      key=lambda found: len(found[1]))
        if len(held) < _LEAST_ROWS:
            break
        if sum(r.left < u < r.right for r in rows) <= max(1, _MOST_ACROSS * len(held)):
            gutters.append(u)
        left = [t for t in left if t not in held]

    of = {id(r): [r] for r in rows}
    for a, b, _ in _beside(rows, lambda a, b: min(_SAME_ROW * spacing, _SAME_TALL * max(a.tall, b.tall))):
        if of[id(a)] is not of[id(b)] and not any(a.right <= u <= b.left for u in gutters):
            both = of[id(a)] + of[id(b)]
            for r in both:
                of[id(r)] = both
    out = []
    for group in {id(g): g for g in of.values()}.values():
        group.sort(key=lambda r: r.left)
        path: list[Point] = []
        for p in (p for r in group for p in r.path):
            if not path or p[0] > path[-1][0]:
                path.append(p)
        out.append(_Row(path, median(r.tall for r in group), len(group)))
    return out, gutters


def _blocks(rows: Sequence[_Row], gutters: Sequence[float]) -> list[list[_Row]]:
    """The rows by block, from right to left. A line that runs across a gutter, a heading, is with the column
    that has its middle."""
    by: dict[int, list[_Row]] = {}
    for r in rows:
        by.setdefault(sum((r.left + r.right) / 2 < u for u in gutters), []).append(r)
    return [by[n] for n in sorted(by)]


def _number(block: list[_Row], spacing: float) -> list[_Row]:
    """The block's lines without the additions between them, each with the distance to the next one."""
    usual = _usual_spacing(block) or spacing
    long = median(r.long for r in block)
    main = list(block)
    for r in sorted(block, key=lambda r: r.long):
        if r.long >= _ADDITION * long:
            break
        near = [abs(_apart(r, o)) for o in main if o is not r and _shared(r, o) > 0.3]
        if near and min(near) < _CLOSE * usual:
            r.addition = True
            main.remove(r)
    for a, b in zip(main, main[1:]):
        gap = _apart(a, b)
        a.next = gap if gap > 0 else None
    return main


def _figures(main: Sequence[_Row]) -> Block:
    gaps = [r.next for r in main if r.next]
    usual = median(gaps) if gaps else 0.0
    kept = [g for g in gaps if _USUAL[0] * usual <= g <= _USUAL[1] * usual]
    lefts, rights = sorted(r.left for r in main), sorted((r.right for r in main), reverse=True)
    edge = int(_OUT * len(main))
    levels = [r.level for r in main]
    return Block(len(main), sum(kept) / len(kept) if kept else None,
                 max(rights[edge] - lefts[edge], median(r.long for r in main)),
                 max(levels) - min(levels) + median(r.tall for r in main))
