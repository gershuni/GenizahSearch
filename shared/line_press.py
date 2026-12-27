# -*- coding: utf-8 -*-
"""A pressed line of writing: which line is under a point, what is drawn round it, how high its letters are, and
what is said of it and of the page. No user interface.

The desktop's (``desktop/image_measure.py``). The website does the same in the browser
(``web/static/js/line_measure.js``), and ``tests/test_line_press.py`` holds the two to the same numbers. The
lines themselves are ``shared/line_measure.py``'s. Lengths and places are in shares of the image's width.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from math import hypot, inf
from typing import Any, Callable, Iterable, Optional, Sequence

from shared.image_ruler import Place, fixed, in_cm
from shared.line_measure import Page
from shared.word_positions import WORD, Mark

UNIT = 10_000               # the website is sent its lengths in ten-thousandths; both say the same of a line
_REACH_UP = 0.65            # of a line's height: how far from its middle a press is still on it

# The height of the letters: a line is taken in pieces PIECE times as long as it is high; in each, the rows
# between which the ink is dense are the letters'. Where the numbers come from: line_measure.js.
_PIECE, _REACH, _DENSE, _FLOOR = 5, 0.9, 0.2, 0.2
_LEAST_INK, _MOST_INK = 0.03, 0.45      # of a piece: less is no writing; more is an edge, or a stain
_TALL = 40                  # the image is read at the width at which a line's outline is so many pixels high
_LEAST_TALL = 14            # under it nothing can be told: the small image that comes first
_WIDEST = 4000


@dataclass(frozen=True)
class PressLine:
    """``below``: which of the page's lines is the next one, -1 for none; ``next``: how far it is, or 0."""
    path: tuple[Place, ...]
    tall: float
    long: float
    next: float = 0.0
    below: int = -1


@dataclass(frozen=True)
class Figures:
    """A column, or one of the two pages of a photograph, in millimetres; 0 for what is not known."""
    lines: int
    spacing: float = 0.0
    letters: float = 0.0
    width: float = 0.0
    height: float = 0.0


def _unit(value: Optional[float]) -> float:
    return round((value or 0) * UNIT) / UNIT


def press_lines(page: Page) -> tuple[PressLine, ...]:
    at = {(line.block, line.number): n for n, line in enumerate(page.lines) if line.number}
    return tuple(PressLine(tuple((_unit(x), _unit(y)) for x, y in line.middle), _unit(line.tall), _unit(line.length),
                           _unit(line.next), at.get((line.block, line.number + 1), -1) if line.next else -1)
                 for line in page.lines)


def turned_round(lines: Iterable[PressLine], aspect: float) -> tuple[PressLine, ...]:
    """The same on an image that is upside down; *aspect*: its width over its height."""
    return tuple(replace(line, path=tuple((1 - x, 1 / aspect - y) for x, y in line.path)) for line in lines)


def as_words(lines: Iterable[PressLine], aspect: float) -> list[Mark]:
    """The lines in short boxes, for ``word_positions.standing``: fractions of the image's width and height. As
    thick as the letters, whichever way the line runs: on a photograph taken sideways it runs down."""
    boxes = []
    for line in lines:
        for a, b in zip(line.path, line.path[1:]):
            x, y = abs(b[0] - a[0]), abs(b[1] - a[1])
            half = line.tall / 2 / (hypot(x, y) or 1)
            left, right = min(a[0], b[0]) - y * half, max(a[0], b[0]) + y * half
            up, down = (min(a[1], b[1]) - x * half) * aspect, (max(a[1], b[1]) + x * half) * aspect
            boxes.append(Mark(0, 0, WORD, ((left, up), (right, up), (right, down), (left, down))))
    return boxes


def middle(values: Iterable[float]) -> float:
    """The median, the greater of the two middle ones; 0 of none."""
    ordered = sorted(values)
    return ordered[len(ordered) // 2] if ordered else 0.0


# --------------------------------------------------------------------------- where the press is, and what is drawn

def _nearest_on(path: Sequence[Place], x: float, y: float) -> tuple[float, Optional[Place]]:
    """How far (x, y) is from a path, and the path's point nearest to it."""
    best: tuple[float, Optional[Place]] = (inf, None)
    for a, b in zip(path, path[1:]):
        dx, dy = b[0] - a[0], b[1] - a[1]
        size = dx * dx + dy * dy
        t = max(0.0, min(1.0, ((x - a[0]) * dx + (y - a[1]) * dy) / size)) if size else 0.0
        at = a[0] + t * dx, a[1] + t * dy
        far = hypot(at[0] - x, at[1] - y)
        if far < best[0]:
            best = far, at
    return best


def line_at(lines: Sequence[PressLine], x: float, y: float) -> int:
    """The line under a point, or -1: the nearest, where the point is on its outline or a little off it."""
    best, least = -1, inf
    for n, line in enumerate(lines):
        far = _nearest_on(line.path, x, y)[0]
        if far <= _REACH_UP * line.tall and far < least:
            best, least = n, far
    return best


def along(path: Sequence[Place], share: float) -> Place:
    """The point of a path at this share of its length."""
    sizes = [hypot(b[0] - a[0], b[1] - a[1]) for a, b in zip(path, path[1:])]
    left = share * sum(sizes)
    for n, size in enumerate(sizes):
        if left <= size or n == len(sizes) - 1:
            t = min(1.0, left / size) if size else 0.0
            a, b = path[n], path[n + 1]
            return a[0] + t * (b[0] - a[0]), a[1] + t * (b[1] - a[1])
        left -= size
    return path[0]


def band_of(path: Sequence[Place], half: float) -> list[Place]:
    """The outline drawn round a line: its middle, *half* its height to either side."""
    up: list[Place] = []
    down: list[Place] = []
    for n, p in enumerate(path):
        a, b = path[max(0, n - 1)], path[min(len(path) - 1, n + 1)]
        far = hypot(b[0] - a[0], b[1] - a[1]) or 1.0
        nx, ny = -(b[1] - a[1]) / far * half, (b[0] - a[0]) / far * half
        up.append((p[0] - nx, p[1] - ny))
        down.insert(0, (p[0] + nx, p[1] + ny))
    return up + down


def pieces_of(lines: Iterable[PressLine]) -> list[list[Place]]:
    """The lines in short straight pieces, each the four corners round it: what a tag on the image keeps off."""
    return [band_of(two, line.tall / 2) for line in lines for two in zip(line.path, line.path[1:])]


def reach_of(ends: Sequence[Place], band: Iterable[Place]) -> float:
    """How far the corners of a band are from the straight line between *ends*."""
    (x, y), end = ends[0], ends[1]
    dx, dy = end[0] - x, end[1] - y
    far = hypot(dx, dy) or 1.0
    return max(abs((p[0] - x) * dy - (p[1] - y) * dx) / far for p in band)


def step_to(path: Sequence[Place], other: Sequence[Place]) -> Optional[tuple[Place, Place]]:
    """Where the distance to the next line is shown: from a point of this one to the nearest of that one, near
    the start of the line, where that one stands under it. None where it hardly does."""
    best, least, share = None, 0.3, 0.9
    dx, dy = path[-1][0] - path[0][0], path[-1][1] - path[0][1]
    while share > 0.05 and least > 0.1:
        start = along(path, share)
        to = _nearest_on(other, *start)[1]
        if to is None:
            return None
        x, y = to[0] - start[0], to[1] - start[1]
        skew = abs(x * dx + y * dy) / (hypot(x, y) * hypot(dx, dy) or 1.0)
        if skew < least:
            least, best = skew, (start, to)
        share -= 0.1
    return best


# --------------------------------------------------------------------------- the height of the letters

def _parting(values: Any) -> Optional[float]:
    """The value that best parts dark from light."""
    import numpy as np
    low, high = float(values.min()), float(values.max())
    if not high > low:
        return None
    bins = np.minimum(63, np.floor((values - low) / (high - low) * 64)).astype(int)
    count = np.bincount(bins, minlength=64).astype(float)
    n, part = count.cumsum()[:63], (count * np.arange(64)).cumsum()[:63]
    rest, total = len(values) - n, float(bins.sum())
    some = (n > 0) & (rest > 0)
    worth = np.zeros(63)
    worth[some] = n[some] * rest[some] * (part[some] / n[some] - (total - part[some]) / rest[some]) ** 2
    at = int(worth.argmax()) if worth.max() > 0 else 0
    return low + (at + 1) * (high - low) / 64


def _rows_of_ink(columns: Any) -> int:
    """How many rows the letters of a piece of a line take. *columns*: its shades, NaN outside the image."""
    import numpy as np
    known = ~np.isnan(columns)
    values, rows = columns[known], columns.shape[1]
    dark = _parting(values) if len(values) else None
    if dark is None:
        return 0
    ink = known & (np.where(known, columns, inf) < dark)
    if not _LEAST_INK * len(values) <= ink.sum() <= _MOST_INK * len(values):
        return 0
    count = np.pad(ink.sum(0).astype(float), 1, mode="edge")
    even = (count[:-2] + 2 * count[1:-1] + count[2:]) / 4
    low = float(np.sort(even)[int(rows * _FLOOR)])
    least = low + _DENSE * (float(even.max()) - low)
    most = high = total = long = 0.0
    for c in (*even.tolist(), -1.0):
        if c > least:
            total, long = total + c, long + 1
            continue
        if total > most:
            most, high = total, long
        total = long = 0.0
    return int(high)


def letters_height(grey: Any, path: Sequence[Place], tall: float) -> float:
    """The height of a line's letters, in pixels of *grey* (its shades, an array of rows); 0 where there is no
    telling. *path* and *tall*: the line's, in those pixels."""
    import numpy as np
    height, width = grey.shape
    reach = int(np.floor(_REACH * tall + 0.5))
    v, pieces = np.arange(-reach, reach + 1), []
    for a, b in zip(path, path[1:]):
        far = hypot(b[0] - a[0], b[1] - a[1])
        if not far:
            continue
        dx, dy = (b[0] - a[0]) / far, (b[1] - a[1]) / far
        s = np.arange(int(np.ceil(far)))[:, None]
        x = np.floor(a[0] + dx * s - dy * v + 0.5).astype(int)
        y = np.floor(a[1] + dy * s + dx * v + 0.5).astype(int)
        inside = (x >= 0) & (y >= 0) & (x < width) & (y < height)
        shades = np.full(x.shape, np.nan)
        shades[inside] = grey[y[inside], x[inside]]
        pieces.append(shades)
    if not pieces:
        return 0.0
    columns = np.concatenate(pieces)
    wide = max(1, min(len(columns), int(np.floor(_PIECE * tall + 0.5))))
    heights = []
    start = 0
    while start + wide / 2 <= len(columns):
        heights.append(_rows_of_ink(columns[start:start + wide]))
        start += wide
    return float(middle(h for h in heights if h))


def reading_width(lines: Sequence[PressLine], width: int) -> int:
    """How wide the image, *width* pixels of it, is to be read for the height of its letters; 0: it is too small."""
    tall = middle(line.tall for line in lines)
    if not tall:
        return 0
    wide = int(min(_TALL / tall, width, _WIDEST) + 0.5)
    return wide if wide * tall >= _LEAST_TALL else 0


def letters_of(lines: Iterable[PressLine], grey: Any) -> tuple[float, ...]:
    """The height of each line's letters in shares of the image's width, 0 for one that cannot be told. *grey*:
    the image, ``reading_width`` wide."""
    wide = grey.shape[1]
    return tuple(letters_height(grey, [(x * wide, y * wide) for x, y in line.path], line.tall * wide) / wide
                 for line in lines)


# --------------------------------------------------------------------------- in words

def line_text(line: PressLine, letters: float, mm: float, say: Callable[[str], str]) -> str:
    """What is said of a pressed line. *mm*: what the image's width covers, or 0; *letters*: in shares of it;
    *say*: the translation."""
    if not mm:
        return say("The size is not known")
    said = [say("Length {cm} cm").format(cm=in_cm(line.long * mm))]
    if letters:
        said.append(say("Letters {mm} mm high").format(mm=fixed(letters * mm, 1)))
    if line.next:
        said.append(say("Next line {mm} mm away").format(mm=fixed(line.next * mm, 1)))
    return " \u00b7 ".join(said)


def page_figures(blocks: Sequence[Figures], say: Callable[[str], str]) -> list[str]:
    """The page in figures. The spacing and the letters are the whole page's, each block with its lines' weight."""
    def mean(of: Callable[[Figures], float]) -> float:
        got = [b for b in blocks if of(b)]
        n = sum(b.lines for b in got)
        return sum(b.lines * of(b) for b in got) / n if n else 0.0
    if not blocks:
        return []
    out = [say("1 line") if len(blocks) == 1 and blocks[0].lines == 1
           else say("{n} lines").format(n=" + ".join(str(b.lines) for b in blocks))]
    spacing, letters = mean(lambda b: b.spacing), mean(lambda b: b.letters)
    if spacing:
        out.append(say("Line spacing {mm} mm").format(mm=fixed(spacing, 1)))
    if letters:
        out.append(say("Letters {mm} mm high").format(mm=fixed(letters, 1)))
    if blocks[0].width:
        out.append(say("Written area {width} cm wide, {height} cm high").format(
            width=" + ".join(in_cm(b.width) for b in blocks), height=" + ".join(in_cm(b.height) for b in blocks)))
    return out


def figures_of(page: Page, letters: Iterable[float], mm: float) -> list[Figures]:
    """A page's blocks in millimetres, as ``page_figures`` takes them; without a scale, only how many lines."""
    if not mm:
        return [Figures(b.lines) for b in page.blocks]
    usual = middle(h for h in letters if h)
    return [Figures(b.lines, _unit(b.spacing) * mm, usual * mm, _unit(b.width) * mm, _unit(b.height) * mm)
            for b in page.blocks]


def fgp_figures(writing: Iterable[Any]) -> list[Figures]:
    """The Friedberg Project's figures of the page (``shared.fgp_writing.Writing``), rounded as the website's."""
    return [Figures(w.lines, round(w.spacing or 0, 2), round(w.letters, 2), round(w.width, 1), round(w.height, 1))
            for w in writing]
