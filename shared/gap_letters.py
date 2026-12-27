# -*- coding: utf-8 -*-
"""What could have stood in a gap: how many letters of this hand it holds, and whether some words fit it. The
estimate only, from the places and the text of a page's words (``word_positions.db``). No page code, no
database, no millimetres: every length is in the units the places come in.

``hand_of(reading, place)`` learns the hand from the page's own lines; ``letters_in`` and ``fits`` answer for a
gap of a given width. On a page without places the reader shows the hand: a stretch of clear writing, and what
is written there (``hand_by``). The website's script does the arithmetic of the last three itself, as the reader
drags (``web/static/js/gap_tool.js``), with the numbers of ``MODEL``; tests/test_gap_tool_web.py holds the two
together.

**What is counted.** Letters and spaces, from the last letter in sight to the next one: the spaces between the lost
words, and one beside them where a word ends at the gap. Not vowels and signs. In a text the reader types every
space counts, as many as were typed.

**The unit.** A letter is as wide as this scribe writes it: ``USUAL`` says how the letters differ from one
another (yod half as wide as shin), the same in most hands, and ``scale`` how large this hand is, line by line.
A line's own letters count most, then its neighbours', so a heading or an addition in another size is measured
by itself.

**The range** is what was measured, not a rule of thumb. Runs of known letters were hidden inside the lines of
thousands of pages and estimated from the rest: the error grows with the root of the number of letters. On pages
the numbers did not come from, the range held 93 runs in a hundred, and 89 on pages known by an edition's places
alone. Real holes are harder: of 238 that editors filled it held 85 in a hundred, and those it missed were mostly
fuller than it said. A page whose own words, hidden in the same way, are further off than usual gets a wider range
(``spread``).
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from math import ceil, exp, floor, hypot, log, sqrt
from statistics import median
from typing import Callable, Optional, Sequence

from shared.word_positions import Point, Polygon, Reading

#: How wide each letter is beside the others, from 4,300 pages; ``_SPACE``: the space between two words.
USUAL = {
    "א": 1.13, "ב": 1.15, "ג": 0.88, "ד": 1.14, "ה": 1.20, "ו": 0.74, "ז": 0.83, "ח": 1.25, "ט": 1.37, "י": 0.63,
    "ך": 1.17, "כ": 1.16, "ל": 0.77, "ם": 1.24, "מ": 1.36, "ן": 0.56, "נ": 0.86, "ס": 1.24, "ע": 1.33, "ף": 1.10,
    "פ": 1.18, "ץ": 1.02, "צ": 1.22, "ק": 1.14, "ר": 1.11, "ש": 1.43, "ת": 1.32,
}
_OTHER = 1.1             # any other letter
_SPACE = 0.77
_MIX = 0.99              # the mean letter or space of running text: where the page's own is not known

# The estimate of a gap of *x* mean letters: it held _PART * x + _ENDS of them, and nine in ten known runs lie
# within the root of _RANGE[0] + _RANGE[1] * x.
_PART, _ENDS = 0.98, 0.4
_RANGE = (0.17, 0.57)
# Known words against a gap: the same, in mean letters, but their own letters are known.
_FIT = (0.68, 0.34)
_FAR = 1.6               # times that: past it the words do not fit; between the two they may
_MOST_SPREAD = 1.6

_LEAST_LINES = 4
_LEAST_LETTERS = 6       # in a line, to learn from it
_HEBREW = 0.7            # of a line's letters
_WIDE = 2.0              # letters: what a space counts for at most; a wider one is a hole, or a blank left on purpose
_BROKEN = 3.0            # letters: a run with a wider space in it says nothing of the hand
_OWN, _ALL, _NEAR = 3.0, 0.3, 3.0      # the weight of a line for itself, of every line, and how fast nearness fades
_ALIKE = 0.3             # and how fast the weight of a line in another size does: a third larger, a third of it
_TELLS = 10.0            # so much of a line, in units of USUAL, tells its own size
_TRUST = 60              # so many hidden runs count as much as what is usual, for the page's spread
_TYPICAL = 0.75          # the usual page's root mean square error, in units of the root below
_RUN = (0.3, 0.21)
_RUNS = 300              # about so many runs are enough

#: What the website's script counts with.
MODEL = {"usual": USUAL, "other": _OTHER, "space": _SPACE, "mix": _MIX, "part": _PART, "ends": _ENDS,
         "range": _RANGE, "fit": _FIT, "far": _FAR}


@dataclass(frozen=True)
class HandLine:
    """One line: its middle from left to right, its height, and how wide a letter of width 1 is in it."""
    middle: tuple[Point, ...]
    tall: float
    scale: float


@dataclass(frozen=True)
class Hand:
    """The hand of a page. ``mix``: how wide the mean letter or space of its text is, in units of ``USUAL``.
    ``spread``: how much further off than usual its own words are, 1 or a little less for an even hand. ``words``: the
    outline of each word, its line, and the word; from the right, line by line. ``loose``: an edition's places, which
    are as wide as the words but may lie beside them."""
    lines: tuple[HandLine, ...]
    mix: float
    spread: float
    words: tuple[tuple[Polygon, int, str], ...] = ()
    loose: bool = False


@dataclass(frozen=True)
class Letters:
    """About how many letters and spaces: ``low`` to ``high``."""
    low: int
    high: int


FITS, SHORT, LONG = "fits", "short", "long"


@dataclass(frozen=True)
class Fitting:
    """Whether words fit a gap. ``how``: FITS, SHORT or LONG; ``sure``: False where they are a little off and
    may fit all the same; ``by``: how many letters too short or too long, 0 where they fit; ``width``: how far
    the words reach, in the units of the gap."""
    how: str
    sure: bool
    by: int
    width: float


# --------------------------------------------------------------------------- letters

def count_letters(text: str) -> int:
    """Its letters, and every space in it."""
    return sum(c.isalpha() or c.isspace() for c in text)


def usual_width(text: str) -> float:
    """How wide *text* is, in units of ``USUAL``: its letters and every space in it."""
    return sum(USUAL.get(c, _OTHER) if c.isalpha() else _SPACE if c.isspace() else 0.0 for c in text)


# --------------------------------------------------------------------------- the hand

@dataclass(frozen=True)
class _Word:
    left: Point
    right: Point
    tall: float
    letters: int
    width: float         # usual
    at: int              # its number in the reading


def hand_of(reading: Reading, place: Callable[[float, float], Point] = lambda x, y: (x, y)) -> Optional[Hand]:
    """The hand of the page, or None where too little of it is read. *reading*: Kraken's, its words made even
    (``word_positions.straightened``), or an edition's (``WordPositionsService.editions``), each point put through
    *place* (from the photograph's pixels to units as long across as down)."""
    text = reading.text or ""
    rows: dict[int, list[_Word]] = defaultdict(list)
    for n, w in enumerate(reading.words):
        if len(w.polygon) != 4:
            continue
        a, b, c, d = (place(x, y) for x, y in w.polygon)         # top left, bottom left, bottom right, top right
        word = text[w.start:w.end]
        rows[w.line].append(_Word(((a[0] + b[0]) / 2, (a[1] + b[1]) / 2), ((c[0] + d[0]) / 2, (c[1] + d[1]) / 2),
                                  hypot(a[0] - b[0], a[1] - b[1]), count_letters(word), usual_width(word), n))
    lines = []
    for n in sorted(rows):
        row = _in_order(rows[n])
        said = [c for w in row for c in text[reading.words[w.at].start:reading.words[w.at].end] if c.isalpha()]
        if len(row) > 1 and len(said) >= _LEAST_LETTERS and sum(c in USUAL for c in said) >= _HEBREW * len(said):
            lines.append(row)
    if len(lines) < _LEAST_LINES:
        return None
    letter = median(_long(w.left, w.right) / w.letters for row in lines for w in row if w.letters)
    if letter <= 0:
        return None
    totals = [_total(row, letter) for row in lines]
    mix = sum(t[1] for t in totals) / sum(t[2] for t in totals)
    scales = [_scale(totals, n) for n in range(len(lines))]
    return Hand(
        tuple(HandLine(_middle(row), median(w.tall for w in row), scale) for row, scale in zip(lines, scales)),
        mix, _spread(lines, totals, mix, letter),
        tuple((tuple(place(x, y) for x, y in reading.words[w.at].polygon), n, text[reading.words[w.at].start:reading.words[w.at].end])
              for n, row in enumerate(lines) for w in row if w.letters), reading.origin == "fgp")


def _long(a: Point, b: Point) -> float:
    return hypot(b[0] - a[0], b[1] - a[1])


def _in_order(row: Sequence[_Word]) -> list[_Word]:
    """From the right, as Hebrew is written: along the line, whichever way it runs on the image."""
    x = sum(w.right[0] - w.left[0] for w in row)
    y = sum(w.right[1] - w.left[1] for w in row)
    return sorted(row, key=lambda w: -(w.right[0] * x + w.right[1] * y))


def _space(before: _Word, after: _Word) -> float:
    """The room between two words, the first at the right; 0 where they overlap."""
    x, y = before.right[0] - before.left[0], before.right[1] - before.left[1]
    return max(0.0, ((before.left[0] - after.right[0]) * x + (before.left[1] - after.right[1]) * y) / (hypot(x, y) or 1.0))


def _total(row: Sequence[_Word], letter: float) -> tuple[float, float, int]:
    """A line's width, its text's usual width, and its letters and spaces."""
    width = sum(_long(w.left, w.right) for w in row) + sum(min(_space(a, b), _WIDE * letter) for a, b in zip(row, row[1:]))
    return width, sum(w.width for w in row) + _SPACE * (len(row) - 1), sum(w.letters for w in row) + len(row) - 1


def _scale(totals: Sequence[tuple[float, float, int]], at: int, without: tuple[float, float] = (0.0, 0.0)) -> float:
    """How wide a letter of width 1 is in line *at*, from all the lines; *without* a part of its own (width,
    usual width): what is hidden there."""
    own = max(0.0, totals[at][0] - without[0]), max(0.0, totals[at][1] - without[1])
    size = own[0] / own[1] if own[1] >= _TELLS else 0.0
    width = usual = 0.0
    for n, (w, u, _letters) in enumerate(totals):
        weight = _ALL + exp(-abs(n - at) / _NEAR)
        if n == at:
            weight, (w, u) = _OWN, own
        elif size and w and u:
            weight *= exp(-(log(w / u / size) / _ALIKE) ** 2)
        width += weight * w
        usual += weight * u
    return width / usual if usual else 0.0


def _middle(row: Sequence[_Word]) -> tuple[Point, ...]:
    """Along the line from its left end to its right: through the middle of each word."""
    words = row[::-1]
    points = [words[0].left, *(((w.left[0] + w.right[0]) / 2, (w.left[1] + w.right[1]) / 2) for w in words), words[-1].right]
    return tuple(points)


def _spread(lines: Sequence[Sequence[_Word]], totals: Sequence[tuple[float, float, int]], mix: float, letter: float) -> float:
    """How far off the page's own words are when they are hidden, one to four of them between two others, against
    what is usual. The runs of a small page say little, and count for little."""
    off = []
    runs = [(n, row[start - 1:end + 1]) for n, row in enumerate(lines) for start in range(1, len(row) - 1)
            for end in range(start + 1, min(start + 4, len(row) - 1) + 1)]
    for n, run in runs[::max(1, len(runs) // _RUNS)]:
        spaces = [_space(a, b) for a, b in zip(run, run[1:])]
        letters = sum(w.letters for w in run[1:-1]) + len(spaces)
        if letters == len(spaces) or max(spaces) > _BROKEN * letter:
            continue
        width = sum(_long(w.left, w.right) for w in run[1:-1]) + sum(spaces)
        scale = _scale(totals, n, (width, sum(w.width for w in run[1:-1]) + _SPACE * len(spaces)))
        if scale:
            off.append((width / (scale * mix) - letters, letters))
    if not off:
        return 1.0
    usual = median(o for o, _ in off)
    total = sum((o - usual) ** 2 / (_RUN[0] + _RUN[1] * n) for o, n in off)
    wide = sqrt((total + _TRUST * _TYPICAL ** 2) / (len(off) + _TRUST)) / _TYPICAL
    return min(_MOST_SPREAD, max(0.9, wide))


def hand_by(width: float, shown: str) -> Optional[tuple[float, float, int]]:
    """The hand from a stretch of clear writing the reader marked, *width* long: (scale, mix, how many letters
    and spaces it was learned from). *shown*: what is written there, or how many it has. None for neither."""
    shown = shown.strip()
    if width <= 0:
        return None
    if shown.isascii() and shown.isdecimal():
        n = int(shown)
        return (width / (n * _MIX), _MIX, n) if n else None
    return (width / usual_width(shown), _MIX, count_letters(shown)) if any(c.isalpha() for c in shown) else None


# --------------------------------------------------------------------------- a gap

def _half(numbers: tuple[float, float], x: float, spread: float, learned: int) -> float:
    """How far off, in mean letters, the estimate of *x* of them may be; *learned*: from how many letters the
    reader showed the hand, 0 for a page that is read."""
    own = numbers[0] + numbers[1] * max(x, 1.0)
    if learned:
        own += (x / learned) ** 2 * (numbers[0] + numbers[1] * learned)
    return spread * sqrt(own)


def letters_in(width: float, scale: float, mix: float = _MIX, spread: float = 1.0, learned: int = 0) -> Letters:
    """About how many letters and spaces a gap of this *width* held."""
    x = width / (scale * mix)
    about, half = _PART * x + _ENDS if x > 0.5 else 0.0, _half(_RANGE, x, spread, learned)
    low, high = max(0, ceil(about - half)), max(0, floor(about + half))
    if low > high:                       # no whole number between them
        low = high = floor(about + 0.5)
    return Letters(max(low, 1) if high else 0, high)


def fits(text: str, width: float, scale: float, mix: float = _MIX, spread: float = 1.0, learned: int = 0) -> Optional[Fitting]:
    """Whether *text* fits a gap of this *width*; None for a text without letters. A space typed before or after
    it is part of it; where none was typed there may have been one, and it fits with or without."""
    if not any(c.isalpha() for c in text):
        return None
    usual = usual_width(text)
    n, beside = usual / mix, (not text[0].isspace()) + (not text[-1].isspace())       # n: as many mean letters
    gap, half = width / (scale * mix), _half(_FIT, n, spread, learned)
    over, under = n - gap, gap - n - beside * _SPACE / mix
    how, off = (LONG, over) if over > 0 else (SHORT, under)
    if off <= half:
        return Fitting(FITS, True, 0, usual * scale)
    return Fitting(how, off > _FAR * half, max(1, floor(off + 0.5)), usual * scale)
