# -*- coding: utf-8 -*-
"""What fits in a gap, on a manuscript's image: what the two apps' tools have in common. No page code, no Qt.

* ``page_hands``: the hand of a page on each image it may show, read from ``word_positions.db`` (on a worker);
* ``count_text`` and ``fit_text``: the answers in words;
* the geometry: which line a gap is on and how wide it is along it (``gap_of``), the word at a place
  (``word_at``), where a copy of one is laid (``laid``), the ink of a copy (``ink_of``);
* ``Laid`` and ``KeptGaps``: what the reader did on an image, and its keeping.

The estimate itself is ``shared/gap_letters.py``'s. The website's script does the same geometry in the browser
(``web/static/js/gap_tool.js``); ``tests/test_gap_tool_shared.py`` holds the two to the same numbers. The desktop's
tool is ``desktop/gap_tool.py``.

A place on an image is in shares of its width, along it and down it, as in ``shared/image_ruler.py``.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, replace
from math import atan2, cos, degrees, hypot, inf, radians, sin
from typing import Any, Callable, Mapping, Optional, Sequence

from shared.fgp_service import get_fgp_service
from shared.gap_letters import FITS, LONG, MODEL, Fitting, Hand, HandLine, Letters, fits, hand_by, hand_of, letters_in
from shared.word_positions import WORD, Mark, standing
from shared.word_positions_service import get_word_positions_service, in_widths, word_positions_enabled

ENV_ENABLED = 'GAP_TOOL_ENABLED'
MOST_KEPT = 40              # images whose copies are kept; the oldest go first
GROWN = 0.12                # how much higher and lower than its outline a word is copied: tall strokes
FONT = 2.5                  # the typed words' font size, in letters of the hand: about their own proportions
INK, PALE = (18, 58, 188), (255, 226, 120)      # a copy's ink, and over a dark ground: as nothing on a photograph is
DARK, MUCH = 115, 0.4       # of 255: a shade darker than this is dark; and so is a ground with more than this share of them

Place = tuple[float, float]
Outline = tuple[Place, ...]
Stretch = tuple[Place, Place]

#: The answers, by the names the website's script knows them by.
WORDS = {
    'range': 'About {low} to {high} letters',
    'about': 'About {n} letters',
    'upto': 'Up to {n} letters',
    'one': 'About one letter',
    'none': 'No room for a letter',
    'fits': 'Yes, they fit',
    'maylong': 'Perhaps too long',
    'mayshort': 'Perhaps too short',
    'long': 'Too long by about {n} letters',
    'long1': 'Too long by about one letter',
    'short': 'Too short: room for about {n} more letters',
    'short1': 'Too short: room for about one more letter',
    'copy': 'Copy {n}: the arrow keys move it, Delete removes it',
}


def gap_tool_enabled() -> bool:
    """On unless it is turned off."""
    return os.environ.get(ENV_ENABLED, '1').strip().lower() not in ('0', 'false', 'no', 'off')


# ---- the hand of a page ----

def page_hands(sys_id: str, volume: Any, p_num: int) -> dict[str, tuple[float, Hand]]:
    """The hand of the page on each image it may show (the provider: that image's proportions, and the hand on it),
    from its automatic reading or, on an image that has none, from an edition whose words were placed; {} where the
    words' places are not known."""
    service = get_word_positions_service() if word_positions_enabled() else None
    if service is None or not service.is_available():
        return {}
    out: dict[str, tuple[float, Hand]] = {}
    for rows in (service.readings, lambda *it: service.editions(*it, _editions(sys_id))):
        found: dict[str, tuple[float, Hand]] = {}
        for provider, fit, reading in rows(sys_id, volume, p_num):
            hand = hand_of(reading, in_widths(fit)) if provider not in out else None
            if hand and (provider not in found or len(hand.words) > len(found[provider][1].words)):
                found[provider] = fit.aspect, hand
        out.update(found)
    return out


def _editions(sys_id: str) -> list[str]:
    return [source.get('content') or '' for source in get_fgp_service().get_fgp_sources_for_fragment(sys_id)]


def as_shown(hand: Hand, aspect: float, grey: Any, width: int, height: int) -> Optional[Hand]:
    """The page's hand on the image on show, which may be the same photograph upside down; None where that cannot be
    told. *aspect*: that image's proportions; *grey*: the image itself, small, as for ``shared.word_positions.standing``."""
    way = standing([Mark(n, n + 1, WORD, tuple((x, y * aspect) for x, y in outline))
                    for n, (outline, _line, _word) in enumerate(hand.words)], grey, width, height)
    if not way and hand.loose:              # an edition's words that lie beside the writing: their widths are right
        return replace(hand, words=())
    return hand if way > 0 else turned_round(hand, aspect) if way else None


def turned_round(hand: Hand, aspect: float) -> Hand:
    """The same on an image that is upside down."""
    def turn(outline: Sequence[Place]) -> Outline:
        return tuple((1 - x, 1 / aspect - y) for x, y in outline)
    return replace(hand, lines=tuple(replace(line, middle=turn(line.middle)) for line in hand.lines),
                   words=tuple((turn(outline), line, word) for outline, line, word in hand.words))


@dataclass(frozen=True)
class Marked:
    """The hand from a stretch of writing the reader marked. ``right``: which way is right there."""
    scale: float
    mix: float
    learned: int
    right: Place


def marked(stretch: Stretch, shown: str, right: Place) -> Optional[Marked]:
    """*shown*: what is written along the stretch, or how many letters it has; None for neither."""
    got = hand_by(_long(_minus(stretch[1], stretch[0])), shown)
    return Marked(*got, right) if got else None


# ---- the answers in words ----

def count_text(got: Letters, tr: Callable[[str], str]) -> str:
    if got.high < 2:
        return tr(WORDS['one' if got.high else 'none'])
    kind = 'about' if got.low == got.high else 'upto' if got.low < 2 else 'range'
    return tr(WORDS[kind]).format(n=got.high, low=got.low, high=got.high)


def fit_text(fit: Optional[Fitting], tr: Callable[[str], str]) -> str:
    if fit is None:
        return ''
    if fit.how == FITS:
        return tr(WORDS['fits'])
    if not fit.sure:
        return tr(WORDS['maylong' if fit.how == LONG else 'mayshort'])
    return tr(WORDS[fit.how + ('1' if fit.by == 1 else '')]).format(n=fit.by)


# ---- places ----

def _minus(a: Place, b: Place) -> Place:
    return a[0] - b[0], a[1] - b[1]


def _plus(a: Place, b: Place, times: float) -> Place:
    return a[0] + b[0] * times, a[1] + b[1] * times


def _dot(a: Place, b: Place) -> float:
    return a[0] * b[0] + a[1] * b[1]


def _long(v: Place) -> float:
    return hypot(v[0], v[1])


def _unit(v: Place) -> Place:
    far = _long(v)
    return (v[0] / far, v[1] / far) if far else (1.0, 0.0)


def _degrees(v: Place) -> float:
    return degrees(atan2(v[1], v[0]))


def mean(points: Sequence[Place]) -> Place:
    return sum(x for x, _ in points) / len(points), sum(y for _, y in points) / len(points)


def on_image(p: Place, aspect: float) -> Place:
    """The nearest place that is on the image."""
    return min(1.0, max(0.0, p[0])), min(1 / aspect, max(0.0, p[1]))


def off_line(path: Sequence[Place], p: Place) -> tuple[float, Place, Place]:
    """How far a place is from a line of writing, which goes on past its ends as it ran there; where it is on it, and
    which way the writing runs there, to the right."""
    best: tuple[float, Place, Place] = (inf, p, (1.0, 0.0))
    for n in range(1, len(path)):
        way, size = _unit(_minus(path[n], path[n - 1])), _long(_minus(path[n], path[n - 1]))
        kept = min(max(_dot(_minus(p, path[n - 1]), way), -inf if n == 1 else 0.0), inf if n == len(path) - 1 else size)
        at = _plus(path[n - 1], way, kept)
        far = _long(_minus(p, at)) + 0.1 * max(0.0, -kept, kept - size)
        if far < best[0]:
            best = far, at, way
    return best


def line_of(lines: Sequence[HandLine], a: Place, b: Place) -> int:
    """The number of the line of writing a stretch from *a* to *b* is on."""
    points = a, mean((a, b)), b
    return min(range(len(lines)), key=lambda n: sum(off_line(lines[n].middle, p)[0] for p in points))


@dataclass(frozen=True)
class Gap:
    """A gap as it is measured: its ``width`` along the writing, its right end and its left, ``way`` to the right
    along the writing, how high a line is there, that line's middle (None where the reader marked the hand), and the
    hand that measures."""
    width: float
    right: Place
    left: Place
    way: Place
    tall: float
    path: Optional[Outline]
    scale: float
    mix: float
    spread: float
    learned: int

    @property
    def space(self) -> float:
        """The space between two words of this hand."""
        return MODEL['space'] * self.scale

    def letters(self) -> Letters:
        return letters_in(self.width, self.scale, self.mix, self.spread, self.learned)

    def fits(self, text: str) -> Optional[Fitting]:
        return fits(text, self.width, self.scale, self.mix, self.spread, self.learned)


def gap_of(hand: Any, gap: Optional[Stretch]) -> Optional[Gap]:
    """*hand*: the page's (``Hand``), or the reader's (``Marked``)."""
    if hand is None or gap is None:
        return None
    across = _minus(gap[1], gap[0])
    size = _long(across)
    if isinstance(hand, Hand):
        line = hand.lines[line_of(hand.lines, *gap)]
        way, tall, path = off_line(line.middle, mean(gap))[2], line.tall, line.middle
        scale, spread, learned = line.scale, hand.spread, 0
    else:
        way, tall, path, scale, spread, learned = hand.right, 2.2 * hand.scale, None, hand.scale, 1.0, hand.learned
    along = _dot(across, way)
    right, left = (gap[1], gap[0]) if along > 0 else gap
    runs = abs(along) > 0.7 * size          # else it goes down the page: its own length, its own way
    return Gap(abs(along) if runs else size, right, left, way if path and runs else _unit(_minus(right, left)), tall, path,
               scale, hand.mix, spread, learned)


def inside(p: Place, outline: Sequence[Place]) -> bool:
    hit, b = False, outline[-1]
    for a in outline:
        if (a[1] > p[1]) != (b[1] > p[1]) and p[0] < (b[0] - a[0]) * (p[1] - a[1]) / (b[1] - a[1]) + a[0]:
            hit = not hit
        b = a
    return hit


def word_at(hand: Hand, p: Place) -> int:
    """The number of the word at a place, -1 for none: outlines overlap, so the one whose middle is nearest."""
    there = [n for n, (outline, _line, _word) in enumerate(hand.words) if inside(p, outline)]
    return min(there, key=lambda n: _long(_minus(p, mean(hand.words[n][0]))), default=-1)


def under(hand: Hand, a: Place, b: Place) -> Optional[tuple[str, Stretch]]:
    """The words of the page under a stretch from *a* to *b*: of the line it is on, those whose middle it passes.
    Their text, and the stretch from the end of the first to the end of the last."""
    n = line_of(hand.lines, a, b)
    far, _at, way = off_line(hand.lines[n].middle, mean((a, b)))
    if far > hand.lines[n].tall:
        return None
    ends = sorted((_dot(a, way), _dot(b, way)))
    some = [(outline, word) for outline, line, word in hand.words if line == n and ends[0] < _dot(mean(outline), way) < ends[1]]
    if not some:
        return None
    first, last = some[0][0], some[-1][0]
    return ' '.join(word for _outline, word in some), (mean(first[2:4]), mean(last[0:2]))


# ---- copies ----

@dataclass(frozen=True)
class Piece:
    """A copy: the outline it was taken from, its middle now, and how many degrees it is turned from how it stood."""
    outline: Outline
    at: Place
    turn: float = 0.0


def grown(outline: Outline, by: float = GROWN) -> Outline:
    """A word's outline (top left, bottom left, bottom right, top right), a little higher and lower."""
    a, b, c, d = outline
    up, other = _minus(a, b), _minus(d, c)
    return _plus(a, up, by), _plus(b, up, -by), _plus(c, other, -by), _plus(d, other, by)


def box_of(outline: Sequence[Place]) -> tuple[float, float, float, float]:
    xs, ys = zip(*outline)
    return min(xs), min(ys), max(xs), max(ys)


def middle_of(outline: Sequence[Place]) -> Place:
    left, top, right, bottom = box_of(outline)
    return (left + right) / 2, (top + bottom) / 2


def piece_now(piece: Piece) -> Outline:
    """Its outline where it lies."""
    x, y = middle_of(piece.outline)
    c, s = cos(radians(piece.turn)), sin(radians(piece.turn))
    return tuple((piece.at[0] + (px - x) * c - (py - y) * s, piece.at[1] + (px - x) * s + (py - y) * c) for px, py in piece.outline)


def _reach(points: Sequence[Place], way: Place) -> tuple[float, float]:
    along = [_dot(p, way) for p in points]
    return min(along), max(along)


def laid(outline: Outline, way: Optional[Place], gap: Optional[Gap], pieces: Sequence[Piece], aspect: float) -> Piece:
    """Where a new copy goes: into the gap, after those that are in it already, on the line of the writing and turned
    as it runs; without a gap, or for a piece much higher than a line, beside the place it came from. *way*: how the
    writing ran where it was taken, None for a piece of the image."""
    left, top, right, bottom = box_of(outline)
    middle, tall = middle_of(outline), bottom - top
    if gap is None or tall > 3 * gap.tall:
        down = 0.8 if bottom + 0.8 * tall < 1 / aspect else -0.8
        return Piece(outline, on_image((middle[0] - 0.3 * tall, middle[1] + down * tall), aspect))
    run, down_line = gap.way, (-gap.way[1], gap.way[0])
    ends = _dot(gap.left, run), _dot(gap.right, run)
    centre = mean((gap.left, gap.right))
    level = _dot(off_line(gap.path, centre)[1] if gap.path else centre, down_line)
    free = ends[1]
    for piece in pieces:
        there = _reach(piece_now(piece), run)
        if abs(_dot(piece.at, down_line) - level) < 0.6 * gap.tall and there[1] > ends[0] and there[0] < ends[1]:
            free = min(free, there[0] - gap.space)
    turn = _degrees(run) - _degrees(way) if way else 0.0
    turn += -360 if turn > 180 else 360 if turn < -180 else 0
    piece = Piece(outline, middle, turn)
    at = free - (_reach(piece_now(piece), run)[1] - _dot(middle, run))
    return replace(piece, at=(run[0] * at + down_line[0] * level, run[1] * at + down_line[1] * level))


def covered(gap: Optional[Gap], pieces: Sequence[Piece]) -> bool:
    """Do copies lie in the gap: then they are seen alone there, without its line and the typed words over them."""
    if gap is None:
        return False
    for piece in pieces:
        there = _minus(piece.at, gap.left)
        if 0 < _dot(there, gap.way) < gap.width and abs(_dot(there, (-gap.way[1], gap.way[0]))) < gap.tall:
            return True
    return False


def words_from(gap: Gap, fit: Fitting, text: str) -> Place:
    """Where the typed words begin, at the gap's right end: a space away from it where there is room for one and none
    was typed."""
    away = 0.0 if text[:1].isspace() else max(0.0, min((gap.width - fit.width) / 2, gap.space))
    return _plus(gap.right, gap.way, -away)


def ink_of(rgba: Any, colour: tuple[int, int, int]) -> Any:
    """The ink of a piece of the image in *colour*, and nothing of the parchment. *rgba*: its pixels, a row for each
    (red, green, blue, and how much of it is of the piece); the same shape comes back."""
    import numpy as np
    rgba = np.asarray(rgba, np.uint8).reshape(-1, 4)
    grey = _grey(rgba)
    shades = np.floor(grey[rgba[:, 3] > 250] + 0.5).astype(np.intp)
    up_to = np.bincount(shades, minlength=256).cumsum()

    def at(share: float) -> int:            # the least shade that so many of the pixels are no lighter than
        return int(np.searchsorted(up_to, share * up_to[-1]))
    ink, paper = at(0.02), at(0.8)
    light, dark = paper - 0.25 * (paper - ink), paper - 0.65 * (paper - ink)
    much = np.clip((light - grey) / (light - dark), 0.0, 1.0) if light > dark else np.zeros(len(grey))
    out = np.empty_like(rgba)
    out[:, :3] = colour
    out[:, 3] = np.floor(rgba[:, 3] * much + 0.5)
    return out


def _grey(pixels: Any) -> Any:
    # In this order, as the script sums them: a half is rounded the same way.
    return 0.299 * pixels[..., 0] + 0.587 * pixels[..., 1] + 0.114 * pixels[..., 2]


def is_dark(piece: Piece, grey: Any) -> bool:
    """Is the image dark under a copy: the hole shows a dark table, or Cambridge's blue ground, on which blue ink is not
    seen. A good part of it is enough: the rest of the copy, on the parchment, can be read in either colour. *grey*: the
    image's shades, small, by rows."""
    high, wide = grey.shape
    left, top, right, bottom = (int(v * wide // 1) for v in box_of(piece_now(piece)))
    there = grey[max(0, top):max(0, bottom + 1), max(0, left):max(0, right + 1)]
    return there.size > 0 and float((there < DARK).mean()) > MUCH


# ---- what the reader did on an image ----

@dataclass(frozen=True)
class Laid:
    """The hand the reader marked, the gap, and the copies, from the lowest."""
    hand: Optional[Marked] = None
    gap: Optional[Stretch] = None
    pieces: tuple[Piece, ...] = ()

    def __bool__(self) -> bool:
        return bool(self.hand or self.gap or self.pieces)

    def kept(self) -> dict[str, Any]:
        """As it is written: places alone, nothing of the image."""
        hand = self.hand
        return {'hand': {'scale': hand.scale, 'mix': hand.mix, 'learned': hand.learned, 'right': list(hand.right)} if hand else None,
                'gap': [list(end) for end in self.gap] if self.gap else None,
                'pieces': [{'poly': [list(p) for p in piece.outline], 'at': list(piece.at), 'turn': piece.turn} for piece in self.pieces]}

    @classmethod
    def read(cls, one: Any) -> "Laid":
        """What ``kept`` wrote; nothing where it is not as it was written."""
        try:
            hand, gap = one.get('hand'), one.get('gap')
            pieces = tuple(Piece(_places(p['poly']), *_places([p['at']]), float(p['turn'])) for p in one.get('pieces') or ())
            return cls(Marked(float(hand['scale']), float(hand['mix']), int(hand['learned']), *_places([hand['right']])) if hand else None,
                       _places(gap)[:2] if gap else None, pieces)  # type: ignore[arg-type]
        except (AttributeError, KeyError, TypeError, ValueError):
            return cls()


def _places(rows: Any) -> Outline:
    return tuple((float(x), float(y)) for x, y in rows)


class KeptGaps:
    """What the reader did on each image, the last ``MOST_KEPT`` of them. *read* and *write*: where they are kept, as
    one dictionary."""

    def __init__(self, read: Callable[[], Any], write: Callable[[dict], Any]) -> None:
        self._read, self._write = read, write

    def _all(self) -> dict[str, Any]:
        got = self._read()
        return dict(got) if isinstance(got, Mapping) else {}

    def get(self, key: str) -> Laid:
        return Laid.read(self._all().get(key))

    def set(self, key: str, one: Laid) -> None:
        kept = self._all()
        kept.pop(key, None)
        if one:
            kept[key] = one.kept()          # the newest last
        self._write({name: kept[name] for name in list(kept)[-MOST_KEPT:]})


__all__ = ['ENV_ENABLED', 'FONT', 'INK', 'PALE', 'WORDS', 'Gap', 'KeptGaps', 'Laid', 'Marked', 'Piece', 'Place',
           'as_shown', 'box_of', 'count_text', 'covered', 'fit_text', 'gap_of', 'gap_tool_enabled', 'grown', 'ink_of',
           'inside', 'is_dark', 'laid', 'line_of', 'marked', 'mean', 'middle_of', 'off_line', 'on_image', 'page_hands',
           'piece_now', 'turned_round', 'under', 'word_at', 'words_from']
