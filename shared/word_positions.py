# -*- coding: utf-8 -*-
"""Where a transcription's words and lines are on the photograph: the matching and the geometry,
for both apps. No database, no user interface (``shared/word_positions_service.py`` reads the file).

A position belongs to one text and one photograph. Two rules keep it there:

* **Text.** ``marks_for`` puts positions on the text they were made from as they are, and on any
  other text only word by word, where the words themselves agree. A word that finds no partner gets
  its line's place; a line that finds none gets nothing; and a page whose words do not agree gets
  nothing at all, since it may be another page.
* **Image.** ``Fit`` carries a point of the photograph to the image on screen, as a fraction of that
  image's width and height, so its size and zoom do not matter. A photograph without a ``Fit`` to
  the image shown has no place on it.

The text is never changed: marks are offsets into it, and the folding below is for comparing only.
"""
from __future__ import annotations

import re
from bisect import bisect_right
from collections import Counter, defaultdict
from dataclasses import dataclass, field, replace
from math import hypot, inf
from statistics import median
from typing import Any, Iterable, Optional, Sequence

from rapidfuzz.distance import Levenshtein

WORD = "word"
LINE = "line"

Point = tuple[float, float]
Polygon = tuple[Point, ...]

_FINALS = str.maketrans("ךםןףץ", "כמנפצ")
_TOKEN = re.compile(r"\S+")

# A page is accepted when this many of its words agree with the reading's, or this share of a page
# with fewer words. See the wrong-page control in tests/test_word_positions.py.
MIN_WORDS = 10
MIN_SHARE = 0.4
_SURE = 0.75          # a word this alike, of three letters or more, counts toward accepting the page
_ALIKE = 0.5          # a word this alike is the same word, on a line already matched
_LINE_ALIKE = 0.45    # the share of the shorter line's letter pairs that both lines have


def letters(text: str) -> str:
    """The letters that two readings of one word are compared by. For comparing only."""
    return "".join(c for c in text if c.isalpha()).translate(_FINALS).casefold()


@dataclass(frozen=True)
class PlacedWord:
    start: int
    end: int
    line: int
    polygon: Polygon


@dataclass(frozen=True)
class PlacedLine:
    start: int
    end: int
    polygon: Optional[Polygon]


@dataclass(frozen=True)
class Reading:
    """One text with the places of its lines and words, in pixels of one photograph. Offsets are
    into ``text``; ``text`` is None for an edition's positions, which are known by the text's hash."""
    origin: str
    text: Optional[str]
    lines: tuple[PlacedLine, ...]
    words: tuple[PlacedWord, ...]


@dataclass(frozen=True)
class Mark:
    """One stretch of the shown text and its place. ``level`` is WORD, or LINE when only the line's
    place is known."""
    start: int
    end: int
    level: str
    polygon: Polygon


@dataclass(frozen=True)
class Fit:
    """Photograph pixels to fractions of the shown image: ``u = a*x + b*y + c``, ``v = d*x + e*y + f``.
    ``aspect`` is the shown image's width / height, by which the page checks what it loaded."""
    a: float
    b: float
    c: float
    d: float
    e: float
    f: float
    aspect: float

    @classmethod
    def same_photo(cls, width: float, height: float, rotation: int = 0) -> "Fit":
        """The shown image is the whole photograph, turned *rotation* degrees clockwise."""
        turn = rotation % 360
        w, h = float(width), float(height)
        if turn == 0:
            return cls(1 / w, 0.0, 0.0, 0.0, 1 / h, 0.0, w / h)
        if turn == 90:
            return cls(0.0, -1 / h, 1.0, 1 / w, 0.0, 0.0, h / w)
        if turn == 180:
            return cls(-1 / w, 0.0, 1.0, 0.0, -1 / h, 1.0, w / h)
        if turn == 270:
            return cls(0.0, 1 / h, 0.0, -1 / w, 0.0, 1.0, h / w)
        raise ValueError(f"rotation {rotation}: a whole photograph is turned by quarter turns")

    def point(self, x: float, y: float) -> Point:
        return self.a * x + self.b * y + self.c, self.d * x + self.e * y + self.f

    def polygon(self, points: Iterable[Point]) -> Optional[Polygon]:
        """The polygon on the shown image, or None when its centre is outside it: a crop cut it off."""
        out = tuple(self.point(x, y) for x, y in points)
        if not out:
            return None
        u = sum(p[0] for p in out) / len(out)
        v = sum(p[1] for p in out) / len(out)
        if not (0.0 <= u <= 1.0 and 0.0 <= v <= 1.0):
            return None
        return tuple((min(1.0, max(0.0, x)), min(1.0, max(0.0, y))) for x, y in out)


def aspect_agrees(expected: float, width: float, height: float, tolerance: float = 0.015) -> bool:
    """Is an image of this size the one the fit was made for? Sizes may differ; proportions may not."""
    if not (expected > 0 and width > 0 and height > 0):
        return False
    return abs((width / height) / expected - 1.0) <= tolerance

def standing(marks: Iterable[Mark], grey: Any, width: int, height: int) -> int:
    """Whether the image on screen is the right way up for *marks* (polygons as fractions of it): 1, or
    -1 when it is upside down, or 0 when it does not look right and cannot be told.

    A library's own image of a page is sometimes the same photograph upside down, which its proportions
    do not show. Its words do: they lie on ink. *grey* is the image in shades of grey, row by row,
    about 400 pixels wide. Measured on 988 images of known pages: none of them was misjudged, and turned
    upside down 965 were told, 21 were unclear and 2 were missed. With fewer than five words nothing can be
    told, and the fit is trusted."""
    import numpy as np
    boxes = np.array([(min(xs), min(ys), max(xs), max(ys)) for xs, ys in
                      {tuple(zip(*m.polygon)) for m in marks if m.level == WORD}], dtype=float)
    if len(boxes) < 5:
        return 1
    shades = np.frombuffer(grey, np.uint8).reshape(height, width).astype(float)
    sums = np.pad(shades.cumsum(0).cumsum(1), ((1, 0), (1, 0)))
    reach = 9
    top, left = np.maximum(np.arange(height) - reach, 0), np.maximum(np.arange(width) - reach, 0)
    bottom, right = np.minimum(np.arange(height) + reach + 1, height), np.minimum(np.arange(width) + reach + 1, width)
    whole = (sums[np.ix_(bottom, right)] - sums[np.ix_(top, right)]
             - sums[np.ix_(bottom, left)] + sums[np.ix_(top, left)])
    around = whole / np.outer(bottom - top, right - left)
    ink = np.pad(np.clip(around - shades, 0, 40).cumsum(0).cumsum(1), ((1, 0), (1, 0)))

    def under(b: Any) -> float:
        trim = (b[:, 3] - b[:, 1]) / 5
        x0, x1 = (np.clip(np.floor(b[:, k] * width + 0.5), 0, width).astype(int) for k in (0, 2))
        y0, y1 = (np.clip(np.floor(v * height + 0.5), 0, height).astype(int) for v in (b[:, 1] + trim, b[:, 3] - trim))
        some = (x1 > x0) & (y1 > y0)
        x0, x1, y0, y1 = x0[some], x1[some], y0[some], y1[some]
        size = float(((x1 - x0) * (y1 - y0)).sum())
        return float((ink[y1, x1] - ink[y0, x1] - ink[y1, x0] + ink[y0, x0]).sum()) / size if size else 0.0
    ratio = under(boxes) / (under(1 - boxes[:, [2, 3, 0, 1]]) + 0.1)
    if not ink[-1, -1]:
        return 1
    return 1 if ratio >= 1 else -1 if ratio < 0.75 else 0


def turned_round(marks: Iterable[Mark]) -> tuple[Mark, ...]:
    return tuple(Mark(m.start, m.end, m.level, tuple((1 - x, 1 - y) for x, y in m.polygon)) for m in marks)


# --------------------------------------------------------------------------- matching

@dataclass
class _Word:
    start: int
    end: int
    key: str


@dataclass
class _Line:
    start: int
    end: int
    words: list[_Word] = field(default_factory=list)
    pairs: Counter = field(default_factory=Counter)


def _pairs(words: Sequence[_Word]) -> Counter:
    joined = "".join(w.key for w in words)
    return Counter(joined[i:i + 2] for i in range(len(joined) - 1))


def _shown_lines(text: str) -> list[_Line]:
    lines, at = [], 0
    for raw in text.split("\n"):
        line = _Line(at, at + len(raw))
        for m in _TOKEN.finditer(raw):
            key = letters(m.group())
            if key:
                line.words.append(_Word(at + m.start(), at + m.end(), key))
        line.pairs = _pairs(line.words)
        lines.append(line)
        at += len(raw) + 1
    return lines


def _reading_lines(reading: Reading) -> list[_Line]:
    text = reading.text or ""
    lines = [_Line(pl.start, pl.end) for pl in reading.lines]
    for w in reading.words:
        key = letters(text[w.start:w.end])
        if key and 0 <= w.line < len(lines):
            lines[w.line].words.append(_Word(w.start, w.end, key))
    for line in lines:
        line.pairs = _pairs(line.words)
    return lines


def _line_scores(shown: list[_Line], read: list[_Line]) -> dict[tuple[int, int], float]:
    """How much of the shorter line's letter pairs the other line has, for lines that share any."""
    where: dict[str, list[tuple[int, int]]] = defaultdict(list)
    for j, line in enumerate(read):
        for pair, n in line.pairs.items():
            where[pair].append((j, n))
    shared: Counter = Counter()
    for i, line in enumerate(shown):
        for pair, n in line.pairs.items():
            for j, m in where.get(pair, ()):
                shared[i, j] += min(n, m)
    size_s = [sum(line.pairs.values()) for line in shown]
    size_r = [sum(line.pairs.values()) for line in read]
    return {(i, j): n / min(size_s[i], size_r[j]) for (i, j), n in shared.items()
            if min(size_s[i], size_r[j]) >= 3}


def _pair_lines(shown: list[_Line], read: list[_Line]) -> list[tuple[int, int]]:
    """Which shown line is which read line. A line may take part twice, where one text breaks a line
    the other does not; neighbours that agree speak for a doubtful pair."""
    scores = _line_scores(shown, read)

    def supported(i: int, j: int) -> float:
        near = max(scores.get((i + 1, j + 1), 0.0), scores.get((i - 1, j - 1), 0.0))
        return scores[i, j] + 0.25 * near

    ranked = sorted(((supported(i, j), scores[i, j], i, j) for i, j in scores),
                    key=lambda r: (-r[0], r[2], r[3]))
    room_s = [len(line.words) for line in shown]
    room_r = [len(line.words) for line in read]
    pairs = []
    for rank, score, i, j in ranked:
        if score < _LINE_ALIKE and rank < _LINE_ALIKE + 0.2:
            continue
        need = min(len(shown[i].words), len(read[j].words))
        if not need or min(room_s[i], room_r[j]) < max(1, 0.6 * need):
            continue
        pairs.append((i, j))
        room_s[i] -= need
        room_r[j] -= need
    return pairs


def _alike(a: str, b: str) -> float:
    if a == b:
        return 1.0
    if min(len(a), len(b)) < 2:
        return 0.0
    return Levenshtein.normalized_similarity(a, b)


def _pair_words(shown: list[_Word], read: list[_Word]) -> list[tuple[list[int], list[int], float]]:
    """The two word rows side by side: one word to one, or one to two where a space was read
    differently. Each entry is (shown words, read words, how alike)."""
    n, m = len(shown), len(read)
    best = [[0.0] * (m + 1) for _ in range(n + 1)]
    step: list[list[Optional[tuple[int, int]]]] = [[None] * (m + 1) for _ in range(n + 1)]
    for i in range(n + 1):
        for j in range(m + 1):
            if i == 0 and j == 0:
                continue
            value, how = -1.0, None
            if i and best[i - 1][j] > value:
                value, how = best[i - 1][j], (1, 0)
            if j and best[i][j - 1] > value:
                value, how = best[i][j - 1], (0, 1)
            for di, dj in ((1, 1), (1, 2), (2, 1)):
                if i < di or j < dj:
                    continue
                s = _alike("".join(w.key for w in shown[i - di:i]), "".join(w.key for w in read[j - dj:j]))
                if s < _ALIKE or (di + dj > 2 and s < _SURE):
                    continue
                gain = best[i - di][j - dj] + s * (di + dj) / 2
                if gain > value:
                    value, how = gain, (di, dj)
            best[i][j], step[i][j] = value, how
    out, i, j = [], n, m
    while i or j:
        di, dj = step[i][j]
        if di and dj:
            s = _alike("".join(w.key for w in shown[i - di:i]), "".join(w.key for w in read[j - dj:j]))
            out.append((list(range(i - di, i)), list(range(j - dj, j)), s))
        i, j = i - di, j - dj
    return out[::-1]


def _hull(polygons: Sequence[Polygon]) -> Polygon:
    """One polygon round several: the convex hull."""
    points = sorted({p for poly in polygons for p in poly})
    if len(points) < 3:
        return tuple(points)

    def half(pts):
        out: list[Point] = []
        for p in pts:
            while len(out) >= 2 and ((out[-1][0] - out[-2][0]) * (p[1] - out[-2][1])
                                     - (out[-1][1] - out[-2][1]) * (p[0] - out[-2][0])) <= 0:
                out.pop()
            out.append(p)
        return out[:-1]
    return tuple(half(points) + half(points[::-1]))


def _own_marks(text: str, reading: Reading) -> list[Mark]:
    marks = [Mark(w.start, w.end, WORD, w.polygon) for w in reading.words
             if 0 <= w.start < w.end <= len(text)]
    placed = {w.line for w in reading.words}
    marks += [Mark(pl.start, pl.end, LINE, pl.polygon) for n, pl in enumerate(reading.lines)
              if n not in placed and pl.polygon and 0 <= pl.start < pl.end <= len(text)]
    return sorted(marks, key=lambda m: (m.start, m.end))


def marks_for(text: str, reading: Reading, same_text: bool = False) -> list[Mark]:
    """The places of the shown *text*'s words, from *reading*, in photograph pixels.

    *same_text*: the caller knows (by its hash) that the reading's offsets are this text's. A
    reading that carries its own text is compared here. Every other text is matched word by word,
    and gets nothing when too few words agree."""
    if not text:
        return []
    if same_text or (reading.text is not None and reading.text == text):
        return _own_marks(text, reading)
    if reading.text is None:
        return []

    shown, read = _shown_lines(text), _reading_lines(reading)
    polygon_of = {(w.start, w.end): w.polygon for w in reading.words}
    groups: dict[int, set[int]] = defaultdict(set)
    for i, j in _pair_lines(shown, read):
        groups[i].add(j)

    # Shown lines that share a read line are matched together, in their order on the page.
    joined: list[tuple[list[int], set[int]]] = []
    for i in sorted(groups):
        hit = [g for g in joined if g[1] & groups[i]]
        merged = ([i], set(groups[i]))
        for g in hit:
            merged = (g[0] + merged[0], g[1] | merged[1])
            joined.remove(g)
        joined.append((sorted(merged[0]), merged[1]))

    marks: list[Mark] = []
    sure = 0
    total = sum(1 for line in shown for w in line.words if len(w.key) >= 3)
    for lines_s, lines_r in joined:
        words_s = [w for i in lines_s for w in shown[i].words]
        words_r = [(j, w) for j in sorted(lines_r) for w in read[j].words]
        found: dict[int, tuple[int, Polygon]] = {}
        for s_idx, r_idx, alike in _pair_words(words_s, [w for _, w in words_r]):
            shape = _hull([polygon_of[words_r[k][1].start, words_r[k][1].end] for k in r_idx])
            for k in s_idx:
                found[k] = (words_r[r_idx[0]][0], shape)
            if alike >= _SURE and any(len(words_s[k].key) >= 3 for k in s_idx):
                sure += len(s_idx)
        if not found:
            continue
        for k, w in enumerate(words_s):
            if k in found:
                marks.append(Mark(w.start, w.end, WORD, found[k][1]))
                continue
            near = min(found, key=lambda q: (abs(q - k), q))
            outline = reading.lines[found[near][0]].polygon
            if outline:
                marks.append(Mark(w.start, w.end, LINE, outline))
    if sure < MIN_WORDS and not (total and sure >= 3 and sure >= MIN_SHARE * total):
        return []
    if total and sure < 0.2 * total:
        return []
    return sorted(marks, key=lambda m: (m.start, m.end))


# --------------------------------------------------------------------------- neat shapes

# How far Kraken's cut of a word stops short of it, in widths of a letter: at its right, where a Hebrew
# word begins, and at its left. The medians against 59,538 words that FGP's editors placed by hand.
_SHORT_RIGHT = 0.7
_SHORT_LEFT = 0.2


def straightened(reading: Reading) -> Reading:
    """*reading* with the words of each line as even boxes along it, and its line as one band.

    A recogniser's cuts are uneven: each has its own slant and height, and stops short of the word's
    edges. Here a box follows the writing round it and has the line's usual height, and its ends are
    moved out by what the cuts miss, never as far as the next word. For polygons of four points, in
    the order top left, bottom left, bottom right, top right of a line the right way up; a line with
    another shape in it stays as it is."""
    rows: dict[int, list[int]] = defaultdict(list)
    for k, w in enumerate(reading.words):
        rows[w.line].append(k)
    boxes = {n: [reading.words[k].polygon for k in row] for n, row in rows.items()
             if 0 <= n < len(reading.lines) and all(len(reading.words[k].polygon) == 4 for k in row)}
    along = {n: (sum(q[3][0] + q[2][0] - q[0][0] - q[1][0] for q in quads),
                 sum(q[3][1] + q[2][1] - q[0][1] - q[1][1] for q in quads)) for n, quads in boxes.items()}
    page = hypot(sum(x for x, _ in along.values()), sum(y for _, y in along.values())) or 1.0
    page_x, page_y = (sum(v[i] for v in along.values()) / page for i in (0, 1))
    words, lines = list(reading.words), list(reading.lines)
    for n, quads in boxes.items():
        # The line's direction. A short line has little of its own to show, so the page's counts too.
        tall = median(hypot(q[1][0] - q[0][0], q[1][1] - q[0][1]) + hypot(q[2][0] - q[3][0], q[2][1] - q[3][1])
                      for q in quads) / 2
        x, y = along[n]
        if x * page_x + y * page_y > 0.8 * hypot(x, y):
            x, y = x + 4 * tall * page_x, y + 4 * tall * page_y
        size = hypot(x, y)
        if not (size and tall):
            continue
        x, y = x / size, y / size
        # Each word as its two ends along the line, and its middle and half height across it.
        flat = []
        for k, q in zip(rows[n], quads):
            u = [px * x + py * y for px, py in q]
            v = [py * x - px * y for px, py in q]
            flat.append([(u[0] + u[1]) / 2, (u[2] + u[3]) / 2, sum(v) / 4, (v[1] + v[2] - v[0] - v[3]) / 4, k])
        flat.sort(key=lambda f: (f[0] + f[1], f[4]))
        half = median(f[3] for f in flat) * 1.08
        if half <= 0 or any(f[1] <= f[0] for f in flat):
            continue
        letters_in = sum(max(0.3, words[f[4]].end - words[f[4]].start - _SHORT_RIGHT - _SHORT_LEFT) for f in flat)
        letter = min(sum(f[1] - f[0] for f in flat) / letters_in, 2.5 * half)
        ends = []
        for i, f in enumerate(flat):
            before = f[0] - flat[i - 1][1] if i else inf
            after = flat[i + 1][0] - f[1] if i + 1 < len(flat) else inf
            ends.append((f[0] - max(0.0, min(_SHORT_LEFT * letter, 0.2 * before)),
                         f[1] + max(0.0, min(_SHORT_RIGHT * letter, 0.7 * after))))
        top, bottom = [], []
        for (lo, hi), f in zip(ends, flat):
            level, slope = _run_of_line(flat, (f[0] + f[1]) / 2, 5 * half)
            here = [(at, level + slope * (at - (f[0] + f[1]) / 2)) for at in (lo, hi)]
            above, below = ([(at * x - (v + side) * y, at * y + (v + side) * x) for at, v in here]
                            for side in (-half, half))
            words[f[4]] = replace(words[f[4]], polygon=(above[0], below[0], below[1], above[1]))
            top += above
            bottom += below
        # The band bends at each word's middle and ends with the line.
        def edge(points: list[Point]) -> list[Point]:
            middles = [((a[0] + b[0]) / 2, (a[1] + b[1]) / 2) for a, b in zip(points[::2], points[1::2])]
            return points[:1] + (middles if len(middles) > 1 else []) + points[-1:]
        lines[n] = replace(lines[n], polygon=tuple(edge(top) + edge(bottom)[::-1]))
    return replace(reading, lines=tuple(lines), words=tuple(words))


def _run_of_line(flat: Sequence[Sequence[float]], at: float, reach: float) -> tuple[float, float]:
    """The middle of the writing at *at* and its slope there, from the words round it; near and long
    words count most."""
    total = su = sv = suu = suv = 0.0
    for lo, hi, middle, _half, _k in flat:
        u = (lo + hi) / 2 - at
        weight = (hi - lo) / (1 + (u / reach) ** 2) ** 2
        total += weight
        su += weight * u
        sv += weight * middle
        suu += weight * u * u
        suv += weight * u * middle
    # A slope needs words apart from each other; the last term holds it level where there are none.
    slope = (suv - su * sv / total) / (suu - su * su / total + total * (reach / 5) ** 2)
    return (sv - slope * su) / total, slope


# --------------------------------------------------------------------------- for the screen

def on_image(marks: Iterable[Mark], fit: Fit) -> list[Mark]:
    """The marks with their places on the shown image; those the image does not show are left out."""
    out = []
    for m in marks:
        shape = fit.polygon(m.polygon)
        if shape:
            out.append(Mark(m.start, m.end, m.level, shape))
    return out


def line_columns(text: str, marks: Iterable[Mark]) -> list[tuple[int, int, int, Mark]]:
    """(line, start, end, mark), the offsets inside the line in characters. A mark that runs over a
    line break is given for each of its lines."""
    starts = [0]
    for m in re.finditer("\n", text):
        starts.append(m.end())
    ends = [s - 1 for s in starts[1:]] + [len(text)]
    out = []
    for mark in marks:
        row = bisect_right(starts, mark.start) - 1
        while row < len(starts) and starts[row] < mark.end:
            a, b = max(mark.start, starts[row]), min(mark.end, ends[row])
            if a < b:
                out.append((row, a - starts[row], b - starts[row], mark))
            row += 1
    return out


def utf16_columns(text: str, marks: Iterable[Mark]) -> list[tuple[int, int, int, Mark]]:
    """``line_columns`` in UTF-16 units, as JavaScript counts them."""
    lines = text.split("\n")

    def units(s: str) -> int:
        return len(s) + sum(1 for c in s if ord(c) > 0xFFFF)

    return [(row, units(lines[row][:a]), units(lines[row][:b]), mark)
            for row, a, b, mark in line_columns(text, marks)]


Row = tuple[int, int, int, Mark]      # as line_columns and utf16_columns give them


def marks_at(rows: Sequence[Row], u: float, v: float) -> list[int]:
    """Which marks are at a point of the image: the word there; else the words known only by the
    line there; else the word within half its own height, between two lines or two words. The
    website's script does the same (``marksAt`` in web/static/js/word_positions.js)."""
    word, off, line, near, reach = -1, float("inf"), [], -1, 1.0
    for i, (_row, _start, _end, mark) in enumerate(rows):
        xs, ys = [p[0] for p in mark.polygon], [p[1] for p in mark.polygon]
        left, right, top, bottom = min(xs), max(xs), min(ys), max(ys)
        if _inside(u, v, mark.polygon):
            if mark.level != WORD:
                line.append(i)
                continue
            d = (abs(2 * u - left - right) / ((right - left) or 1)
                 + abs(2 * v - top - bottom) / ((bottom - top) or 1))
            if d < off:
                word, off = i, d
        elif mark.level == WORD:
            half = min(right - left, bottom - top) / 2
            far = max(left - u, u - right, top - v, v - bottom, 0.0) / half if half else 1.0
            if far < reach:
                near, reach = i, far
    found = word if word >= 0 else line[0] if line else near
    if found < 0:
        return []
    return [i for i, row in enumerate(rows) if row[3].polygon == rows[found][3].polygon]      # words can share a place


def _inside(u: float, v: float, polygon: Polygon) -> bool:
    hit, (xj, yj) = False, polygon[-1]
    for xi, yi in polygon:
        if (yi > v) != (yj > v) and u < (xj - xi) * (v - yi) / (yj - yi) + xi:
            hit = not hit
        xj, yj = xi, yi
    return hit


def next_mark(rows: Sequence[Row], at: int, move: str) -> int:
    """The mark an arrow key goes to from *at* (-1: none yet). *move*: ``next`` and ``previous``
    along the text, ``first``, ``last``, and ``up`` and ``down`` to the nearest word of the nearest
    line that has any."""
    if not rows:
        return -1
    if at < 0 or move == "first":
        return 0
    if move == "last":
        return len(rows) - 1
    if move == "next":
        return min(len(rows) - 1, at + 1)
    if move == "previous":
        return max(0, at - 1)
    here = rows[at]
    beyond = rows[at + 1:] if move == "down" else rows[:at][::-1]
    goal = next((r[0] for r in beyond if r[0] != here[0]), None)
    if goal is None:
        return at
    return min((i for i, r in enumerate(rows) if r[0] == goal), key=lambda i: abs(rows[i][1] - here[1]))


# --------------------------------------------------------------------------- how a place is shown

ENLARGE_NO, ENLARGE_WORD, ENLARGE_CORNER = "no", "word", "corner"
ZOOM_LEAST, ZOOM_MOST, ZOOM_STEP = 1.5, 4.0, 0.5
_TALL = 36.0            # a word this tall on the screen, in pixels, is as large as it need be before it grows


@dataclass(frozen=True)
class Look:
    """The reader's choices: where the word is enlarged, how much, and whether its line has a band."""
    enlarge: str = ENLARGE_NO
    zoom: float = 2.5
    line: bool = True

    @classmethod
    def of(cls, saved: Any) -> "Look":
        """From the settings, where anything may stand: what is not a choice is the default."""
        saved = saved if isinstance(saved, dict) else {}
        enlarge, zoom, line = saved.get("enlarge"), saved.get("zoom"), saved.get("line")
        known = isinstance(zoom, (int, float)) and not isinstance(zoom, bool) and ZOOM_LEAST <= zoom <= ZOOM_MOST
        return cls(enlarge if enlarge in (ENLARGE_NO, ENLARGE_WORD, ENLARGE_CORNER) else cls.enlarge,
                   float(zoom) if known else cls.zoom, line if isinstance(line, bool) else cls.line)

    def saved(self) -> dict[str, Any]:
        return {"enlarge": self.enlarge, "zoom": self.zoom, "line": self.line}


def growth(width: float, height: float, room: float, zoom: float) -> float:
    """How many times larger a word is drawn in its place. *width*, *height*: its size on the screen;
    *room*: the width there is. A word already large grows less, so that it hides less; 1.0 where
    growing would hardly show."""
    if not (width > 0 and height > 0):
        return 1.0
    times = min(zoom, zoom * _TALL / height, 0.95 * room / width)
    return times if times >= 1.15 else 1.0


def line_band(boxes: Sequence[Sequence[float]], at: int) -> Polygon:
    """The band along the line of the image that word *at* is on. *boxes*: (left, top, right, bottom),
    in pixels, of the words of its line of text, in their order there. The band goes on from the word
    to its neighbours for as long as they stand beside one another: a line of the text may be
    written on two lines of the page, or across two columns."""
    line = [boxes[at]]
    for way in (range(at + 1, len(boxes)), range(at - 1, -1, -1)):
        last = boxes[at]
        for i in way:
            box = boxes[i]
            tall = max(last[3] - last[1], box[3] - box[1])
            if abs(box[1] + box[3] - last[1] - last[3]) > tall or max(box[0] - last[2], last[0] - box[2]) > 5 * tall:
                break
            line.append(box)
            last = box
    n = len(line)
    xs, ys = [(b[0] + b[2]) / 2 for b in line], [(b[1] + b[3]) / 2 for b in line]
    x0, y0 = sum(xs) / n, sum(ys) / n
    spread = sum((x - x0) ** 2 for x in xs)
    slope = sum((x - x0) * (y - y0) for x, y in zip(xs, ys)) / spread if spread else 0.0
    slope = max(-0.3, min(0.3, slope))
    half = 0.55 * sorted(b[3] - b[1] for b in line)[n // 2]
    left, right = min(b[0] for b in line) - half / 2, max(b[2] for b in line) + half / 2
    a, b = y0 + slope * (left - x0), y0 + slope * (right - x0)
    return (left, a - half), (right, b - half), (right, b + half), (left, a + half)
