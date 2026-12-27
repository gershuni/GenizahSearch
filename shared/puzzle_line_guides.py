# -*- coding: utf-8 -*-
"""The Fragment Puzzle's "Extend the lines": which lines of writing a canvas's image has, which way each goes on past
its two ends, and how it is drawn on a fragment. No user interface.

The website's canvas does the drawing's sums in the browser (``web/static/js/puzzle_line_guides.js``), the desktop's
here (``desktop/puzzle_line_guides.py``); ``tests/test_puzzle_sums_both_apps.py`` holds the two to the same numbers.
Both take the lines from here. All is in shares of the image's width, across and down.
"""
from __future__ import annotations

from math import atan2, ceil, cos, hypot, sin
from statistics import median
from typing import Any, Callable, Mapping, Optional, Sequence

from shared.line_measure import Line, Page
from shared.puzzle_true_size import place_in_list
from shared.word_positions import aspect_agrees

Place = tuple[float, float]

STEP, GAP = 0.005, 0.015      # how closely a line is followed; so much of nothing is the fragment's end
SHORTEST = 0.08               # a line drawn by hand
COLOURS = ('#ff9f1c', '#2ec4ff', '#5fd068', '#ff6fb5', '#c39bff', '#ffd93d', '#ff6b5e', '#20d6c7')


# --------------------------------------------------------------------------- which lines

def page_of(sys_id: str, fl_id: str, provider: str, page: int, *, fl_ids_of: Callable[[str], Sequence[Any]],
            images_of: Callable[[str], Sequence[Any]], pages_of: Callable[[str], int],
            volumes: Sequence[Mapping[str, Any]]) -> Optional[tuple[Any, int]]:
    """The page an image is of, as the transcriptions number their pages: (volume, number). None: not known. As
    Browse pairs them, by place: page n is shown with the n-th image. NLI's list and the transcriptions have different
    ids for one photograph. Not where the list has fewer images than its volume has pages: then it lacks some."""
    at = place_in_list(sys_id, fl_id, provider, page, fl_ids_of=fl_ids_of, images_of=images_of, volumes=volumes)
    first = next((v for v in volumes if v.get('suffix') == 1), {})
    if at is None or at[1] < (first.get('transcription_pages') or 0 if volumes else pages_of(sys_id)):
        return None
    return first.get('ie_id'), at[0] + 1


def written_on(service: Any, sys_id: str, fl_id: str, provider: str, page: int, **lists: Any) -> Any:
    """The lines of writing (``word_positions_service.PageLines``) of the image a canvas shows; None: they are not
    known. *service*: ``word_positions_service``'s; *lists*: as ``page_of``. Reads the sidecar. Any error (``NoList``,
    the sidecar's own): it may yet be known."""
    at = page_of(sys_id, fl_id, provider, page, **lists)
    return next((one for one in (service.lines(sys_id, *at) if at else ()) if one.provider == (provider or 'nli')), None)


def lines_of(*asked: Any, **lists: Any) -> Optional[dict[str, Any]]:
    """The width to the height of the image the lines hold for (``aspect``), and the ``lines`` themselves (``guides``),
    or None. Asked as ``written_on``."""
    one = written_on(*asked, **lists)
    return {'aspect': round(one.aspect, 5), 'lines': guides(one.page)} if one else None


def lines_for(said: Optional[Mapping[str, Any]], width: float, height: float) -> Optional[Sequence[Mapping[str, Any]]]:
    """The lines ``lines_of`` gave, for a picture of this size, or None: not known, or not of this picture."""
    if not said or not said.get('lines') or not (width > 0 and height > 0):
        return None
    return said['lines'] if aspect_agrees(said['aspect'], width, height) else None


def upside_down(lines: Sequence[Mapping[str, Any]], high: float) -> list[dict[str, Any]]:
    """The same lines on the image turned upside down; *high*: its height, in shares of its width."""
    def way(of: Optional[Sequence[float]]) -> Optional[list[float]]:
        return of and [-of[0], -of[1]]
    out = []
    for line in lines:
        path = line['p']
        turned = [v for n in range(len(path) - 2, -1, -2) for v in (1 - path[n], high - path[n + 1])]
        out.append({'p': turned, 'l': way(line['r']), 'r': way(line['l'])})
    return out


# --------------------------------------------------------------------------- where the lines go on

_ROUND = 2          # lines on either side whose direction counts, with the line's own
_LEVEL = 0.55       # of the distance between lines: nearer than that to another column's line, it is in its way


def guides(page: Page) -> list[dict[str, Any]]:
    """The lines of the text, without the additions between them. ``p``: the points along each; ``l`` and
    ``r``: the way it goes on from its left end and its right, or None on a side where another column stands;
    ``t``: how tall its writing is.
    In the units of the page: shares of the image's width.

    A line goes on as its outer half runs, taken together with the two lines above it and below: one line's own
    words lead astray. On 400 pages, with the last two fifths of each line hidden and guessed so, the last word
    was within 0.05 of the distance between lines on half of the lines, and within 0.18 on nine in ten."""
    lines = [line for line in page.lines if line.number]
    ways = [(line.middle[-1][0] - line.middle[0][0], line.middle[-1][1] - line.middle[0][1]) for line in lines]
    x, y = sum(w[0] for w in ways), sum(w[1] for w in ways)
    if not hypot(x, y):
        return []
    turn = atan2(y, x)
    x, y = cos(turn), sin(turn)
    paths = [[(px * x + py * y, py * x - px * y) for px, py in line.middle] for line in lines]
    out = []
    for n, line in enumerate(lines):
        said: dict[str, Any] = {'p': [round(v, 4) for point in line.middle for v in point], 't': round(line.tall, 4)}
        near = [m for m in range(max(0, n - _ROUND), min(len(lines), n + _ROUND + 1)) if lines[m].block == line.block]
        for side, sign in (('l', -1), ('r', 1)):
            slope = median(_slope(paths[m], sign) for m in near)
            level = _LEVEL * (page.blocks[line.block].spacing or 2 * line.tall)
            free = not _in_the_way(n, slope, sign, level, lines, paths)
            said[side] = [round(sign * (x - slope * y) / hypot(1, slope), 4),
                          round(sign * (y + slope * x) / hypot(1, slope), 4)] if free else None
        out.append(said)
    return out


def _slope(path: Sequence[tuple[float, float]], sign: int) -> float:
    """How far down the outer half of a line goes for each step along it, on its left (-1) or right (1)."""
    many = max(2, (len(path) + 1) // 2)
    part = path[-many:] if sign > 0 else path[:many]
    u0, v0 = (sum(p[i] for p in part) / len(part) for i in (0, 1))
    across = sum((u - u0) ** 2 for u, _ in part)
    return sum((u - u0) * (v - v0) for u, v in part) / across if across else 0.0


def _in_the_way(n: int, slope: float, sign: int, level: float, lines: Sequence[Line], paths: Sequence[Any]) -> bool:
    """Does another column's line stand where line *n* would go on?"""
    end = -1 if sign > 0 else 0
    u, v = paths[n][end]
    for line, path in zip(lines, paths):
        near = path[0] if sign > 0 else path[-1]
        if line.block != lines[n].block and (near[0] - u) * sign > 0 \
                and abs(v + slope * (near[0] - u) - near[1]) < level:
            return True
    return False


# --------------------------------------------------------------------------- how a line is drawn on a fragment

def follow(path: Sequence[float]) -> list[Place]:
    """Points along a path (x, y, x, y ...), no further apart than ``STEP``."""
    out = [(path[0], path[1])]
    for i in range(2, len(path), 2):
        dx, dy = path[i] - path[i - 2], path[i + 1] - path[i - 1]
        n = max(1, ceil(hypot(dx, dy) / STEP))
        out += [(path[i - 2] + dx * k / n, path[i - 1] + dy * k / n) for k in range(1, n + 1)]
    return out


def shape(line: Mapping[str, Any], box: Sequence[float], clear: Callable[[float, float], bool]) -> Optional[dict[str, Any]]:
    """A line as it is drawn. *box*: what is shown of the picture, (left, top, right, bottom); *clear*: whether the
    picture is transparent at a point. ``on``: its points on the fragment; ``l`` and ``r``: where it leaves the
    fragment and which way, or None. None when nothing of the line is shown."""
    def shown(at: Place) -> bool:
        return box[0] <= at[0] <= box[2] and box[1] <= at[1] <= box[3]
    every = follow(line['p'])
    on = [at for at in every if shown(at)]
    if not on:
        return None
    out: dict[str, Any] = {'on': on}
    for side, end, last in (('l', every[0], on[0]), ('r', every[-1], on[-1])):
        way, start = line[side], last
        out[side] = None
        if not way:
            continue
        if start == end:                      # the writing's own end is shown: on to where the fragment ends
            empty, at = 0.0, start
            while empty < GAP:
                at = (at[0] + way[0] * STEP, at[1] + way[1] * STEP)
                if not shown(at):
                    break
                if clear(*at):
                    empty += STEP
                    continue
                empty, start = 0.0, at
            if start != end:
                out['on'] = [start, *out['on']] if side == 'l' else [*out['on'], start]
        out[side] = {'from': start, 'way': tuple(way)}
    return out


def colour(given: Mapping[Any, int], keys: Sequence[Any]) -> dict[Any, int]:
    """Each fragment's colour, as its place in ``COLOURS``: kept while it is there, and the least used one for a new one."""
    out = {key: given[key] for key in keys if key in given}
    used = [sum(1 for one in out.values() if one == n) for n in range(len(COLOURS))]
    for key in keys:
        if key not in out:
            out[key] = used.index(min(used))
            used[out[key]] += 1
    return out


def by_hand(a: Place, b: Place) -> Optional[dict[str, Any]]:
    """Two points of the picture, as a line that goes on at both ends; None when they are too near."""
    if a[0] > b[0]:
        a, b = b, a
    long = hypot(b[0] - a[0], b[1] - a[1])
    if long < SHORTEST:
        return None
    way = ((b[0] - a[0]) / long, (b[1] - a[1]) / long)
    return {'p': [*a, *b], 'l': (-way[0], -way[1]), 'r': way}
