# -*- coding: utf-8 -*-
"""The Fragment Puzzle's switch "Extend the lines": each fragment's lines of writing go on, as thin lines, past
its two sides, so that the reader sees where they meet a neighbour's.

The lines are those of ``word_positions.db`` (``WordPositionsService.lines``), given to the canvas's script by
``/api/puzzle_lines`` (``answer``); ``web/static/js/puzzle_line_guides.js`` draws them with every drawing of the
canvas. The switch changes only what is drawn: nothing of it is kept with a puzzle. It is there while
``IMAGE_SCALE_ENABLED`` and ``WORD_POSITIONS_ENABLED`` are on and the file is there.
"""
from __future__ import annotations

import hashlib
import json
import logging
from html import escape
from math import atan2, cos, hypot, sin
from pathlib import Path
from statistics import median
from typing import Any, Callable, Optional, Sequence

from nicegui import ui

from shared.image_scale import image_scale_enabled
from shared.line_measure import Line, Page
from shared.word_positions_service import get_word_positions_service, word_positions_enabled
from web.components.puzzle_true_size import place_of
from web.translations import tr

logger = logging.getLogger(__name__)

_JS_PATH = Path(__file__).resolve().parents[1] / 'static' / 'js' / 'puzzle_line_guides.js'

_STYLE = '''<style>
    /* After the sliders at any width: among them it parts one from its icon. */
    .puzzle-toolbar .puzzle-lines-part { order: 1; }
    .puzzle-toolbar .puzzle-lines-note {
        display: flex; align-items: center; flex-wrap: wrap; gap: 4px 8px; margin-inline-start: 8px; color: #fff; font-size: 0.8125rem;
    }
    .puzzle-toolbar .puzzle-lines-note [hidden] { display: none; }
    .puzzle-lines-note button {
        cursor: pointer; padding: 1px 8px; min-height: 26px; border-radius: 4px; white-space: nowrap;
        border: 1px solid rgba(255, 255, 255, 0.6); background: transparent; color: inherit; font: inherit;
    }
    .puzzle-lines-note button:hover { background: rgba(255, 255, 255, 0.15); }
    .puzzle-lines-note button:focus-visible { outline: 2px solid #fff; outline-offset: 2px; }
    .puzzle-lines-sheet { position: absolute; inset: 0; cursor: crosshair; touch-action: none; }
    @media (pointer: coarse) { .puzzle-lines-note button { min-height: 40px; padding: 1px 12px; } }
</style>
'''

_WORDS = {
    'unknown': 'Fragments whose lines are not known: {n}',
    'draw': 'Draw a line',
    'drag': 'Drag along a line of writing.',
    'cancel': 'Cancel',
}


def enabled() -> bool:
    return image_scale_enabled() and word_positions_enabled() and get_word_positions_service().is_available()


def body_html() -> str:
    """The styles and the script, for the end of the page after ``puzzle_true_size``'s; '' without the switch."""
    if not enabled():
        return ''
    try:
        version = hashlib.sha256(_JS_PATH.read_bytes()).hexdigest()[:10]
    except OSError:
        logger.warning('puzzle_line_guides: %s is missing', _JS_PATH)
        return ''
    return f'{_STYLE}<script src="/static/js/puzzle_line_guides.js?v={version}"></script>\n'


def note_html() -> str:
    """What the switch says beside itself: the script fills it. Its texts are in its ``data-`` attributes."""
    words = ' '.join(f'data-{name}="{escape(tr(text), quote=True)}"' for name, text in _WORDS.items())
    return f'<div class="puzzle-lines-note" {words}><span role="status"></span><button type="button" hidden></button></div>'


def draw_switch() -> None:
    """The switch on the toolbar, off, and what it has to say. Nothing without ``enabled``."""
    if not enabled():
        return
    switch = ui.switch(tr('Extend the lines'), value=False).props('dense dark size=sm') \
        .classes('puzzle-same-scale puzzle-lines-part')
    switch.tooltip(tr("Each line of writing goes on, as a thin line, past the fragment's edges.")
                   + '\n' + tr('Word places: Kraken, with the PP-OCRv6 model')).style('white-space: pre-line')
    ui.html(note_html(), sanitize=False).classes('puzzle-lines-part')
    switch.on('update:model-value', lambda: ui.run_javascript(
        'window.puzzleCanvas && window.puzzleCanvas.lineGuides && '
        f'window.puzzleCanvas.lineGuides.turn({json.dumps(bool(switch.value))})'))


def _page_of(sys_id: str, fl_id: str, provider: str, page: int, *, fl_ids_of: Callable[[str], list],
             images_of: Callable[[str], list], pages_of: Callable[[str], int]) -> Optional[tuple[Any, int]]:
    """The page an image is of, as the site numbers its pages: (volume, number). None: not known. As Browse
    pairs them, by place: page n is shown with the n-th image. NLI's list and the transcriptions have different
    ids for one photograph. Not where the list has fewer images than there are pages: then it lacks some."""
    from genizah_core import get_volumes_for_sys_id
    volumes = get_volumes_for_sys_id(sys_id)
    if provider and len(volumes) > 1:                     # which images are of which volume is not known
        return None
    images = images_of(sys_id) if provider else fl_ids_of(sys_id)      # the first volume's
    if not images:
        raise LookupError(f'no list of images of {sys_id} came')
    place = page if provider else place_of(fl_id, images)
    volume = next((v['ie_id'] for v in volumes if v.get('suffix') == 1), None)
    if not 0 <= place < len(images) or (not volumes and len(images) < pages_of(sys_id)):
        return None
    return volume, place + 1


def answer(sys_id: str, fl_id: str, provider: str, page: int, *, fl_ids_of: Callable[[str], list],
           images_of: Callable[[str], list], pages_of: Callable[[str], int]) -> dict[str, Any]:
    """What ``/api/puzzle_lines`` says of the image the canvas asked for (as ``puzzle_true_size.answer``): the
    width to the height of the image the lines hold for, and the lines (``guides``); ``{'lines': []}`` when
    they are not known, with ``again`` when that may yet change. *pages_of*: how many pages are transcribed.
    Reads the index and the sidecars, and perhaps the network: off the event loop."""
    nothing: dict[str, Any] = {'lines': []}
    if not enabled():
        return nothing
    try:
        at = _page_of(sys_id, fl_id, provider, page, fl_ids_of=fl_ids_of, images_of=images_of, pages_of=pages_of)
        found = get_word_positions_service().lines(sys_id, *at) if at else []
    except Exception:
        logger.warning('puzzle lines failed for %s', sys_id, exc_info=True)
        return {'lines': [], 'again': True}
    for one in found:
        if one.provider == (provider or 'nli'):
            return {'aspect': round(one.aspect, 5), 'lines': guides(one.page)}
    return nothing


# --------------------------------------------------------------------------- where the lines go on

_ROUND = 2          # lines on either side whose direction counts, with the line's own
_LEVEL = 0.55       # of the distance between lines: nearer than that to another column's line, it is in its way


def guides(page: Page) -> list[dict[str, Any]]:
    """The lines of the text, without the additions between them. ``p``: the points along each; ``l`` and
    ``r``: the way it goes on from its left end and its right, or None on a side where another column stands.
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
        said: dict[str, Any] = {'p': [round(v, 4) for point in line.middle for v in point]}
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
