# -*- coding: utf-8 -*-
"""The Fragment Puzzle's switch "Extend the lines": each fragment's lines of writing go on, as thin lines, past
its two sides, so that the reader sees where they meet a neighbour's.

The lines are those of ``word_positions.db`` (``shared/puzzle_line_guides.py``), given to the canvas's script by
``/api/puzzle_lines`` (``answer``); ``web/static/js/puzzle_line_guides.js`` draws them with every drawing of the
canvas. The switch changes only what is drawn: nothing of it is kept with a puzzle. It is there while
``IMAGE_SCALE_ENABLED`` and ``WORD_POSITIONS_ENABLED`` are on and the file is there.
"""
from __future__ import annotations

import hashlib
import json
import logging
from html import escape
from pathlib import Path
from typing import Any, Callable

from nicegui import ui

from shared.image_scale import image_scale_enabled
from shared.puzzle_line_guides import lines_of
from shared.word_positions_service import get_word_positions_service, kraken_credit, word_positions_enabled
from web.components import word_positions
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
    # word_positions.js tells whether an image is the right way up.
    return f'{word_positions.head_html()}{_STYLE}<script src="/static/js/puzzle_line_guides.js?v={version}"></script>\n'


def note_html() -> str:
    """What the switch says beside itself: the script fills it. Its texts are in its ``data-`` attributes."""
    words = ' '.join(f'data-{name}="{escape(tr(text), quote=True)}"' for name, text in _WORDS.items())
    return f'<div class="puzzle-lines-note" {words}><span role="status"></span><button type="button" hidden></button></div>'


def draw_switch() -> None:
    """The switch on the toolbar, off, and what it has to say. Nothing without ``enabled``."""
    if not enabled():
        return
    switch = ui.switch(tr('Extend the lines'), value=False).props('dense dark size=sm data-new=puzzle-lines') \
        .classes('puzzle-same-scale puzzle-lines-part')
    switch.tooltip(tr("Each line of writing goes on, as a thin line, past the fragment's edges.")
                   + '\n' + kraken_credit(tr, 'Word places: {who}')).style('white-space: pre-line; max-width: 340px')
    ui.html(note_html(), sanitize=False).classes('puzzle-lines-part')
    switch.on('update:model-value', lambda: ui.run_javascript(
        'window.puzzleCanvas && window.puzzleCanvas.lineGuides && '
        f'window.puzzleCanvas.lineGuides.turn({json.dumps(bool(switch.value))})'))


def answer(sys_id: str, fl_id: str, provider: str, page: int, *, fl_ids_of: Callable[[str], list],
           images_of: Callable[[str], list], pages_of: Callable[[str], int]) -> dict[str, Any]:
    """What ``/api/puzzle_lines`` says of the image the canvas asked for (as ``puzzle_true_size.answer``): the
    width to the height of the image the lines hold for, and the lines (``shared.puzzle_line_guides.guides``);
    ``{'lines': []}`` when they are not known, with ``again`` when that may yet change. *pages_of*: how many
    pages are transcribed.
    Reads the index and the sidecars, and perhaps the network: off the event loop."""
    if not enabled():
        return {'lines': []}
    from genizah_core import get_volumes_for_sys_id
    try:
        found = lines_of(get_word_positions_service(), sys_id, fl_id, provider, page, fl_ids_of=fl_ids_of,
                         images_of=images_of, pages_of=pages_of, volumes=get_volumes_for_sys_id(sys_id))
    except Exception:
        logger.warning('puzzle lines failed for %s', sys_id, exc_info=True)
        return {'lines': [], 'again': True}
    return found or {'lines': []}
