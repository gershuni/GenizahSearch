# -*- coding: utf-8 -*-
"""The Fragment Puzzle: fragments come in at their true size relative to each other.

The canvas's script asks, with each picture it loads, how many millimetres that photograph covers
(``answer``, behind ``/api/puzzle_photo_size``), and does the rest: ``web/static/js/puzzle_true_size.js``
lays the measured fragments at one scale, marks the others and draws the scale bar. Here is what it draws
with, its words and styles, and the toolbar's switch "Same scale" (``SameScale``). Nothing of it is on the page while ``IMAGE_SCALE_ENABLED`` is off.
"""
from __future__ import annotations

import hashlib
import json
import logging
from pathlib import Path
from typing import Any, Callable

from nicegui import app, ui

from shared.image_scale import image_scale_enabled
from shared.puzzle_true_size import NoList, add_scale_bar, photo_size, place_in_list  # noqa: F401 (add_scale_bar is the page's)
from web.translations import tr

logger = logging.getLogger(__name__)

_JS_PATH = Path(__file__).resolve().parents[1] / 'static' / 'js' / 'puzzle_true_size.js'

#: Asked before the website draws the picture itself: the canvas's scale, for ``add_scale_bar``, or null.
SCALE_JS = 'window.puzzleCanvas && window.puzzleCanvas.trueSize ? window.puzzleCanvas.trueSize.forServer() : null'

_STYLE = '''<style>
    .puzzle-size { position: absolute; inset: 0; pointer-events: none; overflow: hidden; }
    .puzzle-size-bar, .puzzle-size-line, .puzzle-size-tag {
        position: absolute; box-sizing: border-box; border-radius: 4px; padding: 3px 8px;
        background: rgba(0, 0, 0, 0.72); color: #fff; font-size: 0.8125rem; line-height: 1.3;
    }
    /* the left corner in both languages, as on Browse's image (web/components/image_scale.py) */
    .puzzle-size-bar {
        left: 10px; bottom: 10px; display: flex; flex-direction: column; align-items: flex-start; gap: 2px;
        white-space: nowrap; font-variant-numeric: tabular-nums;
    }
    .puzzle-size-bar i { height: 7px; border: 2px solid #fff; border-top: 0; box-sizing: border-box; }
    .puzzle-size-bar small { font-size: 0.6875rem; opacity: 0.85; }
    .puzzle-size-line {
        top: 10px; left: 50%; transform: translateX(-50%); width: max-content; max-width: calc(100% - 20px);
        display: flex; flex-wrap: wrap; align-items: center; justify-content: center; gap: 2px 10px;
    }
    .puzzle-size-tag { display: flex; align-items: center; gap: 8px; white-space: nowrap; font-size: 0.75rem; }
    .puzzle-size [hidden] { display: none; }
    .puzzle-size button {
        pointer-events: auto; cursor: pointer; padding: 1px 8px; min-height: 26px; border-radius: 4px;
        border: 1px solid rgba(255, 255, 255, 0.6); background: transparent; color: inherit; font: inherit;
    }
    .puzzle-size button:hover { background: rgba(255, 255, 255, 0.15); }
    .puzzle-size button:focus-visible { outline: 2px solid #fff; outline-offset: 2px; }
    .puzzle-size .puzzle-size-close { flex: none; width: 26px; padding: 0; border-color: transparent; }
    .puzzle-size .puzzle-size-close::before { content: '\\00d7'; font-size: 1.25rem; line-height: 1; }
    .puzzle-toolbar .puzzle-same-scale .q-toggle__label { color: #fff; font-size: 0.8125rem; }
    /* on: green, over the toolbar's grey for all that is in it */
    .puzzle-toolbar .puzzle-same-scale .q-toggle__inner--truthy .q-toggle__track,
    .puzzle-toolbar .puzzle-same-scale .q-toggle__inner--truthy .q-toggle__thumb { color: #7ddc9a !important; }
    .puzzle-toolbar .puzzle-same-scale .q-toggle__inner--truthy .q-toggle__track { background: currentColor; }
    @media (pointer: coarse) {
        .puzzle-size button { min-height: 40px; padding: 1px 12px; }
        .puzzle-size .puzzle-size-close { width: 40px; padding: 0; }
    }
    /* In the narrow toolbar, after the sliders: between them it parts one from its icon. */
    @media (max-width: 767px) { .puzzle-toolbar .puzzle-same-scale { order: 1; } }
</style>
'''


def _words() -> dict[str, str]:
    return {
        'cm': tr('cm'), 'mm': tr('mm'), 'bar': tr('Scale: {length}'), 'credit': tr('Scale: FGP measurements'),
        'unknown': tr('Size not known'), 'off': tr('Not at true size'), 'one': tr('True size'),
        'mixed': tr('Not all fragments are at one scale: a fit may mislead.'),
        'done': tr('Brought to true size'), 'undo': tr('Undo'), 'same': tr('Same scale'),
        'aligned': tr('Brought to one scale.'), 'left': tr('Size not known, left as they are: {n}'),
        'nothing': tr('No fragment here has a known size, so there is nothing to align by.'),
        'together': tr('All were resized together.'), 'close': tr('Close'),
    }


def body_html() -> str:
    """The styles, the words and the script, for the end of the page after the canvas's own script; ''
    while the feature is off."""
    if not image_scale_enabled():
        return ''
    try:
        version = hashlib.sha256(_JS_PATH.read_bytes()).hexdigest()[:10]
    except OSError:
        logger.warning('puzzle_true_size: %s is missing', _JS_PATH)
        return ''
    words = json.dumps(_words(), ensure_ascii=False).replace('<', '\\u003c')
    return (f'{_STYLE}<script>window.puzzleTrueSizeWords = {words};</script>\n'
            f'<script src="/static/js/puzzle_true_size.js?v={version}"></script>\n')


class SameScale:
    """The toolbar's switch "Same scale": on, all the fragments are resized together; off, each alone.

    ``on`` is kept with the puzzle (``PuzzleDocument.same_scale``) and with the tab. A new puzzle starts with it
    on, a saved one as it was saved. While the feature is off there is no switch, and ``on`` only holds what a
    saved puzzle had, so that saving it again loses nothing. *edited*: called when the reader turns it.
    """

    TAB_KEY = 'puzzle_same_scale'

    def __init__(self, edited: Callable[[], None]):
        self.on = image_scale_enabled()
        self._edited = edited
        self._switch: Any = None

    def draw(self) -> None:
        if not image_scale_enabled():
            return
        ui.separator().props('vertical').style('height: 20px')
        self._switch = ui.switch(tr('Same scale'), value=self.on).props('dense dark size=sm data-tour=puzzle-true-size').classes('puzzle-same-scale')
        self._switch.tooltip(tr('On: resizing one fragment resizes them all, and they stay at one scale. '
                                'Off: each is resized alone.'))
        self._switch.on('update:model-value', lambda: self._turned(bool(self._switch.value), tell='same'))

    def open(self, on: bool) -> None:
        """A puzzle was opened, or a new one begun: nothing on the canvas is resized."""
        self._set(on)
        self._tell('open')

    def reopen(self, tab: Any, fragments: Any) -> None:
        """The canvas this tab held comes back. One from before the switch was there is as a saved puzzle."""
        self.open(bool(tab.get(self.TAB_KEY, False)) if fragments else image_scale_enabled())

    def told(self, said: Any) -> None:
        """The canvas's script turned it: its own button, or Undo."""
        if isinstance(said, dict) and isinstance(said.get('on'), bool):
            self._turned(said['on'])

    def _turned(self, on: bool, tell: str = '') -> None:
        self._set(on)
        if tell:
            self._tell(tell)
        self._edited()

    def _set(self, on: bool) -> None:
        self.on = on
        if self._switch is None:
            return
        self._switch.value = on
        try:
            app.storage.tab[self.TAB_KEY] = on
        except RuntimeError:
            pass                                 # the tab is gone

    def _tell(self, how: str) -> None:
        if self._switch is not None:
            ui.run_javascript('window.puzzleCanvas && window.puzzleCanvas.trueSize && '
                              f'window.puzzleCanvas.trueSize.{how}({json.dumps(self.on)})')


def answer(sys_id: str, fl_id: str, provider: str, page: int, *,
           fl_ids_of: Callable[[str], list], images_of: Callable[[str], list]) -> dict[str, Any]:
    """What ``/api/puzzle_photo_size`` says of the image the canvas asked for: ``{'size': {'w', 'h'}}`` in
    millimetres, or null. ``again``: the manuscript's list of images did not come, so the answer may yet
    change. Reads the sidecars and perhaps the network: off the event loop."""
    if not image_scale_enabled():
        return {'size': None}
    from genizah_core import get_volumes_for_sys_id
    try:
        at = place_in_list(sys_id, fl_id, provider, page, fl_ids_of=fl_ids_of, images_of=images_of,
                           volumes=get_volumes_for_sys_id(sys_id))
        size = photo_size(sys_id, *at) if at else None
    except NoList:
        return {'size': None, 'again': True}
    except Exception:
        logger.warning('puzzle photo size failed for %s', sys_id, exc_info=True)
        return {'size': None, 'again': True}
    return {'size': {'w': round(size.width_mm, 2), 'h': round(size.height_mm, 2)} if size else None}
