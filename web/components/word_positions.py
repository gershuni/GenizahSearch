# -*- coding: utf-8 -*-
"""Browse: a word of the text shows its place on the image, and a place its word.

One ``WordPlaces`` for each drawing of the text pane. ``show(text)`` finds the shown text's places off
the event loop (``shared/word_positions_service.py``) and hands them to
``web/static/js/word_positions.js``, which checks the text and the image that are really on the page
before it marks anything. Nothing is drawn, the switch included, on a page without places, or while
``WORD_POSITIONS_ENABLED`` is off or the sidecar is not there.
"""
from __future__ import annotations

import hashlib
import json
import logging
from pathlib import Path
from typing import Any, Optional

from nicegui import background_tasks, run, ui

from web.translations import tr
from shared.word_positions import WORD, utf16_columns
from shared.word_positions_service import (FGP, Overlay, get_word_positions_service,
                                           word_positions_enabled)
from web.safe_storage import safe_user_get, safe_user_set

logger = logging.getLogger(__name__)

SETTING = 'ui.word_places'
UNIT = 10000        # as UNIT in word_positions.js
_JS_PATH = Path(__file__).resolve().parents[1] / 'static' / 'js' / 'word_positions.js'

_STYLE = '''<style>
    .word-places {
        position: absolute; transform-origin: center center; transition: transform 0.1s ease-out;
        pointer-events: none; overflow: visible;
    }
    /* As with a highlighter pen: the paper takes the colour and the ink stays dark. A thin edge keeps
       the place in sight on a dark image, where the colour does not show. */
    .word-places-ink { mix-blend-mode: multiply; }
    .word-places-ink .is-word { fill: #ffe98a; }
    .word-places-ink .is-line { fill: #fff3c4; }
    .word-places-edge path {
        fill: none; stroke: #e08a00; stroke-width: var(--word-places-line, 1.5px); vector-effect: non-scaling-stroke;
    }
    .word-places-edge .is-line { stroke-dasharray: 5 4; stroke-opacity: 0.8; }
    html:not([data-word-places]) .word-places-switch { display: none !important; }
    ::highlight(word-place) { background-color: #ffd84d; color: #111827; }
    .browse-print-text-body:focus-visible { outline: 2px solid var(--primary, #2563eb); outline-offset: -2px; }
    #word-places-peek {
        position: fixed; left: 50%; bottom: 16px; transform: translateX(-50%); z-index: 3000;
        max-width: calc(100vw - 16px); padding: 8px; border-radius: 8px; cursor: pointer;
        background: #1f2937; color: #f9fafb; box-shadow: 0 4px 16px rgba(0, 0, 0, 0.4);
        font: 1.25rem/1.6 'David', 'Frank Ruehl', 'Noto Sans Hebrew', serif;
    }
    #word-places-peek[hidden] { display: none; }
    #word-places-peek canvas { display: block; width: min(460px, calc(100vw - 32px)); height: auto; border-radius: 4px; }
    #word-places-peek mark { background: #ffd84d; color: #111827; border-radius: 3px; }
    #word-places-said { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); }
    @media print { .word-places, #word-places-peek { display: none !important; } }
</style>
'''


def head_html() -> str:
    """The page's styles and script, or '' while the feature is off."""
    if not word_positions_enabled():
        return ''
    try:
        version = hashlib.sha256(_JS_PATH.read_bytes()).hexdigest()[:10]
    except OSError:
        logger.warning('word_positions: %s is missing', _JS_PATH)
        return ''
    return f'{_STYLE}<script src="/static/js/word_positions.js?v={version}" defer></script>\n'


def page_image(page: Any, resolved: dict[str, Any]) -> dict[str, Any]:
    """The page's image, for the script to know it by: the address ``resolve_image_url`` chose, and
    whose it is. Cambridge's and JTS's count a later volume's pages from the first volume's images:
    there it is no one's."""
    whose = resolved['active_source']
    if (page.volume_suffix or 1) > 1 and whose in ('cambridge', 'jts'):
        whose = None
    return {'src': resolved['img_url'], 'from': whose}


def payload(text: str, overlays: list[Overlay], image: dict[str, Any]) -> Optional[dict[str, Any]]:
    """What the script gets: the page's *image*, each text line's length, and each image's places.
    None with none."""
    images = {}
    for overlay in overlays:
        images[overlay.provider] = {
            'aspect': round(overlay.aspect, 5),
            'marks': [[row, start, end, 0 if mark.level == WORD else 1,
                       [round(v * UNIT) for point in mark.polygon for v in point]]
                      for row, start, end, mark in utf16_columns(text, overlay.marks)]}
    if not images:
        return None
    return {'image': image, 'images': images,
            'lines': [len(line.encode('utf-16-le')) // 2 for line in text.split('\n')],
            'peek': tr('The word on the image')}


def credit(overlays: list[Overlay]) -> str:
    """Whose work the places are."""
    fgp, kraken = (any((o.origin == FGP) is own for o in overlays) for own in (True, False))
    return '\n'.join([tr('Word places: Friedberg Genizah Project')] * fgp
                     + [tr('Word places: Kraken, with the PP-OCRv6 model')] * kraken)


class WordPlaces:
    """The places of one drawn text pane. Every method does nothing while the feature is off."""

    def __init__(self, page: Any, resolved: dict[str, Any], pane: Any):
        self._page = (page.sys_id, page.volume_ie, page.p_num)
        self._pane = pane
        self._client = pane.client
        self._asked = 0
        self._button: Any = None
        self._tip: Any = None
        self._on = bool(safe_user_get(SETTING, True))
        self._live = word_positions_enabled()
        if self._live:
            self._image = page_image(page, resolved)
            with pane.parent_slot.parent:
                ui.element('div').props('id=word-places-said aria-live=polite')

    def switch(self) -> None:
        """The switch by the text's tools: in sight only while the page's image has places."""
        if not self._live:
            return
        self._button = ui.button(icon='highlight_alt', on_click=self._toggle).props(
            f'flat round dense aria-label="{tr("Show words on the image")}" data-testid="browse-word-places"').classes('word-places-switch')
        with self._button:
            self._tip = ui.tooltip('').style('white-space: pre-line')
        self._draw_switch()

    def _draw_switch(self) -> None:
        self._button.props(f'color={"primary" if self._on else "grey"} aria-pressed={"true" if self._on else "false"}')

    def _toggle(self) -> None:
        self._on = not self._on
        safe_user_set(SETTING, self._on)
        self._draw_switch()
        self._run(f'window.wordPositions && window.wordPositions.setOn({json.dumps(self._on)})')

    def _run(self, js: str) -> None:
        try:
            self._client.run_javascript(js)
        except Exception as exc:  # the reader left: an aid never stops the page
            logger.debug('word places not sent: %s', exc)

    def show(self, text: Optional[str]) -> None:
        """The pane shows *text* now."""
        if not self._live:
            return
        self._asked += 1
        self._run('window.wordPositions && window.wordPositions.clear()')
        background_tasks.create(self._find(self._asked, text or ''), name='browse-word-places')

    async def _find(self, asked: int, text: str) -> None:
        sys_id, volume_ie, p_num = self._page
        try:
            overlays = await run.io_bound(
                lambda: get_word_positions_service().overlays(sys_id, volume_ie, p_num, text)) or []
        except Exception:
            logger.warning('word places failed for %s p. %s', sys_id, p_num, exc_info=True)
            overlays = []
        if asked != self._asked or self._pane.is_deleted:     # another text, or another page, by now
            return
        with self._client:
            places = payload(text, overlays, self._image)
            if places is not None:
                self._pane.props(f'tabindex=0 role=group aria-label="{tr("Text: the arrow keys show each word on the image")}"')
                if self._tip is not None:
                    self._tip.set_text(f'{tr("Show words on the image")}\n{credit(overlays)}')
            else:
                self._pane.props(remove='tabindex role aria-label')
        if places is not None:
            data = json.dumps(places, ensure_ascii=False, separators=(',', ':'))
            self._run('(function go(n) { if (window.wordPositions) { '
                      f'window.wordPositions.setOn({json.dumps(self._on)}); window.wordPositions.show({data}); '
                      '} else if (n) setTimeout(function () { go(n - 1); }, 100); })(30)')
