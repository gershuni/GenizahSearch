# -*- coding: utf-8 -*-
"""Browse and Quick View: a word of the text shows its place on the image, and a place its word.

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
from shared.word_positions import (ENLARGE_CORNER, ENLARGE_NO, ENLARGE_WORD, WORD, ZOOM_LEAST, ZOOM_MOST, ZOOM_STEP,
                                   Look, utf16_columns)
from shared.word_positions_service import (FGP, Overlay, get_word_positions_service,
                                           word_positions_enabled)
from web.safe_storage import safe_user_get, safe_user_set

logger = logging.getLogger(__name__)

SETTING = 'ui.word_places'
LOOK_SETTING = 'ui.word_places_look'
UNIT = 10000        # as UNIT in word_positions.js
_JS_PATH = Path(__file__).resolve().parents[1] / 'static' / 'js' / 'word_positions.js'

#: Quick View's text and image, for the script (Browse's are its own default); the text is the pane.
QUICK_VIEW = {'image': '.adv-image-container img.adv-zoomable-image', 'frame': '.adv-image-container', 'viewer': 'advViewer'}

_STYLE = '''<style>
    .word-places {
        position: absolute; transform-origin: center center;
        pointer-events: none; overflow: visible;
    }
    /* As on the desktop (desktop/word_place_mark.py). The band is a colour dodge: the paper turns lighter
       and the ink stays dark. */
    .word-places-band { mix-blend-mode: color-dodge; }
    .word-places-band path { fill: #464646; }
    .word-places-edge path {
        fill: none; stroke: #c4007a; stroke-width: calc(1.75 * var(--word-places-pixel, 1px)); vector-effect: non-scaling-stroke;
    }
    .word-places-edge .is-line { stroke-dasharray: 5 4; }
    .word-places-lens { position: absolute; pointer-events: none; max-width: none; }
    .word-places-lens.is-word {
        border-radius: calc(5 * var(--word-places-pixel, 1px));
        box-shadow: 0 0 0 var(--word-places-pixel, 1px) #e58abf,
                    0 var(--word-places-pixel, 1px) calc(9 * var(--word-places-pixel, 1px)) rgba(0, 0, 0, 0.6);
    }
    .word-places-lens.is-corner { border-radius: 6px; box-shadow: 0 0 0 1px #e58abf, 0 2px 12px rgba(0, 0, 0, 0.5); }
    html:not([data-word-places]) .word-places-switch { display: none !important; }
    ::highlight(word-place) { background-color: #ffd84d; color: #111827; }
    .word-places-pane:focus-visible { outline: 2px solid var(--primary, #2563eb); outline-offset: -2px; }
    #word-places-peek {
        position: fixed; left: 50%; bottom: 16px; transform: translateX(-50%); z-index: 7000;
        max-width: calc(100vw - 16px); padding: 8px; border-radius: 8px; cursor: pointer;
        background: #1f2937; color: #f9fafb; box-shadow: 0 4px 16px rgba(0, 0, 0, 0.4);
        font: 1.25rem/1.6 'David', 'Frank Ruehl', 'Noto Sans Hebrew', serif;
    }
    #word-places-peek[hidden] { display: none; }
    #word-places-peek canvas { display: block; width: min(460px, calc(100vw - 32px)); height: auto; border-radius: 4px; }
    #word-places-peek mark { background: #ffd84d; color: #111827; border-radius: 3px; }
    #word-places-said { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); }
    @media print { .word-places, .word-places-lens, #word-places-peek { display: none !important; } }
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

    def __init__(self, page: Any, resolved: dict[str, Any], pane: Any, where: Optional[dict[str, str]] = None):
        """*pane*: what holds the text; *where*: the image beside it (``QUICK_VIEW``), Browse's with none."""
        self._page = (page.sys_id, page.volume_ie, page.p_num)
        self._of = page
        self._pane = pane
        self._where = {**where, 'text': f'#{pane.html_id}'} if where else None
        self._text = ''
        self._client = pane.client
        self._asked = 0
        self._button: Any = None
        self._tip: Any = None
        self._on = bool(safe_user_get(SETTING, True))
        self._look = Look.of(safe_user_get(LOOK_SETTING, None))
        self._live = word_positions_enabled()
        if self._live:
            self._image = page_image(page, resolved)
            pane.classes('word-places-pane')
            with pane.parent_slot.parent:
                ui.element('div').props('id=word-places-said aria-live=polite')

    def switch(self) -> None:
        """The switch by the text's tools: in sight only while the page's image has places."""
        if not self._live:
            return
        self._button = ui.button(icon='highlight_alt', on_click=self._toggle).props(
            f'flat round dense aria-label="{tr("Show words on the image")}" data-testid="browse-word-places" data-tour=word-places').classes('word-places-switch')
        with self._button:
            self._tip = ui.tooltip('').style('white-space: pre-line')
        self._draw_switch()
        self._options()

    def _options(self) -> None:
        """The button beside the switch: how a word is shown on the image."""
        name = tr('How a word is shown on the image')
        with ui.button(icon='tune').props(f'flat round dense color=grey aria-label="{name}" aria-haspopup=true '
                                          'data-testid="browse-word-places-look"').classes('word-places-switch'):
            ui.tooltip(name)
            with ui.menu(), ui.column().classes('q-pa-md gap-2'):
                where = ui.radio({ENLARGE_NO: tr('Do not enlarge'),
                                  ENLARGE_WORD: tr('Enlarge the word where it stands'),
                                  ENLARGE_CORNER: tr('Enlarge it in a corner of the image')}, value=self._look.enlarge,
                                 on_change=lambda e: self._keep(enlarge=e.value)).props('dense')
                ui.label(tr('How many times larger'))
                ui.slider(min=ZOOM_LEAST, max=ZOOM_MOST, step=ZOOM_STEP, value=self._look.zoom,
                          on_change=lambda e: self._keep(zoom=e.value)).props(
                    f'label snap markers aria-label="{tr("How many times larger")}"').classes('w-full').bind_enabled_from(where, 'value', lambda v: v != ENLARGE_NO)
                ui.checkbox(tr('A light band along the line'), value=self._look.line,
                            on_change=lambda e: self._keep(line=e.value)).props('dense')

    def _keep(self, **choice: Any) -> None:
        self._look = Look.of({**self._look.saved(), **choice})
        safe_user_set(LOOK_SETTING, self._look.saved())
        self._run(f'window.wordPositions && window.wordPositions.setLook({json.dumps(self._look.saved())})')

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
        self._text = text or ''
        self.clear()
        background_tasks.create(self._find(self._asked, self._text), name='browse-word-places')

    def image(self, resolved: dict[str, Any]) -> None:
        """Another image of the page took the first one's place."""
        if self._live:
            self._image = page_image(self._of, resolved)
            self.show(self._text)

    def clear(self) -> None:
        """No places, until a text is shown."""
        if self._live:
            self._asked += 1
            self._run('window.wordPositions && window.wordPositions.clear()')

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
            if self._where:
                places['where'] = self._where
            data = json.dumps(places, ensure_ascii=False, separators=(',', ':'))
            self._run('(function go(n) { if (window.wordPositions) { '
                      f'window.wordPositions.setLook({json.dumps(self._look.saved())}); '
                      f'window.wordPositions.setOn({json.dumps(self._on)}); window.wordPositions.show({data}); '
                      '} else if (n) setTimeout(function () { go(n - 1); }, 100); })(30)')
