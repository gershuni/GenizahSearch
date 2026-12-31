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
from shared.word_positions_service import (FGP, Overlay, get_word_positions_service, kraken_credit,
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
    /* The word: the yellow it has in the text, the ink dark on it. Its line, where only that is known: paler. */
    .word-places-edge { mix-blend-mode: multiply; }
    .word-places-edge path { fill: #ffd84d; }
    .word-places-edge .is-line { fill: #ffefb0; }
    .word-places-lens { position: absolute; pointer-events: none; max-width: none; }
    .word-places-lens.is-word {
        border-radius: calc(5 * var(--word-places-pixel, 1px));
        box-shadow: 0 0 0 var(--word-places-pixel, 1px) #9ca3af,
                    0 var(--word-places-pixel, 1px) calc(9 * var(--word-places-pixel, 1px)) rgba(0, 0, 0, 0.6);
    }
    .word-places-lens.is-corner { border-radius: 6px; box-shadow: 0 0 0 1px #9ca3af, 0 2px 12px rgba(0, 0, 0, 0.5); }
    html:not([data-word-places]) .word-places-switch { display: none !important; }
    .word-places-switch.q-btn.is-off .q-icon { opacity: 0.5; }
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
                     + [kraken_credit(tr, 'Word places: {who}')] * kraken)


class Choices:
    """Whether words are shown on the image, and how: one button with a menu, which Browse has by the text and
    among the image's tools (on a phone, an entry of their ⋮). A choice made in one menu shows in the others.
    Nothing is drawn while the feature is off."""

    def __init__(self, client: Any):
        self.on = bool(safe_user_get(SETTING, True))
        self.look = Look.of(safe_user_get(LOOK_SETTING, None))
        self._client = client
        self._buttons: list[Any] = []
        self._tips: list[Any] = []
        self._menus: list[dict[str, Any]] = []

    def button(self, props: str, testid: str, menu_classes: str = '') -> None:
        if not word_positions_enabled():
            return
        name = tr('Words on image')
        button = ui.button(icon='highlight_alt').props(
            f'{props} aria-label="{name}" aria-haspopup=true data-testid="{testid}" data-new=word-places').classes('word-places-switch')
        self._buttons.append(button)
        with button:
            self._tips.append(ui.tooltip(name).style('white-space: pre-line; max-width: 340px'))
            self._menu(menu_classes)
        self._draw()

    def entry(self) -> None:
        """The line of a phone's menu: the same choices, in a menu of its own."""
        if not word_positions_enabled():
            return
        with ui.menu_item(auto_close=False).classes('browse-menu-item word-places-switch').props(
                'aria-haspopup=true data-image-entry="word-places" data-new=word-places'):
            with ui.item_section().props('avatar').classes('browse-menu-icon'):
                ui.icon('highlight_alt', size='20px')
            ui.item_section(tr('Words on image'))
            self._menu('browse-image-menu')

    def _menu(self, classes: str) -> None:
        with ui.menu().classes(classes), ui.column().classes('q-pa-md gap-2'):
            on = ui.checkbox(tr('Show words on the image'), value=self.on,
                             on_change=lambda e: self._set(on=e.value)).props('dense')
            with ui.column().classes('gap-2 w-full').bind_visibility_from(on, 'value'):
                ui.label(tr('How a word is shown on the image')).classes('text-xs')
                where = ui.radio({ENLARGE_NO: tr('Do not enlarge'),
                                  ENLARGE_WORD: tr('Enlarge the word where it stands'),
                                  ENLARGE_CORNER: tr('Enlarge it in a corner of the image')}, value=self.look.enlarge,
                                 on_change=lambda e: self._set(enlarge=e.value)).props('dense')
                ui.label(tr('How many times larger'))
                zoom = ui.slider(min=ZOOM_LEAST, max=ZOOM_MOST, step=ZOOM_STEP, value=self.look.zoom,
                                 on_change=lambda e: self._set(zoom=e.value)).props(
                    f'label snap markers aria-label="{tr("How many times larger")}"').classes('w-full')
                zoom.bind_enabled_from(where, 'value', lambda v: v != ENLARGE_NO)
                line = ui.checkbox(tr('A light band along the line'), value=self.look.line,
                                   on_change=lambda e: self._set(line=e.value)).props('dense')
        self._menus.append({'on': on, 'enlarge': where, 'zoom': zoom, 'line': line})

    def _set(self, on: Optional[bool] = None, **look: Any) -> None:
        now, chosen = self.on if on is None else bool(on), Look.of({**self.look.saved(), **look})
        if (now, chosen) == (self.on, self.look):        # another menu, brought to the choice just made
            return
        if now != self.on:
            self.on = now
            safe_user_set(SETTING, now)
            self.run(f'window.wordPositions && window.wordPositions.setOn({json.dumps(now)})')
        if chosen != self.look:
            self.look = chosen
            safe_user_set(LOOK_SETTING, chosen.saved())
            self.run(f'window.wordPositions && window.wordPositions.setLook({json.dumps(chosen.saved())})')
        self._draw()

    def _draw(self) -> None:
        for button in self._buttons:
            button.classes(add='' if self.on else 'is-off', remove='is-off' if self.on else '')
        for menu in self._menus:
            for name, value in {'on': self.on, **self.look.saved()}.items():
                if menu[name].value != value:
                    menu[name].value = value

    def say(self, overlays: list[Overlay]) -> None:
        """Whose work the page's places are, in the buttons' tooltips."""
        for tip in self._tips:
            tip.set_text(f'{tr("Words on image")}\n{credit(overlays)}')

    def run(self, js: str) -> None:
        try:
            self._client.run_javascript(js)
        except Exception as exc:  # the reader left: an aid never stops the page
            logger.debug('word places not sent: %s', exc)


class WordPlaces:
    """The places of one drawn text pane. Every method does nothing while the feature is off."""

    def __init__(self, page: Any, resolved: dict[str, Any], pane: Any, where: Optional[dict[str, str]] = None,
                 choices: Optional[Choices] = None):
        """*pane*: what holds the text; *where*: the image beside it (``QUICK_VIEW``), Browse's with none;
        *choices*: the page's, when the image's tools have their button too."""
        self._page = (page.sys_id, page.volume_ie, page.p_num)
        self._of = page
        self._pane = pane
        self._where = {**where, 'text': f'#{pane.html_id}'} if where else None
        self._text = ''
        self._client = pane.client
        self._asked = 0
        self._choices = choices or Choices(pane.client)
        self._live = word_positions_enabled()
        if self._live:
            self._image = page_image(page, resolved)
            pane.classes('word-places-pane')
            with pane.parent_slot.parent:
                ui.element('div').props('id=word-places-said aria-live=polite')

    def switch(self) -> None:
        """The button by the text's tools: in sight only while the page's image has places."""
        self._choices.button('flat round dense data-tour=word-places', 'browse-word-places')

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
            self._choices.run('window.wordPositions && window.wordPositions.clear()')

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
                self._choices.say(overlays)
            else:
                self._pane.props(remove='tabindex role aria-label')
        if places is not None:
            if self._where:
                places['where'] = self._where
            data = json.dumps(places, ensure_ascii=False, separators=(',', ':'))
            self._choices.run('(function go(n) { if (window.wordPositions) { '
                      f'window.wordPositions.setLook({json.dumps(self._choices.look.saved())}); '
                      f'window.wordPositions.setOn({json.dumps(self._choices.on)}); window.wordPositions.show({data}); '
                      '} else if (n) setTimeout(function () { go(n - 1); }, 100); })(30)')
