# -*- coding: utf-8 -*-
"""Browse: what could have stood in a gap of the manuscript, on its image.

The reader drags across a hole, a stain or a torn edge and gets about how many letters it took, in this scribe's
hand; types words and sees whether they fit; and lays copies of the scribe's own words over it. The estimate is
``shared/gap_letters.py``; ``web/static/js/gap_tool.js`` does its arithmetic as the pointer moves, with the numbers
in the row's ``data-model``, and draws. Here is the row under the image, drawn closed, and what the script is sent
when the tool is first turned on (the row's ``wanted``): the hand of the page and its words, for each image the
page may show. Where the words' places are not known (``WORD_POSITIONS_ENABLED``, or a page without them) the
script asks the reader to show the hand. Nothing of it is on the page while ``GAP_TOOL_ENABLED`` is off.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
from html import escape
from pathlib import Path
from typing import Any
from uuid import uuid4

from nicegui import background_tasks, context, run, ui

from shared.fgp_service import get_fgp_service
from shared.gap_letters import MODEL, Hand, hand_of
from shared.word_positions_service import get_word_positions_service, in_widths, word_positions_enabled
from web.components.image_scale import page_key
from web.components.word_positions import page_image
from web.translations import tr

logger = logging.getLogger(__name__)

ENV_ENABLED = 'GAP_TOOL_ENABLED'
UNIT = 10000        # as UNIT in gap_tool.js: the lengths it gets are ten-thousandths of the image's width
_STATIC = Path(__file__).resolve().parents[1] / 'static'
_JS = 'js/gap_tool.js'
_FONT = 'fonts/keter-aram-tsova/KeterAramTsova.woff2'

#: The tool's button on the image's head, run in the browser.
TOGGLE_JS = '() => { if (window.gapTool) window.gapTool.toggle(); }'

#: The hand the typed words are drawn in: a square hand of the Genizah's time. The script asks for the file when the
#: tool is opened, not before. Hebrew alone; without the file, and for other letters, the next font of the stack.
_FACE = '''<style>
    @font-face {
        font-family: 'Keter Aram Tsova'; font-display: swap; src: url('%s') format('woff2');
        unicode-range: U+0020-0022, U+0027-0029, U+002C-002E, U+003A-003B, U+003F, U+00A0, U+0590-05FF, U+FB1D-FB4F;
    }
</style>'''

_STYLE = '''<style>
    .gap-tool { position: absolute; inset: 0; pointer-events: none; overflow: hidden; }
    .gap-tool > svg { position: absolute; inset: 0; width: 100%; height: 100%; }
    .gap-tool > svg path { fill: none; stroke-linecap: round; }
    .gap-tool .is-under { stroke: rgba(0, 0, 0, 0.75); stroke-width: 5; }
    .gap-tool .is-line { stroke: #fff; stroke-width: 2; }
    .gap-tool .is-box { stroke: #fff; stroke-width: 1.5; stroke-dasharray: 5 4; fill: rgba(255, 255, 255, 0.12) !important; filter: drop-shadow(0 0 1px #000); }
    .gap-tool-count {
        position: absolute; padding: 3px 8px; border-radius: 4px; white-space: nowrap;
        background: rgba(0, 0, 0, 0.78); color: #fff; font-size: 0.8125rem; line-height: 1.3;
    }
    /* the reader's words, and a copy of the scribe's: blue, as nothing on the photograph is */
    .gap-tool-text {
        position: absolute; left: 0; top: 0; transform-origin: 0 0; white-space: pre; line-height: 1; color: #123abc;
        font-family: 'Keter Aram Tsova', 'David', 'Frank Ruehl', 'Noto Serif Hebrew', 'Noto Sans Hebrew', serif; text-shadow: 0 0 2px #fff, 0 0 2px #fff, 0 0 4px #fff;
    }
    .gap-tool-text[data-how="long"], .gap-tool-text[data-how="short"] { color: #a11212; }
    .gap-tool-piece { position: absolute; left: 0; top: 0; transform-origin: 0 0; outline: none; }
    .gap-tool-piece canvas { position: absolute; inset: 0; width: 100%; height: 100%; }
    .gap-tool-piece.is-whole canvas { mix-blend-mode: multiply; }
    .gap-tool-piece svg { position: absolute; inset: 0; width: 100%; height: 100%; overflow: visible; }
    /* --px: a pixel of the screen, however far the image is zoomed */
    .gap-tool-piece polygon { fill: none; stroke: #1d4ed8; stroke-width: calc(1.25px * var(--px)); stroke-dasharray: calc(4px * var(--px)) calc(3px * var(--px)); vector-effect: non-scaling-stroke; }
    .gap-tool-piece polygon.is-under { stroke: rgba(255, 255, 255, 0.85); stroke-width: calc(2.5px * var(--px)); stroke-dasharray: none; }
    .gap-tool-piece.is-picked polygon:not(.is-under) { stroke-width: calc(2px * var(--px)); stroke-dasharray: none; }
    .gap-tool-piece:focus-visible polygon.is-under { stroke-width: calc(5px * var(--px)); }
    .gap-tool-tools { position: absolute; display: flex; gap: 2px; padding: 2px; border-radius: 6px; background: rgba(0, 0, 0, 0.82); pointer-events: auto; }
    .gap-tool-tools button {
        display: inline-flex; align-items: center; justify-content: center; width: 32px; height: 32px; padding: 0; border: 0; border-radius: 4px;
        background: transparent; color: #fff; cursor: pointer; touch-action: manipulation;
    }
    .gap-tool-tools button:hover { background: rgba(255, 255, 255, 0.18); }
    .gap-tool-tools .material-icons { font-size: 20px; }
    @media (pointer: coarse) { .gap-tool-tools button { width: 42px; height: 42px; } }
    .gap-tool [hidden] { display: none !important; }
    html[data-gap-tool-on="yes"] .browse-image-card .image-container, html[data-gap-tool-on="yes"] .browse-image-card .image-container :not(.gap-tool-tools, .gap-tool-tools *) {
        cursor: crosshair !important; touch-action: none !important;
    }
    .gap-tool-row {
        display: flex; flex-wrap: wrap; align-items: center; gap: 6px 12px; padding: 8px 12px;
        border-top: 1px solid var(--image-frame-line); font-size: 0.875rem; line-height: 1.4;
    }
    .gap-tool-row[hidden], .gap-tool-row [data-in] { display: none; }
    .gap-tool-row[data-state="page"] [data-in~="page"], .gap-tool-row[data-state="hand"] [data-in~="hand"],
    .gap-tool-row[data-state="show"] [data-in~="show"], .gap-tool-row[data-state="check"] [data-in~="check"] { display: inline-flex; }
    .gap-tool-row:not(.is-asked) [data-gap-do="cancel"], .gap-tool-row:not(.has-pieces) [data-gap-do="clear"],
    .gap-tool-row:not(.has-words) .gap-tool-press { display: none !important; }
    .gap-tool-row p { margin: 0; flex: 1 1 calc(100% - 60px); }
    .gap-tool-row output { font-weight: 600; min-height: 1.4em; }
    .gap-tool-row .gap-tool-letters { flex: 1 1 100%; }
    .gap-tool-row .gap-tool-fit { min-width: 9em; }
    .gap-tool-row label { align-items: center; gap: 6px; }
    .gap-tool-row input {
        width: 13em; max-width: 100%; padding: 4px 8px; border-radius: 4px; border: 1px solid var(--text-on-image-frame-muted);
        background: var(--image-frame-raised); color: inherit; font: inherit;
    }
    .gap-tool-row button {
        padding: 4px 12px; min-height: 32px; border-radius: 4px; border: 1px solid var(--text-on-image-frame-muted);
        align-items: center; justify-content: center; background: transparent; color: inherit; font: inherit; cursor: pointer;
    }
    .gap-tool-row button:hover:not(:disabled) { background: rgba(255, 255, 255, 0.12); }
    .gap-tool-row button[aria-pressed="true"] { background: rgba(255, 255, 255, 0.24); }
    .gap-tool-row button:disabled { opacity: 0.5; cursor: default; }
    .gap-tool-row :is(button, input):focus-visible, .gap-tool-tools button:focus-visible { outline: 2px solid var(--text-on-image-frame, #fff); outline-offset: 2px; }
    .gap-tool-row .gap-tool-close { display: inline-flex; margin-inline-start: auto; border: 0; padding: 4px; min-width: 32px; }
    .gap-tool-close .material-icons { font-size: 20px; }
    .q-btn[data-action="gap"][aria-pressed="true"] { background: rgba(255, 255, 255, 0.22) !important; }
    @media (max-width: 640px) {
        .gap-tool-row { padding: 6px 10px; }
        .gap-tool-row button { min-height: 40px; }
        .gap-tool-row .gap-tool-close { min-width: 40px; }
        .gap-tool-row input { min-height: 40px; font-size: 16px; }
        .gap-tool-row label { flex: 1 1 100%; }
        .gap-tool-row label input { flex: 1 1 auto; width: 6em; }
    }
    @media print { .gap-tool { display: none !important; } }
</style>
'''

#: What the script writes with: the names it knows them by, and the texts.
_WORDS = {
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
    return os.environ.get(ENV_ENABLED, '').strip().lower() in ('1', 'true', 'yes', 'on')


def head_html() -> str:
    """The page's styles and script, or '' while the feature is off."""
    if not gap_tool_enabled():
        return ''
    script, font = _address(_JS), _address(_FONT)
    if not script:
        return ''
    return f'{_FACE % font if font else ""}{_STYLE}<script src="{script}" defer></script>\n'


def _address(name: str) -> str:
    """Where a file of the site's static folder is served, by its content; '' where it is missing."""
    try:
        return f'/static/{name}?v={hashlib.sha256((_STATIC / name).read_bytes()).hexdigest()[:10]}'
    except OSError:
        logger.warning('gap_tool: %s is missing', _STATIC / name)
        return ''


def row_html(key: str, name: str) -> str:
    """The row under the image of the page of this *key*. *name*: the row's own, which its answer bears: the page
    is drawn again for another image source too. ``data-in``: the states of the script that show each
    part: ``page`` (the page's own words measure), ``hand`` (a stretch the reader showed does), ``show`` (the
    reader is to show one), ``check`` (the same, on a page whose words are known: they are filled in). The template: the buttons beside a copy that was pressed."""
    def quoted(text: str) -> str:
        return escape(tr(text), quote=True)

    def say(states: str, text: str, press: str = '') -> str:
        more = f' <span class="gap-tool-press">{escape(tr(press))}</span>' if press else ''
        return f'<p data-in="{states}"><span>{escape(tr(text))}{more}</span></p>'

    def button(states: str, act: str, text: str) -> str:
        return f'<button type="button" data-in="{states}" data-gap-do="{act}">{escape(tr(text))}</button>'

    def icon(act: str, sign: str, text: str) -> str:
        return (f'<button type="button" data-gap-do="{act}" title="{quoted(text)}" aria-label="{quoted(text)}">'
                f'<i class="material-icons" aria-hidden="true">{sign}</i></button>')

    def box(states: str, kind: str, text: str) -> str:
        return (f'<label data-in="{states}">{escape(tr(text))}<input type="text" class="{kind}" dir="auto" autocomplete="off" '
                f'spellcheck="false" maxlength="120"></label>')

    words = ' '.join(f'data-{word}="{quoted(text)}"' for word, text in _WORDS.items())
    model = escape(json.dumps(MODEL, ensure_ascii=False, separators=(',', ':')), quote=True)
    return (
        f'<div class="gap-tool-row browse-frame print-hide" hidden data-state="wait" role="group" data-page="{escape(key, quote=True)}" data-row="{name}" '
        f'aria-label="{quoted("What fits in a gap")}" data-model="{model}" {words}>'
        + say('page', 'Drag across a gap, from one letter in sight to the next: about how many letters it held, counting '
                      'spaces.', 'Press a word for a copy of it, to lay over the gap.')
        + say('hand', 'Drag across a gap, from one letter in sight to the next: about how many letters it held, counting '
                      'spaces, by the writing you marked.')
        + say('show', 'First mark some clear writing: drag along it, and type what is written there, or how many letters it '
                      'has, counting spaces.')
        + say('check', 'Drag along some clear writing, and correct the words if they were misread.')
        + '<button type="button" class="gap-tool-close" data-gap-do="close" '
          f'aria-label="{quoted("Close")}"><i class="material-icons" aria-hidden="true">close</i></button>'
        + '<output class="gap-tool-letters" data-in="page hand" aria-live="polite" dir="auto"></output>'
        + box('page hand', 'gap-tool-typed', 'Do these words fit?')
        + '<output class="gap-tool-fit" data-in="page hand" aria-live="polite" dir="auto"></output>'
        + box('show check', 'gap-tool-shown', 'What is written there')
        + button('show check', 'shown', 'OK') + button('show check', 'cancel', 'Cancel')
        + f'<button type="button" data-in="page hand show check" data-gap-do="cut" aria-pressed="false">{escape(tr("Copy a piece"))}</button>'
        + button('page', 'show', 'Measure by other writing') + button('hand', 'show', 'Mark other writing')
        + button('hand', 'forget', 'Remove the mark')
        + button('page hand show check', 'clear', 'Remove the copies')
        + '<template>' + icon('left', 'rotate_left', 'Turn the copy left') + icon('right', 'rotate_right', 'Turn the copy right')
        + icon('remove', 'delete', 'Remove the copy') + '</template></div>')


def row(page: Any, resolved: dict[str, Any]) -> None:
    """Draw the row, closed: the script opens it. *resolved*: the page's image, from ``resolve_image_url``."""
    if not gap_tool_enabled():
        return
    image, name, client = page_image(page, resolved), uuid4().hex, context.client
    html = ui.html(row_html(page_key(page), name), sanitize=False).classes('w-full')
    html.on('wanted', lambda: background_tasks.create(_send(page, image, name, client), name='browse-gap-tool'), args=[])
    ui.run_javascript('window.gapTool && window.gapTool.drawn()')


def payload(image: dict[str, Any], name: str, hands: dict[str, tuple[float, Hand]]) -> dict[str, Any]:
    """What the script gets: the *name* of the row that asked, whose *image* the page shows and, for each image it may show, its proportions, the
    hand on it, and the words."""
    def units(value: float) -> int:
        return round(value * UNIT)

    return {'row': name, 'image': image, 'images': {
        provider: {'aspect': round(aspect, 5), 'mix': round(hand.mix, 4), 'spread': round(hand.spread, 3),
                   'lines': [{'p': [units(v) for point in line.middle for v in point], 't': units(line.tall),
                              's': round(line.scale * UNIT, 2)} for line in hand.lines],
                   'words': [[*(units(v) for point in outline for v in point), n] for outline, n, _word in hand.words],
                   'said': [word for _outline, _n, word in hand.words], 'loose': hand.loose}
        for provider, (aspect, hand) in hands.items()}}


def _find(page: Any) -> dict[str, tuple[float, Hand]]:
    """The hand of the page on each image it may show, from its automatic reading or, on an image that has none, from
    an edition whose words were placed; {} where the words' places are not known."""
    service = get_word_positions_service() if word_positions_enabled() else None
    if service is None or not service.is_available():
        return {}
    out: dict[str, tuple[float, Hand]] = {}
    where = page.sys_id, page.volume_ie, page.p_num
    for rows in (service.readings, lambda *it: service.editions(*it, _editions(page.sys_id))):
        found: dict[str, tuple[float, Hand]] = {}
        for provider, fit, reading in rows(*where):
            hand = hand_of(reading, in_widths(fit)) if provider not in out else None
            if hand and (provider not in found or len(hand.words) > len(found[provider][1].words)):
                found[provider] = fit.aspect, hand
        out.update(found)
    return out


def _editions(sys_id: str) -> list[str]:
    return [source.get('content') or '' for source in get_fgp_service().get_fgp_sources_for_fragment(sys_id)]


async def _send(page: Any, image: dict[str, Any], name: str, client: Any) -> None:
    try:
        hands = await run.io_bound(_find, page) or {}
    except Exception:
        logger.warning('gap tool failed for %s p. %s', page.sys_id, page.p_num, exc_info=True)
        hands = {}
    data = json.dumps(payload(image, name, hands), ensure_ascii=False, separators=(',', ':'))
    try:
        client.run_javascript(f'window.gapTool && window.gapTool.set({data})')
    except Exception as exc:  # the reader left: an aid never stops the page
        logger.debug('gap tool not sent: %s', exc)
