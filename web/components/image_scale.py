# -*- coding: utf-8 -*-
"""Browse: a scale bar on the image, and a tool that measures on it.

The page is drawn first and the photograph's size, two sidecar reads, comes after it (``show``): off the
event loop, from ``shared/image_scale.py``, to ``web/static/js/image_scale.js``, which decides whether
the image that loaded is that photograph and draws the bar and the line. Here is what it draws with: the
row under the image's tools, the credit, the styles. Nothing of it is on the page while
``IMAGE_SCALE_ENABLED`` is off.
"""
from __future__ import annotations

import hashlib
import json
import logging
from html import escape
from pathlib import Path
from typing import Any, Optional

from nicegui import background_tasks, context, run, ui

from shared.image_scale import PhotoSize, image_scale_enabled, page_photo_size
from web.translations import tr

logger = logging.getLogger(__name__)

_JS_PATH = Path(__file__).resolve().parents[1] / 'static' / 'js' / 'image_scale.js'

#: The tool's button on the image's head, run in the browser.
TOGGLE_JS = '() => { if (window.imageScale) window.imageScale.toggle(); }'

_STYLE = '''<style>
    .image-scale { position: absolute; inset: 0; pointer-events: none; overflow: hidden; }
    .image-scale > svg { position: absolute; inset: 0; width: 100%; height: 100%; }
    .image-scale path { fill: none; stroke-linecap: round; }
    .image-scale .is-under { stroke: rgba(0, 0, 0, 0.75); stroke-width: 5; }
    .image-scale .is-line { stroke: #fff; stroke-width: 2; }
    .image-scale circle { r: 6px; fill: rgba(255, 255, 255, 0.25); stroke: #fff; stroke-width: 2;
        filter: drop-shadow(0 0 1px #000) drop-shadow(0 0 1px #000); }
    @media (pointer: coarse) { .image-scale circle { r: 10px; } }
    .image-scale-length, .image-scale-bar {
        position: absolute; padding: 3px 8px; border-radius: 4px; white-space: nowrap;
        background: rgba(0, 0, 0, 0.72); color: #fff; font-size: 0.8125rem; line-height: 1.3;
        font-variant-numeric: tabular-nums;
    }
    /* the left corner in both languages: Cambridge's label, with its own ruler, is at the lower right */
    .image-scale-bar { left: 10px; bottom: 10px; display: flex; flex-direction: column; align-items: center; gap: 2px; padding-bottom: 6px; }
    .image-scale-bar i { height: 7px; border: 2px solid #fff; border-top: 0; box-sizing: border-box; }
    .image-scale-length[hidden], .image-scale-bar[hidden] { display: none; }
    html[data-image-scale-on="yes"] .image-container, html[data-image-scale-on="yes"] .image-container * {
        cursor: crosshair !important; touch-action: none !important;
    }
    .image-scale-row {
        display: flex; flex-wrap: wrap; align-items: center; gap: 4px 12px; padding: 6px 12px;
        border-top: 1px solid var(--image-frame-line); font-size: 0.875rem; line-height: 1.4;
    }
    .image-scale-row[hidden], .image-scale-row [data-in]:not([data-in~="any"]) { display: none; }
    .image-scale-row[data-state="fgp"] [data-in~="fgp"], .image-scale-row[data-state="hand"] [data-in~="hand"],
    .image-scale-row[data-state="none"] [data-in~="none"], .image-scale-row[data-state="mark"] [data-in~="mark"] { display: inline-flex; }
    .image-scale-row p { margin: 0; flex: 0 1 auto; }
    /* the result has its room before it comes: a row that grew would move the image under the pointer */
    .image-scale-row output { flex: none; min-width: 9.5em; min-height: 1.4em; font-weight: 600; font-variant-numeric: tabular-nums; }
    .image-scale-row[data-state="none"] output { min-width: 3.5em; }
    .image-scale-row[data-state="mark"] output { display: none; }
    .image-scale-row label { align-items: center; gap: 6px; }
    .image-scale-row input {
        width: 5em; padding: 4px 8px; border-radius: 4px; border: 1px solid var(--text-on-image-frame-muted);
        background: var(--image-frame-raised); color: inherit; font: inherit; text-align: center;
    }
    .image-scale-row button {
        padding: 4px 12px; min-height: 32px; border-radius: 4px; border: 1px solid var(--text-on-image-frame-muted);
        align-items: center; justify-content: center; background: transparent; color: inherit; font: inherit; cursor: pointer;
    }
    .image-scale-row button:hover:not(:disabled) { background: rgba(255, 255, 255, 0.12); }
    .image-scale-row button:disabled { opacity: 0.5; cursor: default; }
    .image-scale-row :is(button, input):focus-visible { outline: 2px solid var(--text-on-image-frame); outline-offset: 2px; }
    .image-scale-row .image-scale-close { display: inline-flex; margin-inline-start: auto; border: 0; padding: 4px; min-width: 32px; }
    .image-scale-close .material-icons { font-size: 20px; }
    /* with one more button the head keeps its one line beside two sources */
    @media not all and (max-width: 640px) {
        .browse-image-head .browse-image-tools { column-gap: 3px !important; }
        .browse-image-head .browse-image-group { gap: 1px !important; }
    }
    .q-btn[data-action="measure"][aria-pressed="true"] { background: rgba(255, 255, 255, 0.22) !important; }
    .image-scale-credit { visibility: visible; }  /* the strip is kept out of sight until its credit is known */
    html:not([data-image-scale="fgp"]) .image-scale-credit.is-fgp,
    html:not([data-image-scale="hand"]) .image-scale-credit.is-hand { display: none !important; }
    @media (max-width: 640px) {
        .image-scale-row { padding: 6px 10px; }
        .image-scale-row button { min-height: 40px; }
        .image-scale-row .image-scale-close { min-width: 40px; }
        .image-scale-row input { min-height: 40px; font-size: 16px; }
        .image-scale-row p { flex: 1 1 100%; }
        .image-scale-row .image-scale-close { order: -1; }
        .image-scale-row p { order: -2; flex: 1 1 calc(100% - 60px); }
    }
    @media print { .image-scale, .image-scale-credit { display: none !important; } }
</style>
'''


def head_html() -> str:
    """The page's styles and script, or '' while the feature is off."""
    if not image_scale_enabled():
        return ''
    try:
        version = hashlib.sha256(_JS_PATH.read_bytes()).hexdigest()[:10]
    except OSError:
        logger.warning('image_scale: %s is missing', _JS_PATH)
        return ''
    return f'{_STYLE}<script src="/static/js/image_scale.js?v={version}" defer></script>\n'


def page_key(page: Any) -> str:
    """The page an image is drawn for, by which the script finds that image."""
    return f'{page.sys_id}/{page.volume_ie or ""}/{page.p_num}'


def image_attr(page: Any) -> str:
    """The attribute of the page's ``<img>`` that the script finds it by; '' while the feature is off."""
    return f'data-scale-page="{escape(page_key(page), quote=True)}"' if image_scale_enabled() else ''


def row_html() -> str:
    """The row under the image's tools: what is known of the scale, the measurement, and the scale by
    hand. ``data-in``: the states of the script that show each part."""
    def say(states: str, text: str) -> str:
        return f'<p data-in="{states}">{escape(tr(text))}</p>'

    def button(states: str, act: str, text: str) -> str:
        return f'<button type="button" data-in="{states}" data-scale-do="{act}">{escape(tr(text))}</button>'

    length = escape(tr('Length in cm'))
    return (
        f'<div class="image-scale-row browse-frame print-hide" hidden data-state="wait" role="group" '
        f'aria-label="{escape(tr("Measure"), quote=True)}" data-cm="{escape(tr("cm"), quote=True)}" '
        f'data-mm="{escape(tr("mm"), quote=True)}" data-bar="{escape(tr("Scale: {length}"), quote=True)}">'
        + say('fgp', 'Drag between two points on the image: the distance, and the angle to the horizontal.')
        + say('none', 'The scale of this photograph is not known. A drag between two points shows the angle to the horizontal.')
        + say('mark', 'Drag along a known length on the ruler in the photograph, and type that length.')
        + say('hand', 'The scale was set by hand, for this photograph only.')
        + '<output aria-live="polite" dir="auto"></output>'
        + button('none', 'mark', 'Set the scale by hand')
        + f'<label data-in="mark">{length}<input type="text" inputmode="decimal" autocomplete="off" dir="ltr" maxlength="6"></label>'
        + button('mark', 'set', 'OK') + button('mark', 'cancel', 'Cancel') + button('hand', 'forget', 'Remove')
        + f'<button type="button" class="image-scale-close" data-scale-do="close" aria-label="{escape(tr("Close"), quote=True)}">'
          '<i class="material-icons" aria-hidden="true">close</i></button></div>')


def row() -> None:
    """Draw the row, closed: the script opens it."""
    if image_scale_enabled():
        ui.html(row_html(), sanitize=False).classes('w-full')


def credit() -> None:
    """Whose the scale is, in the image's credit strip: in sight only while the bar is."""
    if image_scale_enabled():
        for source, text in (('is-fgp', 'Scale: FGP measurements'), ('is-hand', 'Scale: set by hand')):
            ui.label(tr(text)).classes(f'text-xs browse-frame-muted image-scale-credit {source}').style('font-style: italic;')


def payload(page: Any, size: Optional[PhotoSize]) -> dict[str, Any]:
    return {'page': page_key(page),
            'size': {'w': round(size.width_mm, 2), 'h': round(size.height_mm, 2)} if size else None}


def show(page: Any) -> None:
    """The page's image is drawn: find its photograph's size and hand it to the script."""
    if image_scale_enabled():
        background_tasks.create(_show(page, context.client), name='browse-image-scale')


async def _show(page: Any, client: Any) -> None:
    try:
        size = await run.io_bound(page_photo_size, page.sys_id, page.p_num, page.total_pages or 0,
                                  volume_suffix=page.volume_suffix or 1)
    except Exception:
        logger.warning('image scale failed for %s p. %s', page.sys_id, page.p_num, exc_info=True)
        size = None
    data = json.dumps(payload(page, size), ensure_ascii=False)
    try:
        client.run_javascript('(function go(n) { if (window.imageScale) window.imageScale.show(' + data + ');'
                              ' else if (n) setTimeout(function () { go(n - 1); }, 100); })(30)')
    except Exception as exc:  # the reader left: an aid never stops the page
        logger.debug('image scale not sent: %s', exc)
