# -*- coding: utf-8 -*-
"""A scale bar on the image, and a tool that measures on it: Browse, and the Joins Lab, whose Compare shows
two fragments at one scale.

The page is drawn first and the photograph's size, two sidecar reads, comes after it (``show``): off the
event loop, from ``shared/image_scale.py``, to ``web/static/js/image_scale.js``, which decides whether
the image that loaded is that photograph and draws the bar and the line. Here is what it draws with: the
row under the image's tools, the credit, the styles. Nothing of it is on the page while
``IMAGE_SCALE_ENABLED`` is off.

Browse has one image. In the Joins Lab each viewer (``web/components/anchor_viewer.py``) names its own: *root*,
the class of the element with its image, its row and its Measure button. Two viewers inside one element with
``PAIR_ATTR`` are a pair: at one scale while the size of both photographs is known (``pair_html``).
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
from web.components import image_tag
from web.translations import tr

logger = logging.getLogger(__name__)

_JS_PATH = Path(__file__).resolve().parents[1] / 'static' / 'js' / 'image_scale.js'

#: The tool's button on the image's head, run in the browser.
TOGGLE_JS = '() => { if (window.imageScale) window.imageScale.toggle(); }'

#: The element that holds two viewers to be shown at one scale, their strip and their switches.
PAIR_ATTR = 'data-scale-pair'
#: The switch "Same scale": any button inside that element.
SAME_ATTR = 'data-scale-do=same'


def toggle_js(root: str) -> str:
    """The Measure button of the viewer *root*."""
    return f"() => {{ if (window.imageScale) window.imageScale.toggle('{root}'); }}"

_STYLE = '''<style>
    .image-scale { position: absolute; inset: 0; pointer-events: none; overflow: hidden; }
    .image-scale > svg { position: absolute; inset: 0; width: 100%; height: 100%; }
    .image-scale path { fill: none; stroke-linecap: round; }
    .image-scale .is-under { stroke: rgba(0, 0, 0, 0.75); stroke-width: 5; }
    .image-scale .is-line { stroke: #fff; stroke-width: 2; }
    .image-scale circle { r: 6px; fill: rgba(255, 255, 255, 0.25); stroke: #fff; stroke-width: 2;
        filter: drop-shadow(0 0 1px #000) drop-shadow(0 0 1px #000); }
    @media (pointer: coarse) { .image-scale circle { r: 10px; } }
    .image-scale-bar {
        position: absolute; padding: 3px 8px; border-radius: 4px; white-space: nowrap;
        background: rgba(0, 0, 0, 0.72); color: #fff; font-size: 0.8125rem; line-height: 1.3;
        font-variant-numeric: tabular-nums;
    }
    /* the left corner in both languages: Cambridge's label, with its own ruler, is at the lower right */
    .image-scale-bar { left: 10px; bottom: 10px; display: flex; flex-direction: column; align-items: center; gap: 2px; padding-bottom: 6px; }
    .image-scale-bar i { height: 7px; border: 2px solid #fff; border-top: 0; box-sizing: border-box; }
    .image-scale-bar[hidden] { display: none; }
    [data-image-scale-on="yes"] .image-container, [data-image-scale-on="yes"] .image-container :not(.image-tag, .image-tag *) {
        cursor: crosshair !important; touch-action: none !important;
    }
    .image-scale-bar small { font-size: 0.6875rem; line-height: 1.2; opacity: 0.85; }
    .image-scale-bar small:empty { display: none; }
    /* the pair's strip, over the two images: the switch, one bar for both, whose the scale is */
    .image-scale-pair { display: flex; flex-wrap: wrap; align-items: center; gap: 4px 20px; min-height: 40px; padding-block: 4px;
        color: var(--text-secondary); font-size: 0.875rem; }
    .image-scale-pair .image-scale-bar { position: static; padding: 0; background: none; color: var(--text-primary); }
    .image-scale-pair .image-scale-bar i { border-color: currentColor; }
    .image-scale-same { display: inline-flex; align-items: center; gap: 6px; min-height: 32px; padding: 2px 12px; border-radius: 16px;
        border: 1px solid var(--border-medium, var(--border-light)); background: transparent; color: var(--text-secondary); font: inherit; cursor: pointer; }
    .image-scale-same .material-icons { font-size: 18px; }
    .image-scale-same[aria-pressed="true"] { background: var(--primary-ground); border-color: var(--primary-ground); color: var(--text-on-masthead); }
    .image-scale-same:focus-visible { outline: 2px solid var(--primary-600); outline-offset: 2px; }
    /* the lines of writing drawn on to the edge of each image; one above the other the two have no edge to meet at */
    .image-scale-guides .is-under { stroke: rgba(0, 0, 0, 0.5); stroke-width: 3; }
    .image-scale-guides .is-line { stroke: #7fdcff; stroke-width: 1.25; }
    .image-scale-note { position: absolute; inset-inline: 8px; top: 8px; margin-inline: auto; width: fit-content; max-width: calc(100% - 16px);
        display: flex; align-items: center; gap: 6px; padding: 2px 4px 2px 10px; padding-inline: 10px 4px; border-radius: 4px;
        background: rgba(0, 0, 0, 0.78); color: #fff; font-size: 0.8125rem; line-height: 1.3; }
    .image-scale-note[hidden] { display: none; }
    @media (max-width: 640px) { .is-guides, .image-scale-guides, .image-scale-note { display: none !important; } }
    [data-scale-do="same"]:disabled { opacity: 0.5; cursor: default; }
    [data-scale-pair]:not([data-scale-same="fgp"]) .image-scale-pair .is-fgp,
    [data-scale-pair]:not([data-scale-same="hand"]) .image-scale-pair .is-hand { display: none; }
    /* the Joins Lab's image tab: with one more button its bar keeps its one line */
    .jl-frag .anchor-image-pane:not(:fullscreen) .anchor-controls-bar .q-btn { min-width: 31px !important; width: 31px; }
    .jl-frag .image-scale-row .image-scale-close { order: -1; }
    .jl-frag .image-scale-row p { order: -2; flex: 1 1 calc(100% - 60px); }
    @media (max-width: 380px) {
        .jl-frag .anchor-image-pane:not(:fullscreen) .anchor-controls-bar .q-btn { min-width: 29px !important; width: 29px; }
    }
    .compare-scale { flex: none; margin-block: -8px; padding-inline: 16px; display: flex; flex-wrap: wrap; align-items: center;
        justify-content: space-between; gap: 0 20px; border-bottom: 1px solid var(--border-light); background: var(--bg-secondary); }
    .compare-spacing { display: flex; flex-wrap: wrap; gap: 0 20px; }
    .compare-spacing .jl-spacing { margin: 0; padding-block: 4px; font-size: 0.875rem; }
    :is(.compare-same-scale, .compare-extend-lines).q-btn { display: none; }
    :is(.compare-same-scale, .compare-extend-lines)[aria-pressed="true"] { background: rgba(255, 255, 255, 0.18) !important; }
    /* where Compare shows the two images alone (common.css, "Compare on a phone") their space is not taken */
    @media (max-width: 640px), (max-height: 520px) and (orientation: landscape) {
        .compare-same-scale.q-btn { display: inline-flex; }
        .compare-scale:not(:has(+ .compare-panes.compare-text-shown)) { display: none; }
        /* one more button, and the viewers' bars keep the lines they had */
        .compare-panes .anchor-controls-bar .q-btn { min-width: 36px !important; }
    }
    @media (max-width: 640px) { .compare-panes .anchor-controls-bar .q-btn { min-width: 29px !important; width: 29px; } }
    /* the head has no room for one more: the switch is in the strip, with the text */
    @media (max-width: 379px) { .compare-same-scale.q-btn { display: none; } }
    /* a phone on its side has the two images side by side, and no strip */
    @media (min-width: 641px) and (max-height: 520px) and (orientation: landscape) { .compare-extend-lines.q-btn { display: inline-flex; } }
    /* one of the two whose scale is not known says so where its bar would be */
    .image-scale-ask { position: absolute; inset-inline: 8px; bottom: 8px; display: flex; flex-wrap: wrap; align-items: center;
        justify-content: center; gap: 4px 10px; margin-inline: auto; width: fit-content; max-width: calc(100% - 16px); padding: 4px 6px 4px 10px;
        border-radius: 4px; background: rgba(0, 0, 0, 0.78); color: #fff; font-size: 0.8125rem; line-height: 1.3; pointer-events: auto; }
    .image-scale-ask[hidden] { display: none; }
    .image-scale-ask button { min-height: 28px; padding: 2px 10px; border: 1px solid rgba(255, 255, 255, 0.6); border-radius: 4px;
        background: transparent; color: inherit; font: inherit; cursor: pointer; }
    :is(.image-scale-ask, .image-scale-note) button:hover { background: rgba(255, 255, 255, 0.14); }
    :is(.image-scale-ask, .image-scale-note) button:focus-visible { outline: 2px solid #fff; outline-offset: 2px; }
    .image-scale .image-scale-shut { flex: none; display: grid; place-items: center; width: 28px; min-height: 28px; padding: 0; border: 0;
        border-radius: 4px; background: transparent; color: inherit; cursor: pointer; pointer-events: auto; }
    .image-scale-shut .material-icons { font-size: 18px; }
    @media (pointer: coarse) { .image-scale .image-scale-shut { width: 40px; min-height: 40px; } }
    .image-scale-row { background: var(--image-frame); color: var(--text-on-image-frame); flex: none; }
    .image-scale-row {
        display: flex; flex-wrap: wrap; align-items: center; gap: 4px 12px; padding: 6px 12px;
        border-top: 1px solid var(--image-frame-line); font-size: 0.875rem; line-height: 1.4;
    }
    .image-scale-row[hidden], .image-scale-row [data-in]:not([data-in~="any"]) { display: none; }
    .image-scale-row[data-state="fgp"] [data-in~="fgp"], .image-scale-row[data-state="hand"] [data-in~="hand"],
    .image-scale-row[data-state="none"] [data-in~="none"], .image-scale-row[data-state="mark"] [data-in~="mark"],
    .image-scale-row[data-state="lines"] [data-in~="lines"] { display: inline-flex; }
    html:not([data-image-scale-number="off"]) .image-scale-row [data-scale-do="number"] { display: none !important; }
    .image-scale-row p { margin: 0; flex: 0 1 auto; }
    /* the result has its room before it comes: a row that grew would move the image under the pointer */
    .image-scale-row output { flex: none; min-width: 9.5em; min-height: 1.4em; font-weight: 600; font-variant-numeric: tabular-nums; }
    .image-scale-row[data-state="none"] output, .image-scale-row[data-state="lines"] output { min-width: 3.5em; }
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
    return f'{image_tag.head_html()}{_STYLE}<script src="/static/js/image_scale.js?v={version}" defer></script>\n'


def page_key(page: Any) -> str:
    """The page an image is drawn for, by which the script finds that image."""
    if page is None:
        # Quick View can display an image from a search hit without a catalogue page.
        # Its unique card root identifies it, and only manual calibration is safe.
        return 'unplaced'
    return f'{page.sys_id}/{page.volume_ie or ""}/{page.p_num}'


def image_attr(page: Any) -> str:
    """The attribute of the page's ``<img>`` that the script finds it by; '' while the feature is off."""
    return f'data-scale-page="{escape(page_key(page), quote=True)}"' if image_scale_enabled() else ''


def row_html(*, named: bool = False) -> str:
    """The row under the image's tools: what is known of the scale, the measurement, and the scale by
    hand. ``data-in``: the states of the script that show each part. *named*: a viewer of the Joins Lab, where
    the bar on the image names whose the scale is, for the page has no credit of its own, and where the
    distance between lines of writing can be measured (``line_spacing.py``)."""
    def say(states: str, text: str) -> str:
        return f'<p data-in="{states}">{escape(tr(text))}</p>'

    def button(states: str, act: str, text: str) -> str:
        return f'<button type="button" data-in="{states}" data-scale-do="{act}">{escape(tr(text))}</button>'

    length = escape(tr('Length in cm'))
    more = ''.join(f' data-{key}="{escape(tr(text), quote=True)}"' for key, text in (
        ('fgp', 'Scale: FGP measurements'), ('hand', 'Scale: set by hand'),
        ('unknown', 'The scale of this photograph is not known.'), ('ask', 'Set the scale by hand'),
        ('close', 'Close'))) if named else ''
    lines = (say('lines', 'Drag straight down across ten lines or fewer, and type the number of gaps between them.')
             + f'<label data-in="lines">{escape(tr("Number of gaps"))}<input type="text" inputmode="numeric" enterkeyhint="done" autocomplete="off" dir="ltr" maxlength="2"></label>'
             + button('lines', 'lines', 'OK')) if named else ''
    return (
        f'<div class="image-scale-row browse-frame print-hide" hidden data-state="wait" role="group" '
        f'aria-label="{escape(tr("Measure"), quote=True)}" data-cm="{escape(tr("cm"), quote=True)}" '
        f'data-mm="{escape(tr("mm"), quote=True)}" data-bar="{escape(tr("Scale: {length}"), quote=True)}"{more}>'
        + say('fgp', 'Drag between two points on the image: the distance, and the angle to the horizontal.')
        + say('none', 'The scale of this photograph is not known. A drag between two points shows the angle to the horizontal.')
        + say('mark', 'Drag along a known length on the ruler in the photograph, and type that length.')
        + say('hand', 'The scale was set by hand, for this photograph only.')
        + '<output aria-live="polite" dir="auto"></output>'
        + button('none', 'mark', 'Set the scale by hand')
        + f'<label data-in="mark">{length}<input type="text" inputmode="decimal" enterkeyhint="done" autocomplete="off" dir="ltr" maxlength="6"></label>'
        + button('mark', 'set', 'OK') + lines + button('mark', 'cancel', 'Cancel') + button('hand', 'forget', 'Remove')
        + button('fgp hand none lines', 'number', image_tag.SHOW) + image_tag.close_html('data-scale-do="hide"', tr(image_tag.HIDE))
        + f'<button type="button" class="image-scale-close" data-scale-do="close" aria-label="{escape(tr("Close"), quote=True)}">'
          '<i class="material-icons" aria-hidden="true">close</i></button></div>')


def row(*, named: bool = False) -> None:
    """Draw the row, closed: the script opens it."""
    if image_scale_enabled():
        ui.html(row_html(named=named), sanitize=False).classes('w-full')


def pair_html(more: str = '') -> str:
    """The strip of a pair: the switch, *more* switches, one bar for the two images, and whose the scale is."""
    credit = ''.join(f'<span class="{source}">{escape(tr(text))}</span>' for source, text in (
        ('is-fgp', 'Scale: FGP measurements'), ('is-hand', 'Scale: set by hand')))
    return (
        f'<div class="image-scale-pair print-hide" data-cm="{escape(tr("cm"), quote=True)}" '
        f'data-mm="{escape(tr("mm"), quote=True)}" data-bar="{escape(tr("Scale: {length}"), quote=True)}">'
        '<button type="button" class="image-scale-same" data-scale-do="same" aria-pressed="false" disabled>'
        f'<i class="material-icons" aria-hidden="true">straighten</i>{escape(tr("Same scale"))}</button>{more}'
        '<div class="image-scale-bar" role="img" hidden><span dir="auto"></span><i></i></div>'
        f'{credit}</div>')


def credit() -> None:
    """Whose the scale is, in the image's credit strip: in sight only while the bar is."""
    if image_scale_enabled():
        for source, text in (('is-fgp', 'Scale: FGP measurements'), ('is-hand', 'Scale: set by hand')):
            ui.label(tr(text)).classes(f'text-xs browse-frame-muted image-scale-credit {source}').style('font-style: italic;')


def payload(page: Any, size: Optional[PhotoSize]) -> dict[str, Any]:
    return {'page': page_key(page),
            'size': {'w': round(size.width_mm, 2), 'h': round(size.height_mm, 2)} if size else None}


def show(page: Any, root: str = '') -> None:
    """The page's image is drawn: find its photograph's size and hand it to the script."""
    if image_scale_enabled():
        if page is None:
            _send(context.client, {**payload(None, None), 'root': root})
            return
        background_tasks.create(_show(page, context.client, root), name='browse-image-scale')


def show_none(root: str) -> None:
    """The viewer *root* has no image to show."""
    if image_scale_enabled():
        _send(context.client, {'page': None, 'root': root})


async def _show(page: Any, client: Any, root: str = '') -> None:
    try:
        size = await run.io_bound(page_photo_size, page.sys_id, page.p_num, page.total_pages or 0,
                                  volume_suffix=page.volume_suffix or 1)
    except Exception:
        logger.warning('image scale failed for %s p. %s', page.sys_id, page.p_num, exc_info=True)
        size = None
    _send(client, {**payload(page, size), **({'root': root} if root else {})})


def _send(client: Any, said: dict[str, Any]) -> None:
    data = json.dumps(said, ensure_ascii=False)
    try:
        client.run_javascript('(function go(n) { if (window.imageScale) window.imageScale.show(' + data + ');'
                              ' else if (n) setTimeout(function () { go(n - 1); }, 100); })(30)')
    except Exception as exc:  # the reader left: an aid never stops the page
        logger.debug('image scale not sent: %s', exc)
