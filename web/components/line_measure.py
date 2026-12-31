# -*- coding: utf-8 -*-
"""Browse: while Measure is on, a press on a line of writing measures it, and the page is given in figures.

Beside the measuring tool of ``web/components/image_scale.py``, for a page whose lines of writing are known
(``WordPositionsService.lines``). The row under the image is drawn closed. When Measure is turned on the script,
``web/static/js/line_measure.js``, asks for the page's lines (the row's ``wanted``); they are found off the event
loop and sent, and the script decides whether the image that loaded is one they were found on. Nothing of it is
on the page unless ``IMAGE_SCALE_ENABLED`` and ``WORD_POSITIONS_ENABLED`` are both on, and nothing opens while
the sidecar is not there.
"""
from __future__ import annotations

import hashlib
import json
import logging
from html import escape
from pathlib import Path
from typing import Any, Optional
from uuid import uuid4

from nicegui import background_tasks, context, run, ui

from shared.fgp_writing import Writing, page_writing
from shared.image_scale import image_scale_enabled
from shared.word_positions_service import PageLines, get_word_positions_service, kraken_credit, word_positions_enabled
from web.components import image_tag
from web.components.image_scale import page_key
from web.components.word_positions import page_image
from web.translations import tr

logger = logging.getLogger(__name__)

UNIT = 10000        # as UNIT in line_measure.js: the lengths it gets are ten-thousandths of the image's width
_JS_PATH = Path(__file__).resolve().parents[1] / 'static' / 'js' / 'line_measure.js'

_STYLE = '''<style>
    .line-measure { position: absolute; inset: 0; pointer-events: none; overflow: hidden; }
    .line-measure > svg { position: absolute; inset: 0; width: 100%; height: 100%; }
    .line-measure path { fill: none; stroke-linejoin: round; stroke-linecap: round; }
    .line-measure .is-under { stroke: rgba(0, 0, 0, 0.7); stroke-width: 4; }
    .line-measure .is-line { stroke: #fff; stroke-width: 1.75; }
    .line-measure .is-next { stroke: #fff; stroke-width: 1.75; stroke-dasharray: 2 6; filter: drop-shadow(0 0 1px #000); }
    .line-measure .is-over { fill: rgba(255, 255, 255, 0.16); stroke: rgba(255, 255, 255, 0.7); stroke-width: 1; }
    .line-measure-row { padding: 6px 12px; border-top: 1px solid var(--image-frame-line); font-size: 0.875rem; line-height: 1.4; }
    .line-measure-row[hidden], .line-measure-row [data-in], .line-measure-row [data-by] { display: none; }
    .line-measure-row p, .line-measure-page { margin: 0; }
    .line-measure-page { display: flex; flex-wrap: wrap; gap: 0 14px; font-weight: 600; font-variant-numeric: tabular-nums; }
    .line-measure-row small { font-size: 0.75rem; color: var(--text-on-image-frame-muted); }
    .line-measure-row[data-state="lines"] [data-in~="lines"], .line-measure-row[data-state="unknown"] [data-in~="unknown"],
    .line-measure-row[data-state="none"] [data-in~="none"] { display: block; }
    .line-measure-row[data-by="kraken"] small[data-by="kraken"], .line-measure-row[data-by="fgp"] small[data-by="fgp"] { display: block; }
    .line-measure-said { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); }
    /* the tag on the image is closed: what a press measured stands where the row said what a press does */
    html[data-image-scale-number="off"] .line-measure-said:not(:empty) { position: static; display: block; width: auto; height: auto;
        overflow: visible; clip-path: none; font-weight: 600; font-variant-numeric: tabular-nums; }
    html[data-image-scale-number="off"] .line-measure-said:not(:empty) ~ p[data-in] { display: none; }
    @media print { .line-measure { display: none !important; } }
</style>
'''

#: What the script writes with: the names it knows them by, and the texts.
_WORDS = {
    'long': 'Length {cm} cm',
    'letters': 'Letters {mm} mm high',
    'next': 'Next line {mm} mm away',
    'unknown': 'The size is not known',
    'one': '1 line',
    'lines': '{n} lines',
    'spacing': 'Line spacing {mm} mm',
    'area': 'Written area {width} cm wide, {height} cm high',
}


def enabled() -> bool:
    return image_scale_enabled() and word_positions_enabled()


def head_html() -> str:
    """The page's styles and script, or '' while the feature is off."""
    if not enabled():
        return ''
    try:
        version = hashlib.sha256(_JS_PATH.read_bytes()).hexdigest()[:10]
    except OSError:
        logger.warning('line_measure: %s is missing', _JS_PATH)
        return ''
    return f'{_STYLE}<script src="/static/js/line_measure.js?v={version}" defer></script>\n'


def row_html(key: str, name: str) -> str:
    """The row under the image of the page of this *key*. *name*: the row's own, which its answer bears: the page
    is drawn again for another image source too. ``data-in``: the states of the script that show each part;
    ``data-by``: whose the figures are."""
    words = ' '.join(f'data-{name}="{escape(tr(text), quote=True)}"' for name, text in _WORDS.items())
    return (
        f'<div class="line-measure-row browse-frame print-hide" hidden data-page="{escape(key, quote=True)}" data-row="{name}" {words}>'
        '<span class="line-measure-said" role="status" dir="auto"></span>'
        f'<p data-in="lines">{escape(tr("Press a line of writing: its length, the height of its letters and the distance to the next line."))}</p>'
        f'<p data-in="unknown">{escape(tr("Set the scale by hand, and a press on a line of writing shows its length."))}</p>'
        f'<p data-in="none">{escape(tr("The lines of writing are not marked on this image."))}</p>'
        '<div class="line-measure-page"></div>'
        f'<small data-by="kraken">{escape(kraken_credit(tr, "Lines: {who}"))}</small>'
        f'<small data-by="fgp">{escape(tr("Measured by the Friedberg Genizah Project"))}</small>'
        + image_tag.close_html('data-scale-do="hide"', tr(image_tag.HIDE)) + '</div>')


def row(page: Any, resolved: dict[str, Any]) -> None:
    """Draw the row, closed: the script opens it. *resolved*: the page's image, from ``resolve_image_url``."""
    if not enabled():
        return
    image, name, client = page_image(page, resolved), uuid4().hex, context.client
    html = ui.html(row_html(page_key(page), name), sanitize=False).classes('w-full')
    html.on('wanted', lambda: background_tasks.create(_send(page, image, name, client), name='browse-line-measure'), args=[])
    ui.run_javascript('window.lineMeasure && window.lineMeasure.drawn()')


def payload(image: dict[str, Any], name: str, lines: list[PageLines], writing: list[Writing]) -> dict[str, Any]:
    """What the script gets: the *name* of the row that asked, whose *image* the page shows, each image's lines
    and blocks, and FGP's figures of the page in millimetres."""
    def units(value: Optional[float]) -> int:
        return round((value or 0) * UNIT)

    images = {}
    for one in lines:
        at = {(line.block, line.number): n for n, line in enumerate(one.page.lines) if line.number}
        images[one.provider] = {
            'aspect': round(one.aspect, 5),
            'lines': [{'p': [units(v) for point in line.middle for v in point], 't': units(line.tall),
                       'l': units(line.length), 'd': units(line.next),
                       'n': at.get((line.block, line.number + 1), -1) if line.next else -1} for line in one.page.lines],
            'blocks': [[b.lines, units(b.spacing), units(b.width), units(b.height)] for b in one.page.blocks]}
    return {'row': name, 'image': image, 'images': images,
            'fgp': [[w.lines, round(w.spacing or 0, 2), round(w.letters, 2), round(w.width, 1), round(w.height, 1)]
                    for w in writing]}


def _find(page: Any) -> Optional[tuple[list[PageLines], list[Writing]]]:
    """The page's lines, and FGP's figures where there are none; None without the sidecar."""
    service = get_word_positions_service()
    if not service.is_available():
        return None
    lines = service.lines(page.sys_id, page.volume_ie, page.p_num)
    return lines, [] if lines else page_writing(page.sys_id, page.p_num, page.total_pages or 0,
                                                volume_suffix=page.volume_suffix or 1)


async def _send(page: Any, image: dict[str, Any], name: str, client: Any) -> None:
    try:
        found = await run.io_bound(_find, page)
    except Exception:
        logger.warning('line measure failed for %s p. %s', page.sys_id, page.p_num, exc_info=True)
        found = [], []
    if found is None:
        return
    data = json.dumps(payload(image, name, *found), ensure_ascii=False, separators=(',', ':'))
    try:
        client.run_javascript(f'window.lineMeasure && window.lineMeasure.set({data})')
    except Exception as exc:  # the reader left: an aid never stops the page
        logger.debug('line measure not sent: %s', exc)
