# -*- coding: utf-8 -*-
"""The Joins Lab's Compare: each line of writing drawn on to the edge of its image, for the reader who drags one
piece till its lines meet the other's. A switch beside "Same scale", off at first; it says nothing of whether
they fit.

The lines are those of ``word_positions.db`` (``WordPositionsService.lines``), read off the event loop after the
image is drawn; ``web/static/js/image_scale.js`` draws them on, once it knows that the image which loaded is the
one they were found on, the same way up. Nothing of it is there without that file, or while
``IMAGE_SCALE_ENABLED`` or ``WORD_POSITIONS_ENABLED`` is off.
"""
from __future__ import annotations

import json
import logging
from html import escape
from typing import Any

from nicegui import background_tasks, context, run, ui

from shared.image_scale import image_scale_enabled
from shared.line_guides import line_ends
from shared.word_positions_service import PageLines, get_word_positions_service
from web.components import image_scale, word_positions
from web.translations import tr

logger = logging.getLogger(__name__)

UNIT = 10000        # as UNIT in image_scale.js


def enabled() -> bool:
    return image_scale_enabled() and get_word_positions_service().is_available()


def head_html() -> str:
    """word_positions.js, which tells whether an image is the right way up."""
    return word_positions.head_html() if enabled() else ''


def switch_html() -> str:
    """The switch, for the pair's strip; '' where there are no lines to draw."""
    if not enabled():
        return ''
    return (f'<button type="button" class="image-scale-same is-guides" data-scale-do="guides" data-new="compare-lines" aria-pressed="false" '
            f'data-none="{escape(tr("The lines of this photograph are not known."), quote=True)}">'
            f'<i class="material-icons" aria-hidden="true">density_medium</i>{escape(tr("Extend the lines"))}</button>')


def head_switch() -> None:
    """The switch in Compare's head, for a phone held on its side: the strip is not shown there."""
    if enabled():
        ui.button(icon='density_medium', color=None).props(
            f'flat dense round data-scale-do="guides" data-new=compare-lines aria-pressed="false" aria-label="{tr("Extend the lines")}"'
        ).classes('text-white compare-extend-lines').tooltip(tr('Extend the lines'))


def payload(page: Any, image: dict[str, Any], lines: list[PageLines]) -> dict[str, Any]:
    """What the script gets: the page's *image* (``word_positions.page_image``), and for each image it may show
    the ends of its lines in shares of its width, and the lines in boxes, in shares of its width and height."""
    def units(*values: float) -> list[int]:
        return [round(value * UNIT) for value in values]

    images = {}
    for one in lines:
        boxes = []
        for line in one.page.lines:
            for (x0, y0), (x1, y1) in zip(line.middle, line.middle[1:]):
                boxes.append(units(x0, (min(y0, y1) - line.tall / 2) * one.aspect, x1, (max(y0, y1) + line.tall / 2) * one.aspect))
        images[one.provider] = {'aspect': round(one.aspect, 5), 'boxes': boxes,
                                'ends': [units(end.x, end.y, end.dx, end.dy) for end in line_ends(one.page)]}
    return {'page': image_scale.page_key(page), 'from': image['from'], 'images': images}


def show(page: Any, image: dict[str, Any], root: str) -> None:
    """The viewer *root* shows the page's *image*: find its lines and hand them to the script."""
    if enabled():
        background_tasks.create(_show(page, image, root, context.client), name='compare-line-guides')


async def _show(page: Any, image: dict[str, Any], root: str, client: Any) -> None:
    try:
        lines = await run.io_bound(get_word_positions_service().lines, page.sys_id, page.volume_ie, page.p_num)
    except Exception:
        logger.warning('line guides failed for %s p. %s', page.sys_id, page.p_num, exc_info=True)
        lines = []
    data = json.dumps({**payload(page, image, lines), 'root': root}, separators=(',', ':'))
    try:
        client.run_javascript('(function go(n) { if (window.imageScale) window.imageScale.writing(' + data + ');'
                              ' else if (n) setTimeout(function () { go(n - 1); }, 100); })(30)')
    except Exception as exc:  # the reader left: an aid never stops the page
        logger.debug('line guides not sent: %s', exc)
