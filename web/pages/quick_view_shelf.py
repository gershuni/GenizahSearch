# -*- coding: utf-8 -*-
"""Quick View's way along the shelf: the previous and next shelfmark, and back to the result.

The green bar's arrows go through the results; these, before the shelfmark, go through the shelf from the
manuscript shown, as Browse's do (``shared/shelfmark_tree_view.py::step_from``). The neighbour opens in place,
at its first page, as a result of its own that is in no list: the results and the place in them stay, the bar's
arrows go on from there, and in place of the result's number stands "Back to T-S 12.123" (``back_button``).

Nothing is drawn where the shelf tree is not served or the manuscript has no place in it.
"""
from __future__ import annotations

import logging
from typing import Callable, Optional

from nicegui import run, ui

from shared.shelfmark_tree_view import step_from
from web.translations import is_rtl, tr

logger = logging.getLogger(__name__)


def result_of(leaf, meta_mgr) -> dict:
    """The manuscript of a place on the shelf, as Quick View takes a search result."""
    title = library = ''
    try:
        title = meta_mgr.get_meta_for_id(leaf.sys_id)[1] or ''
        library = meta_mgr.get_library_for_id(leaf.sys_id) or ''
    except Exception:  # its page still opens, without them
        logger.debug('Quick View: no catalogue data for %s', leaf.sys_id, exc_info=True)
    return {'display': {'id': leaf.sys_id, 'shelfmark': leaf.shelfmark or leaf.label, 'title': title, 'img': '1',
                        'library_code': library, 'source': ''},
            'snippet': '', 'full_text': ''}


async def beside(sys_id: str, want=None):
    """(previous, next) on the shelf, or None: off the event loop. ``want``: ``(sys_id, placement id)`` a
    step came to, for a manuscript at two places."""
    from web.shelfmark_tree_assets import shelf_tree_service
    service = shelf_tree_service()
    if service is None or not sys_id:
        return None
    try:
        return await run.io_bound(step_from, service, sys_id, want)
    except Exception:  # the shelf is an aid: never stop the page
        logger.warning('Quick View: shelf place of %s not read', sys_id, exc_info=True)
        return None


def draw_arrows(steps, go: Callable) -> None:
    """The two arrows, side by side before the shelfmark, so they keep their place whatever its length."""
    if steps is None:
        return
    rtl = is_rtl()
    with ui.row().classes('items-center no-wrap gap-0 qv-shelf').props('role=group'):
        for leaf, forward in zip(steps, (False, True)):
            name = tr('Next shelfmark') if forward else tr('Previous shelfmark')
            if leaf is None:
                tip = tr('At the end of the shelf') if forward else tr('At the start of the shelf')
            else:
                tip = (tr('Next on the shelf: {shelfmark}') if forward
                       else tr('Previous on the shelf: {shelfmark}')).format(shelfmark=leaf.shelfmark or leaf.label)
            button = ui.button(icon='skip_next' if forward != rtl else 'skip_previous',
                               on_click=lambda _e, to=leaf: go(to)).props(
                f'flat round dense size=sm aria-label="{name}" '
                f'data-testid="qv-shelf-{"next" if forward else "prev"}"').tooltip(tip)
            button.set_enabled(leaf is not None)


def back_button(on_click: Callable) -> ui.button:
    """The way back to the result, in the green bar; hidden until the reader leaves it."""
    button = ui.button(icon='undo', on_click=on_click).props(
        'flat dense no-caps color=white size=sm data-testid="qv-shelf-back"').classes('qv-shelf-back').tooltip(
        tr('Back to the result you came from'))
    button.set_visibility(False)
    return button


def say_back(button, label, shelfmark: Optional[str]) -> None:
    """``shelfmark``: the result's, while another manuscript is shown; None: the result is, and its number
    stands in the bar."""
    if button is None or button.is_deleted:
        return
    if shelfmark is not None:
        # held to its own direction inside a Hebrew sentence
        button.set_text(tr('Back to {shelfmark}').format(shelfmark=f'\u2068{shelfmark}\u2069'))
    button.set_visibility(shelfmark is not None)
    label.set_visibility(shelfmark is None)
