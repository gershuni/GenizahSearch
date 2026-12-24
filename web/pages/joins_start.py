# -*- coding: utf-8 -*-
"""The Joins Lab with no anchor: where to start, under the shelfmark box.

Two panels side by side (stacked on a phone), drawn as Browse's start page draws its own
(web/pages/browse_start.py):

* **Torn fragments to try** -- four torn fragments with a line on each (``TORN_EXAMPLES``). A click puts
  the shelfmark in the box and loads it, as typing it would. They are puzzles: no join is recorded for
  the first three, and the last has one piece found and the rest still missing.
* **Recently Viewed** -- the list Browse keeps: a signed-in reader's own, a guest's from this browser.
  A click pins the manuscript. Read when the block is shown (``render_joins_start`` returns what
  reads it), not when a kept or linked anchor is about to take its place.

Tests: tests/test_joins_start.py.
"""
from __future__ import annotations

from typing import Any, Awaitable, Callable

from nicegui import background_tasks, ui

from web.auth_state import GlobalAuthState
from web.pages.browse_start import (BrowseStarts, RECENT, clickable, describe_manuscript, fill_recent, my_recent_items,
                                    panel, read_guest_recent)
from web.tool_icons import tool_icon
from web.translations import tr
from web.verbatim import PROPS as VERBATIM_PROPS

TORN = 'Torn fragments to try'
RECENT_NONE = 'The manuscripts you open in Browse will be listed here.'
#: Fragments the catalogue records as torn, chosen by their images: what is missing is plain to see. The first
#: three have no join in the catalogue or in Princeton's records (2026-12-23), so there is something to find;
#: the last is joined to T-S 6J2.21, its upper part. One whose join becomes known should be replaced.
TORN_EXAMPLES: tuple = (
    ('T-S NS 157.175', 'A leaf of the Passover Haggadah, the ends of its lines missing'),
    ('T-S 10J8.5', 'A testimony in court, its left half missing'),
    ('T-S NS J419', 'A letter from Alexandria, its right side torn away'),
    ('T-S 8J23.6', "A Gaon's letter: one piece found, the rest still missing"),
)


def render_joins_start(box, load: Callable[[], Awaitable[Any]],
                       pin: Callable[[str], Awaitable[Any]]) -> Callable[[], None]:
    """Draw the two panels into the current slot. ``box``: the shelfmark box; ``load``: loads what is in
    it; ``pin``: pins a sys_id. Returns what reads Recently Viewed (again)."""
    client = ui.context.client

    async def _load(shelfmark: str) -> None:
        box.value = shelfmark
        await load()

    starts = BrowseStarts(open_shelfmark=_load, open_sys_id=pin, random_fragment=lambda: None,
                          describe=describe_manuscript, recent_items=my_recent_items,
                          guest_recent=lambda: read_guest_recent(client))

    with ui.element('div').classes('browse-start-panels joins-start-panels').mark('joins-start'):
        with panel(tool_icon('joins'), tr(TORN)):
            for shelfmark, note in TORN_EXAMPLES:
                row = ui.element('div').classes('browse-start-row').props(
                    'role=button tabindex=0 data-testid=joins-start-example')
                with row:
                    ui.label(shelfmark).classes('browse-start-shelfmark').props(VERBATIM_PROPS)
                    ui.label(tr(note)).classes('browse-start-note joins-start-note')

                async def _example(_e=None, s=shelfmark):
                    await starts.open_shelfmark(s)
                clickable(row, _example)
        with panel('history', tr(RECENT)):
            body = ui.column().classes('w-full gap-0 browse-start-body')
            with body:
                ui.spinner(size='1.2rem').classes('browse-start-wait')

    def show_recent() -> None:
        starts.signed_in = GlobalAuthState.is_logged_in()
        background_tasks.create(fill_recent(starts, body, none_yet=RECENT_NONE), name='joins-start-recent', context=body)
    return show_recent


__all__ = ['RECENT_NONE', 'TORN', 'TORN_EXAMPLES', 'render_joins_start']
