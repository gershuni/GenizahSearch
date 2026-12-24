# -*- coding: utf-8 -*-
"""Browse by Identification: the manuscripts ticked, and what is done with them.

``SelectionBar`` is a line of its own under the list's, there while anything is ticked and staying at
the top of the screen as the list scrolls; on a phone it is over the foot of the screen, with the
lesser actions in a menu. The actions take the rows ``web/pages/catalog_rows.py`` keeps, in the order
they were ticked, from every page of the list: side by side in the Reading Desk, to one of the
reader's lists, to the Puzzle, or as an Excel file. What the Desk or the Puzzle cannot hold is left
out, and a notice says so.
"""
from __future__ import annotations

import asyncio
from typing import Callable

from nicegui import run, ui

from shared.shelfmark_tree_limits import limit_for, refusal_message
from web.client_guard import client_gone
from web.translations import is_rtl, tr


class SelectionBar:
    """How many are ticked, and the actions."""

    def __init__(self, actions: list, on_clear: Callable):
        """``actions``: ``(name, words, words on a phone, icon, act)``; one with no words for a phone
        is in the phone's menu."""
        with ui.element('div').classes('cat-sel').mark('catalog-selection') as self.root:
            self.count = ui.label('').classes('cat-sel-count').props('role=status')
            for name, words, on_phone, icon, act in actions:
                same = on_phone == words
                ui.button(tr(words), icon=icon, on_click=act, color=None).props(
                    f'flat dense no-caps title="{tr(words)}" aria-label="{tr(words)}"').classes(
                    'cat-sel-act' + ('' if same else ' cat-wide-only')).mark(f'catalog-chosen-{name}')
                if on_phone and not same:
                    ui.button(tr(on_phone), icon=icon, on_click=act, color=None).props('flat dense no-caps').classes(
                        'cat-sel-act cat-phone-only')
            ui.element('div').classes('cat-grow')
            with ui.button(icon='more_vert', color=None).props(f'flat round dense aria-label="{tr("More actions")}"').classes(
                    'cat-phone-only'):
                with ui.menu():
                    for _name, words, on_phone, icon, act in actions:
                        if not on_phone:
                            with ui.menu_item(on_click=act).classes('items-center'):
                                with ui.item_section().props('avatar').classes('cat-menu-icon'):
                                    ui.icon(icon, size='20px')
                                ui.item_section(tr(words))
            ui.button(icon='close', on_click=on_clear, color=None).props(
                f'flat round dense aria-label="{tr("Clear selection")}"').tooltip(tr('Clear selection')).mark(
                'catalog-chosen-clear')
        self.show(0)

    def show(self, n: int) -> None:
        self.count.set_text(tr('{n} selected').format(n=f'{n:,}'))
        self.root.set_visibility(n > 0)


def _say_what_is_left_out(room, fits: list, ids: list) -> None:
    if len(fits) < len(ids):
        over = room.refusal(fits, list(fits) + [ids[len(fits)]])
        if over is not None:
            ui.notify(refusal_message(over, tr), type='info')


async def side_by_side(rows: list, page: ui.element) -> None:
    """In the Reading Desk, as many as it holds. ``page``: an element of the page asked from."""
    from web.reading_desk_handoff import choice_limit, open_in_reading_desk
    room, ids = choice_limit(), [row['sys_id'] for row in rows]
    fits = await asyncio.to_thread(room.take, ids)      # it counts their pages
    if client_gone(page):
        return
    _say_what_is_left_out(room, fits, ids)
    if fits:
        kept = set(fits)
        open_in_reading_desk([{'sys_id': row['sys_id'], 'shelfmark': row['shelfmark']} for row in rows if row['sys_id'] in kept])


def to_puzzle(rows: list) -> None:
    """On the Puzzle, as many as it holds."""
    from web.joins_lab_storage import PUZZLE_STAGING_SOURCE_SHELF, stage_fragments_for_puzzle
    room, ids = limit_for('puzzle'), [row['sys_id'] for row in rows]
    fits = room.take(ids)
    _say_what_is_left_out(room, fits, ids)
    if not stage_fragments_for_puzzle(fits, source=PUZZLE_STAGING_SOURCE_SHELF):
        ui.notify(tr('The change could not be saved. Check your connection and try again.'), type='negative')
        return
    ui.navigate.to('/puzzle')


def to_list(rows: list, on_added: Callable) -> None:
    """To one of the reader's lists; ``on_added(sys_id)`` for each one added."""
    from web.components.add_to_list_dialog import show_add_many_to_list_dialog
    from web.state import state
    ids = [row['sys_id'] for row in rows]
    show_add_many_to_list_dialog(ids, state.lists_mgr, on_success=lambda: [on_added(sid) for sid in ids])


async def to_excel(rows: list, page: ui.element) -> None:
    from web.export_service import manuscripts_excel
    # the names of the columns now: a worker does not know the reader's language
    said = {name: tr(name) for name in ('Shelfmarks', 'Shelfmark', 'Library', 'System ID', 'Domain', 'Identification', 'Date',
                                        'Description', 'Text', 'Link')}
    content = await run.io_bound(manuscripts_excel, list(rows), said.get, hebrew=is_rtl())
    if content is None or client_gone(page):
        return
    ui.download(content, 'genizah_shelfmarks.xlsx',
                media_type='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')
