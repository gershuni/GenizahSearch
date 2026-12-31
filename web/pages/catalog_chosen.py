# -*- coding: utf-8 -*-
"""Browse by Identification: the bar of what is selected, and what is done with it.

``SelectionBar`` is a line of its own under the list's, there while anything is selected and staying at
the top of the screen as the list scrolls; on a phone it is over the foot of the screen, with the
lesser actions in a menu. It says how many, and that opens the panel of which, and in which list
(``web/pages/catalog_selection.py``). With nothing selected it is there for the one manuscript marked by
a click, by its shelfmark. The actions take all of them, from every list and page: Browse for
one and the Reading Desk for several, a search in them, one of the reader's lists, the Puzzle, or an
Excel file. What the Desk or a list cannot hold is left out, and a notice says so.
"""
from __future__ import annotations

import asyncio
import logging
import re
from typing import Callable

from nicegui import run, ui

from shared.shelfmark_tree_limits import PUZZLE_AT_ONCE, limit_for, refusal_message
from web.client_guard import client_gone
from web.pages.catalog_selection import Chosen, ChosenButton, action_button
from web.translations import get_language, tr
from web.verbatim import ATTR as VERBATIM_ATTR

logger = logging.getLogger(__name__)

#: The most manuscripts one Excel file has.
EXPORT_MAX = 5_000


class SelectionBar:
    """How many are selected, or which one is marked, and the actions."""

    def __init__(self, actions: list, button: Callable, on_clear: Callable, on_unmark: Callable):
        """``actions``: the ``Action``s; ``button()`` draws the ``ChosenButton``."""
        self._fitted, self._entries = [], []
        with ui.element('div').classes('cat-sel').mark('catalog-selection') as self.root:
            self.chosen: ChosenButton = button()
            self.marked = ui.label('').classes('cat-sel-one').props(f'dir=ltr {VERBATIM_ATTR}').mark('catalog-marked')
            for action in actions:
                self._fitted.append((action, action_button(action, action.short).classes(
                    f'cat-sel-{action.name}' + ('' if action.phone else ' cat-wide-only')).mark(f'catalog-chosen-{action.name}')))
            ui.element('div').classes('cat-grow')
            with ui.button(icon='more_vert', color=None).props(f'flat round dense aria-label="{tr("More actions")}"').classes(
                    'cat-phone-only'):
                with ui.menu():
                    for action in (a for a in actions if not a.phone):
                        with ui.menu_item(on_click=action.act).classes('items-center') as entry:
                            with ui.item_section().props('avatar').classes('cat-menu-icon'):
                                ui.icon(action.icon, size='20px')
                            ui.item_section(tr(action.words))
                        self._entries.append((action, entry))
            # In English one word: the whole of it does not fit beside the actions' words.
            clear = tr('Clear the selection') if get_language() == 'he' else 'Clear'
            self._clear = ui.button(clear, icon='close', on_click=on_clear, color=None).props(
                f'flat dense no-caps title="{tr("Clear the selection")}" aria-label="{tr("Clear the selection")}"').classes(
                'cat-sel-act cat-sel-clear').mark('catalog-chosen-clear')
            self._unmark = ui.button(icon='close', on_click=on_unmark, color=None).props(
                f'flat dense round title="{tr("Close")}" aria-label="{tr("Close")}"').mark('catalog-unmark')
        self.show(0)

    def show(self, n: int, marked: str = '') -> None:
        """*n* are selected; with none, *marked* is the shelfmark of the one to act on."""
        self.chosen.show()
        self.marked.set_text(marked)
        for element, there in ((self.marked, not n), (self._clear, n > 0), (self._unmark, not n)):
            element.set_visibility(there)
        for action, button in self._fitted:
            action.say(button, n or 1, action.short)
        for action, entry in self._entries:
            entry.set_visibility(action.fits(n or 1))
        self.root.set_visibility(n > 0 or bool(marked))


def _say_what_is_left_out(room, fits: list, ids: list) -> None:
    if len(fits) < len(ids):
        over = room.refusal(fits, list(fits) + [ids[len(fits)]])
        if over is not None:
            ui.notify(refusal_message(over, tr), type='info')


async def to_desk(chosen: Chosen, shelfmark_of: Callable, page: ui.element) -> None:
    """In the Reading Desk, as many as it holds. ``page``: an element of the page asked from."""
    from web.reading_desk_handoff import choice_limit, open_in_reading_desk
    room = choice_limit()
    ids = list(chosen)[:room.max_items + 1]             # one more than it holds, for what the notice says
    fits = await asyncio.to_thread(room.take, ids)      # it counts their pages
    if client_gone(page):
        return
    _say_what_is_left_out(room, fits, ids)
    if fits:
        open_in_reading_desk([{'sys_id': sid, 'shelfmark': shelfmark_of(sid)} for sid in fits])


def to_puzzle(ids: list) -> None:
    """On the Puzzle; more than it takes at once are not begun with."""
    from web.joins_lab_storage import PUZZLE_STAGING_SOURCE_SHELF, stage_fragments_for_puzzle
    if len(ids) > PUZZLE_AT_ONCE:
        ui.notify(tr('Up to {n} shelfmarks can go to the Puzzle at once. {chosen} are selected.').format(
            n=PUZZLE_AT_ONCE, chosen=f'{len(ids):,}'), type='warning')
        return
    if not stage_fragments_for_puzzle(ids, source=PUZZLE_STAGING_SOURCE_SHELF):
        ui.notify(tr('The change could not be saved. Check your connection and try again.'), type='negative')
        return
    ui.navigate.to('/puzzle')


def to_list(ids: list, on_added: Callable) -> None:
    """To one of the reader's lists; ``on_added(sys_id)`` for each one added."""
    from web.components.add_to_list_dialog import show_add_many_to_list_dialog
    from web.state import state
    room = limit_for('lists')
    fits = ids[:room.max_items]
    _say_what_is_left_out(room, fits, ids[:room.max_items + 1])
    show_add_many_to_list_dialog(fits, state.lists_mgr, on_success=lambda: [on_added(sid) for sid in fits])


# ── The Excel file ──────────────────────────────────────────────────

def file_name(text: str) -> str:
    """*text* as a file's name: without what Windows does not take in one, or the marks of direction."""
    kept = re.sub(r'[\\/:*?"<>|\x00-\x1f\u200e\u200f\u202a-\u202e\u2066-\u2069]+', ' ', text or '')
    return re.sub(r'\s+', ' ', kept)[:120].strip(' .') or 'Genizah'


def ask_excel(chosen: Chosen, shelfmark_of: Callable, read: Callable, page: ui.element) -> None:
    """The file's name, suggested by what is selected, and what is in it; then the file.
    ``read(ids)``: their rows with the beginning of each text (``catalog_rows.read_rows``), blocking."""
    ids = list(chosen)
    suggested = shelfmark_of(ids[0]) if len(ids) == 1 else chosen.name()
    with page, ui.dialog() as dialog, ui.card().classes('cat-export'):
        ui.label(tr('Export to Excel')).classes('cat-export-title')
        ui.label(tr('1 shelfmark') if len(ids) == 1 else tr('{} shelfmarks').format(f'{len(ids):,}'))
        if len(ids) > EXPORT_MAX:
            ui.label(tr('A file has up to {n} shelfmarks. This one will have the first {n}.').format(
                n=f'{EXPORT_MAX:,}')).classes('cat-export-note')
        name = ui.input(tr('File name'), value=file_name(f'Genizah - {suggested}')).props(
            'outlined dense suffix="\u200e.xlsx"').classes('w-full').mark('catalog-export-name')
        ui.label(tr('For each shelfmark: library, domain, author and work, date, description, the beginning of its text '
                    'and whose text it is, number of pages, whether it is printed, in PGP or has a scholarly '
                    'transcription, how many catalog records and bibliography entries it has, and a link.')).classes('cat-export-note')
        bibliography = ui.checkbox(tr('The bibliography too, on a sheet of its own'), value=True).props('dense').mark(
            'catalog-export-bibliography')

        async def save():
            button.props('loading')
            content = await _excel(ids[:EXPORT_MAX], chosen, read, bibliography.value)
            if client_gone(page) or dialog.is_deleted:
                return
            if content is None:
                button.props(remove='loading')
                ui.notify(tr('The file could not be made. Try again in a moment.'), type='negative')
                return
            ui.download(content, f'{file_name(name.value)}.xlsx',
                        media_type='application/vnd.openxmlformats-officedocument.spreadsheetml.sheet')
            dialog.close()

        with ui.row().classes('w-full justify-end gap-2'):
            ui.button(tr('Cancel'), on_click=dialog.close).props('flat no-caps')
            button = ui.button(tr('Export'), icon='download', on_click=save).props('no-caps').classes('btn-primary').mark(
                'catalog-export-save')
        name.on('keydown.enter', save).props('enterkeyhint=done')
    dialog.on('hide', dialog.delete)
    dialog.open()


async def _excel(ids: list, chosen: Chosen, read: Callable, bibliography: bool):
    from web import export_service
    # the words now: a worker does not know the reader's language
    say = {name: tr(name) for name in export_service.MANUSCRIPTS_EXCEL_WORDS}.get
    lang, lists = get_language(), [(name, len(of)) for name, of in chosen.lists.items()]
    try:
        return await run.io_bound(lambda: export_service.manuscripts_excel(
            read(ids), say, lang=lang, lists=lists, bibliography=bibliography))
    except Exception:
        logger.warning('catalog_browse: the Excel file was not made', exc_info=True)
        return None
