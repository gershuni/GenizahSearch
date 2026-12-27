# -*- coding: utf-8 -*-
"""The Joins Lab's three ways to look for the other piece: fragments that look alike, the words that
stood at the tear, and a search of the texts, simple or line by line. The heading over them holds what concerns the
results as a whole: Export and Copy link.

The page (web/pages/joins_lab.py) decides what each way shows; this draws the choice and says how many
look-alikes there are, so a fragment with none is known before it is asked. Styles: ``.jl-way`` in
web/static/common.css. Tests: tests/test_joins_ways.py.
"""
from __future__ import annotations

from typing import Any, Callable, Optional

from nicegui import ui

from web.components.option_help import help_link
from web.components.candidate_grid import suggestions_tip
from web.joins_lab_storage import SEARCH_WAYS
from web.translations import tr

LOOK, FILL, TEXT, BUILD = SEARCH_WAYS
#: (key, icon, title, the title on a phone, the line under it)
WAYS = (
    (LOOK, 'visibility', 'Visual similarity', 'Visual similarity', 'Suggestions'),
    (FILL, 'edit_note', 'Fill in the missing words', 'Missing words', 'What stood at the tear?'),
    (TEXT, 'search', 'Search the texts', 'Text search', 'A word or a phrase, or line by line'),
)


def lookalikes_line(count: Optional[int], available: bool = True) -> str:
    """What the first card says under its title; None: not known yet."""
    if not available:
        return tr('Not available now')
    if count is None:
        return tr('Suggestions')
    if count == 0:
        return tr('No suggestions for this fragment')
    return tr('1 suggestion') if count == 1 else tr('{n} suggestions').format(n=count)


class Ways:
    """Builds the heading and the three cards into the current slot.

    on_choose(way): a card was chosen. on_csv, on_xlsx: Export. on_copy_link: Copy link; its box
    "Include my marks" (``include_marks``) shows once there are marks.
    """

    def __init__(self, *, on_choose: Callable[[str], Any], on_csv: Callable[[], Any], on_xlsx: Callable[[], Any],
                 on_copy_link: Callable[[], Any]) -> None:
        self.way: Optional[str] = None
        self.lookalikes: Optional[int] = None
        self._on_choose = on_choose
        self._cards: dict = {}
        self._lines: dict = {}
        with ui.element('div').classes('jl-head'):
            ui.label(tr('Find the other piece')).classes('jl-title').props('role=heading aria-level=2')
            help_link('joins-lab')
            with ui.dropdown_button(tr('Export'), icon='download', auto_close=True).props(
                    'flat dense no-caps').classes('jl-link jl-head-action').mark('joins-export').tooltip(
                    tr('Export candidates to CSV or Excel')) as self.export:
                ui.item(tr('CSV'), on_click=on_csv)
                ui.item(tr('Excel (XLSX)'), on_click=on_xlsx)
            ui.button(tr('Copy link'), icon='link', on_click=on_copy_link).props('flat dense no-caps').classes(
                'jl-link jl-head-action').mark('joins-copy-link').tooltip(tr('Copy a link that opens this screen'))
            # Not 'dense': the render tests tell the cards' selection boxes apart as the page's dense ones.
            self.include_marks = ui.checkbox(tr('Include my marks'), value=False).props('size=sm').classes(
                'jl-include-marks').mark('joins-link-include-marks')
            self.include_marks.set_visibility(False)
        with ui.element('div').classes('jl-ways').props(f'role=radiogroup data-tour=joins-three-ways aria-label="{tr("Find the other piece")}"'):
            for key, icon, title, short, line in WAYS:
                card = ui.element('button').classes('jl-way').props(
                    f'type=button role=radio data-testid=joins-way-{key}').mark(f'joins-way-{key}')
                with card:
                    ui.icon(icon).classes('jl-way-icon')
                    with ui.element('span').classes('jl-way-words'):
                        ui.label(tr(title)).classes('jl-way-title')
                        ui.label(tr(short)).classes('jl-way-short')
                        self._lines[key] = ui.label(tr(line)).classes('jl-way-line')
                    if key == LOOK:
                        suggestions_tip()
                card.on('click', lambda _e=None, k=key: self._choose(k))
                self._cards[key] = card

    def _choose(self, way: str) -> None:
        if way != LOOK or self.lookalikes != 0:
            self._on_choose(way)

    def show(self, way: Optional[str]) -> None:
        """The way on show; None while the page finds out whether there are look-alikes."""
        self.way = way = TEXT if way == BUILD else way      # one card: the search is simple or line by line
        for key, card in self._cards.items():
            on = key == way
            card.classes(add='is-on' if on else None, remove=None if on else 'is-on')
            card.props(f'aria-checked={"true" if on else "false"}')

    def set_lookalikes(self, count: Optional[int], available: bool = True) -> None:
        """How many look-alikes the fragment has; none, or no answer at all, closes the first way."""
        self.lookalikes = 0 if not available else count
        self._lines[LOOK].set_text(lookalikes_line(count, available))
        closed = self.lookalikes == 0
        card = self._cards[LOOK]
        card.classes(add='is-closed' if closed else None, remove=None if closed else 'is-closed')
        card.props(f'aria-disabled={"true" if closed else "false"}')

    def set_marks(self, count: int) -> None:
        self.include_marks.set_visibility(count > 0)


__all__ = ['BUILD', 'FILL', 'LOOK', 'TEXT', 'WAYS', 'Ways', 'lookalikes_line']
