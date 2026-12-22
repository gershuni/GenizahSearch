"""The Filter Results panel's title box, with its mode inside it (web/pages/search.py).

The mode reads the box's text as an exact phrase (as the filter always did), all the words,
or any of them (shared/title_filter.py). It is a menu inside the box: a select of its own
under the box read as a separate control (UAT 2026-12-21). The word modes show, as the box's
own hint, that terms are split by spaces, or by commas for terms of several words. The page
gives the title column more room than its neighbours for the menu, and Enter in any of the
panel's boxes applies the filters, as the panel's button does.
"""
from __future__ import annotations

from nicegui import ui

from shared.title_filter import MODE_LABELS, PHRASE, TITLE_MODES, WORD_MODES_HINT


class TitleFilterBox:
    """The title box (``input``) and the mode chosen in it (``mode``)."""

    def __init__(self, tr, placeholder: str):
        """*tr*: the page's translator; *placeholder*: the box's (translated) placeholder."""
        self._tr = tr
        self.mode = PHRASE
        self.input = ui.input(placeholder=placeholder).classes('w-full').props(
            'outlined dense clearable').style('direction: rtl;')
        with self.input.add_slot('append'):
            self.button = ui.button(tr(MODE_LABELS[PHRASE])).props(
                'flat dense no-caps icon-right=arrow_drop_down'
            ).classes('text-xs').style('color: var(--text-secondary);').mark('filter-title-mode')
            with self.button, ui.menu():
                for mode in TITLE_MODES:
                    ui.menu_item(tr(MODE_LABELS[mode]), on_click=lambda m=mode: self.set_mode(m))

    def set_mode(self, mode: str) -> None:
        """Choose *mode*; the word modes show how the terms are split."""
        self.mode = mode
        self.button.text = self._tr(MODE_LABELS[mode])
        if mode == PHRASE:
            self.input.props(remove='hint')
        else:
            self.input.props(f'hint="{self._tr(WORD_MODES_HINT)}"')
