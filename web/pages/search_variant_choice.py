# -*- coding: utf-8 -*-
"""The Search page's mode list (web/pages/search.py), and the choice beside it once Variants is
chosen: the three levels, the × box, a gap, then Fuzzy, and the row's "?". With the slider that
Settings turns on, Fuzzy sits after the slider and its × box. The desktop's is
desktop/variant_choice.py.

Fuzzy is no longer a choice of the mode list: it is the Variants mode with Fuzzy chosen after the
levels; nor are the levels, three items of the list until 12.0. The list keeps a choice for each
(the page modes 'variants_extended', 'variants_maximum' and 'fuzzy'), hidden from its menu and out
of reach of its arrow keys (``hide_choices``), as it keeps Regex's, so that a saved mode, a link
(mode=fuzzy), a history item and the signs ??, ??? and ~ still choose them. The levels' choices
read as Variants does; Fuzzy's reads ``FUZZY_CHOICE``. Under Variants a smaller line says it
includes Fuzzy, and a line above Title parts the modes that search the text from the catalogue's.

Choosing Variants in the list opens the visitor's level (the one last chosen, Basic at first),
never Fuzzy (``list_picked``).
"""
from __future__ import annotations

import json

from nicegui import ui

from shared import option_help as oh
from web import variant_preferences
from web.components import option_help
from web.translations import tr

#: The levels, each a page mode, in their order; and the modes that show the choice.
LEVEL_MODES = ('variants', 'variants_extended', 'variants_maximum')
VARIANT_MODES = frozenset(LEVEL_MODES + ('fuzzy',))
#: The list's choices kept out of its menu: the levels but Basic, Fuzzy, and Advanced's Regex.
HIDDEN_MODES = ('variants_extended', 'variants_maximum', 'fuzzy', 'Regex')
_LEVEL_LABELS = (('variants', '○ ', 'Basic'), ('variants_extended', '◐ ', 'Extended'),
                 ('variants_maximum', '● ', 'Maximum'))


def mode_options(use_slider: bool, catalog_label: str = '') -> dict:
    """The list's choices, value -> label, in its order: Exact, Variants, Advanced, then Title,
    Catalog (*catalog_label*, where the catalogue is served), Shelfmark and PGP Tags; the hidden
    ones after the item they belong to. With the slider, the levels are the slider's: one
    Variants choice."""
    variants = tr('Variants') + ' (?)'
    options = {'exact': tr('Exact') + ' (=)', 'variants': variants}
    if not use_slider:
        options.update(variants_extended=variants, variants_maximum=variants)
    options.update({'fuzzy': tr(oh.FUZZY_CHOICE), 'responsa': tr('Advanced') + ' (&)',
                    'Regex': tr(oh.REGEX_CHOICE), 'Title': tr('Title') + ' ($)'})
    if catalog_label:
        options['Catalog'] = catalog_label
    options.update({'Shelfmark': tr('Shelfmark') + ' (#)', 'pgp_tags': tr('PGP Tags')})
    return options


def split_main_row(row, query_side_items) -> tuple:
    """Split the search form's first line into its two sides (common.css): the query side -- the
    query, or the tags in PGP Tags mode -- takes the room the action side leaves; the action side --
    the mode list, Search and the tool buttons -- keeps its width and its place in every mode. Every
    other item of the row goes to the action side, in its order. Returns (query side, action side)."""
    from nicegui import ui
    with row:
        query_side = ui.row().classes('items-center gap-2 flex-wrap search-query-side')
        action_side = ui.row().classes('items-center gap-2 search-action-side')
    rest = [c for c in row.default_slot.children if c not in (query_side, action_side)]
    for item in query_side_items:
        if item is not None:
            item.move(query_side)
    for item in rest:
        if not any(item is q for q in query_side_items):
            item.move(action_side)
    return query_side, action_side


def second_line(main_row, items):
    """The search form's second line, right under the first (common.css): what the query takes
    beside its words -- the Gap, Tabular Search, the Transcriptions -- then the mode's own controls
    (the Variants levels, Advanced's, Title's and Catalog's switches), each where the mode uses it.
    Sharing one line, they take no line of their own, and the first line keeps the query, the mode
    list, Search and the tool buttons in every mode. A mode's row loses its own full width here.
    Hidden in a mode that shows none of them (common.css). Returns the line."""
    from nicegui import ui
    parent = main_row.parent_slot.parent
    with parent:
        line = ui.row().classes('w-full items-center gap-x-4 gap-y-1 flex-wrap search-options-line')
    line.move(parent, parent.default_slot.children.index(main_row) + 1)
    for item in items:
        if item is not None:
            item.classes(remove='w-full px-2')
            item.move(line)
    return line


def hide_choices(select, values=HIDDEN_MODES) -> list:
    """Keep the select's choices *values* out of reach: its arrow keys pass them by (Quasar's
    option-disable), and the option slot leaves them out of its menu by the positions returned
    here (NiceGUI hands Quasar an option's position as its value)."""
    hidden = [position for position, value in enumerate(select.options) if value in values]
    select.props(f''':option-disable="opt => {json.dumps(hidden)}.includes(opt.value)"''')
    return hidden


def ticked(mode, pairs=None) -> str:
    """The variant_options line to tick: Fuzzy's, or the level of *pairs* (the slider's) or of
    the mode."""
    if mode == 'fuzzy':
        return 'fuzzy'
    return variant_preferences.level_of(mode if pairs is None else int(pairs))


def level_mode(pairs) -> str:
    """The level's page mode for a pair count (the slider's in between: the level it is in)."""
    level = variant_preferences.level_of(int(pairs))
    return dict(zip(('basic', 'extended', 'maximum'), LEVEL_MODES))[level]


class VariantChoice:
    """The choice, built where it is created: the level buttons and the × box (*levels*; else
    the slider row's, whose × box is its own), then Fuzzy and, with the levels, the row's "?".
    ``choose_mode(mode)`` sets the list and its controls; ``preset()`` is the visitor's level
    (its pair count). ``sync(mode)`` follows the list, a mode set in code too."""

    def __init__(self, select, choose_mode, preset, *, levels: bool = True, changes=1,
                 slider=None):
        self._select, self._choose, self._preset = select, choose_mode, preset
        self._syncing, self._slider = False, slider
        self.levels = self.changes = None
        with ui.row().classes('items-center gap-1 variant-choice-row') as self.row:   # wraps on a phone (common.css)
            if levels:
                self.levels = ui.toggle({mode: sign + tr(name) for mode, sign, name in _LEVEL_LABELS},
                                        on_change=self._level_picked)
                self.levels.props('dense no-caps').mark('variant-levels')
                self.changes = ui.select({1: '×1', 2: '×2', 3: '×3'}, value=changes).classes(
                    'w-20').props('outlined dense')
                # On the select, not the row: it would show over the open "?" menu.
                self.changes.tooltip(option_help.line('variant_options', 'The × box'))
            self.fuzzy = ui.toggle({'fuzzy': '~ ' + tr('Fuzzy')}, clearable=True,
                                   on_change=self._fuzzy_picked)
            self.fuzzy.props('dense no-caps').classes('ms-3').mark('variant-fuzzy')
            self.fuzzy.tooltip(option_help.line('variant_options', 'Fuzzy'))
            if levels:
                # One "?" for the levels, Fuzzy and x1-x3, the choice shown ticked.
                self.help = option_help.button('variant_options', lambda: ticked(select.value))
        if slider is not None:
            slider.on('update:model-value', self._slider_moved)
        self.sync(select.value)

    def _level_picked(self, e) -> None:
        if not self._syncing and e.value:
            self._choose(e.value)

    def _fuzzy_picked(self, e) -> None:
        if self._syncing:
            return
        self._choose('fuzzy' if e.value else
                     ('variants' if self.levels is None else level_mode(self._preset())))

    def _slider_moved(self) -> None:
        """A level chosen on the slider while Fuzzy is: Variants, at that level."""
        if self._select.value == 'fuzzy':
            self._choose('variants')

    def list_picked(self, on_mode_change) -> None:
        """The list's own change (``update:model-value``): Variants opens the visitor's level."""
        if self.levels is not None and self._select.value == 'variants':
            mode = level_mode(self._preset())
            if mode != 'variants' and mode in self._select.options:   # (with the slider: not)
                self._select.set_value(mode)
        on_mode_change()

    def sync(self, mode) -> None:
        """The choice for *mode*: its level or Fuzzy chosen; the × box hidden in Fuzzy."""
        self._syncing = True
        try:
            if self.levels is not None:
                self.levels.value = mode if mode in LEVEL_MODES else None
            self.fuzzy.value = 'fuzzy' if mode == 'fuzzy' else None
        finally:
            self._syncing = False
        if self.changes is not None:
            self.changes.set_visibility(mode != 'fuzzy')
