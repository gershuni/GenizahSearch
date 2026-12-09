# -*- coding: utf-8 -*-
"""The Search page's Advanced row (web/pages/search.py): the choice of syntax, Standard or Regex,
each with its "?", then the four switches that widen each word and their "?". The desktop's is
genizah_app.py's row with desktop/regex_switch.py.

Regex is no longer a choice of the mode list: it is the Advanced mode with Regex chosen over
Standard. Standard's "?" lists the signs; Regex's is a short guide to regular expressions. The
list keeps the value 'Regex' (the engine mode), left out of its menu, so a saved mode, a link
(mode=Regex), a history item and the old sign / still choose it; the list then reads
``shared/option_help.py::REGEX_CHOICE``. With Regex chosen, the rest of the row is hidden: the
switches act on words, which a pattern does not have.
"""
from __future__ import annotations

from nicegui import ui

from shared import option_help as oh
from web.components import option_help
from web.translations import tr

#: The modes that show the row: Advanced, and Regex (Advanced with Regex chosen).
ADVANCED_MODES = frozenset({'responsa', 'Regex'})


def hide_regex_choice(select) -> str:
    """Keep the mode list's Regex item out of reach: its arrow keys pass it by (Quasar's
    option-disable), and the option slot leaves it out of the menu by the label returned here
    (NiceGUI hands the slot an option's label, not its value)."""
    label = tr(oh.REGEX_CHOICE)
    script = label.replace('\\', '\\\\').replace("'", "\\'")
    select.props(f''':option-disable="opt => opt.label === '{script}'"''')
    return label


class AdvancedRow:
    """The row, built where it is created. ``choose_mode(mode)`` sets the mode list (Standard
    or Regex chosen); ``sync(mode)`` follows the list, a mode set in code too."""

    def __init__(self, choose_mode, mode):
        self._choose_mode, self._syncing = choose_mode, False
        self.row = ui.row().classes('w-full items-center gap-4 px-2 flex-wrap')
        with self.row:
            # Two radios of one choice each, so that each "?" stands after its own choice
            # without being part of its label (a click there would choose it).
            with ui.row().classes('items-center gap-0 no-wrap'):
                self.standard = ui.radio({'responsa': tr(oh.STANDARD_CHOICE)}, on_change=self._picked)
                self.standard.props('inline dense').tooltip(option_help.lead('standard_syntax'))
                self.standard_help = option_help.button('standard_syntax')
                self.regex = ui.radio({'Regex': tr('Regex')}, on_change=self._picked)
                self.regex.props('inline dense').tooltip(option_help.lead('regex'))
                self.regex_help = option_help.button('regex')
            self.divider = ui.separator().props('vertical').classes('self-stretch')   # the row's height
            self.switches = (ui.checkbox(tr('Variants')), ui.checkbox(tr('Judeo-Arabic')),
                             ui.checkbox(tr('Flex Spacing')), ui.checkbox(tr('Bidirectional Gap')))
            for switch, label in zip(self.switches, ('Variants', 'Judeo-Arabic', 'Flex Spacing',
                                                     'Bidirectional Gap')):
                switch.tooltip(option_help.line('responsa_options', label))
            self.help = option_help.button('responsa_options')
        self.sync(mode)

    def _picked(self, e) -> None:
        if not self._syncing and e.value:
            self._choose_mode(e.value)

    def sync(self, mode) -> None:
        """The row for *mode*: shown in Advanced and Regex; Regex chosen in Regex, Standard
        otherwise, and the rest of the row hidden while Regex is chosen."""
        on = mode == 'Regex'
        self._syncing = True
        try:
            self.standard.value = None if on else 'responsa'
            self.regex.value = 'Regex' if on else None
        finally:
            self._syncing = False
        self.row.set_visibility(mode in ADVANCED_MODES)
        for element in (self.divider, *self.switches, self.help):
            element.set_visibility(not on)
