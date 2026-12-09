# -*- coding: utf-8 -*-
"""The Advanced row's choice of syntax on the desktop, Standard or Regex (the website's:
web/pages/search_advanced_row.py).

Regex is no longer a choice of the Search tab's mode list: it is the Advanced mode with Regex
chosen over Standard. The two open the Advanced row, each with its "?" (Standard's lists the
signs, ``shared/option_help.py`` 'standard_syntax'; Regex's is a short guide, 'regex'), before a
divider and the four switches. The list keeps its Regex row (``MODE_INDEX_REGEX``, the engine
mode 'Regex'), hidden and out of reach of the arrow keys, so that every index already saved (the
history, the session, Settings' start mode) and the old sign / still choose it; while chosen, the
list reads ``REGEX_CHOICE``.

With Regex chosen, the rest of the row (the divider, the four switches and their "?") is hidden:
they act on words, which a pattern does not have.
"""
from __future__ import annotations

from PyQt6.QtWidgets import QButtonGroup, QFrame, QRadioButton

from desktop import option_help as _oh
from desktop.catalog_search import MODE_INDEX_REGEX, MODE_INDEX_RESPONSA
from genizah_core import tr
from shared import option_help as oh

REGEX_CHOICE = oh.REGEX_CHOICE
ADVANCED_INDEXES = (MODE_INDEX_RESPONSA, MODE_INDEX_REGEX)


class SyntaxChoice:
    """Standard and Regex, each with its "?" (``option_help.wrap``: its tooltip is the "?"'s
    lead), and a divider, put at the start of the Advanced row's *layout*. Choosing sets the mode
    list's Advanced row (Standard) or its Regex row; ``sync`` follows the list."""

    def __init__(self, layout, combo, open_help):
        self._layout, self._combo = layout, combo
        combo.hide_index(MODE_INDEX_REGEX)
        combo.set_caption(MODE_INDEX_RESPONSA, oh.advanced_caption(tr))   # under Advanced, in the list
        self.standard = QRadioButton(tr(oh.STANDARD_CHOICE))
        self.regex = QRadioButton(tr("Regex"))
        self.group = QButtonGroup(layout.parentWidget())
        for button in (self.standard, self.regex):
            self.group.addButton(button)
        self.standard_box = _oh.wrap(self.standard, 'standard_syntax', open_help)
        self.regex_box = _oh.wrap(self.regex, 'regex', open_help)
        self.divider = QFrame()
        self.divider.setFrameShape(QFrame.Shape.VLine)
        self.divider.setFrameShadow(QFrame.Shadow.Sunken)
        for position, widget in enumerate((self.standard_box, self.regex_box, self.divider)):
            layout.insertWidget(position, widget)
        self.regex.toggled.connect(self._choose)
        self.sync(combo.currentIndex())

    def _choose(self, on: bool) -> None:
        index = MODE_INDEX_REGEX if on else MODE_INDEX_RESPONSA
        if self._combo.currentIndex() != index:
            self._combo.setCurrentIndex(index)

    def sync(self, index: int) -> bool:
        """The choice and the row for the mode at combo *index*: Regex chosen in Regex, Standard
        otherwise; the rest of the row hidden while Regex is chosen. Whether the row is shown at
        all: in Advanced and in Regex."""
        on = index == MODE_INDEX_REGEX
        buttons = (self.standard, self.regex)
        blocked = [button.blockSignals(True) for button in buttons]
        try:
            (self.regex if on else self.standard).setChecked(True)   # the other one unchecks
        finally:
            for button, was in zip(buttons, blocked):
                button.blockSignals(was)
        own = (self.standard_box, self.regex_box)
        for position in range(self._layout.count()):
            widget = self._layout.itemAt(position).widget()
            if widget is not None and not any(widget is w for w in own):
                widget.setVisible(not on)
        return index in ADVANCED_INDEXES


def advanced_row_shown(gui, index: int) -> bool:
    """``GenizahGUI._on_search_mode_changed``: the Advanced row's choice and widgets for the mode
    at *index* (once the row is built), and whether the row is shown."""
    choice = getattr(gui, 'syntax_choice', None)
    if choice is not None:
        return choice.sync(index)
    return index in ADVANCED_INDEXES
