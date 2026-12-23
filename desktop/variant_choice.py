# -*- coding: utf-8 -*-
"""The choice beside the Search tab's list once Variants is chosen, on the desktop: the three
levels (the buttons, or the slider where Settings turns it on), the × box, a gap, then Fuzzy, and
the row's "?" (the website's: web/pages/search_variant_choice.py).

Fuzzy is no longer a choice of the mode list: it is the Variants mode with Fuzzy chosen after the
levels. The list keeps its Fuzzy row (``MODE_INDEX_FUZZY``, the engine mode 'fuzzy'), hidden and
out of reach of the arrow keys, so that every index already saved (the history, the session,
Settings' start mode) and the sign ~ still choose it; while chosen, the list reads
``FUZZY_CHOICE``. In the list a smaller line under Variants says it includes Fuzzy, and a line above
Title parts the modes that search the text from the catalogue's.

The × box and the variant count are the levels' own: hidden while Fuzzy is chosen. A level chosen
while Fuzzy is (its button, or the slider moved) chooses Variants. Choosing Variants in the list
opens the level shown, or Fuzzy where Settings' variant default is Fuzzy (``open_fuzzy``).
"""
from __future__ import annotations

from PyQt6.QtWidgets import QHBoxLayout, QPushButton, QWidget

from desktop import option_help as _oh
from desktop.catalog_search import MODE_INDEX_FUZZY, MODE_INDEX_TITLE, MODE_INDEX_VARIANTS
from genizah_core import tr
from shared import option_help as oh

FUZZY_CHOICE = oh.FUZZY_CHOICE
#: The level a session opens with, unless Settings or a restored session says another: Basic,
#: as on the website (the desktop's was Extended until 12.0).
DEFAULT_LEVEL = 30
#: The combo indexes that show the row: Variants, and Fuzzy (Variants with Fuzzy chosen).
VARIANT_INDEXES = (MODE_INDEX_VARIANTS, MODE_INDEX_FUZZY)
#: Each level's pair count and its button on the main window.
LEVEL_BUTTONS = {30: 'btn_variant_basic', 70: 'btn_variant_extended', 150: 'btn_variant_maximum'}
_GAP = 12   # between the levels' controls and Fuzzy


class FuzzyChoice:
    """Fuzzy, after the level controls in the main window's ``variant_controls_container``, and
    the mode list's hidden Fuzzy row, its line under Variants and its divider above Title.
    ``sync`` follows the list."""

    def __init__(self, gui):
        self._gui, self._combo = gui, gui.mode_combo
        combo = self._combo
        combo.hide_index(MODE_INDEX_FUZZY)
        combo.set_caption(MODE_INDEX_VARIANTS, oh.variants_caption(tr))   # under Variants, in the list
        combo.set_divider_before(MODE_INDEX_TITLE)
        self.open_fuzzy = False   # Settings' variant default is Fuzzy (apply_start_defaults)
        self.button = QPushButton("~ " + tr("Fuzzy"))
        self.button.setObjectName('btn_variant_fuzzy')
        self.button.setCheckable(True)
        self.button.setStyleSheet("padding: 2px 6px;")
        self.button.setToolTip(_oh.line('variant_options', 'Fuzzy'))
        layout = gui.variant_controls_container.layout()   # a FlowLayout: the row wraps where narrow
        self.help = layout.itemAt(layout.count() - 1).widget()   # the row's "?", last
        spaced = QWidget()                 # the gap before Fuzzy, on its reading side, as it wraps
        box = QHBoxLayout(spaced)
        box.setContentsMargins(0, 0, 0, 0)
        box.addSpacing(_GAP)
        box.addWidget(self.button)
        layout.insertWidget(layout.count() - 1, spaced)
        from shared.variants import variant_preset_of
        self.help.current = lambda: ('fuzzy' if self._combo.currentIndex() == MODE_INDEX_FUZZY
                                     else variant_preset_of(gui._get_current_variant_pairs_count()))
        self.button.clicked.connect(self._choose)
        for name in LEVEL_BUTTONS.values():
            getattr(gui, name).clicked.connect(self._leave)
        gui.variant_slider.actionTriggered.connect(lambda _action: self._leave())
        combo.activated.connect(self._picked)
        self.sync(combo.currentIndex())

    def _choose(self) -> None:
        if self._combo.currentIndex() != MODE_INDEX_FUZZY:
            self._combo.setCurrentIndex(MODE_INDEX_FUZZY)
        self.sync(self._combo.currentIndex())   # a second click keeps it chosen

    def _leave(self) -> None:
        """A level chosen while Fuzzy is: Variants, at that level."""
        if self._combo.currentIndex() == MODE_INDEX_FUZZY:
            self._combo.setCurrentIndex(MODE_INDEX_VARIANTS)

    def _picked(self, _row) -> None:
        """Variants chosen in the list: Fuzzy, where Settings' variant default is Fuzzy."""
        if self.open_fuzzy and self._combo.currentIndex() == MODE_INDEX_VARIANTS:
            self._combo.setCurrentIndex(MODE_INDEX_FUZZY)

    def sync(self, index: int) -> bool:
        """The choice for the mode at combo *index*: Fuzzy checked in Fuzzy, the level shown
        otherwise; the × box and the count hidden in Fuzzy. Whether the row is shown at all: in
        Variants and in Fuzzy."""
        gui, fuzzy = self._gui, index == MODE_INDEX_FUZZY
        self.button.setChecked(fuzzy)
        show_level(gui, getattr(gui, '_current_variant_preset', None), fuzzy)
        gui.spin_max_changes.setVisible(not fuzzy)
        gui.variant_count_label.setVisible(not fuzzy)
        return index in VARIANT_INDEXES


def show_level(gui, pairs, fuzzy=None) -> None:
    """The level buttons for the pair count *pairs*: its own checked (none for a slider's count
    between them), none while Fuzzy is chosen (*fuzzy*; else read off the list)."""
    if fuzzy is None:
        combo = getattr(gui, 'mode_combo', None)
        fuzzy = combo is not None and combo.currentIndex() == MODE_INDEX_FUZZY
    for level, name in LEVEL_BUTTONS.items():
        button = getattr(gui, name, None)
        if button is not None:
            button.setChecked(not fuzzy and pairs == level)


def variant_row_shown(gui, index: int) -> bool:
    """``GenizahGUI._on_search_mode_changed``: the variant choice for the mode at *index* (once
    it is built), and whether the variant row is shown."""
    choice = getattr(gui, 'fuzzy_choice', None)
    if choice is not None:
        return choice.sync(index)
    return index in VARIANT_INDEXES


def open_with_fuzzy(win) -> None:
    """Settings' variant default is Fuzzy (``apply_start_defaults``): Variants, as the session
    opens in it or as it is chosen in the list, opens with Fuzzy chosen."""
    choice = getattr(win, 'fuzzy_choice', None)
    if choice is not None:
        choice.open_fuzzy = True
    combo = getattr(win, 'mode_combo', None)
    if combo is not None and combo.currentIndex() == MODE_INDEX_VARIANTS:
        combo.setCurrentIndex(MODE_INDEX_FUZZY)
