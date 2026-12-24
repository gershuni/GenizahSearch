# -*- coding: utf-8 -*-
"""The Search tab's chips: what is on beside the words, each taken away by a press.

``chip`` makes one, in the theme's chip look (``theme.CHIP_ROLE``; ``CHIP_NOT_ROLE``, red, for what
is left out). The rows that hold them:

* the card's last line (``desktop/search_bars.py``): "Searching within 13 shelfmarks", the filters of
  Focus Search (``GenizahGUI._update_filter_chip_bar``, Parallels Search's too) and what
  ``Exclude shelfmarks`` leaves out, a chip for each of its sources (``ExclusionChips``);
* the steps of a search within results, above the table (``show_steps``).
"""
from __future__ import annotations

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QCheckBox, QLabel, QPushButton

from desktop import theme
from desktop.browse_bars import LINE_GAP, QuietLabel, flat
from desktop.widgets import ElidingButton, ElidingChip
from desktop.widgets.flow_layout import FlowWidget
from genizah_core import CURRENT_LANG, tr
from shared.refinement import needs_mode_labels
from shared.results_count import results_text

#: The room between two chips.
CHIP_GAP = 4
#: A chip's text, in points from the program's own.
CHIP_TEXT = -0.75
#: The names of a step's mode (keys of shared/genizah_translations.py).
STEP_MODES = {'exact': 'Exact', 'literal': 'Exact', 'variants': 'Variants', 'variants_extended': 'Variants',
              'variants_maximum': 'Variants', 'responsa': 'Advanced', 'fuzzy': 'Fuzzy', 'Regex': 'Regex',
              'Title': 'Title', 'Shelfmark': 'Shelfmark'}


def chip(text, pressed=None, *, tip=None, leaves_out=False, removed=True):
    """A chip that says *text* and calls *pressed*, with the mark that takes it away (*removed*);
    *leaves_out*: the red one. Where its line is narrower than it, its words are shortened."""
    button = ElidingChip(plain(text)) if removed else ElidingButton(plain(text))
    theme.follow_text_size(button, CHIP_TEXT)
    theme.set_role(button, theme.CHIP_NOT_ROLE if leaves_out else theme.CHIP_ROLE)
    button.setCursor(Qt.CursorShape.PointingHandCursor)
    if tip:
        button.setToolTip(tip)
    if pressed is not None:
        button.clicked.connect(lambda _checked=False: pressed())
    return button


def plain(text) -> str:
    """*text* as a button's label: an "&" in it is an "&", not the mark of a shortcut's letter."""
    return text.replace('&', '&&')


def note(text) -> QuietLabel:
    """Quiet words after a row's chips, at the chips' size."""
    label = QuietLabel(text, whole=True)
    theme.follow_text_size(label, CHIP_TEXT)
    return label


def clear(layout) -> None:
    """Take every widget out of *layout*, a chip whose press asked for it too."""
    while layout.count():
        widget = layout.takeAt(0).widget()
        if widget is not None:
            widget.hide()
            widget.deleteLater()


class ExclusionChips(FlowWidget):
    """What Exclude shelfmarks leaves out of the Search results: a chip for each source (a list, a
    file, shelfmarks typed), which stops leaving it out. The window writes one sentence here for all
    of them (``_update_exclusion_display``), kept as ``text()``; hidden while there is none."""

    def __init__(self, window):
        super().__init__(margin=0, h_spacing=CHIP_GAP, v_spacing=LINE_GAP)
        self._window, self._text = window, ''
        self.setVisible(False)

    def text(self):
        return self._text

    def setText(self, text):  # noqa: N802 - QLabel's, which this took the place of
        self._text = text or ''
        clear(self.flow)
        window, tip = self._window, tr("Click to stop leaving these out")
        sources = getattr(window, 'exclusion_sources', None) or []
        if self._text and not sources:             # a list with no source of its own: one chip for all
            self.add_widget(chip(self._text, self._clear_all, tip=tip, leaves_out=True))
        for source in sources if self._text else ():
            said = tr("Excluding: {} ({})").format(source.label, len(source.sys_ids) or len(source.unresolved))
            self.add_widget(chip(said, lambda s=source.source_id: window._remove_exclusion_source(s, 'search'),
                                 tip=tip, leaves_out=True))
        self.setVisible(bool(self._text))

    def _clear_all(self):
        window = self._window
        window._clear_exclusions('search')
        window._rerender_with_exclusions()
        window._schedule_session_save()


def show_steps(window) -> None:
    """The steps of a search within results, in ``window.refinement_strip``: a chip for each query,
    how many results the last one has, "Only results with all terms", and Clear all. A chip's press
    takes its step away with the ones after it. ``GenizahGUI._update_refinement_strip``."""
    strip, chain = window.refinement_strip, window.refinement_chain
    row = strip.layout()
    clear(row)
    strip.setVisible(bool(chain))
    if not chain:
        return
    with_modes = needs_mode_labels(chain)
    for i, step in enumerate(chain):
        if i:
            row.addWidget(QuietLabel('›' if CURRENT_LANG == 'he' else '‹', whole=True))
        said = f"{step.query} ({tr(STEP_MODES.get(step.mode, step.mode))})" if with_modes else step.display_label
        row.addWidget(chip(said, lambda at=i: window._remove_refinement_step(at),
                           tip=tr("Click to remove this step and the ones after it")))
    count = QLabel(results_text(chain[-1].result_count, tr, chain[-1].result_count_capped, sep=True))
    font = count.font()
    font.setBold(True)
    count.setFont(font)
    row.addWidget(count)
    if len(chain) >= 2:
        all_terms = QCheckBox(tr('Only results with all terms'))
        all_terms.setChecked(window._all_terms_filter)
        all_terms.toggled.connect(window._toggle_all_terms_filter)
        row.addWidget(all_terms)
    clear_all = flat(QPushButton(tr('Clear all')))
    clear_all.clicked.connect(lambda _checked=False: window._clear_refinement_chain())
    row.addWidget(clear_all)
    if window._refinement_stale:
        row.addWidget(QuietLabel(tr('Scope changed — results will update on next search')))
