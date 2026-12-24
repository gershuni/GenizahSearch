# -*- coding: utf-8 -*-
"""The Search tab's controls, on one card above the results.

* The first line: what is searched (``Typed``: the mode's word and the query box, or the list of
  tags), the mode list, where to search, Search, New Search.
* The mode's own line, only in a mode that has one: the variants' levels and their settings;
  Advanced's Standard / Regex and switches.
* The second line: what is read and how the words stand (Transcriptions, Gap, Position, the
  catalogue's switches), then what is left in or out (Focus Search, words, shelfmarks); at its far
  end the other two ways to search, Tabular Search and Lab Mode.
* The chips of what is on (``desktop/search_chips.py``), only while something is.

PGP Tags has the first line alone, with Exclude shelfmarks in the place of the list of where to
search. The mode list keeps its place and its width in every mode: what a mode changes before it is
in ``Typed`` and after it in ``Slot``, each as wide in every mode.

Every control is in sight, none in a "More" menu, and says what it is: a line that is too narrow
wraps whole groups (``desktop/browse_bars.py``, whose parts these are), and the card scrolls in a
short window. What works on the results already found is on the results' own line
(``desktop/search_results_line.py``).

The functions take the main window, whose controls they place.
"""
from __future__ import annotations

from PyQt6.QtCore import QSize, Qt
from PyQt6.QtWidgets import QHBoxLayout, QLabel, QSizePolicy, QWidget

from desktop import theme
from desktop.browse_bars import GROUP_GAP, Group, Line, Panel, flat, line
from desktop.catalog_search import MODE_INDEX_PGP_TAGS, MODE_INDEX_TITLE, MODE_VALUES
from desktop.search_row1 import QUERY_LEAST, fit_mode_list, show_mode_extras
from desktop.widgets import grow_with_text, on_font_change
from desktop.widgets.flow_layout import ScrollPane, flow_group
from desktop.widgets.tab_order import chain_layouts
from genizah_core import tr

#: What is typed, by the mode's index; the words of the text or of the catalogue in every other mode.
LEADS = {MODE_INDEX_TITLE: "Title:", MODE_VALUES.index('Shelfmark'): "Shelfmark:", MODE_INDEX_PGP_TAGS: "Tag:"}
WORDS = "Words:"
#: Between a control and what it is called.
NAME_GAP = 4
#: The gap box: two digits at the first level of the 9 pt base.
GAP_WIDTH, EXCLUDE_WIDTH = 34, 100


class Typed(QWidget):
    """What is searched: the mode's word (``LEADS``), then the query box, or in PGP Tags the list of
    tags. It asks for the same width in every mode, so the line wraps in the same place."""

    def __init__(self, name, *boxes):
        super().__init__()
        self._name = name
        row = QHBoxLayout(self)
        row.setContentsMargins(0, 0, 0, 0)
        row.setSpacing(6)
        row.addWidget(name)
        for box in boxes:
            row.addWidget(box, 1)
        policy = QSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Fixed)
        self.setSizePolicy(policy)

    def least(self) -> int:
        """The widest of the modes' words, and the room the query box keeps."""
        metrics = self._name.fontMetrics()
        widest = max(metrics.horizontalAdvance(tr(word)) for word in (WORDS, *LEADS.values()))
        return widest + self.layout().spacing() + round(QUERY_LEAST * theme.text_grown())

    def sizeHint(self):  # noqa: N802 - Qt API
        return QSize(self.least(), super().sizeHint().height())

    def minimumSizeHint(self):  # noqa: N802 - Qt API
        return self.sizeHint()


class Slot(QWidget):
    """The place of the list of where to search, and in PGP Tags, which asks no such thing, of
    Exclude shelfmarks: as wide as the wider of the two in both."""

    def __init__(self, scope, exclude):
        super().__init__()
        self._widgets = (scope, exclude)
        row = QHBoxLayout(self)
        row.setContentsMargins(0, 0, 0, 0)
        row.addWidget(scope)
        self._fit()
        on_font_change(scope, self._fit)

    def _fit(self):
        self.setFixedWidth(max(widget.sizeHint().width() for widget in self._widgets))


def build(window):
    """The card, in the pane that scrolls it. *window* has every control made (``create_search_tab``)."""
    w = window
    # Its label before it is measured: the slot is as wide as it.
    w.btn_main_exclude.setText(tr("Exclude shelfmarks"))
    flat(w.btn_main_exclude, "block")

    w.search_typed = Typed(w.query_label, w.query_input, w.tag_search_combo)
    fit_mode_list(w.mode_combo)
    w.search_scope_slot = Slot(w.corpus_scope_combo, w.btn_main_exclude)
    w.btn_reset_search.setText(tr("New Search"))
    w.search_row1_container = first = Line()
    first.flow.addWidget(w.search_typed, 1)
    first.add_widget(Group(w.mode_combo.parentWidget(), w.search_scope_slot, w.search_btn_box, gap=6))
    first.add_widget(flat(w.btn_reset_search))
    corner = QWidget()                      # the "?" in the corner however the line wraps
    top = QHBoxLayout(corner)
    top.setContentsMargins(0, 0, 0, 0)
    top.setSpacing(GROUP_GAP)
    top.addWidget(first, 1)
    top.addWidget(w.search_help_btn, 0, Qt.AlignmentFlag.AlignTop)

    w.btn_search_settings.setText(tr("Settings"))
    levels = Group(w.variant_controls_container, flat(w.btn_search_settings, "settings"), gap=GROUP_GAP,
                   watch=(w.variant_controls_container,))

    w.gap_input.setPlaceholderText("0")
    theme.follow_text_size(w.gap_input, 0, width=GAP_WIDTH)
    grow_with_text(w.exclude_input, EXCLUDE_WIDTH, greatest=True)
    w.search_narrow = narrow = Group(
        flat(w.btn_pre_search_filters, "filter_alt"),
        flow_group(QLabel(tr("Exclude words:")), w.exclude_input, spacing=NAME_GAP), w.btn_main_exclude, gap=8)
    ways = Group(flat(w.btn_query_builder, "grid_view"), flat(w.btn_lab_mode_toggle, "science"), w.chk_lab_deep)
    w.search_row2 = line(
        Group(w.sources_box, watch=(w.sources_box,)),
        Group(flow_group(QLabel(tr("Gap") + ":"), w.gap_input, spacing=NAME_GAP), watch=(w.gap_input,)),
        flow_group(QLabel(tr("Position:")), w.text_position_combo, spacing=NAME_GAP),
        w.catalog_sub_row, narrow, after=(ways,), ruled=(narrow,))

    chips = (w.refine_badge, w.filter_chip_bar, w.lbl_main_exclude_status)
    w.search_card = Panel(corner, levels, w.responsa_sub_row, w.search_row2, Group(*chips, gap=8, watch=chips),
                          card=True)
    return ScrollPane(w.search_card)


def show_for_mode(window, index) -> None:
    """The first two lines for the mode at combo *index*; its own line is the window's to show
    (``_on_search_mode_changed``)."""
    w, tags = window, index == MODE_INDEX_PGP_TAGS
    w.query_label.setText(tr(LEADS.get(index, WORDS)))
    w.query_input.setVisible(not tags)
    w.tag_search_combo.setVisible(tags)
    w.corpus_scope_combo.setVisible(not tags)
    w.search_row2.setVisible(not tags)
    in_slot = w.btn_main_exclude.parentWidget() is w.search_scope_slot
    if tags != in_slot:
        if tags:
            w.search_narrow.flow.removeWidget(w.btn_main_exclude)
            w.search_scope_slot.layout().addWidget(w.btn_main_exclude)
        else:
            w.search_scope_slot.layout().removeWidget(w.btn_main_exclude)
            w.search_narrow.add_widget(w.btn_main_exclude)
        w.btn_main_exclude.show()
        chain_tab(w)
    show_mode_extras(index, w.gap_input, w.btn_query_builder)


def chain_tab(window) -> list:
    """Tab through the card, the results' line and the page in the table's place, in the order they show (right to left in
    Hebrew): a control placed late, or moved to another line, is otherwise the last stop."""
    page = getattr(window, 'search_empty', None)     # not made yet, on the first call
    return chain_layouts(window.search_card.layout(), window.search_results_box.layout(),
                         page.widget().layout() if page is not None else None)
