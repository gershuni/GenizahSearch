"""The Search tab's first row in PGP Tags mode.

PGP Tags searches by its tag list, so row 1's text controls hide and the mode list stays: it is
the way back to a text search. (The whole row used to hide, the list with it, and PGP Tags could
not be left.) The list sits in the row inside its "?" box (`desktop/option_help.py::wrap`), so the
widget kept is the one that is the list or holds it, and the "?" stays beside it. Leaving shows
again exactly what was hidden: the rest keep the visibility their own rules gave them (the refine
badge, the sources list).

Beside the list, in every mode, two more rules: the Gap field shows only where the search reads
the gap (`shared/search_engine.py::MODES_WITHOUT_GAP`), and the Tabular Search button (the only
one: the Responsa options row has none) opens the builder from any mode that searches the text
(`MODES_WITHOUT_TABULAR`: not Title, Shelfmark, Catalog or PGP Tags, nor Regex, the Advanced
mode's Regex switch), switching to Responsa, whose query it writes.
"""

from __future__ import annotations

from desktop.catalog_search import MODE_VALUES
from shared.search_engine import MODES_WITHOUT_GAP, MODES_WITHOUT_TABULAR


def show_for_tags(row, mode_list, tags: bool, hidden: list | None) -> list | None:
    """Hide (`tags`) or restore row 1's widgets other than the mode list's own.

    `hidden` is what the previous call returned; the result is what to pass next time.
    """
    if tags:
        if hidden:
            return hidden                                # already hidden: keep what to show again
        hidden = []
        for i in range(row.count()):
            widget = row.itemAt(i).widget()
            if widget is None or widget is mode_list or widget.isAncestorOf(mode_list):
                continue
            if not widget.isHidden():
                widget.setVisible(False)
                hidden.append(widget)
        return hidden
    if hidden:
        for widget in hidden:
            widget.setVisible(True)
        return []
    return hidden


def show_mode_extras(index: int, gap_field, tabular_button) -> None:
    """Row 1 for the mode at combo *index*: the Gap field where the gap is read, the Tabular
    Search button where the text is searched, Regex aside. Called after `show_for_tags`, so leaving PGP Tags ends with
    these rules, not with what that mode hid. Either widget may be None."""
    mode = MODE_VALUES[index] if 0 <= index < len(MODE_VALUES) else None
    if gap_field is not None:
        gap_field.setVisible(mode not in MODES_WITHOUT_GAP)
    if tabular_button is not None:
        tabular_button.setVisible(mode not in MODES_WITHOUT_TABULAR)


def tabular_search_button(tr, choose_responsa, open_builder):
    """The Tabular Search button beside the mode list: it switches to Responsa
    (*choose_responsa*), then opens the builder (*open_builder*)."""
    from PyQt6.QtWidgets import QPushButton

    button = QPushButton(tr("Tabular Search"))
    button.setToolTip(tr("Open the tabular query builder"))
    button.setStyleSheet("padding: 2px 8px;")
    button.clicked.connect(lambda: (choose_responsa(), open_builder()))
    return button
