"""The Search tab's first line, and its controls' rules in each mode.

The first line holds the query box, the mode list, Search, where to search, New and the tab's
"?"; the second (a wrapping row) holds Transcriptions, Gap, Tabular Search and Focus Search, then
the mode's own controls and the rest, as on the website's two-line form. On the first line they
left the query box a few letters in a window 1000 px wide.

PGP Tags searches by its tag list, so row 1's text controls hide and the mode list stays: it is
the way back to a text search. (The whole row used to hide, the list with it, and PGP Tags could
not be left.) The list sits in the row inside its "?" box (`desktop/option_help.py::wrap`), so the
widget kept is the one that is the list or holds it, and the "?" stays beside it. Leaving shows
again exactly what was hidden: the rest keep the visibility their own rules gave them (the refine
badge).

On the second line, in every mode, two more rules: the Gap field shows only where the search reads
the gap (`shared/search_engine.py::MODES_WITHOUT_GAP`), and the Tabular Search button (the only
one: the Responsa options row has none) opens the builder from any mode that searches the text
(`MODES_WITHOUT_TABULAR`: not Title, Shelfmark, Catalog or PGP Tags, nor Regex, the Advanced
mode's Regex switch), switching to Responsa, whose query it writes.

And the list keeps its place and its width in every mode, PGP Tags too
(`keep_mode_list_in_place`): what a mode shows or hides sits before it, and the query box takes
up the difference.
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
        after_list = _list_index(row, mode_list)
        for i in range(row.count()):
            widget = row.itemAt(i).widget()
            if widget is None or widget is mode_list or widget.isAncestorOf(mode_list):
                continue
            if not widget.isHidden():
                if i > after_list:                       # keeps its room: the list stays in place
                    _retain_room(widget, True)
                widget.setVisible(False)
                hidden.append(widget)
        return hidden
    if hidden:
        for widget in hidden:
            _retain_room(widget, False)
            widget.setVisible(True)
        return []
    return hidden


def _retain_room(widget, retain: bool) -> None:
    policy = widget.sizePolicy()
    policy.setRetainSizeWhenHidden(retain)
    widget.setSizePolicy(policy)


def show_mode_extras(index: int, gap_field, tabular_button) -> None:
    """Row 1 for the mode at combo *index*: the Gap field where the gap is read, the Tabular
    Search button where the text is searched, Regex aside. Called after `show_for_tags`, so leaving PGP Tags ends with
    these rules, not with what that mode hid. Either widget may be None."""
    mode = MODE_VALUES[index] if 0 <= index < len(MODE_VALUES) else None
    if gap_field is not None:
        gap_field.setVisible(mode not in MODES_WITHOUT_GAP)
    if tabular_button is not None:
        tabular_button.setVisible(mode not in MODES_WITHOUT_TABULAR)


def _list_index(row, mode_list) -> int:
    """The row's index of the mode list, or of the "?" box holding it."""
    return next(i for i in range(row.count())
                if row.itemAt(i).widget() is not None
                and (row.itemAt(i).widget() is mode_list or row.itemAt(i).widget().isAncestorOf(mode_list)))


def keep_mode_list_in_place(row, mode_list, query, widgets) -> None:
    """Keep the mode list where it is in every mode, as on the website (common.css,
    `.search-action-side`). *widgets* -- what shows or hides on the first line: the refine badge
    and its Cancel -- move, in their order, to just before the list, so only
    the *query* box, the one that grows, takes up the difference; the list takes the width of its
    longest name, hidden ones too (Advanced (&) · Regex), in every mode; and a stretch before the
    query takes the room when PGP Tags hides it (`show_for_tags`)."""
    from PyQt6.QtCore import QSize
    from PyQt6.QtWidgets import QStyle, QStyleOptionComboBox

    widgets = [w for w in widgets if w is not None]
    for widget in widgets:
        row.removeWidget(widget)
    at = _list_index(row, mode_list)
    for offset, widget in enumerate(widgets):
        row.insertWidget(at + offset, widget)
    row.insertStretch(0)                       # grows only when the query, stretch 1, is hidden
    row.setStretchFactor(query, 1)
    metrics = mode_list.fontMetrics()
    widest = max((metrics.horizontalAdvance(mode_list.itemText(i)) for i in range(mode_list.count())), default=0)
    option = QStyleOptionComboBox()
    mode_list.initStyleOption(option)
    size = mode_list.style().sizeFromContents(QStyle.ContentsType.CT_ComboBox, option,
                                              QSize(widest, metrics.height()), mode_list)
    mode_list.setFixedWidth(max(size.width(), mode_list.sizeHint().width()))


def tabular_search_button(tr, choose_responsa, open_builder):
    """The Tabular Search button (on the second line): it switches to Responsa
    (*choose_responsa*), then opens the builder (*open_builder*)."""
    from PyQt6.QtWidgets import QPushButton

    button = QPushButton(tr("Tabular Search"))
    button.setToolTip(tr("Open the tabular query builder"))
    button.setStyleSheet("padding: 2px 8px;")
    button.clicked.connect(lambda: (choose_responsa(), open_builder()))
    return button
