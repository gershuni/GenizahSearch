# -*- coding: utf-8 -*-
"""The Joins Lab's filters: Library and Domain, each a list to tick beside its name, and the "More filters…"
window (the manuscript features, and a word of the shelfmark, the text or the title).

A choice in Library or Domain acts at once; each value says how many results the other filters keep
(``shared.joins_lab.facet_rows``). The window waits for Apply. What is on shows as chips under the filters'
line, each with its own "×". The state is the results pane's (``JoinCandidatePane``): ``facet_chosen`` and
``facet_mode`` ("show_only" or "hide"), ``filter_in`` and ``_criteria``.

Tests: tests/test_join_workbench_library_domain_qt.py, tests/test_join_workbench_criteria_qt.py.
"""
from __future__ import annotations

from typing import Any, Iterable

from PyQt6.QtCore import QSize, Qt, QTimer
from PyQt6.QtWidgets import (
    QComboBox, QDialog, QHBoxLayout, QLineEdit, QMenu, QPushButton, QTreeWidget, QTreeWidgetItem, QVBoxLayout,
    QWidget, QWidgetAction,
)

from desktop import theme
from desktop.joins_parts import FlatDrop, Muted, flat_button, in_one_line, ltr, main_button, strong
from genizah_core import tr

#: An item's name, without its count.
_LABEL_ROLE = Qt.ItemDataRole.UserRole + 1


# -- a list to tick ---------------------------------------------------------------------------------

def tree_items(tree: QTreeWidget) -> list:
    """Every item of a checklist, each before its branch."""
    out: list = []

    def walk(item) -> None:
        out.append(item)
        for i in range(item.childCount()):
            walk(item.child(i))
    for i in range(tree.topLevelItemCount()):
        walk(tree.topLevelItem(i))
    return out


def fill_checklist(tree: QTreeWidget, rows: Iterable[tuple], chosen: set) -> None:
    """*tree* from facet_rows' rows [(value, label, count, depth)]: "label (count)" items, UserRole the value,
    nested by depth. A parent is checked, partly checked or not by its branch; an item comes checked when it
    or a parent of it is in *chosen*."""
    rows = list(rows)
    tree.clear()
    branch: list = []   # (depth, item), from the top down to the last item
    for value, label, n, depth in rows:
        while branch and branch[-1][0] >= depth:
            branch.pop()
        item = QTreeWidgetItem(branch[-1][1] if branch else tree)
        item.setText(0, f"{label} ({n})")
        item.setData(0, Qt.ItemDataRole.UserRole, value)
        item.setData(0, _LABEL_ROLE, label)
        item.setFlags(item.flags() | Qt.ItemFlag.ItemIsUserCheckable | Qt.ItemFlag.ItemIsAutoTristate)
        item.setCheckState(0, Qt.CheckState.Unchecked)
        branch.append((depth, item))
    tree.setRootIsDecorated(any(depth for *_rest, depth in rows))
    tree.expandAll()
    for item in tree_items(tree):
        if item.childCount():
            continue      # follows its branch
        node, on = item, False
        while node is not None and not on:
            on = node.data(0, Qt.ItemDataRole.UserRole) in chosen
            node = node.parent()
        item.setCheckState(0, Qt.CheckState.Checked if on else Qt.CheckState.Unchecked)


def checked_values(tree: QTreeWidget) -> set:
    """The values of a checklist's checked items, at every level: a parent whose whole branch is checked is
    among them, so its own fragments count too."""
    return {item.data(0, Qt.ItemDataRole.UserRole) for item in tree_items(tree)
            if item.checkState(0) == Qt.CheckState.Checked}


def set_counts(tree: QTreeWidget, rows: Iterable[tuple]) -> None:
    """Each item's count from facet_rows' rows (the names stay)."""
    counts = {value: n for value, _label, n, _depth in rows}
    blocked = tree.blockSignals(True)
    for item in tree_items(tree):
        n = counts.get(item.data(0, Qt.ItemDataRole.UserRole), 0)
        item.setText(0, f"{item.data(0, _LABEL_ROLE)} ({n})")
    tree.blockSignals(blocked)
    tree.viewport().update()


def check_all(tree: QTreeWidget, on: bool) -> None:
    """Every item on or off: a parent takes its branch along."""
    state = Qt.CheckState.Checked if on else Qt.CheckState.Unchecked
    for i in range(tree.topLevelItemCount()):
        tree.topLevelItem(i).setCheckState(0, state)


class _Checklist(QTreeWidget):
    """As tall as its values, up to a dozen."""

    MOST = 12

    def __init__(self, name: str) -> None:
        super().__init__()
        self.setHeaderHidden(True)
        self.setAccessibleName(name)
        self.setMinimumWidth(270)

    def sizeHint(self) -> QSize:  # noqa: N802 - Qt API
        items = tree_items(self)
        line = max((self.visualItemRect(item).height() for item in items), default=0) or self.fontMetrics().height() + 6
        return QSize(290, line * min(max(len(items), 1), self.MOST) + 2 * self.frameWidth() + 2)


class FacetDrop(FlatDrop):
    """"Library" or "Domain" (*key*: 'libraries', 'domains'): its list to tick, shown only or hidden. *pane* is
    the results pane, whose ``facet_chosen`` and ``facet_mode`` it writes."""

    def __init__(self, pane: Any, key: str, name: str) -> None:
        super().__init__(name)
        self._pane, self._facet = pane, key
        self.mode = QComboBox()
        self.mode.addItem(tr("Show only"), "show_only")
        self.mode.addItem(tr("Hide"), "hide")
        self.mode.setAccessibleName(name)
        self.checklist = _Checklist(name)
        self.none = flat_button(tr("Select None"), clicked=lambda: check_all(self.checklist, False), name=f"{name}: {tr('Select None')}")
        self.all = flat_button(tr("Select All"), clicked=lambda: check_all(self.checklist, True), name=f"{name}: {tr('Select All')}")
        inside = QWidget()
        column = QVBoxLayout(inside)
        column.setContentsMargins(8, 8, 8, 8)
        column.setSpacing(6)
        top = QHBoxLayout()
        top.addWidget(self.mode)
        top.addStretch()
        top.addWidget(self.all)
        top.addWidget(self.none)
        column.addLayout(top)
        column.addWidget(self.checklist)
        menu = QMenu(self)
        holder = QWidgetAction(menu)
        holder.setDefaultWidget(inside)
        menu.addAction(holder)
        menu.aboutToShow.connect(self.fill)
        self.setMenu(menu)
        # A parent ticked changes its whole branch, an item at a time: one answer to all of it.
        self._soon = QTimer(self)
        self._soon.setSingleShot(True)
        self._soon.setInterval(0)
        self._soon.timeout.connect(self.take)
        self.checklist.itemChanged.connect(lambda *_: self._soon.start())
        self.mode.currentIndexChanged.connect(lambda _at: self._soon.start())
        self.show_state()

    def fill(self) -> None:
        """The values the results have now, and what is chosen of them."""
        rows = self._pane._facet_rows(self._pane._filter_spec())[0 if self._facet == "libraries" else 1]
        for widget in (self.checklist, self.mode):
            widget.blockSignals(True)
        fill_checklist(self.checklist, rows, self._pane.facet_chosen[self._facet])
        self.mode.setCurrentIndex(max(0, self.mode.findData(self._pane.facet_mode[self._facet])))
        for widget in (self.checklist, self.mode):
            widget.blockSignals(False)
        for widget in (self.mode, self.all, self.none, self.checklist):
            widget.setEnabled(bool(rows))
        self.checklist.updateGeometry()

    def take(self) -> None:
        """What is ticked now filters the results."""
        self._soon.stop()
        self._pane.facet_chosen[self._facet] = checked_values(self.checklist)
        self._pane.facet_mode[self._facet] = self.mode.currentData()
        self._pane._page = 0
        self._pane.apply_filters()

    def show_state(self) -> None:
        """How many values are chosen, beside the name: "Library (2)"."""
        n = len(self._pane._chosen_names(self._facet)) if self._pane.facet_chosen[self._facet] else 0
        self.say(self.name + (f" ({n})" if n else ""))


# -- "More filters…" ------------------------------------------------------------------------------------

def _own_measures(pane: Any) -> tuple:
    """(material, width) of the fragment at work, as measured; None where not known."""
    measured = getattr(pane.wb, "_anchor_meas", None)
    measured = measured if isinstance(measured, dict) else {}
    return measured.get("material"), measured.get("width_cm")


class MoreFilters(QDialog):
    """The window. ``draft`` holds the features until Apply; ``recount`` is called when an answer about them
    lands (none is shown here: the lists of the filters' line count for themselves)."""

    def __init__(self, pane: Any, shelfmark: str = "") -> None:
        super().__init__(pane)
        self._pane = pane
        self.criteria = dict(pane._criteria)
        self.setWindowTitle(tr("Filters"))
        column = QVBoxLayout(self)
        column.setSpacing(8)

        self.words = QLineEdit(pane.filter_in.text())
        self.words.setPlaceholderText(tr("Filter by shelfmark, text, or title…"))
        self.words.setMinimumWidth(360)
        column.addWidget(self.words)

        self.features = QPushButton()
        self.features.clicked.connect(lambda _checked=False: self._open_features())
        column.addWidget(self.features)
        column.addWidget(Muted(tr("Features are checked per manuscript: every candidate page of a matching "
                                  "manuscript stays.")))

        # What the fragment at work has: a press makes it a feature to look for.
        material, width = _own_measures(pane)
        self.like_it: list = []
        if material or width:
            from desktop.join_workbench import material_display
            column.addWidget(strong(in_one_line(tr("Your fragment"), shelfmark)))
            row = QHBoxLayout()
            if material:
                self.like_it.append(flat_button(f"{tr('match material')}: {material_display(str(material))}",
                                                clicked=lambda: self._want(material={
                                                    "values": [material], "mode": "only", "source": "measured"})))
            if width:
                least, most = round(max(0.0, width - 2), 1), round(width + 2, 1)
                self.like_it.append(flat_button(
                    f"{tr('Width')}: {ltr(f'{least:g}–{most:g}')} {tr('cm')}",
                    clicked=lambda: self._want(width={"min": least, "max": most})))
            for button in self.like_it:
                row.addWidget(button)
            row.addStretch()
            column.addLayout(row)

        foot = QHBoxLayout()
        self.reset_button = QPushButton(tr("Reset"))
        self.reset_button.clicked.connect(lambda _checked=False: self._reset())
        self.apply_button = main_button(tr("Apply"), clicked=self._apply)
        self.apply_button.setDefault(True)
        foot.addWidget(self.reset_button)
        foot.addStretch()
        foot.addWidget(self.apply_button)
        column.addLayout(foot)
        self._show_count()

    def _show_count(self) -> None:
        n = len(self.criteria)
        self.features.setText(tr("Manuscript features") + (f" ({n})" if n else "") + "…")
        theme.set_role(self.features, theme.TOGGLE_ROLE if n else theme.QUIET_ROLE)

    def _set_criteria(self, criteria: dict) -> None:
        self.criteria = dict(criteria)
        self._show_count()

    def _want(self, **features: dict) -> None:
        self._set_criteria({**self.criteria, **features})

    def _open_features(self) -> None:
        from desktop.dialogs_filter import CriteriaDialog
        corpus = getattr(getattr(self._pane.wb, "meta_mgr", None), "corpus_sys_ids", None)
        window = CriteriaDialog(self, self.criteria, universe=corpus, within=self._pane._criteria_universe())
        if window.exec() == QDialog.DialogCode.Accepted:
            if window.get_criteria():
                from desktop import startup_tips  # noqa: PLC0415
                startup_tips.mark_used('features')  # its startup tips are not needed
            self._set_criteria(window.get_criteria())
        elif window.dropped_saved_criteria:
            # Dropped with a notice (this file cannot answer them): gone on Cancel too.
            self._set_criteria({k: v for k, v in self.criteria.items() if k not in window.dropped_saved_criteria})

    def _reset(self) -> None:
        self.words.setText("")
        self._set_criteria({})

    def _apply(self) -> None:
        pane = self._pane
        pane.filter_in.setText(self.words.text())
        if self.criteria != pane._criteria:
            pane._criteria = dict(self.criteria)
        pane._retry_criteria(pane._criteria)    # applied again: checked again
        pane._dropped_notice = False            # the reader has seen the filters since
        pane._page = 0
        pane.apply_filters()
        self.accept()


__all__ = ["FacetDrop", "MoreFilters", "check_all", "checked_values", "fill_checklist", "set_counts", "tree_items"]
