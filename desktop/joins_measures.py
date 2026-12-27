# -*- coding: utf-8 -*-
"""The Joins Lab's measurements as they are drawn: on each result and in Compare, how its lines are spaced beside
the fragment's and whether a page of it is written alike (``Signs``); and over the results, what is said of these
(``MeasuresNote``), with the buttons to measure the fragment on its image.

What is said and why: ``shared/lab_measures.py``. The measurements are read with the results' domains and sizes
(``joins_workers.EnrichWorker``) and kept by the results' pane (``JoinCandidatePane.measures``, None while
``IMAGE_SCALE_ENABLED`` is off: then nothing here is drawn).

Tests: tests/test_desktop_joins_measures.py.
"""
from __future__ import annotations

import html
from typing import Any

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QApplication, QHBoxLayout, QVBoxLayout, QWidget

from desktop import theme
from desktop.browse_bars import Group, line
from desktop.joins_parts import Muted, column, drop_all, flat_button, quiet
from desktop.widgets.icons import IconLabel
from genizah_core import tr
from shared.lab_measures import SAME_BOOK, SPACING_NOTE, spacing_text
from shared.line_spacing import DIFFERENT_SPACING, SIMILAR_SPACING

#: The icon's colour by what is said; the words' own otherwise.
COLOURS = {SIMILAR_SPACING: theme.ICON_GREEN, DIFFERENT_SPACING: theme.ICON_AMBER}


def folded(text: str) -> str:
    """*text* as a tooltip on as many lines as it needs: Qt draws a plain one on a single line."""
    side = "rtl" if QApplication.layoutDirection() == Qt.LayoutDirection.RightToLeft else "ltr"
    return f"<p dir='{side}'>{html.escape(text)}</p>"


class Signs(QWidget):
    """What is known of a result's writing beside the fragment's; it takes no room while nothing is. *narrow*: for a
    picture with its name under it, where each sign has a line, or as many as it needs."""

    def __init__(self, parent: QWidget, narrow: bool = False) -> None:
        super().__init__(parent)
        self._narrow = narrow
        self._layout = QVBoxLayout(self)
        self._layout.setContentsMargins(0, 0, 0, 0)
        self._said: list = []
        self.hide()

    def show_match(self, match: Any, instead: str = "", wait: bool = False) -> None:
        """*match*: ``LabMeasures.of``. *instead*: what is said in its place. *wait*: with no match, one is still
        computed: "Line spacing: …" says so, and the buttons under it do not move when it comes."""
        self._said = [(None, None, instead)] if instead else []
        if match is not None and not instead:
            self._said.append(("format_line_spacing", COLOURS.get(match.verdict), spacing_text(match, tr)))
            if match.similar_page:
                self._said.append(("menu_book", theme.ICON_GREEN, tr(SAME_BOOK)))
        elif wait and not instead:
            self._said = [("format_line_spacing", None, f"{tr('Line spacing')}: …")]
        drop_all(self._layout)
        parts = [self._part(*said) for said in self._said]
        if parts:
            parts[0].setToolTip("" if instead else folded(tr(SPACING_NOTE)))
            whole = column(*parts, gap=2) if self._narrow else line(*parts)
            self._layout.addWidget(whole)
            whole.show()                        # at once: Qt would do so later, and what is under it would move twice
        self.setVisible(bool(parts))

    def _part(self, icon: Any, colour: Any, words: str) -> QWidget:
        picture = [IconLabel(icon, colour=colour)] if icon else []
        if not self._narrow:
            return Group(*picture, quiet(words), gap=5)
        part = QWidget()
        across = QHBoxLayout(part)
        across.setContentsMargins(0, 0, 0, 0)
        across.setSpacing(5)
        for label in picture:
            across.addWidget(label, 0, Qt.AlignmentFlag.AlignTop)
        across.addWidget(Muted(words), 1)
        return part

    def said(self) -> list:
        """The words of each sign."""
        return [words for _icon, _colour, words in self._said]


class MeasuresNote(QWidget):
    """Over the results: that the fragment was not measured, or what the reader measured, with "Measure it on the
    image" where the lab has a tool for it (``JoinWorkbenchWindow.measure_tool``); and what is to be known of the sort
    and the filter by measurements."""

    def __init__(self, pane: Any) -> None:
        super().__init__()
        self._pane = pane
        self.own = quiet()
        self.measure = flat_button(tr("Measure it on the image"), "straighten", lambda: pane.wb.measure_line_spacing(),
                                   tip=tr("Measure it on the image"))
        self.forget = flat_button(tr("Remove"), clicked=pane.forget_line_spacing, tip=tr("Remove"))
        self.first = line(Group(self.own, self.measure, self.forget, gap=6))
        self.rest = Muted()
        layout = QHBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.addWidget(column(self.first, self.rest, gap=2))
        self.hide()

    def show_notes(self, notes: list) -> None:
        """*notes*: ``LabMeasures.notes``."""
        measures = self._pane.measures
        own, by_hand = measures.own_text(tr), measures.by_hand is not None
        self.own.setText(own)
        name = tr("Measure again") if by_hand else tr("Measure it on the image")
        self.measure.setText(name)
        self.measure.setToolTip(name)
        self.measure.setAccessibleName(name)
        self.measure.setVisible(getattr(self._pane.wb, "measure_tool", None) is not None)
        self.forget.setVisible(by_hand)
        self.first.setVisible(bool(own))
        self.rest.setText("\n".join(notes))
        self.rest.setVisible(bool(notes))
        self.setVisible(bool(own or notes))

    def said(self) -> list:
        """Every line it says."""
        lines = [self.own.full_text] if not self.first.isHidden() else []
        return lines + (self.rest.text().split("\n") if not self.rest.isHidden() else [])


__all__ = ["MeasuresNote", "Signs", "folded"]
