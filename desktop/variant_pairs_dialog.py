# -*- coding: utf-8 -*-
"""The pairs each variant level uses, and the calculated variant frequency of each.

Opened from Settings, Search, "Pairs at each level...". The variant search uses the first pairs of
``shared.unified_variants.UNIFIED_VARIANT_PAIRS`` (most frequent first): Basic 30, Extended 70,
Maximum 150, or as many as the slider says when the slider is in use. A pair's frequency is its
count over the counts of all the pairs: the share of the letter differences between two versions
of the machine transcription that differ that way.

* :func:`sections` is what the window shows: one section per level (each listing the pairs it adds
  to the level before it), or one for the slider. Pure, for the tests.
* :class:`VariantPairsDialog` shows them: each section's first :data:`FIRST_SHOWN` pairs, and
  "... N more" opens the rest.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import List, Sequence, Tuple

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import (
    QDialog, QGridLayout, QHBoxLayout, QLabel, QPushButton, QScrollArea, QVBoxLayout, QWidget,
)

from desktop.data_wording import ltr
from genizah_core import CURRENT_LANG, tr

#: The levels and how many pairs each uses (the search bar's buttons, genizah_app._set_variant_preset).
LEVELS: Tuple[Tuple[str, int], ...] = (("Basic", 30), ("Extended", 70), ("Maximum", 150))
#: The pairs a section shows before "... N more".
FIRST_SHOWN = 6


@dataclass(frozen=True)
class Section:
    """A level's pairs (``rows``: number, source, target, share in percent), numbered from 1 in
    the whole list. ``share``: the percent of the differences that the pairs up to ``last`` cover."""

    name: str
    first: int
    last: int
    share: float
    rows: Tuple[Tuple[int, str, str, float], ...]
    slider: bool = False


def _pairs():
    from shared.unified_variants import UNIFIED_VARIANT_PAIRS
    return UNIFIED_VARIANT_PAIRS


def sections(use_slider: bool, pairs_count: int, pairs: Sequence = None) -> List[Section]:
    """The sections the window shows: the three levels, or the slider's one."""
    pairs = list(_pairs() if pairs is None else pairs)
    total = sum(count for _a, _b, count in pairs) or 1

    def section(name, start, stop, slider=False):
        stop = max(start, min(stop, len(pairs)))
        rows = tuple((i + 1, a, b, 100.0 * count / total)
                     for i, (a, b, count) in enumerate(pairs[start:stop], start))
        share = 100.0 * sum(count for _a, _b, count in pairs[:stop]) / total
        return Section(name, start + 1, stop, share, rows, slider)

    if use_slider:
        return [section("The slider", 0, int(pairs_count), slider=True)]
    out, start = [], 0
    for name, stop in LEVELS:
        out.append(section(name, start, stop))
        start = stop
    return out


def share_text(share: float) -> str:
    """7.2%, 0.56%: two decimals under one percent."""
    return f"{share:.2f}%" if share < 1 else f"{share:.1f}%"


def heading(sec: Section, index: int) -> str:
    """The section's heading line. The range "1–30" sits in one left-to-right isolate (it opens
    before the first number and closes after the last), or a Hebrew line shows it as "30–1"."""
    last = f"{sec.last}\u2069"
    share = ltr(f"{sec.share:.0f}%")
    if sec.slider:
        return tr("The slider · pairs \u20661–{last} · about {share} of the differences").format(
            last=last, share=share)
    first, level = f"\u2066{sec.first}", tr(sec.name)
    if index == 0:
        return tr("{level} · pairs {first}–{last} · about {share} of the differences").format(
            level=level, first=first, last=last, share=share)
    return tr("{level} · pairs {first}–{last} · with the levels before it, about {share} of the "
              "differences").format(level=level, first=first, last=last, share=share)


def more_text(count: int) -> str:
    return tr("… {count} more").format(count=count)


class VariantPairsDialog(QDialog):
    """The window: an intro line, then each section with its first pairs and "... N more"."""

    def __init__(self, parent=None, *, use_slider: bool = False, pairs_count: int = 30, pairs=None):
        super().__init__(parent)
        self.setWindowTitle(tr("Variant pairs by level"))
        if CURRENT_LANG == 'he':
            self.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
        self.resize(460, 620)
        outer = QVBoxLayout(self)

        intro = QLabel(tr(
            "Calculated variant frequency: each pair's share of the letter differences between two "
            "versions of the machine transcription. A pair marked 2↔1 replaces two letters with one."))
        intro.setWordWrap(True)
        intro.setStyleSheet("color: gray;")
        outer.addWidget(intro)

        page = QWidget()
        lay = QVBoxLayout(page)
        lay.setContentsMargins(0, 0, 0, 0)
        self.more_buttons: List[QPushButton] = []
        self.sections = sections(use_slider, pairs_count, pairs)
        for index, sec in enumerate(self.sections):
            head = QLabel(heading(sec, index))
            head.setObjectName("pairs_heading")
            font = head.font()
            font.setBold(True)
            head.setFont(font)
            head.setWordWrap(True)
            lay.addSpacing(8)
            lay.addWidget(head)
            grid_box, hidden = self._rows(sec.rows, FIRST_SHOWN)
            lay.addWidget(grid_box)
            if hidden:
                count = len(sec.rows) - FIRST_SHOWN
                more = QPushButton(more_text(count))
                more.setObjectName("pairs_more")
                more.setFlat(True)
                more.setCursor(Qt.CursorShape.PointingHandCursor)
                more.setStyleSheet("color: #5b9cff; text-decoration: underline; border: none;"
                                   " text-align: left; padding: 0;")
                more.clicked.connect(lambda _c=False, w=hidden, b=more, n=count: self._toggle(w, b, n))
                row = QHBoxLayout()
                row.addWidget(more)
                row.addStretch()
                lay.addLayout(row)
                self.more_buttons.append(more)
        lay.addStretch()

        area = QScrollArea()
        area.setWidgetResizable(True)
        area.setWidget(page)
        outer.addWidget(area, 1)

        buttons = QHBoxLayout()
        buttons.addStretch()
        close = QPushButton(tr("Close"))
        close.clicked.connect(self.accept)
        buttons.addWidget(close)
        outer.addLayout(buttons)

    @staticmethod
    def _toggle(widgets, button, count):
        opened = widgets[0].isHidden()      # hidden by us, whether or not the window is showing
        for widget in widgets:
            widget.setVisible(opened)
        button.setText(tr("Show fewer") if opened else more_text(count))

    @staticmethod
    def _rows(rows, shown):
        """One grid for the whole section, so its columns line up; the rows past ``shown`` hidden.
        Returns the grid's widget and the hidden rows' widgets."""
        box = QWidget()
        grid = QGridLayout(box)
        grid.setContentsMargins(0, 0, 0, 0)
        grid.setHorizontalSpacing(12)
        grid.setVerticalSpacing(2)
        hidden = []
        for r, (number, a, b, share) in enumerate(rows):
            num = QLabel(str(number))
            num.setStyleSheet("color: gray;")
            pair = QLabel(f"{a}={b}")
            pair.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
            pair.setTextFormat(Qt.TextFormat.PlainText)
            mark = QLabel("2↔1" if len(a) != len(b) else "")
            pct = QLabel("\u2066" + share_text(share) + "\u2069")
            pct.setAlignment(Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignVCenter)
            for col, widget in enumerate((num, pair, mark, pct)):
                grid.addWidget(widget, r, col)
                if r >= shown:
                    widget.setVisible(False)
                    hidden.append(widget)
        grid.setColumnStretch(3, 1)
        return box, hidden
