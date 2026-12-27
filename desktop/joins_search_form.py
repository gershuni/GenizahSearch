# -*- coding: utf-8 -*-
"""Joins Lab, "Search the texts": the simple search (one box), or line by line, each line of the search a line
of the page with the words on it and where they stand. The leaf's other side can be searched with either.

One row a line: which line it is (the next one, or so many between), its words, their place in the line and
their options, each beside the words it acts on. A slash between words means "or"; a ``|`` beside a word that
it opens or closes a line. ``ask()`` gives what is searched (``joins_sentence.Ask``), ``sentence()`` the same in
words, ``missing()`` what to say when there is nothing to search.

The kept state is the one the lab has kept since its first builder (rows of boxes, options by index), with what
is new beside it: a session saved before opens here. Tests: tests/test_desktop_joins_forms.py.
"""
from __future__ import annotations

from typing import Any, Optional

from PyQt6.QtCore import Qt, pyqtSignal
from PyQt6.QtWidgets import QButtonGroup, QGridLayout, QLabel, QVBoxLayout, QWidget

from desktop.browse_bars import Group, line
from desktop.joins_parts import Card, OptionsDrop, ValueDrop, WordsBox, column, flat_button, quiet, strong, tick, toggle
from desktop.joins_sentence import (
    MODS, Ask, hit_lines, lines_sentence, side_query, simple_lines, simple_sentence,
)
from desktop.widgets.tab_order import chain_layouts
from genizah_core import tr
from shared.indexer import EDGE_LINES
from shared.joins_lab import compose
from shared.line_marks import edges

#: The kinds of matching of the simple search, by their place in the kept state, which has the search line by
#: line at 0; and the engine's mode for each.
KINDS = ("lines", "exact", "variants", "fuzzy", "regex")
_MODES = {"exact": "literal", "variants": "variants", "fuzzy": "fuzzy", "regex": "Regex"}
_KIND_NAMES = {"exact": "Exact", "variants": "Variants", "fuzzy": "Fuzzy", "regex": "Regex"}
_KIND_TIPS = {"exact": "The words as you write them.", "variants": "Other spellings of the words count too.",
              "fuzzy": "One text, with a letter or two different.",
              "regex": "One text, written as a regular expression."}
#: How many lines may stand between two of the search, and words between two of a phrase.
_LINES_BETWEEN = (*range(11), 15, 20, 30, 40)
_WORDS_BETWEEN = range(11)
_ON_PAGE = (None, "start", "end")


def _gap_name(lines: int) -> str:
    if lines == 0:
        return tr("On the next line")
    return tr("1 line between") if lines == 1 else tr("{n} lines between").format(n=lines)


class _Line:
    """The controls of one line: its lead, words, place, options and way out."""

    def __init__(self, card: "LinesCard") -> None:
        self.first = QLabel(tr("On a line"))
        self.first.setIndent(11)                # under it stand drop-downs, whose names begin inside them
        self.gap = ValueDrop([(n, _gap_name(n)) for n in _LINES_BETWEEN], 0, name=tr("Which line"), other=_gap_name)
        self.box = WordsBox(name=tr("Words of line {n}").format(n=1))
        self.place = ValueDrop([("any", tr("Anywhere")), ("start", tr("Starts it")), ("end", tr("Ends it")),
                                ("whole", tr("The whole line"))], name=tr("Place in the line"))
        self.place.setToolTip(tr("Place in the line"))
        self.options = OptionsDrop([(key, tr(name), "") for key, name in MODS], title=tr("Options"),
                                   name=tr("Line options"))
        self.away = flat_button("", "close", lambda: card.remove(self), tip=tr("Remove line"))
        self.box.entered.connect(card.entered)
        self.box.textChanged.connect(lambda _text: card.changed.emit())
        for drop in (self.gap, self.place, self.options):
            drop.changed.connect(card.changed)

    def widgets(self) -> tuple:
        return self.first, self.gap, self.box, self.place, self.options, self.away

    def mods(self) -> dict:
        chosen = self.options.value()
        if "/" in self.box.text():
            chosen["wildcard_prefix"] = False       # the syntax has none before words with "or" between them
        return chosen


def _as_it_was_searched(rows: Any) -> Any:
    """The lines kept by the form of 12.7.0 and before, whose options stood on a whole box, for this one, where they
    stand on each word: a box of several words has its signs typed in it, and boxes with "or" between them are one
    group, so that the search is the same."""
    out = []
    for row in rows if isinstance(rows, list) else []:
        boxes = [str(text).strip() for text in (row.get("boxes") or [] if isinstance(row, dict) else []) if str(text or "").strip()]
        if any(" " in words for words in boxes):
            mods = row.get("mods") if isinstance(row.get("mods"), dict) else {}
            if len(boxes) > 1:
                row = {**row, "boxes": [f"({'/'.join(boxes)})"]}
            elif mods.get("negation"):
                row = {**row, "boxes": ["-" + boxes[0]], "mods": {}}
            else:
                before = "".join(sign for key, sign in (("wildcard_prefix", "*"), ("prefix", "#"), ("plene", "%")) if mods.get(key))
                after = "".join(sign for key, sign in (("suffix", "#"), ("wildcard_suffix", "*")) if mods.get(key))
                row = {**row, "boxes": [before + boxes[0] + after], "mods": {}}
        out.append(row)
    return out


class LinesCard(Card):
    """The lines of one side of the leaf."""

    changed = pyqtSignal()
    entered = pyqtSignal()

    def __init__(self, *foot: QWidget, hint: bool = True) -> None:
        """*foot*: what stands after "Add a line"."""
        super().__init__()
        self.lines: list[_Line] = []
        column_ = QVBoxLayout(self)
        column_.setContentsMargins(12, 10, 8, 8)
        column_.setSpacing(8)
        self.hint = quiet(tr("A word or a few on each line. A slash between words means or."), whole=False)
        self.hint.setVisible(hint)
        column_.addWidget(self.hint)
        self._grid = QGridLayout()
        self._grid.setVerticalSpacing(8)
        self._grid.setHorizontalSpacing(8)
        self._grid.setColumnStretch(1, 1)
        column_.addLayout(self._grid)
        self.more = flat_button(f"+ {tr('Add a line')}", clicked=self.add)
        first, after = foot[:1], foot[1:]
        self.foot = line(Group(self.more), *first, after=list(after))
        column_.addWidget(self.foot)
        self.add()

    def add(self) -> _Line:
        made = _Line(self)
        self.lines.append(made)
        self._place()
        self.changed.emit()
        if self.isVisible():
            made.box.setFocus()
        return made

    def remove(self, one: _Line) -> None:
        if len(self.lines) > 1:
            self.lines.remove(one)
            self._drop(one)
            self._place()
        else:
            one.box.clear()
        self.changed.emit()

    def _drop(self, one: _Line) -> None:
        for widget in one.widgets():
            self._grid.removeWidget(widget)
            widget.hide()
            widget.setParent(None)
            widget.deleteLater()

    def _place(self) -> None:
        for n, one in enumerate(self.lines):
            lead, other = (one.first, one.gap) if n == 0 else (one.gap, one.first)
            self._grid.removeWidget(other)
            other.hide()
            for at, widget in enumerate((lead, one.box, one.place, one.options, one.away)):
                if at == 1:
                    self._grid.addWidget(widget, n, at)
                else:
                    self._grid.addWidget(widget, n, at, Qt.AlignmentFlag.AlignLeading | Qt.AlignmentFlag.AlignVCenter)
                widget.show()
            one.box.setAccessibleName(tr("Words of line {n}").format(n=n + 1))
            one.away.setEnabled(len(self.lines) > 1)
        chain_layouts(self.layout())

    def value(self) -> list[dict]:
        """The lines as ``joins_sentence`` takes them."""
        out = []
        for n, one in enumerate(self.lines):
            after = self.lines[n + 1].gap.value() if n + 1 < len(self.lines) else 0
            out.append({"text": one.box.text().strip(), "mods": one.mods(), "place": one.place.value(), "gap": after})
        return out

    def is_empty(self) -> bool:
        return side_query(self.value()) is None

    # -- kept ----------------------------------------------------------------------------

    def rows(self) -> list[dict]:
        return [{"boxes": [value["text"]], "mods": one.options.value(), "start": value["place"] in ("start", "whole"),
                 "end": value["place"] in ("end", "whole"), "gap": value["gap"]}
                for one, value in zip(self.lines, self.value())]

    def set_rows(self, rows: Any) -> None:
        """The lines of a kept state; the boxes a line had for each "or" are one, with slashes."""
        kept = [row for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []
        for one in self.lines:
            self._drop(one)
        self.lines = []
        before = 0
        for row in kept or [{}]:
            one = _Line(self)
            one.box.setText(" / ".join(str(text).strip() for text in row.get("boxes") or [] if str(text or "").strip()))
            one.options.set_value(row.get("mods") if isinstance(row.get("mods"), dict) else {})
            one.place.set_value(("whole" if row.get("end") else "start") if row.get("start")
                                else "end" if row.get("end") else "any")
            one.gap.set_value(before)
            try:
                before = max(0, int(row.get("gap") or 0))
            except (TypeError, ValueError):
                before = 0
            self.lines.append(one)
        self._place()
        self.changed.emit()


class SimpleCard(Card):
    """One box, and how it is matched."""

    changed = pyqtSignal()
    entered = pyqtSignal()

    def __init__(self, *foot: QWidget) -> None:
        super().__init__()
        column_ = QVBoxLayout(self)
        column_.setContentsMargins(12, 10, 12, 8)
        column_.setSpacing(8)
        column_.addWidget(quiet(tr("A word or a phrase")))
        self.box = WordsBox(name=tr("A word or a phrase"))
        self.box.entered.connect(self.entered)
        column_.addWidget(self.box)
        self.kind = ValueDrop([(kind, tr(_KIND_NAMES[kind])) for kind in KINDS[1:]], "exact", name=tr("Matching"))
        self.between = ValueDrop([(n, str(n) if n else tr("None")) for n in _WORDS_BETWEEN], 0,
                                 name=tr("Words between them"), other=str)
        self.page = ValueDrop([("anywhere", tr("Anywhere")), ("first", tr("First lines")), ("last", tr("Last lines"))],
                              name=tr("Place on the page"))
        self.page.setToolTip(tr("The first or the last {n} lines of the page").format(n=EDGE_LINES))
        self._between = Group(quiet(f"{tr('Words between them')}:"), self.between, gap=0)
        column_.addWidget(line(Group(quiet(f"{tr('Matching')}:"), self.kind, gap=0), self._between,
                               Group(quiet(f"{tr('Place on the page')}:"), self.page, gap=0), *foot))
        self.box.textChanged.connect(lambda _text: self.changed.emit())
        self.kind.changed.connect(self._show_kind)
        for drop in (self.kind, self.between, self.page):
            drop.changed.connect(self.changed)
        self._show_kind()
        chain_layouts(self.layout())

    def _show_kind(self) -> None:
        kind = self.kind.value()
        self.kind.setToolTip(tr(_KIND_TIPS[kind]))
        self._between.setVisible(kind != "regex")           # an expression says it itself

    def text(self) -> str:
        return self.box.text().strip()

    def gap(self) -> int:
        return 0 if self.kind.value() == "regex" else int(self.between.value())

    def _in_lines(self) -> list[dict]:
        return simple_lines(self.text()) if self.kind.value() in ("exact", "variants") else []

    def ask(self) -> Optional[Ask]:
        text, kind = self.text(), self.kind.value()
        if not text:
            return None
        page = {"first": "first_lines", "last": "last_lines"}.get(self.page.value())
        said = {"way": "search", "sentence": self.sentence()}
        lines = self._in_lines()
        if lines:
            side = side_query(lines, kind == "variants", between=self.gap())
            if side is None:                # signs with no word
                return None
            query, options, _place = compose(side)
            return Ask(query=query, options=options, position=page, hits=tuple(hit_lines(lines, bool(self.gap()))),
                       **said)
        in_line = None
        if kind != "regex":
            text, starts, ends = edges(text)
            if not text:
                return None
            in_line = "whole_line" if starts and ends else "line_start" if starts else "line_end" if ends else None
        return Ask(query=text, mode=_MODES[kind], position="+".join(filter(None, (page, in_line))) or None,
                   between=self.gap(), **said)

    def sentence(self) -> str:
        return simple_sentence(self.text(), self.kind.value(), self.gap(), self.page.value())


class SearchForm(QWidget):
    """The two ways to search the texts, and the leaf's other side."""

    changed = pyqtSignal()
    entered = pyqtSignal()

    def __init__(self) -> None:
        super().__init__()
        self.btn_simple = toggle(tr("Simple search"), on=True)
        self.btn_lines = toggle(tr("Line by line"))
        self._kinds = QButtonGroup(self)
        self._kinds.setExclusive(True)
        for button in (self.btn_simple, self.btn_lines):
            self._kinds.addButton(button)
        # The other side is one choice, in sight in either form.
        self._other_ticks = [tick(tr("The other side of the leaf too")) for _form in range(2)]
        self.on_page = ValueDrop([(None, tr("Anywhere")), ("start", tr("Top")), ("end", tr("Bottom"))],
                                 name=tr("Place on the page"))
        self.simple = SimpleCard(Group(self._other_ticks[0]))
        self.lines = LinesCard(Group(self._other_ticks[1]),
                               Group(quiet(f"{tr('Place on the page')}:"), self.on_page, gap=0))
        self.other = LinesCard(hint=False)
        how = tr("Narrow: keep only candidates whose adjacent page also matches. Widen: include adjacent pages as extra candidates.")
        self.narrow, self.widen = toggle(tr("Narrow"), on=True, tip=how), toggle(tr("Widen"), tip=how)
        self._combine = QButtonGroup(self)
        self._combine.setExclusive(True)
        for button in (self.narrow, self.widen):
            self._combine.addButton(button)
        self.other_side = column(line(Group(strong(tr("The other side of the leaf"))),
                                      Group(self.narrow, self.widen, gap=4)), self.other)
        self.variants = tick(tr("Spelling may differ"), self.changed.emit, tip=tr("Expand spelling variants"))
        self.ja = tick(tr("Judeo-Arabic"), self.changed.emit)
        self.flex = tick(tr("Flex Spacing"), self.changed.emit)
        self.both_ways = tick(tr("Bidirectional"), self.changed.emit)
        self.options = line(Group(self.variants, self.ja, self.flex, self.both_ways, gap=16))
        body = QVBoxLayout(self)
        body.setContentsMargins(0, 0, 0, 0)
        body.setSpacing(12)
        for widget in (line(Group(self.btn_simple, self.btn_lines, gap=4)), self.simple, self.lines, self.other_side,
                       self.options):
            body.addWidget(widget)
        for card in (self.simple, self.lines, self.other):
            card.changed.connect(self.changed)
            card.entered.connect(self.entered)
        self.on_page.changed.connect(self.changed)
        self._kinds.buttonToggled.connect(lambda _button, on: on and self._show_form())
        self._combine.buttonToggled.connect(lambda _button, on: on and self.changed.emit())
        for box in self._other_ticks:
            box.toggled.connect(self.set_other_on)
        self._show_form()

    # -- what is on show -------------------------------------------------------------------

    def by_lines(self) -> bool:
        return self.btn_lines.isChecked()

    def show_lines(self, by_lines: bool) -> None:
        (self.btn_lines if by_lines else self.btn_simple).setChecked(True)

    def _show_form(self) -> None:
        by_lines = self.by_lines()
        self.simple.setVisible(not by_lines)
        self.lines.setVisible(by_lines)
        self.options.setVisible(by_lines)
        self.other_side.setVisible(self.other_on())
        self.changed.emit()

    def other_on(self) -> bool:
        return self._other_ticks[0].isChecked()

    def set_other_on(self, on: bool) -> None:
        for box in self._other_ticks:
            box.blockSignals(True)
            box.setChecked(bool(on))
            box.blockSignals(False)
        self._show_form()

    def focus(self) -> None:
        (self.lines.lines[0].box if self.by_lines() else self.simple.box).setFocus()

    # -- what is asked -----------------------------------------------------------------------

    def _options(self, options: dict) -> dict:
        """compose() leaves these out: a SideQuery cannot carry them."""
        if self.by_lines():
            options.update(ja=self.ja.isChecked(), flex_spacing=self.flex.isChecked(),
                           bidirectional=self.both_ways.isChecked())
        return options

    def _spelling_may_differ(self) -> bool:
        return self.variants.isChecked() if self.by_lines() else self.simple.kind.value() == "variants"

    def _other_lines(self) -> list[dict]:
        return self.other.value() if self.other_on() else []

    def ask(self) -> Optional[Ask]:
        """The search, None with nothing typed on this side of the leaf."""
        if self.by_lines():
            lines = self.lines.value()
            side = side_query(lines, self.variants.isChecked(), self.on_page.value())
            if side is None:
                return None
            query, options, position = compose(side)
            loose = self.flex.isChecked() or self.both_ways.isChecked()
            asked = Ask(way="search", query=query, options=self._options(options), position=position,
                        hits=tuple(hit_lines(lines, loose)))
        else:
            asked = self.simple.ask()
            if asked is None:
                return None
        there = side_query(self._other_lines(), self._spelling_may_differ())
        both = {}
        if there is not None:
            _query, options, _position = compose(there)
            both = {"other": there, "other_options": self._options(options), "combine": self.combine()}
        return Ask(**{**asked.__dict__, "sentence": self.sentence(), **both})

    def combine(self) -> str:
        return "OR" if self.widen.isChecked() else "AND"

    def sentence(self) -> str:
        if self.by_lines():
            return lines_sentence(self.lines.value(), self.on_page.value(), self.variants.isChecked(),
                                  self._other_lines(), self.combine())
        said = self.simple.sentence()
        there = lines_sentence([], other=self._other_lines(), combine=self.combine(), alone=True)
        return f"{said} {there}" if said and there else said

    def missing(self) -> str:
        """What to say when there is nothing to search."""
        return tr("Enter at least one search line to run" if self.by_lines() else "Write a word or a phrase to look for")

    def is_empty(self) -> bool:
        return self.lines.is_empty() if self.by_lines() else not self.simple.text()

    def clear(self) -> None:
        """No words and every option as new; which of the two forms is open stays."""
        by_lines = self.by_lines()
        self.from_state({})
        self.other_from_state({})
        self.set_other_on(False)
        self.narrow.setChecked(True)
        self.show_lines(by_lines)

    # -- kept ----------------------------------------------------------------------------------

    def to_state(self) -> dict:
        kind = self.simple.kind.value()
        return {"rows": self.lines.rows(),
                "global_opts": {"variants": self.variants.isChecked(), "ja": self.ja.isChecked(),
                                "flex_spacing": self.flex.isChecked(), "bidirectional": self.both_ways.isChecked()},
                "page_pos_idx": _ON_PAGE.index(self.on_page.value()),
                "mode_idx": 0 if self.by_lines() else KINDS.index(kind),
                "single_text": self.simple.box.text(),
                "matching": kind, "between": int(self.simple.between.value()), "page": self.simple.page.value()}

    def from_state(self, state: Any) -> None:
        state = state if isinstance(state, dict) else {}
        options = state.get("global_opts") if isinstance(state.get("global_opts"), dict) else {}
        for box, key in ((self.variants, "variants"), (self.ja, "ja"), (self.flex, "flex_spacing"),
                         (self.both_ways, "bidirectional")):
            box.setChecked(bool(options.get(key)))
        self.lines.set_rows(state.get("rows") if "matching" in state else _as_it_was_searched(state.get("rows")))
        mode = _index(state.get("mode_idx", 1 if not state.get("rows") else 0), len(KINDS))
        place = _ON_PAGE[_index(state.get("page_pos_idx"), len(_ON_PAGE))]
        kind = state.get("matching") if state.get("matching") in _MODES else KINDS[mode] if mode else "exact"
        # A session kept before had one place on the page for both.
        page = state.get("page") or {"start": "first", "end": "last"}.get(place if mode else None, "anywhere")
        self.on_page.set_value(place if "page" in state or not mode else None)
        self.simple.box.setText(str(state.get("single_text") or ""))
        self.simple.kind.set_value(kind)
        self.simple.between.set_value(_index(state.get("between"), _WORDS_BETWEEN[-1] + 1))
        self.simple.page.set_value(page if page in ("anywhere", "first", "last") else "anywhere")
        self.simple._show_kind()
        self.show_lines(mode == 0)
        self._show_form()

    def other_to_state(self) -> dict:
        return {"rows": self.other.rows()}

    def other_from_state(self, state: Any) -> None:
        rows = state.get("rows") if isinstance(state, dict) else None
        self.other.set_rows(_as_it_was_searched(rows) if rows and "global_opts" in state else rows)     # that form's had them


def _index(value: Any, count: int) -> int:
    """A kept index, 0 for one that cannot be read or is out of range."""
    try:
        value = int(value or 0)
    except (TypeError, ValueError):
        return 0
    return value if 0 <= value < count else 0


__all__ = ["KINDS", "LinesCard", "SearchForm", "SimpleCard"]
