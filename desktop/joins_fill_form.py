# -*- coding: utf-8 -*-
"""Joins Lab, "Fill in the missing words": the fragment's own lines, with a place to write wherever the leaf
breaks off. The reader says where it is torn (the left, the right, the top, the bottom: any of them) and writes
a word or two that stood there beside a few of the lines; ``shared/torn_lines.py`` looks for the page that could
hold them all. The website's form is ``web/pages/joins_fill.py``, whose notes on the search hold here as well.

The lines are those of the version on show beside the image. Versions break their lines in other places: when
another is chosen, what was typed goes to the line that has the same words (``places_of_lines``).

The sides are first read off the transcription, which writes ``[`` at a line's end and ``]`` at its beginning
where the leaf breaks off. Where the fragment's first line is its page's first, or the last its last, a tick says
so and the words are looked for at that height alone. "The other side of the leaf too" shows the lines of the
leaf's other page: what is missing on the left of one page is missing on the right of the other.

Tests: tests/test_desktop_joins_forms.py.
"""
from __future__ import annotations

import re
from difflib import SequenceMatcher
from typing import Any, Callable, Iterable, Optional

from PyQt6.QtCore import Qt, pyqtSignal
from PyQt6.QtWidgets import QCheckBox, QFrame, QGridLayout, QScrollArea, QVBoxLayout, QWidget

from desktop import theme
from desktop.browse_bars import Group, line
from desktop.joins_parts import (
    WORDS_OFFSET, Card, Muted, WordsBox, drop_all, quiet, strong, tick, toggle, wrapping,
)
from desktop.joins_sentence import Ask, fill_sentence
from genizah_core import tr
from shared.torn_lines import limits_note
from shared.transcription_credits import MIDRASH_V08_NAME

SIDES = (("left", "Left side"), ("right", "Right side"), ("top", "Top"), ("bottom", "Bottom"))
#: What is missing on one page of a leaf, seen from its other page.
OTHER_SIDE = {"left": "right", "right": "left", "top": "top", "bottom": "bottom"}
#: The form's sides as the search names them.
_SEARCHED = {"left": "left", "right": "right", "top": "above", "bottom": "below"}
#: How many empty lines stand above and below the fragment's own; and how many a page with no transcription has.
BEYOND, BLANK_LINES = 3, 8
#: "Gap between words": how many other words may stand between two of one box.
GAP = 3
#: The edges of the page the fragment may have.
EDGES = {"first": "This is the page's first line", "last": "This is the page's last line"}
#: How the words are looked for, all off at first.
OPTIONS = (("variants", "Spelling may differ", "Expand spelling variants"),
           ("prefixes", "Prefixes", "A word is found with a grammatical prefix too."),
           ("suffixes", "Suffixes", "A word is found with a grammatical suffix too."),
           ("gap", "Gap between words", "Up to {n} other words may stand between two words typed beside one line."))


def page_lines(text: Optional[str]) -> list[tuple[int, str]]:
    """(number, text) of the page's written lines, numbered as its text is beside the image."""
    return [(n, words.strip()) for n, words in enumerate((text or "").split("\n"), start=1) if words.strip()]


def own_lines(text: Optional[str]) -> list[str]:
    return [words for _n, words in page_lines(text)]


def places_of_lines(old: list[str], new: list[str], side: str) -> list[int]:
    """For each of a page's *old* lines, the one of its *new* lines, another version's, that has the words beside the
    tear at *side*: a line's last words on the left, its first on the right. A line with none of its words there
    stands as far from the nearest as it did."""
    def words(lines: list[str]) -> tuple[list[str], list[int]]:
        # The letters alone: versions differ in points, brackets and other signs.
        found = [(re.sub(r"[\W\d_]", "", word), n) for n, line in enumerate(lines) for word in line.split()]
        return [word for word, _n in found if word], [n for word, n in found if word]

    (old_words, old_at), (new_words, new_at) = words(old), words(new)
    went: dict[int, int] = {}
    for a, b, size in SequenceMatcher(None, old_words, new_words, autojunk=False).get_matching_blocks():
        for i in range(size):
            if side == "left" or old_at[a + i] not in went:
                went[old_at[a + i]] = new_at[b + i]
    last = max(len(new) - 1, 0)
    out = []
    for n in range(len(old)):
        near = min(went, key=lambda m: abs(m - n), default=None)
        out.append(max(0, min(last, n if near is None else went[near] + n - near)))
    return out


def torn_sides(text: Optional[str]) -> list[str]:
    """The sides a transcription shows as torn: two lines or more, and one in six, that break off there. The
    left when it shows none, the commonest."""
    lines = [words for _n, words in page_lines(text)]
    need = max(2, len(lines) / 6)
    left = sum("]" not in words[words.rfind("["):] for words in lines if "[" in words)
    right = sum("[" not in words[:words.find("]")] for words in lines if "]" in words)
    return [side for side, count in (("left", left), ("right", right)) if count >= need] or ["left"]


def other_page(page: int, pages: int) -> Optional[int]:
    """The page on the back of *page*'s leaf: images run recto, verso, recto... None for a single page."""
    if page < 1:
        return None
    back = page + 1 if page % 2 else page - 1
    return back if 1 <= back <= (pages or back) else None


def line_of(side: str, index: int, count: int) -> int:
    """Where on the leaf the *index*-th box of *side* stands, the first of the page's *count* lines being 0."""
    return index - BEYOND if side == "top" else count + index if side == "bottom" else index


def height(side: str, index: int, count: int, on_it: Iterable[str]) -> dict:
    """How far from the page's first and last line the *index*-th box of *side* stands, where the edges on the
    fragment (*on_it*) say. What stood above the first line ends the page before."""
    if side == "top":
        return {"from_end": BEYOND - 1 - index} if "first" in on_it else {}
    if side == "bottom":
        return {"from_top": index} if "last" in on_it else {}
    return {**({"from_top": index} if "first" in on_it else {}),
            **({"from_end": max(0, count - 1 - index)} if "last" in on_it else {})}


def none_with_signs(signs: str) -> tuple[str, str]:
    """(what is said when no page has the words as the *signs* typed ask, the button that searches without them)."""
    if signs == "|":
        return (tr("No page has the words exactly where the | puts them. Without it, words that stand near that place "
                   "are found too."), tr("Search without the |"))
    if "|" not in signs:
        return (tr("No page has the words with the brackets as typed. Without the brackets, words that stand near that "
                   "place are found too."), tr("Search without the brackets"))
    return (tr("No page has the words exactly as typed. Without the | and the brackets, words that stand near that "
               "place are found too."), tr("Search without the signs"))


class FillForm(QWidget):
    """The form. ``show_page`` tells it which page is on show, and in which version; ``ask()`` gives what is searched.
    ``read(page, done)`` fetches the text of the fragment's other page and calls ``done(text, whose it is)``."""

    changed = pyqtSignal()
    entered = pyqtSignal()
    #: The other side's lines have come, after ``ask()`` had to wait for them.
    ready = pyqtSignal()

    def __init__(self, read: Callable[[int, Callable[..., None]], None], *, before: tuple = (),
                 after: tuple = ()) -> None:
        """*before*, *after*: what else stands in the form's last line, before the options and at its end."""
        super().__init__()
        self._read = read
        self.sides = ["left"]
        self._chosen = False            # the reader said which; until then the transcription does
        self.page, self.pages, self.text, self.whose = 1, 0, "", ""
        self._shown = False             # a page of the fragment is on show: its other side can be read
        self._other_text: Optional[str] = None
        self._others = ""               # whose text that is
        self._turn = 0                  # which page's other side is awaited: a late answer is not another page's
        self._wanted = False            # ask() waits for the other side's lines
        #: what was typed, by (page, side): turning the page or taking a side off loses nothing
        self._words: dict[tuple[int, str], dict[int, str]] = {}
        #: by page: the lines the words at its sides were typed beside, and those words by side. Every version's
        #: places are counted from these, so that going back to a version puts the words back.
        self._typed: dict[int, tuple[list[str], dict[str, dict[int, str]]]] = {}
        #: the edges of the page the reader sees on the fragment, by page
        self._edges: dict[int, set] = {}
        self._titles: list = []
        self.boxes: dict[tuple[int, str, int], WordsBox] = {}
        self.edge_ticks: dict[str, QCheckBox] = {}
        self.buttons = {side: toggle(tr(name)) for side, name in SIDES}
        for side, button in self.buttons.items():
            button.clicked.connect(lambda _checked=False, s=side: self.toggle_side(s))
        self.options = {key: tick(tr(name), self.changed.emit, tip=tr(tip).format(n=GAP)) for key, name, tip in OPTIONS}
        self.other_tick = tick(tr("The other side of the leaf too"), self._other_chosen)
        self._body = QWidget()
        column = QVBoxLayout(self._body)
        column.setContentsMargins(0, 0, 4, 0)
        column.setSpacing(8)
        self._scroll = QScrollArea()
        self._scroll.setWidgetResizable(True)
        self._scroll.setFrameShape(QFrame.Shape.NoFrame)
        self._scroll.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        self._scroll.setWidget(self._body)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(8)
        layout.addWidget(line(Group(strong(tr("Where is it torn?"))), Group(*self.buttons.values(), gap=4)))
        layout.addWidget(self._scroll, 1)
        self.limits = Muted()
        self.limits.hide()
        layout.addWidget(self.limits)
        layout.addWidget(Muted(tr("Two words in each of three or four lines work best. They need not be beside exactly "
                                  "the right line: the transcription may count the lines differently.")))
        self.foot = line(*(Group(widget) for widget in before), Group(*self.options.values(), self.other_tick, gap=14),
                         after=tuple(Group(widget, watch=(widget,)) for widget in after))
        layout.addWidget(self.foot)
        self._mark_sides()
        self._draw()

    # -- what the page tells the form --------------------------------------------------------

    def show_page(self, page: int, pages: int, text: str, whose: str = MIDRASH_V08_NAME) -> None:
        """The fragment's page on show: its lines, in the version named *whose*."""
        if self._shown and (page, text or "", whose) == (self.page, self.text, self.whose):
            if pages != self.pages:         # the images told of more: the reader may be typing by now
                self.pages = pages
                self._draw() if self._both() else self._show_back()
                self.changed.emit()
            return
        writing = self._writing()
        if writing and writing[0] == page == self.page and writing[1] in ("left", "right"):
            there = places_of_lines(own_lines(self.text), own_lines(text), writing[1])
            writing = (*writing[:2], there[writing[2]]) if writing[2] < len(there) else writing
        self.page, self.pages, self.text, self.whose, self._shown = page, pages, text or "", whose, True
        self._forget_other()
        self._place_words(page, self.text)
        if not self._chosen and self.text and not self._typed_here():
            self.sides = torn_sides(self.text)
            self._mark_sides()
        self._draw(writing)
        self.changed.emit()

    def _writing(self) -> Optional[tuple[int, str, int]]:
        """The box the reader is in."""
        return next((key for key, box in self.boxes.items() if box.hasFocus()), None)

    def _place_words(self, page: int, text: str) -> None:
        """What was typed at the sides of *page*, beside the lines of *text* that have the words it stood beside."""
        lines, typed = self._typed.get(page, ([], {}))
        new = own_lines(text)
        last = (len(new) or BLANK_LINES) - 1
        for side, words in typed.items():
            there, out = places_of_lines(lines, new, side) if lines != new else [], {}
            for i, said in sorted(words.items()):
                at = there[i] if i < len(there) else i
                while said.strip() and at in out:       # two lines are one here: the next box
                    at += 1
                if said.strip():
                    at = min(at, last)                  # and after the last, the last
                    out[at] = f"{out[at]} {said}" if at in out else said
            self._words[(page, side)] = out

    def new_fragment(self) -> None:
        """The words go with the fragment they were typed for."""
        self._words.clear()
        self._typed.clear()
        self._edges.clear()
        self.page, self.pages, self.text, self.whose, self._shown = 1, 0, "", "", False
        self.sides, self._chosen = ["left"], False
        self._forget_other()
        self._mark_sides()
        self._draw()
        self.changed.emit()

    def clear(self) -> None:
        """No words and no option; the sides read off the transcription again."""
        for box in (*self.options.values(), self.other_tick):
            box.setChecked(False)
        self._words.clear()
        self._typed.clear()
        self._edges.clear()
        self._chosen = False
        self.sides = torn_sides(self.text)
        self._mark_sides()
        self._draw()
        self.changed.emit()

    def _forget_other(self) -> None:
        self._other_text = None
        self._turn += 1
        self._wanted = False

    # -- what the form says ------------------------------------------------------------------

    def _both(self) -> bool:
        return self.other_tick.isChecked()

    def on_it(self) -> list[str]:
        """The edges of the page that are on the fragment, as the reader marked them."""
        return [edge for edge in EDGES if edge in self._edges.get(self.page, ())]

    def words(self, back: bool = False) -> dict[str, dict[int, str]]:
        """{side: {the box's place: what was typed}} for the sides chosen, on this page or the leaf's other."""
        page = other_page(self.page, self.pages) if back else self.page
        out: dict[str, dict[int, str]] = {}
        for side in self.sides if page is not None else ():
            side = OTHER_SIDE[side] if back else side
            typed = {i: t.strip() for i, t in sorted(self._words.get((page, side), {}).items()) if t.strip()}
            if typed:
                out[side] = typed
        return out

    def _typed_here(self) -> bool:
        return any(t.strip() for (page, _side), typed in self._words.items() if page == self.page for t in typed.values())

    def is_empty(self) -> bool:
        return not self.words() and not (self._both() and self.words(back=True))

    def places(self) -> list[dict]:
        """The words at the tear, as shared/torn_lines.py takes them."""
        out: list[dict] = []
        for back in (False, True) if self._both() else (False,):
            own = len(page_lines(self._other_text if back else self.text))
            on_it = [e for e in self.on_it() if own or e == "first"]    # with no lines to count, the last is not known
            count = own or BLANK_LINES
            for side, typed in self.words(back).items():
                out += [{"side": _SEARCHED[side], "line": line_of(side, i, count), "words": words, "back": back,
                         **height(side, i, count, on_it)} for i, words in typed.items()]
        return out

    def ask(self) -> Optional[Ask]:
        """The search, None with nothing typed -- or while the other side's lines, which the places on it are
        counted from, are being read: then ``ready`` says when to ask again (``waiting``)."""
        self._wanted = False
        if self.is_empty():
            return None
        if self._both() and self._other_text is None and self.words(back=True):
            self._wanted = True
            self._fetch_other()
            return None
        return Ask(way="fill", sentence=self.sentence(), places=tuple(self.places()), fill=self.asked())

    def waiting(self) -> bool:
        return self._wanted

    def asked(self) -> dict:
        """The options as shared/torn_lines.py takes them."""
        return {key: (GAP if box.isChecked() else 0) if key == "gap" else box.isChecked()
                for key, box in self.options.items()}

    def sentence(self) -> str:
        return fill_sentence(self.places(), self.on_it())

    @staticmethod
    def missing() -> str:
        """What to say when there is nothing to search."""
        return tr("Write a word or two that stood at the tear")

    def none_found(self) -> tuple[str, list[tuple[str, Callable[[], None]]]]:
        """What is said when no page has the words, and the ways to ask for less: (a button's text, what it
        takes out of the form)."""
        typed = "".join(str(place["words"]) for place in self.places())
        signs = "".join(sign for sign in "|[]" if sign in typed)
        text = tr("No page has two of these places near each other. Try other words, or more lines.")
        ways: list = []
        if signs:
            text, label = none_with_signs(signs)
            ways.append((label, self.drop_signs))
        if any("from_top" in place or "from_end" in place for place in self.places()):
            text = tr("No page has the words exactly as typed at this height." if signs else
                      "No page has the words at this height. They may stand elsewhere on a page.")
            ways.append((tr("Search the whole page"), self.drop_edges))
        return text, ways

    def drop_edges(self) -> None:
        self._edges.clear()
        self._draw()
        self.changed.emit()

    def drop_signs(self) -> None:
        """The ``|`` and the brackets out of every box: the same words, near their place."""
        for typed in (*self._words.values(), *(words for _l, sides in self._typed.values() for words in sides.values())):
            typed.update({i: " ".join(re.sub(r"[|\[\]]", lambda m: " " if m.group() == "|" else "", t).split())
                          for i, t in typed.items()})
        self._draw()
        self.changed.emit()

    # -- kept --------------------------------------------------------------------------------

    def to_state(self) -> dict:
        return {"sides": list(self.sides) if self._chosen or not self.is_empty() else [], "both": self._both(),
                "options": [key for key, box in self.options.items() if box.isChecked()], "pages": self._kept_pages()}

    def _kept_pages(self) -> dict:
        """What was typed on every page of the fragment, at the sides that were taken off too, with the lines it
        was typed beside."""
        out = {}
        for page in sorted({page for page, _side in self._words} | set(self._edges)):
            lines, typed = self._typed.get(page, ([], {}))
            words = {side: {str(i): t for i, t in sorted(typed.get(side, self._words.get((page, side), {})).items()) if t.strip()}
                     for side, _name in SIDES}
            words = {side: some for side, some in words.items() if some}
            edges = [edge for edge in EDGES if edge in self._edges.get(page, ())]
            if words or edges:
                out[str(page)] = {"beside": lines, "words": words, "edges": edges}
        return out

    def from_state(self, state: Any) -> None:
        """The form of a kept state; what cannot be read is left out."""
        if not isinstance(state, dict):
            return
        options = state.get("options") if isinstance(state.get("options"), list) else []
        for key, box in self.options.items():
            box.setChecked(key in options)
        self.other_tick.setChecked(bool(state.get("both")))
        kept = [side for side, _name in SIDES if side in (state.get("sides") or [])]
        if kept:
            self.sides, self._chosen = kept, True
        pages = state.get("pages") if isinstance(state.get("pages"), dict) else {}
        for on, one in pages.items():
            if not str(on).isdigit() or not isinstance(one, dict):
                continue
            page, words, lines = int(on), one.get("words"), one.get("beside")
            self._edges[page] = {edge for edge in EDGES if edge in (one.get("edges") or [])}
            for side, typed in (words.items() if isinstance(words, dict) else ()):
                if side in _SEARCHED and isinstance(typed, dict):
                    self._words[(page, side)] = {int(i): str(t)[:200] for i, t in typed.items() if str(i).isdigit()}
            self._note(page, [str(line) for line in lines] if isinstance(lines, list) else [])
        self._mark_sides()
        self._draw()
        self.changed.emit()

    # -- drawing -------------------------------------------------------------------------------

    def toggle_side(self, side: str) -> None:
        on = side not in self.sides
        if on or len(self.sides) > 1:           # it is torn somewhere
            self.sides = [s for s, _name in SIDES if (s in self.sides or s == side) and (on or s != side)]
            self._chosen = True
            self._draw()
            if on and side in ("top", "bottom"):
                bar = self._scroll.verticalScrollBar()
                self._body.layout().activate()
                bar.setValue(bar.minimum() if side == "top" else bar.maximum())
            self.changed.emit()
        self._mark_sides()

    def _mark_sides(self) -> None:
        for side, button in self.buttons.items():
            button.setChecked(side in self.sides)

    def _other_chosen(self) -> None:
        self._draw()
        self.changed.emit()

    def _fetch_other(self) -> None:
        back, turn = other_page(self.page, self.pages), self._turn
        if back is None:
            return

        def done(text: str, whose: str = MIDRASH_V08_NAME) -> None:
            if turn == self._turn and self._other_text is None:
                self._other_text, self._others = text or "", whose
                self._place_words(back, self._other_text)
                self._draw()
                if self._wanted:
                    self._wanted = False
                    self.ready.emit()
        self._read(back, done)

    def _show_back(self) -> Optional[int]:
        """The other side of the leaf, offered where there is one."""
        back = other_page(self.page, self.pages)
        self.other_tick.setEnabled(back is not None or not self._shown)
        return back

    def _say_limits(self) -> None:
        """What is typed beyond what the search reads, said under the boxes."""
        said = limits_note(self.places(), tr)
        self.limits.setText(said)
        self.limits.setVisible(bool(said))

    def _draw(self, focused: Optional[tuple[int, str, int]] = None) -> None:
        self._say_limits()
        focused = focused or self._writing()
        at = self._scroll.verticalScrollBar().value()
        self._titles, self.boxes, self.edge_ticks = [], {}, {}
        column = self._body.layout()
        drop_all(column)
        column.addWidget(self._block(self.page, self.sides, self.text, self.whose))
        back = self._show_back()
        if self._both() and back is not None and self._shown:
            column.addWidget(strong(tr("The other side of the leaf, page {n}").format(n=back)))
            if self._other_text is None:
                column.addWidget(quiet(tr("Loading...")))
                self._fetch_other()
            else:
                column.addWidget(self._block(back, [OTHER_SIDE[side] for side in self.sides], self._other_text, self._others))
        column.addStretch()
        self._show_titles()
        if focused in self.boxes:
            self.boxes[focused].setFocus()
        self._scroll.verticalScrollBar().setValue(at)

    def _block(self, page: int, sides: list[str], text: str, whose: str) -> QWidget:
        """One page's lines in the version named *whose*, with a box wherever the leaf breaks off. With no
        transcription the boxes take the whole width: there is nothing to stand beside them."""
        own = page_lines(text)
        bare = not own and not {"top", "bottom"} & set(sides)
        lines = own or [(0, "")] * BLANK_LINES
        block = Card()
        block.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
        grid = QGridLayout(block)
        grid.setContentsMargins(12, 8, 12, 8)
        grid.setVerticalSpacing(3)
        grid.setHorizontalSpacing(12)
        columns = [side for side in ("right", "own", "left") if (side == "own" and not bare) or side in sides]
        for at, name in enumerate(columns, start=1):
            grid.setColumnStretch(at, 3 if name == "own" else 2)
        own_at, across, at = 1 if bare else columns.index("own") + 1, len(columns), 0
        if not own:
            grid.addWidget(wrapping(tr("This page has no transcription here: write what you expect on the missing "
                                       "piece, line by line.")), at, 0, 1, across + 1)
            at += 1
        if "top" in sides:
            at = self._beyond(grid, at, page, "top", own_at)
        first = self._edge("first") if page == self.page else None
        if own:
            # A version's name is its own direction, whatever the window's.
            said = f"{tr('On this fragment')} \u00b7 \u2068{whose}\u2069"
            for n, name in enumerate(columns, start=1):
                if name == "own":
                    grid.addWidget(line(Group(quiet(said)), *([Group(first)] if first else [])), at, n)
                else:
                    grid.addWidget(quiet(tr("What stood there?")), at, n)
            at += 1
        elif first is not None:
            grid.addWidget(first, at, own_at)
            at += 1
        if bare and across > 1:
            for n, name in enumerate(columns, start=1):
                grid.addWidget(quiet(tr(dict(SIDES)[name])), at, n)
            at += 1
        for i, (number, words) in enumerate(lines):
            if number:
                grid.addWidget(quiet(str(number)), at, 0)
            for n, name in enumerate(columns, start=1):
                if name == "own":
                    said = wrapping(words)
                    said.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
                    theme.follow_text_size(said, WORDS_OFFSET)
                    grid.addWidget(said, at, n)
                else:
                    grid.addWidget(self._box(page, name, i), at, n)
            at += 1
        if page == self.page and own:           # without the lines nobody knows which is the last
            grid.addWidget(self._edge("last"), at, own_at)
            at += 1
        if "bottom" in sides:
            self._beyond(grid, at, page, "bottom", own_at)
        return block

    def _edge(self, edge: str) -> QCheckBox:
        """Whether the fragment's first (last) line is its page's."""
        def chosen() -> None:
            kept = self._edges.setdefault(self.page, set())
            (kept.add if box.isChecked() else kept.discard)(edge)
            self._show_titles()
            self.changed.emit()
        box = tick(tr(EDGES[edge]), chosen, on=edge in self.on_it(),
                   tip=tr("The words are then looked for at the same height on the page, give or take a few lines."))
        self.edge_ticks[edge] = box
        return box

    def _beyond(self, grid: QGridLayout, at: int, page: int, side: str, own_at: int) -> int:
        """The empty lines above the fragment's own, or below them."""
        title = quiet()
        self._titles.append((side, title))
        grid.addWidget(title, at, own_at)
        for i in range(BEYOND):
            grid.addWidget(self._box(page, side, i), at + 1 + i, own_at)
        return at + 1 + BEYOND

    def _show_titles(self) -> None:
        """What the lines above and below are, by the edges marked."""
        on_it = self.on_it()
        for side, title in self._titles:
            if side == "top":
                title.setText(tr("At the end of the page before" if "first" in on_it
                                 else "Above it, or at the end of the page before"))
            else:
                title.setText(tr("At the start of the page after" if "last" in on_it
                                 else "Below it, or at the start of the page after"))

    def _note(self, page: int, lines: list[str]) -> None:
        """The words at the sides of *page* stand beside *lines* as they are now."""
        self._typed[page] = (lines, {side: dict(self._words.get((page, side), {})) for side in ("left", "right")})

    def _box(self, page: int, side: str, index: int) -> WordsBox:
        words = self._words.setdefault((page, side), {})
        box = WordsBox(words.get(index, ""), name=tr("What stood there?"), dotted=True, longest=200)

        def typed(text: str) -> None:
            words[index] = text
            if side in ("left", "right"):
                self._note(page, own_lines(self.text if page == self.page else self._other_text))
            self._say_limits()
            self.changed.emit()
        box.textChanged.connect(typed)
        box.entered.connect(self.entered)
        self.boxes[(page, side, index)] = box
        return box


__all__ = ["BEYOND", "BLANK_LINES", "EDGES", "FillForm", "GAP", "OPTIONS", "OTHER_SIDE", "SIDES", "height", "line_of",
           "none_with_signs", "other_page", "page_lines", "places_of_lines", "torn_sides"]
