# -*- coding: utf-8 -*-
"""How the other piece is looked for in the Joins Lab: three wide buttons (by what it looks like, by the words
that stood at the tear, by a search of the texts), under them the form of the one chosen, and after a search
one line in the form's place that says what was searched, with "Change the search" and "Clear search".

The words and the order are the website's (web/pages/joins_ways.py). ``FindPanel`` runs nothing: it says what
to run (``find``) and is told how it goes (``show_running``, ``show_done``).

Tests: tests/test_desktop_joins_find.py.
"""
from __future__ import annotations

from typing import Any, Callable, Optional

from PyQt6.QtCore import QEvent, QRect, QRectF, QSize, Qt, pyqtSignal
from PyQt6.QtGui import QColor, QFont, QFontMetrics, QPainter, QPen
from PyQt6.QtWidgets import QAbstractButton, QHBoxLayout, QProgressBar, QPushButton, QSizePolicy, QVBoxLayout, QWidget

from desktop import theme
from desktop.browse_bars import Panel
from desktop.joins_fill_form import FillForm
from desktop.joins_parts import flat_button, main_button, quiet, row, tick, tones, wrapping
from desktop.joins_search_form import SearchForm
from desktop.widgets import icons
from genizah_core import tr

LOOK, FILL, TEXT = WAYS = ("look", "fill", "text")
#: The most pages a search's progress bar counts by.
_BAR = 1000


def alike_line(count: Optional[int], ready: bool = True) -> str:
    """What the first button says of the suggestions. *count*: None while it is not known."""
    if not ready:
        return tr("Not available now")
    if count is None:
        return tr("Suggestions")
    if not count:
        return tr("No suggestions for this fragment")
    return tr("1 suggestion") if count == 1 else tr("{n} suggestions").format(n=f"{count:,}")


class WayButton(QAbstractButton):
    """A way to look for the other piece: its name, and under it what it takes. Too narrow for the line under
    the name, the name stands alone; too narrow for the name, its short one."""

    _PAD, _ICON = 12, 22

    def __init__(self, icon: str, name: str, said: str = "", short: str = "") -> None:
        super().__init__()
        self._icon, self._said, self._short = icon, said, short or name
        self.setText(name)
        self.setCheckable(True)
        self.setAccessibleName(name)
        self.setAccessibleDescription(said)
        self.setSizePolicy(QSizePolicy.Policy.Expanding, QSizePolicy.Policy.Fixed)
        self.setCursor(Qt.CursorShape.PointingHandCursor)
        self.setFocusPolicy(Qt.FocusPolicy.StrongFocus)
        self.setAttribute(Qt.WidgetAttribute.WA_Hover)

    def say(self, text: str) -> None:
        self._said = text
        self.setAccessibleDescription(text)
        self.update()

    def said(self) -> str:
        return self._said

    def _bold(self) -> QFont:
        font = QFont(self.font())
        font.setBold(True)
        return font

    def sizeHint(self) -> QSize:  # noqa: N802 - Qt API
        return QSize(150, 2 * self.fontMetrics().height() + 14)

    def minimumSizeHint(self) -> QSize:  # noqa: N802 - Qt API
        least = QFontMetrics(self._bold()).horizontalAdvance(self._short)
        return QSize(least + self._ICON + 2 * self._PAD + 10, self.sizeHint().height())

    def paintEvent(self, _event) -> None:  # noqa: N802 - Qt API
        shades, on, usable = tones(self), self.isChecked(), self.isEnabled()
        painter = QPainter(self)
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)
        pointed = usable and (self.underMouse() or self.hasFocus())
        edge = shades.toggle_on_border if on or pointed else shades.disabled_border
        painter.setPen(QPen(QColor(edge), 2 if self.hasFocus() else 1.4 if on else 1))
        painter.setBrush(QColor(shades.toggle_on_bg) if on else self.palette().base())
        painter.drawRoundedRect(QRectF(self.rect()).adjusted(1, 1, -1, -1), 6, 6)
        ink = shades.toggle_on_text if on else shades.quiet_text if usable else shades.muted_text
        rtl, high = self.isRightToLeft(), self.height()
        at = self.width() - self._PAD - self._ICON if rtl else self._PAD
        icons.icon(self._icon, colour=shades.toggle_on_text if on else shades.primary_border if usable else shades.muted_text
                   ).paint(painter, QRect(at, (high - self._ICON) // 2, self._ICON, self._ICON))
        room = self.width() - self._ICON - 2 * self._PAD - 10
        left = self._PAD if rtl else self._PAD + self._ICON + 10
        painter.setLayoutDirection(self.layoutDirection())
        side = Qt.AlignmentFlag.AlignAbsolute | (Qt.AlignmentFlag.AlignRight if rtl else Qt.AlignmentFlag.AlignLeft)
        middle = int(side | Qt.AlignmentFlag.AlignVCenter)
        bold, plain = self._bold(), self.font()
        two = bool(self._said) and self.fontMetrics().horizontalAdvance(self._said) <= room
        name = self.text() if QFontMetrics(bold).horizontalAdvance(self.text()) <= room else self._short
        half = (high - 10) // 2
        painter.setFont(bold)
        painter.setPen(QColor(ink))
        painter.drawText(QRect(left, 5, room, half if two else high - 10), middle, name)
        if two:
            painter.setFont(plain)
            painter.setPen(QColor(shades.toggle_on_text if on else shades.muted_text))
            painter.drawText(QRect(left, 5 + half, room, half), middle, self._said)
        painter.end()

    def changeEvent(self, event) -> None:  # noqa: N802 - Qt API
        super().changeEvent(event)
        if event.type() in (QEvent.Type.FontChange, QEvent.Type.EnabledChange):
            self.updateGeometry()


class FindPanel(QWidget):
    """The ways, their forms and the line that says what was searched. *read(page, done)*: the text of the
    fragment's other page (``FillForm``)."""

    #: What to search (desktop/joins_sentence.py::Ask).
    find = pyqtSignal(object)
    stop = pyqtSignal()
    #: The way changed, or a form opened or was put away: the results' place follows (``form_open``).
    turned = pyqtSignal()
    #: What was typed and found one way is cleared: which way.
    cleared = pyqtSignal(str)
    #: Of a search's results, only the fragment's look-alikes, or all.
    alike_only_changed = pyqtSignal(bool)

    def __init__(self, read: Callable[[int, Callable[[str], None]], None]) -> None:
        super().__init__()
        self.way = FILL
        self._chosen = False                # the reader said which
        self._alike: Optional[int] = None
        self._folded: dict[str, bool] = {FILL: False, TEXT: False}
        self._sentences = {FILL: "", TEXT: ""}
        self._running: Optional[str] = None
        self._found: dict[str, int] = {}    # how many results a way has
        self.ways = {
            LOOK: WayButton("visibility", tr("Visual similarity"), alike_line(None)),
            FILL: WayButton("edit_note", tr("Fill in the missing words"), tr("What stood at the tear?"), tr("Missing words")),
            TEXT: WayButton("search", tr("Search the texts"), tr("A word or a phrase, or line by line"), tr("Text search"))}
        for way, button in self.ways.items():
            button.clicked.connect(lambda _checked=False, w=way: self.choose(w))

        self.fill_find = main_button(tr("Find"), "search", self.press_find)
        self.fill_clear = flat_button(tr("Clear search"), "close", self.clear_search)
        self.fill_back = flat_button("", clicked=self.fold)
        self.fill_form = FillForm(read, before=(self.fill_find, self.fill_clear), after=(self.fill_back,))
        self.fill_form.changed.connect(self._changed)
        self.fill_form.entered.connect(self.press_find)
        self.fill_form.ready.connect(self.press_find)

        self.search_form = SearchForm()
        self.search_form.changed.connect(self._changed)
        self.search_form.entered.connect(self.press_find)
        self.text_find = main_button(tr("Find"), "search", self.press_find)
        self.text_clear = flat_button(tr("Clear search"), "close", self.clear_search)
        self.text_back = flat_button("", clicked=self.fold)
        self.says = wrapping(rich=True)
        self.text_page = QWidget()
        text = QVBoxLayout(self.text_page)
        text.setContentsMargins(0, 0, 0, 0)
        text.setSpacing(12)
        text.addWidget(self.search_form)
        text.addWidget(row(self.text_find, self.text_clear, (self.says, 1), self.text_back, gap=12))
        text.addStretch()
        #: Why nothing was run.
        self.message = wrapping()
        theme.follow_text_size(self.message, 0.75)
        self.message.hide()
        #: Of either form, for a fragment that has look-alikes; the results have the same one (joins_results.py).
        self.alike_only = tick(tr("Only visual similarity suggestions"), tip=tr(
            "Show only visual look-alikes; with a search term, only look-alikes that also match"))
        self.alike_only.toggled.connect(self.alike_only_changed)

        # In the form's place after a search.
        self.strip = Panel(card=True)
        self.said = wrapping(rich=True)
        self.edit = flat_button(tr("Change the search"), "edit", self.unfold)
        self.clear_button = flat_button(tr("Clear search"), "close", self.clear_search)
        self.progress = QProgressBar()
        self.progress.setTextVisible(False)
        self.progress.setFixedHeight(4)
        self.pages = quiet()
        self.stop_button = QPushButton(tr("Stop"))
        theme.set_role(self.stop_button, theme.DANGER_ROLE)
        self.stop_button.clicked.connect(lambda _checked=False: self.stop.emit())
        self.strip.layout().addWidget(row((self.said, 1), self.pages, self.stop_button, self.edit, self.clear_button, gap=6))
        self.strip.layout().addWidget(self.progress)
        self.strip.setSizePolicy(QSizePolicy.Policy.Preferred, QSizePolicy.Policy.Maximum)

        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.setSpacing(8)
        across = QHBoxLayout()
        across.setSpacing(6)
        for button in self.ways.values():
            across.addWidget(button, 1)
        layout.addLayout(across)
        layout.addWidget(self.message)
        layout.addWidget(self.alike_only)
        layout.addWidget(self.fill_form, 1)
        layout.addWidget(self.text_page, 1)
        layout.addWidget(self.strip)
        self._changed()
        self._show()

    # -- which way ------------------------------------------------------------------------------

    def choose(self, way: str) -> None:
        """The reader takes a way: it stays until another fragment opens."""
        self._chosen = True
        self.take(way)

    def take(self, way: str) -> None:
        if way == LOOK and not self._alike:
            way = FILL
        self.way = way
        self.message.hide()
        self._show()
        self.turned.emit()

    def new_fragment(self) -> None:
        """Another fragment: the way is open again, and what was typed for the last one's tear is gone."""
        self._chosen = False
        self._alike = None
        self._found.clear()
        self.fill_form.new_fragment()
        self._folded = {FILL: False, TEXT: False}
        self.show_done()

    def set_alike(self, count: Optional[int], ready: bool = True) -> None:
        """How many fragments look like this one: with some, that way opens by itself."""
        self._alike = count if ready else 0
        self.ways[LOOK].say(alike_line(count, ready))
        self.ways[LOOK].setEnabled(bool(self._alike))
        if not self._chosen:
            self.take(LOOK if self._alike else FILL)
        elif self.way == LOOK and not self._alike:
            self.take(FILL)
        else:
            self._show()

    def form_open(self) -> bool:
        """A form is on show, and no results."""
        return self.way != LOOK and not self._folded[self.way]

    # -- what is searched -------------------------------------------------------------------------

    def _form(self) -> Any:
        return self.fill_form if self.way == FILL else self.search_form

    def press_find(self) -> None:
        if self.way == LOOK:
            return
        ask = self._form().ask()
        if ask is None:
            if self.way == FILL and self.fill_form.waiting():
                return                          # its other side is being read: ready calls again
            self.message.setText(self._form().missing())
            self.message.show()
            return
        self.message.hide()
        self._sentences[self.way] = self._form().sentence()
        self.find.emit(ask)

    def _changed(self) -> None:
        self.message.hide()
        self.says.setText(self.search_form.sentence())

    def fold(self) -> None:
        """The results in the form's place, and one line that says what was searched."""
        if self.way != LOOK:
            self._folded[self.way] = True
            self._show()
            self.turned.emit()

    def unfold(self) -> None:
        if self.way != LOOK:
            self._folded[self.way] = False
            self._show()
            self.turned.emit()

    def clear_search(self) -> None:
        """What was typed this way, and what it found. The fragment stays, and the reader's marks."""
        way = self.way
        if way == LOOK:
            return
        self._form().clear()
        self._found.pop(way, None)
        self._folded[way] = False
        self._sentences[way] = ""
        self.cleared.emit(way)
        self._show()
        self.turned.emit()

    # -- how it goes ------------------------------------------------------------------------------

    def show_running(self, way: str) -> None:
        self._running = way
        self._folded[way] = True
        self.progress.setRange(0, 0)
        self.pages.setText(tr("Searching..."))
        self.stop_button.setEnabled(True)
        self._show()
        self.turned.emit()

    def show_progress(self, now: int, total: int) -> None:
        if self._running is None or total <= 0:
            return
        self.progress.setRange(0, _BAR)
        self.progress.setValue(min(_BAR, now * _BAR // total))
        said = tr("{now} of {all} pages read").format(now=f"{now:,}", all=f"{total:,}")
        self.pages.setMinimumWidth(self.pages.fontMetrics().horizontalAdvance(said) + 4)
        self.pages.setText(said)

    def show_stopping(self) -> None:
        self.stop_button.setEnabled(False)
        self.pages.setText(tr("Stopping…"))

    def show_done(self, way: Optional[str] = None, found: Optional[int] = None) -> None:
        """No search runs now. *found*: how many results *way* has."""
        self._running = None
        if way is not None and found is not None:
            self._found[way] = found
        self._show()

    def running(self) -> bool:
        return self._running is not None

    def sentence_of(self, way: str) -> str:
        """What the way's last search looked for, as the strip says it (rich text)."""
        return self._sentences.get(way, "")

    def keep_sentence(self, way: str, sentence: str) -> None:
        self._sentences[way] = sentence

    def _show(self) -> None:
        for way, button in self.ways.items():
            button.setChecked(way == self.way)
        opened, strip = self.form_open(), self.way != LOOK and self._folded.get(self.way, False)
        self.fill_form.setVisible(opened and self.way == FILL)
        self.text_page.setVisible(opened and self.way == TEXT)
        self.alike_only.setText(f"{tr('Only visual similarity suggestions')} ({self._alike or 0})")
        self.alike_only.setVisible(opened and bool(self._alike))
        self.strip.setVisible(strip)
        if strip:
            self.said.setText(self._sentences[self.way])
            mine = self._running == self.way
            for widget in (self.progress, self.pages, self.stop_button):
                widget.setVisible(mine)
            self.edit.setVisible(not mine)
            self.clear_button.setVisible(not mine)
        for way, button in ((FILL, self.fill_back), (TEXT, self.text_back)):
            found = self._found.get(way)
            button.setVisible(found is not None)
            button.setText(tr("Back to results") + (f" ({found:,})" if found else ""))
        self.setSizePolicy(QSizePolicy.Policy.Preferred,
                           QSizePolicy.Policy.Preferred if opened else QSizePolicy.Policy.Maximum)

    # -- what is kept between openings of the program ---------------------------------------------

    def to_state(self) -> dict:
        return {"way": self.way if self._chosen else "", "fill": self.fill_form.to_state()}

    def from_state(self, state: Any) -> None:
        state = state if isinstance(state, dict) else {}
        self.fill_form.from_state(state.get("fill"))
        if state.get("way") in WAYS:
            self._chosen = True
            self.way = state["way"]
        self._show()


__all__ = ["FILL", "FindPanel", "LOOK", "TEXT", "WAYS", "WayButton", "alike_line"]
