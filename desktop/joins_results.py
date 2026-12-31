# -*- coding: utf-8 -*-
"""The Joins Lab's results: under the line of filters and the bar with their number, a list with the matching
lines of each, the pictures alone, or a table; and the strip of what can be done with the ticked ones.

Each result says what the website's does (web/components/candidate_cards.py): the page's picture with arrows
to the pages beside it, the shelfmark, the library, the domain and the size, how many of the missing words'
places it fits, the lines with the words found, Compare, the reader's own mark, and what else can be done with
it. ``ResultsView`` draws; what is shown, chosen, marked and filtered is its pane's (``JoinCandidatePane``).

Tests: tests/test_desktop_joins_results.py.
"""
from __future__ import annotations

from dataclasses import replace
from typing import Any, Callable, Optional

from PyQt6.QtCore import Qt, QTimer
from PyQt6.QtGui import QIcon
from PyQt6.QtWidgets import (
    QCheckBox, QComboBox, QGridLayout, QHBoxLayout, QLabel, QMenu, QPushButton, QScrollArea, QStackedWidget,
    QStyledItemDelegate, QStyleOptionViewItem, QTableWidget, QTableWidgetItem, QVBoxLayout, QWidget,
)

from desktop import theme
from desktop.browse_bars import Group, Panel, line
from desktop.joins_filters import FacetDrop
from desktop.joins_marks import lines_html, result_lines
from desktop.joins_measures import MeasuresNote, Signs, folded
from desktop.joins_parts import (
    Card, MarkButtons, Picture, ValueDrop, column, drop_all, flat_button, in_one_line, lay_out_now,
    light_or_dark_turned, ltr, main_button, quiet, said_size, strong, tick, toggle, tones, wrapping,
)
from desktop.joins_workers import volume_of
from desktop.widgets import icons
from desktop.widgets.flow_layout import FlowLayout
from desktop.widgets.icons import IconLabel
from genizah_core import CURRENT_LANG, tr
from shared.joins_lab import domain_label
from shared.lab_measures import HIDE, HIDE_WHOLE, PAGE_NOTE, SPACING_NOTE, page_cell, spacing_cell
from shared.line_spacing import DIFFERENT_SPACING, SpacingMatch

#: How many results a page of the list has; the table has them all.
PER_PAGE = 20
#: How many of them are drawn at once, as many as a window shows, and then at a time.
FIRST, NEXT = 8, 4
#: How wide a button of a result is that has an icon and no name.
ICON_ALONE = 28
#: A button as wide as its name needs (Qt's own QWIDGETSIZE_MAX, which PyQt does not name).
WIDEST = (1 << 24) - 1
#: The sizes of the pictures: in the list, a square's side; alone, (the least width of a card, the height).
ROW_SIDES = {"s": 84, "m": 104, "l": 168, "xl": 260}
TILE_SIZES = {"s": (190, 120), "m": (250, 172), "l": (340, 270), "xl": (480, 420)}
SIZES = tuple(ROW_SIDES)
#: Under the lines of a result: points over the program's text.
LINES_OFFSET = 1.5
ROWS, PICTURES, TABLE = VIEWS = ("rows", "pictures", "table")
#: What can be done with a result: (key, name, icon, what the pointer over it says).
ACTIONS = (("browse", "Browse", "auto_stories", "Browse"),
           ("list", "List", "star_border", "Add to list"),
           ("puzzle", "Puzzle", "tool:puzzle", "Open both in the Fragment Puzzle"),
           ("join", "Add a join", "add_link", "Add a join"),
           ("work", "Work from it", "swap_horiz", "Work from it"))
#: The colour of a card's edge by its mark; Fits is the green of what is on.
MAYBE_EDGE = "#d97706"


def badge_of(c: Any) -> tuple:
    """(icon, what it says) of how a result was found, when not by its text alone; (None, "")."""
    from desktop.join_workbench import _candidate_shelf_badge
    _text, icon, tip = _candidate_shelf_badge(c)
    return icon, tip or ""


def edge_of(mark: Optional[str], shades: Any) -> str:
    """The colour of a marked result's edge."""
    return {"yes": shades.toggle_on_border, "maybe": MAYBE_EDGE, "no": shades.muted_text}.get(mark or "", "")


class CandidateCard(Card):
    """One result. ``ResultRow`` and ``ResultTile`` place its parts.

    pane: the results' pane. c: the result. global_idx: its place among those shown. meta: what is known of
    every result, by its key (``JoinCandidatePane._enrich``)."""

    NARROW = False

    def __init__(self, pane: Any, c: Any, global_idx: int, meta: dict, picture: Picture) -> None:
        super().__init__()
        self.pane, self.c, self.global_idx, self.sid = pane, c, global_idx, c.sys_id
        self._ckey = pane._candidate_key(c)
        self._card_page, self.volume = max(1, c.page or 1), volume_of(c.sys_id, c.uid)
        self._card_text_gen = 0
        self._read: Optional[str] = None        # the text read for the page on show, if any was
        self.meta = meta.get(c.key) or {}
        self.fit = pane.fit_of(c)
        self.signs = Signs(self, self.NARROW)   # its line spacing and written area beside the fragment's
        self.show_signs()

        self._sel_chk = QCheckBox()
        self._sel_chk.setToolTip(tr("Select this candidate"))
        self._sel_chk.setAccessibleName(f"{tr('Select this candidate')}: {c.shelfmark}")
        self._sel_chk.setChecked(self._ckey in pane._selected_keys)
        self._sel_chk.toggled.connect(lambda on: pane._set_selected(self._ckey, on))

        self.img = picture
        self.img.say(tr("loading…"))
        self.img.setCursor(Qt.CursorShape.PointingHandCursor)
        self.img.pressed.connect(self._compare)
        he = CURRENT_LANG == "he"
        self._folio_prev_btn = flat_button("", "chevron_right" if he else "chevron_left", self._card_folio_prev,
                                           tip=tr("Previous page"))
        self._folio_next_btn = flat_button("", "chevron_left" if he else "chevron_right", self._card_folio_next,
                                           tip=tr("Next page"))
        self._folio_lbl = quiet()
        self.pages = Group(self._folio_prev_btn, self._folio_lbl, self._folio_next_btn, gap=0)
        self._show_page_number()

        self.name = strong(ltr(c.shelfmark or c.sys_id), 1)
        self.name.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
        icon, why = badge_of(c)
        self.badge = IconLabel(icon, colour=theme.ICON_AMBER, tip=why) if icon else None
        self.compare_btn = main_button(tr("Compare"), "compare_arrows", self._compare)
        self.compare_btn.setToolTip(tr("Compare side by side with your fragment"))
        self.marks = MarkButtons(lambda value: pane.wb.mark(self.sid, value))
        self.actions = {key: flat_button(tr(name), icon, lambda k=key: self._act(k), tip=tr(tip), name=tr(name))
                        for key, name, icon, tip in ACTIONS}
        self.pick_btn: Optional[QPushButton] = None
        if pane.wb._pick_callback is not None:
            self.pick_btn = main_button(tr("Select as partner"), clicked=lambda: pane.pick(c))
        self.setContextMenuPolicy(Qt.ContextMenuPolicy.CustomContextMenu)
        self.customContextMenuRequested.connect(self._ctx_menu)
        self._restyle()

    def show_signs(self) -> None:
        """How its writing stands to the fragment's, as far as that is known now."""
        measures = self.pane.measures
        if measures is not None:
            self.signs.show_match(measures.of(self.sid), wait=bool(measures.own))

    def about(self) -> str:
        """"library · domain · size · material"."""
        from desktop.join_workbench import material_display
        return in_one_line(
            self.c.library_code or "",
            domain_label(self.meta.get("domain"), self.meta.get("domain_heb"), CURRENT_LANG == "he"),
            said_size(self.meta.get("width_cm"), self.meta.get("height_cm")), material_display(self.meta.get("material") or ""))

    # -- what is done with it --------------------------------------------------------------

    def _compare(self) -> None:
        self.pane.open_compare(self.global_idx)

    def _act(self, key: str) -> None:
        self.pane.act(key, self.c, self.actions.get(key), self._card_page)

    def _ctx_menu(self, at) -> None:
        self.context_menu().exec(self.mapToGlobal(at))

    def context_menu(self) -> QMenu:
        return result_menu(self, self.pane, self.c, self.global_idx)

    def mouseDoubleClickEvent(self, event) -> None:  # noqa: N802 - Qt API
        """A double press opens Compare, but on a box or a button."""
        child = self.childAt(event.position().toPoint())
        if isinstance(child, (QCheckBox, QPushButton)):
            super().mouseDoubleClickEvent(event)
            return
        self._compare()
        event.accept()

    def _restyle(self) -> None:
        """The reader's mark: the pressed button and the edge."""
        mark = self.pane.wb.triage.get(self.sid)
        self.marks.set_mark(mark)
        self.set_mark(edge_of(mark, tones(self)))

    def changeEvent(self, event) -> None:  # noqa: N802 - Qt API
        super().changeEvent(event)
        if light_or_dark_turned(self, event):
            self._restyle()
            self.show_lines(self._read)

    def show_ticked(self) -> None:
        self._sel_chk.blockSignals(True)
        self._sel_chk.setChecked(self._ckey in self.pane._selected_keys)
        self._sel_chk.blockSignals(False)

    # -- its pages ---------------------------------------------------------------------------

    def set_pixmap(self, pixmap: Any, down: bool = False) -> None:
        try:
            self.img.set_pixmap(pixmap, down)
        except RuntimeError:
            pass   # the card is gone: another page of results

    def _show_page_number(self) -> None:
        self._folio_lbl.setText(ltr(self._card_page))
        self._folio_lbl.setAccessibleName(f"{tr('Page')} {self._card_page}")
        self._folio_prev_btn.setEnabled(self._card_page > 1)

    def _card_folio_prev(self) -> None:
        if self._card_page > 1:
            self._turn_to(self._card_page - 1)

    def _card_folio_next(self) -> None:
        self._turn_to(self._card_page + 1)

    def _turn_to(self, page: int) -> None:
        self._card_page = page
        self._show_page_number()
        self.img.say(tr("loading…"))
        self._read = ""
        self.show_lines("")
        self.pane.show_page_picture(self, page)
        self._refresh_card_text()

    def show_lines(self, text: Optional[str] = None) -> None:
        """The matching lines; *text*: of the page turned to."""

    def _refresh_card_text(self) -> None:
        """The text of the page turned to, read off the window's thread. A later turn drops it."""
        self._card_text_gen += 1
        turn = self._card_text_gen

        def done(text: str) -> None:
            if turn == self._card_text_gen:
                self._read = text
                try:
                    self.show_lines(text)
                except RuntimeError:
                    pass
        self.pane.read_text(self.sid, self._card_page, done, self.volume)

    def load_vs_text(self) -> None:
        """The text of a look-alike, which comes with none: read when its card is drawn, a page of them at a
        time and never all."""
        if getattr(self.c, "via_vs", False) and not (self.c.full_text or ""):
            self._refresh_card_text()


class ResultRow(CandidateCard):
    """A result with its matching lines beside its picture."""

    def __init__(self, pane: Any, c: Any, global_idx: int, meta: dict) -> None:
        super().__init__(pane, c, global_idx, meta, Picture(ROW_SIDES[pane.card_size]))
        across = QHBoxLayout(self)
        across.setContentsMargins(10, 8, 10, 8)
        across.setSpacing(10)
        across.addWidget(self._sel_chk, 0, Qt.AlignmentFlag.AlignTop)
        side = QVBoxLayout()
        side.setSpacing(2)
        side.addWidget(self.img, 0, Qt.AlignmentFlag.AlignHCenter)
        side.addWidget(self.pages, 0, Qt.AlignmentFlag.AlignHCenter)
        side.addStretch()
        across.addLayout(side)
        down = QVBoxLayout()
        down.setSpacing(4)
        across.addLayout(down, 1)

        top = QHBoxLayout()
        top.setSpacing(8)
        top.addWidget(self.name)
        if self.badge is not None:
            top.addWidget(self.badge)
        top.addWidget(quiet(self.about(), whole=False), 1)
        if (self.fit or {}).get("of", 0) > 1:
            top.addWidget(quiet(tr("{n} of {all} places").format(n=self.fit["places"], all=self.fit["of"])))
        down.addLayout(top)
        down.addWidget(self.signs)

        self.words = QLabel()
        self.words.setTextFormat(Qt.TextFormat.RichText)
        self.words.setWordWrap(True)
        self.words.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
        self.words.setAlignment(Qt.AlignmentFlag.AlignAbsolute | Qt.AlignmentFlag.AlignRight | Qt.AlignmentFlag.AlignTop)
        self.words.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
        theme.follow_text_size(self.words, LINES_OFFSET)
        down.addWidget(self.words, 1)
        self.show_lines()

        self._short: Optional[bool] = None
        first = Group(*([self.pick_btn] if self.pick_btn is not None else []), self.compare_btn, gap=6)
        self._foot = line(first, self.marks, after=(Group(*self.actions.values(), gap=0),))
        down.addWidget(self._foot)
        # As wide as the buttons are with their names: narrower, the first three are icons alone.
        self._whole = sum(b.sizeHint().width() for b in self.actions.values()) + first.sizeHint().width() \
            + self.marks.sizeHint().width() + 60

    def resizeEvent(self, event) -> None:  # noqa: N802 - Qt API
        super().resizeEvent(event)
        short = self.width() - self.img.width() - 60 < self._whole
        if short != self._short:
            self._short = short
            for key, name, _icon, _tip in ACTIONS[:3]:
                button = self.actions[key]
                button.setText("" if short else tr(name))
                button.setMaximumWidth(ICON_ALONE if short else WIDEST)

    def show_lines(self, text: Optional[str] = None) -> None:
        c = self.c if text is None else replace(self.c, full_text=text, snippet="")
        fit = self.fit if text is None or self._card_page == (self.c.page or 1) else None
        self.words.setText(lines_html(result_lines(c, self.pane.hits, fit), tones(self)))


class ResultTile(CandidateCard):
    """A result's picture, as large as the reader asked, with its name and its buttons under it."""

    NARROW = True

    def __init__(self, pane: Any, c: Any, global_idx: int, meta: dict) -> None:
        super().__init__(pane, c, global_idx, meta, Picture(height=TILE_SIZES[pane.card_size][1]))
        down = QVBoxLayout(self)
        down.setContentsMargins(6, 6, 6, 6)
        down.setSpacing(4)
        down.addWidget(self.img)
        top = QHBoxLayout()
        top.setSpacing(6)
        top.addWidget(self._sel_chk)
        top.addWidget(self.name)
        if self.badge is not None and not getattr(c, "via_vs", False):
            top.addWidget(self.badge)
        top.addWidget(quiet(self.about(), whole=False), 1)
        down.addLayout(top)
        down.addWidget(self.signs)
        self.compare_btn.setIcon(QIcon())
        down.addWidget(line(Group(*([self.pick_btn] if self.pick_btn is not None else []), self.compare_btn),
                            self.marks))
        for button in self.actions.values():
            button.setText("")
            button.setFixedWidth(ICON_ALONE)
        down.addWidget(line(Group(*self.actions.values(), gap=0), after=(self.pages,)))

    def load_vs_text(self) -> None:
        """It shows none."""

    def _refresh_card_text(self) -> None:
        """It shows none."""


def result_menu(parent: QWidget, pane: Any, c: Any, global_idx: int) -> QMenu:
    """The right button's menu of a result: everything its buttons do."""
    menu = QMenu(parent)
    menu.addAction(icons.icon("compare_arrows"), tr("Compare")).triggered.connect(
        lambda _checked=False: pane.open_compare(global_idx))
    for key, name, icon, tip in ACTIONS:
        shown = icons.icon(icon, colour=theme.LIST_STAR) if key == "list" else icons.icon(icon)
        menu.addAction(shown, tr(tip if key in ("list", "puzzle") else name)).triggered.connect(
            lambda _checked=False, k=key: pane.act(k, c, None))
    menu.addSeparator()
    for value, word in MarkButtons.MARKS:
        action = menu.addAction(tr(word))
        action.setCheckable(True)
        action.setChecked(pane.wb.triage.get(c.sys_id) == value)
        action.triggered.connect(lambda _checked=False, v=value: pane.wb.mark(c.sys_id, v))
    return menu


# -- the table ----------------------------------------------------------------------------------------

class _BadgeAtEnd(QStyledItemDelegate):
    """The Shelfmark column: the badge's icon at the cell's end, so the shelfmarks keep one edge."""

    def initStyleOption(self, option, index):  # noqa: N802 - Qt API
        super().initStyleOption(option, index)
        option.decorationPosition = QStyleOptionViewItem.Position.Right


class ResultsTable(QTableWidget):
    """Every result on a line of its own. The first column ticks; a press on its head ticks all, or none; a
    double press on a line opens Compare."""

    COLUMNS = ("", "Shelfmark", "Library", "Domain", "Text", "Material", "Size", "Page", "Your marks")
    TICK, SHELF, LIBRARY, DOMAIN, TEXT, MATERIAL, SIZE, PAGE, MARK = range(9)
    #: After the size, where the lab has the measurements (``JoinCandidatePane.measures``).
    MEASURED = ("Line spacing", "Same book?")
    SPACING, BOOK = 9, 10
    WIDTHS = {TICK: 30, SHELF: 140, LIBRARY: 65, DOMAIN: 125, MATERIAL: 60, SIZE: 85, PAGE: 45, MARK: 80}
    LEAST_TEXT, LEAST_TEXT_MEASURED = 220, 140

    def __init__(self, pane: Any) -> None:
        names = self.COLUMNS + (self.MEASURED if pane.measures is not None else ())
        super().__init__(0, len(names))
        self._pane = pane
        self.setHorizontalHeaderLabels([tr(name) if name else "" for name in names])
        for at, note in zip(range(len(self.COLUMNS), len(names)), (SPACING_NOTE, PAGE_NOTE)):
            self.horizontalHeader().moveSection(at, self.PAGE + at - len(self.COLUMNS))
            self.horizontalHeaderItem(at).setToolTip(folded(tr(note)))
        self.setItemDelegateForColumn(self.SHELF, _BadgeAtEnd(self))
        for at, width in self.WIDTHS.items():
            self.setColumnWidth(at, width)
        self.verticalHeader().setVisible(False)
        self.setEditTriggers(QTableWidget.EditTrigger.NoEditTriggers)
        self.setSelectionBehavior(QTableWidget.SelectionBehavior.SelectRows)
        self.setContextMenuPolicy(Qt.ContextMenuPolicy.CustomContextMenu)
        self.customContextMenuRequested.connect(self._menu)
        self.cellDoubleClicked.connect(self._pressed_twice)
        self.horizontalHeader().sectionClicked.connect(
            lambda at: self._pane.tick_all(not self._pane.all_ticked()) if at == self.TICK else None)
        self.cellChanged.connect(self._ticked)
        self.verticalScrollBar().valueChanged.connect(lambda _at: self._show_texts())

    def resizeEvent(self, event) -> None:  # noqa: N802 - Qt API
        super().resizeEvent(event)
        self._share_the_width()
        self._show_texts()

    def _share_the_width(self) -> None:
        """The text takes the room the other columns leave."""
        others = sum(self.columnWidth(at) for at in range(self.columnCount()) if at != self.TEXT)
        least = self.LEAST_TEXT if self._pane.measures is None else self.LEAST_TEXT_MEASURED
        self.setColumnWidth(self.TEXT, max(least, self.viewport().width() - others))

    def _room_for_measures(self) -> None:
        """The two columns are as wide as their words at the text's size, "Different: 14.0 mm," over "yours 8.0",
        and every line of the table has room for the two."""
        if self._pane.measures is None:
            return
        metrics, widest = self.fontMetrics(), SpacingMatch(DIFFERENT_SPACING, 28.8, 28.8, True)
        for column, said in ((self.SPACING, spacing_cell(widest, tr).rsplit(" ", 1)), (self.BOOK, [page_cell(widest, tr)])):
            words = [*said, tr(self.MEASURED[column - self.SPACING])]
            self.setColumnWidth(column, max(map(metrics.horizontalAdvance, words)) + 14)
        heads = self.verticalHeader()
        heads.setDefaultSectionSize(max(heads.defaultSectionSize(), 2 * metrics.lineSpacing() + 4))
        self._share_the_width()

    def fill(self) -> None:
        self._room_for_measures()
        self.blockSignals(True)
        self.setRowCount(0)
        self.setRowCount(len(self._pane.wb.filtered))
        for at, c in enumerate(self._pane.wb.filtered):
            self._fill_row(at, c)
        self.blockSignals(False)
        self._show_texts()

    def changeEvent(self, event) -> None:  # noqa: N802 - Qt API
        super().changeEvent(event)
        if light_or_dark_turned(self, event):
            for at in range(self.rowCount()):
                self.removeCellWidget(at, self.TEXT)
            self._show_texts()

    def _show_texts(self) -> None:
        """The matching line of the results on show, drawn as they come into sight; a look-alike's text is read
        then."""
        shown = self._pane.wb.filtered
        first = max(0, self.rowAt(0))
        last = self.rowAt(max(0, self.viewport().height() - 1))
        for at in range(first, min(len(shown), self.rowCount(), (last if last >= 0 else self.rowCount()) + 1)):
            if self.cellWidget(at, self.TEXT) is None:
                c = shown[at]
                words = QLabel()
                words.setTextFormat(Qt.TextFormat.RichText)
                words.setLayoutDirection(Qt.LayoutDirection.RightToLeft)
                words.setAttribute(Qt.WidgetAttribute.WA_TransparentForMouseEvents)     # the line's own presses
                self.setCellWidget(at, self.TEXT, words)
                self._say_line(words, c)
                if c.via_vs and not c.full_text:
                    self._pane.read_text(c.sys_id, c.page or 1, lambda text, w=words, c=c: self._say_line(w, replace(c, full_text=text)))

    def _say_line(self, words: QLabel, c: Any) -> None:
        lines = [row for row in result_lines(c, self._pane.hits, self._pane.fit_of(c)) if row and (row[1] or not c.via_text)]
        try:
            words.setText(lines_html(lines[:1], tones(self)))
        except RuntimeError:        # the table has other results now
            pass

    def _fill_row(self, at: int, c: Any) -> None:
        from desktop.join_workbench import material_display
        meta = self._pane._enrich.get(c.key) or {}
        box = QTableWidgetItem()
        key = self._pane._candidate_key(c)
        box.setData(Qt.ItemDataRole.UserRole, key)
        box.setCheckState(Qt.CheckState.Checked if key in self._pane._selected_keys else Qt.CheckState.Unchecked)
        self.setItem(at, self.TICK, box)
        shelf = QTableWidgetItem(c.shelfmark or "")
        icon, why = badge_of(c)
        if icon:
            shelf.setIcon(icons.icon(icon, colour=theme.ICON_AMBER))
            shelf.setToolTip(why)
            shelf.setData(Qt.ItemDataRole.AccessibleTextRole, f"{c.shelfmark}: {why}")
        self.setItem(at, self.SHELF, shelf)
        for place, said in ((self.LIBRARY, c.library_code or ""), (self.DOMAIN, self._pane._domain_of(c)),
                            (self.MATERIAL, material_display(meta.get("material") or "")),
                            (self.SIZE, said_size(meta.get("width_cm"), meta.get("height_cm"))),
                            (self.PAGE, str(c.page) if c.page else ""), (self.MARK, self._mark_of(c))):
            self.setItem(at, place, QTableWidgetItem(said))
        self._say_signs(at, c)

    def _say_signs(self, at: int, c: Any) -> None:
        if self._pane.measures is not None:
            match = self._pane.match_of(c.sys_id)
            self.setItem(at, self.SPACING, QTableWidgetItem(spacing_cell(match, tr)))
            self.setItem(at, self.BOOK, QTableWidgetItem(page_cell(match, tr)))

    def show_signs(self) -> None:
        """More is known of the results on show."""
        self.blockSignals(True)
        for at, c in enumerate(self._pane.wb.filtered[:self.rowCount()]):
            self._say_signs(at, c)
        self.blockSignals(False)

    def _mark_of(self, c: Any) -> str:
        mark = dict(MarkButtons.MARKS).get(self._pane.wb.triage.get(c.sys_id) or "")
        return tr(mark) if mark else ""

    def show_marks(self) -> None:
        """The reader's marks, changed since the table was filled."""
        self.blockSignals(True)
        for at, c in enumerate(self._pane.wb.filtered[:self.rowCount()]):
            self.item(at, self.MARK).setText(self._mark_of(c))
        self.blockSignals(False)

    def show_ticks(self) -> None:
        self.blockSignals(True)
        for at in range(self.rowCount()):
            box = self.item(at, self.TICK)
            box.setCheckState(Qt.CheckState.Checked if box.data(Qt.ItemDataRole.UserRole) in self._pane._selected_keys
                              else Qt.CheckState.Unchecked)
        self.blockSignals(False)

    def _ticked(self, at: int, place: int) -> None:
        item = self.item(at, self.TICK)
        if place == self.TICK and item is not None:
            self._pane._set_selected(item.data(Qt.ItemDataRole.UserRole), item.checkState() == Qt.CheckState.Checked)

    def _pressed_twice(self, at: int, place: int) -> None:
        if place != self.TICK:
            self._pane.open_compare(at)

    def _menu(self, at) -> None:
        row = self.rowAt(at.y())
        if 0 <= row < len(self._pane.wb.filtered):
            result_menu(self, self._pane, self._pane.wb.filtered[row], row).exec(self.viewport().mapToGlobal(at))


# -- all of it ------------------------------------------------------------------------------------------

class _Scrolled(QScrollArea):
    """*inner*, scrolled down only. *resized*: called when its room changes."""

    def __init__(self, inner: QWidget, resized: Optional[Callable] = None) -> None:
        super().__init__()
        self._resized = resized
        self.setWidgetResizable(True)
        self.setFrameShape(QScrollArea.Shape.NoFrame)
        self.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        self.setWidget(inner)

    def resizeEvent(self, event) -> None:  # noqa: N802 - Qt API
        super().resizeEvent(event)
        if self._resized is not None:
            self._resized()


class ResultsView(QWidget):
    """The filters' line, the chips of those that are on, the list's bar, the list, and the ticked ones' strip."""

    def __init__(self, pane: Any) -> None:
        super().__init__()
        self._pane = pane
        self.cards: dict[int, CandidateCard] = {}
        self._across = 0
        self._to_draw: list[int] = []       # the results of the page that are still to be drawn
        self._drawing = QTimer(self)
        self._drawing.setSingleShot(True)
        self._drawing.setInterval(0)
        self._drawing.timeout.connect(lambda: self._draw(NEXT))

        # What is left out.
        self.library = FacetDrop(pane, "libraries", tr("Library"))
        self.domain = FacetDrop(pane, "domains", tr("Domain"))
        self.marks = ValueDrop(((0, tr("Your marks")), (1, tr("Fits")), (2, tr("Maybe")), (3, tr("No")),
                                (4, tr("Not marked"))), 0, name=tr("Your marks"), menu_labels={0: tr("All")})
        self.marks.changed.connect(pane.filters_changed)
        self.more = flat_button(tr("More filters…"), clicked=pane._open_filter_dialog)
        self.alike = tick(tr("Only visual similarity suggestions"),
                          tip=tr("Show only visual look-alikes; with a search term, only look-alikes that also match"))
        self.alike.toggled.connect(pane.alike_changed)
        #: None while the lab has no measurements.
        self.spacing: Optional[QCheckBox] = None
        if pane.measures is not None:
            self.spacing = tick("")
            self.spacing.toggled.connect(pane.hide_spacing_changed)
        self.filters = line(Group(self.library, self.domain, self.marks, self.more, gap=2),
                            Group(self.alike, watch=(self.alike,)), *([Group(self.spacing)] if self.spacing is not None else []))
        self.chips = QWidget()
        self.chips_layout = FlowLayout(self.chips, margin=0, h_spacing=4, v_spacing=4)
        self.chips.hide()

        # The list's bar.
        self.all_tick = QCheckBox()
        self.all_tick.setTristate(True)
        self.all_tick.setToolTip(tr("Select All"))
        self.all_tick.setAccessibleName(tr("Select All"))
        self.all_tick.clicked.connect(lambda _on: pane.tick_all(not pane.all_ticked()))
        self.count = strong()
        self.note = quiet()
        he = CURRENT_LANG == "he"
        self.back = flat_button("", "chevron_right" if he else "chevron_left", pane._prev_page, tip=tr("Previous page"))
        self.next = flat_button("", "chevron_left" if he else "chevron_right", pane._next_page, tip=tr("Next page"))
        self.where = quiet()
        self.pager = Group(self.back, self.where, self.next, gap=0)
        self.order = QComboBox()
        self.order.setAccessibleName(tr("Sort"))
        self.order.setSizeAdjustPolicy(QComboBox.SizeAdjustPolicy.AdjustToContents)
        for key, label in (("rank", tr("Rank")), ("library", tr("Library")), ("domain", tr("Domain")),
                           *((("spacing", tr("Line spacing")), ("book", tr("Similar page"))) if pane.measures is not None else ())):
            self.order.addItem(label, key)
        self.order.currentIndexChanged.connect(pane._on_order_changed)
        self.export = flat_button(tr("Export"), "download", pane._export_xlsx,
                                  tip=tr("Export candidates to an Excel workbook — checked rows, or all shown if none checked"))
        self.view_buttons = {
            ROWS: toggle(tr("Image and text"), "fact_check", tip=tr("Results with their images")),
            PICTURES: toggle(tr("Images"), "image", tip=tr("Images")),
            TABLE: toggle(tr("Table"), "menu", tip=tr("Results in a table"))}
        for key, button in self.view_buttons.items():
            button.clicked.connect(lambda _checked=False, k=key: pane.set_view(k))
        self.smaller = flat_button("", "zoom_out", lambda: self._resize_pictures(-1), tip=tr("Smaller images"))
        self.larger = flat_button("", "zoom_in", lambda: self._resize_pictures(1), tip=tr("Larger images"))
        self.sizes = Group(self.smaller, self.larger, gap=0)
        self.bar = line(Group(self.all_tick, self.count, self.note, gap=6), self.pager,
                        Group(quiet(tr("Sort:")), self.order, gap=4), Group(self.export),
                        after=(Group(*self.view_buttons.values(), gap=3), self.sizes))

        self.measured: Optional[MeasuresNote] = MeasuresNote(pane) if pane.measures is not None else None

        # The list itself.
        self.rows = QWidget()
        self._rows_layout = QVBoxLayout(self.rows)
        self._rows_layout.setContentsMargins(2, 2, 6, 2)
        self._rows_layout.setSpacing(6)
        self.tiles = QWidget()
        self._tiles_layout = QGridLayout(self.tiles)
        self._tiles_layout.setContentsMargins(2, 2, 6, 2)
        self._tiles_layout.setSpacing(8)
        self.table = ResultsTable(pane)
        self.nothing = QWidget()
        self._nothing_layout = QVBoxLayout(self.nothing)
        self._nothing_layout.setContentsMargins(24, 40, 24, 24)
        self.stack = QStackedWidget()
        self._places = {ROWS: _Scrolled(self.rows), PICTURES: _Scrolled(self.tiles, self._fit_tiles), TABLE: self.table}
        for place in (*self._places.values(), self.nothing):
            self.stack.addWidget(place)

        # What is done with the ticked ones.
        self.ticked = strong()
        self.list_btn = flat_button(tr("Add to List"), "star_border", pane._bulk_list)
        self.puzzle_btn = flat_button(tr("Puzzle"), "tool:puzzle", pane._bulk_puzzle, tip=tr("Add all to Puzzle (with anchor)"))
        self.export_ticked = flat_button(tr("Export"), "download", pane._export_xlsx)
        self.untick = flat_button(tr("Clear selection"), "close", pane._bulk_clear)
        self.strip = Panel(line(Group(self.ticked), Group(self.list_btn, self.puzzle_btn, self.export_ticked, gap=6),
                                after=(Group(self.untick),)), card=True)
        self.strip.hide()

        over = [self.measured] if self.measured is not None else []
        whole = column(self.filters, self.chips, self.bar, *over, (self.stack, 1), self.strip, gap=6)
        layout = QVBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)
        layout.addWidget(whole)

    # -- the bar -------------------------------------------------------------------------------

    def show_order_name(self, name: str) -> None:
        """What the results' own order is: by the words found, the fit or the likeness."""
        self.order.setItemText(0, tr(name))

    def show_bars(self, on: bool) -> None:
        """The filters and the list's bar, with results to act on."""
        self.filters.setVisible(on)
        self.bar.setVisible(on)

    def show_count(self, shown: int, found: int, note: str = "") -> None:
        """How many are shown; *found*: before the filters. A search finds pages: one manuscript may be
        among them twice."""
        total = tr("1 result") if found == 1 else tr("{count} results").format(count=f"{found:,}")
        self.count.setText(total if shown == found else tr("{n} of {total}").format(n=f"{shown:,}", total=total))
        self.note.setText(note)
        self.note.setVisible(bool(note))

    def show_filters(self, chips: list) -> None:
        """*chips*: [(text, its full text, what a press does, whether it hides)] of the filters that are on."""
        while self.chips_layout.count():
            widget = self.chips_layout.takeAt(0).widget()
            if widget is not None:
                widget.hide()
                widget.deleteLater()
        for text, full, clear, hides in chips:
            chip = QPushButton(f"{text}  ×")
            theme.set_role(chip, theme.CHIP_NOT_ROLE if hides else theme.CHIP_ROLE)
            chip.setToolTip(full or text)
            chip.clicked.connect(lambda _checked=False, act=clear: act())
            self.chips_layout.addWidget(chip)
        if len(chips) > 1:
            self.chips_layout.addWidget(flat_button(tr("Clear all"), clicked=self._pane._clear_filters))
        self.chips.setVisible(bool(chips))
        self.library.show_state()
        self.domain.show_state()
        self.more.setText(tr("More filters…") + (f" ({n})" if (n := self._pane._more_filters_on()) else ""))

    def show_ticked(self, n: int) -> None:
        self.strip.setVisible(n > 0)
        self.ticked.setText(tr("{n} selected").format(n=f"{n:,}"))
        shown = len(self._pane.wb.filtered)
        self.all_tick.setCheckState(Qt.CheckState.Unchecked if not n else Qt.CheckState.Checked if n >= shown
                                    else Qt.CheckState.PartiallyChecked)

    def _resize_pictures(self, step: int) -> None:
        at = SIZES.index(self._pane.card_size) + step
        if 0 <= at < len(SIZES):
            self._pane.set_card_size(SIZES[at])

    # -- the list --------------------------------------------------------------------------------

    def show_results(self) -> None:
        """The page of results on show, in the view chosen."""
        pane, view = self._pane, self._pane.view_mode
        shown = pane.wb.filtered
        for key, button in self.view_buttons.items():
            button.setChecked(key == view)
        self.sizes.setVisible(view != TABLE)
        at = SIZES.index(pane.card_size)
        self.smaller.setEnabled(at > 0)
        self.larger.setEnabled(at < len(SIZES) - 1)
        first = pane._page * PER_PAGE
        self.pager.setVisible(view != TABLE and len(shown) > PER_PAGE)
        self.where.setText(ltr(f"{first + 1}–{min(len(shown), first + PER_PAGE)}"))
        self.back.setEnabled(pane._page > 0)
        self.next.setEnabled(first + PER_PAGE < len(shown))
        self.cards.clear()
        self._drawing.stop()
        self._to_draw = []
        drop_all(self._rows_layout)
        drop_all(self._tiles_layout)
        if not shown:
            self.table.setRowCount(0)
            return
        self.stack.setCurrentWidget(self._places[view])
        if view == TABLE:
            self.table.fill()
            return
        self._to_draw = list(range(first, min(len(shown), first + PER_PAGE)))
        self._rows_layout.addStretch(1)
        self._draw(FIRST)

    def _draw(self, how_many: int) -> None:
        """The next *how_many* of the page: a page drawn whole would hold the window for a moment."""
        pane, rows = self._pane, self._pane.view_mode == ROWS
        now, self._to_draw = self._to_draw[:how_many], self._to_draw[how_many:]
        for at in now:
            card = self.cards[at] = (ResultRow if rows else ResultTile)(pane, pane.wb.filtered[at], at, pane._enrich)
            if rows:
                self._rows_layout.insertWidget(self._rows_layout.count() - 1, card)
        if not rows:
            self._place_tiles()
        for at in now:
            self.cards[at].show()
        pane.drawn(now)
        lay_out_now()
        if self._to_draw:
            self._drawing.start()

    def draw_all(self) -> None:
        """The whole page, now."""
        self._drawing.stop()
        self._draw(PER_PAGE)

    def show_spacing_box(self, on: bool, different: Optional[int], note: str) -> None:
        """*different*: how many results it hides or would hide, None while that is not known; *note*: what it adds."""
        box = self.spacing
        box.blockSignals(True)
        box.setChecked(on)
        box.blockSignals(False)
        box.setText(tr(HIDE).replace(" ({n})", "") if different is None else tr(HIDE).format(n=different))
        box.setToolTip(folded(f"{tr(HIDE_WHOLE)}. {note}"))
        box.setEnabled(bool(different) or on)       # with none to hide it cannot be ticked, and can always be unticked

    def show_measures(self) -> None:
        """More is known of the line spacing of the results on show, which stay where they are."""
        for card in self.cards.values():
            card.show_signs()
        if self._pane.view_mode == TABLE:
            self.table.show_signs()
        lay_out_now()

    def place(self) -> Optional[tuple]:
        """Where the reader is in the list: (the key of the result at its top, how far it is scrolled past). None at
        the very top, where the best results are to stand, and in the table."""
        if self.stack.currentWidget() is not self._places.get(self._pane.view_mode) or self._pane.view_mode == TABLE:
            return None
        bar = self._places[self._pane.view_mode].verticalScrollBar()
        on = [(card.y(), at) for at, card in self.cards.items() if card.y() + card.height() > bar.value()]
        if not on or bar.value() == 0 and 0 in self.cards:
            return None
        top, at = min(on)
        return self.cards[at].c.key, bar.value() - top

    def go_to(self, at: int, past: int) -> None:
        """Back to a ``place``: the result is number *at* now."""
        if at not in self.cards and at not in self._to_draw:
            return
        self.draw_all()
        self._places[self._pane.view_mode].verticalScrollBar().setValue(self.cards[at].y() + past)

    def to_top(self) -> None:
        for place in self._places.values():
            place.verticalScrollBar().setValue(0)

    def say_nothing(self, text: str, ways: Optional[list] = None) -> None:
        """In the list's place, why it is empty. *ways*: [(a button's text, what it does)]."""
        drop_all(self._nothing_layout)
        said = wrapping(text)
        said.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self._nothing_layout.addWidget(said)
        if ways:
            holder = QHBoxLayout()
            holder.addStretch()
            for name, act in ways:
                holder.addWidget(main_button(name, clicked=act))
            holder.addStretch()
            inside = QWidget()
            inside.setLayout(holder)
            self._nothing_layout.addWidget(inside)
        self._nothing_layout.addStretch()
        self.stack.setCurrentWidget(self.nothing)

    def said_nothing(self) -> str:
        """Why the list is empty, as it says; '' with a list on show."""
        first = self._nothing_layout.itemAt(0)
        return first.widget().text() if first is not None and self.stack.currentWidget() is self.nothing else ""

    def _tiles_across(self) -> int:
        room = self._places[PICTURES].viewport().width() - 8
        return max(1, (room + 8) // (TILE_SIZES[self._pane.card_size][0] + 8))

    def _place_tiles(self) -> None:
        for at in range(self._tiles_layout.columnCount()):
            self._tiles_layout.setColumnStretch(at, 0)
        for at in range(self._tiles_layout.rowCount()):
            self._tiles_layout.setRowStretch(at, 0)
        self._across = self._tiles_across()
        for i, (_index, card) in enumerate(sorted(self.cards.items())):
            self._tiles_layout.addWidget(card, i // self._across, i % self._across, Qt.AlignmentFlag.AlignTop)
        for at in range(self._across):
            self._tiles_layout.setColumnStretch(at, 1)
        self._tiles_layout.setRowStretch(len(self.cards) // self._across + 1, 1)

    def _fit_tiles(self) -> None:
        """How many pictures stand side by side follows the room."""
        if self._pane.view_mode == PICTURES and self.cards and self._tiles_across() != self._across:
            self._place_tiles()


__all__ = ["ACTIONS", "CandidateCard", "PER_PAGE", "PICTURES", "ROWS", "ROW_SIDES", "ResultRow", "ResultTile",
           "ResultsTable", "ResultsView", "SIZES", "TABLE", "TILE_SIZES", "VIEWS", "badge_of", "edge_of", "result_menu"]
