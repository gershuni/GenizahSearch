# -*- coding: utf-8 -*-
"""Compare: a result of the Joins Lab beside the fragment it may join, each with its image and text
(``joins_page_pane.PagePane``), the words found marked in both.

A window of its own beside the lab. It goes through the results the lab showed when it opened, whatever is
filtered or searched there since, and every press that changes something is the lab's own (*wb*: ``triage``,
``mark``, ``open_result_*``, ``work_from``). Left and Right turn to the result before and after.

Tests: tests/test_desktop_joins_compare.py.
"""
from __future__ import annotations

from typing import Any, Optional

from PyQt6.QtCore import Qt, QUrl
from PyQt6.QtGui import QDesktopServices, QKeySequence, QShortcut
from PyQt6.QtWidgets import QDialog, QSplitter, QVBoxLayout, QWidget

from desktop import new_controls
from desktop.browse_bars import Group, Panel, line
from desktop.gui_threads import _retire_worker
from desktop.help_button import help_button, help_key
from desktop.image_turn import turn_slider
from desktop.joins_fragment_panel import FragmentCard, what_it_is
from desktop.joins_marks import found_spans
from desktop.joins_measures import Signs
from desktop.joins_page_pane import PagePane
from desktop.joins_pair import pair_of
from desktop.joins_parts import MarkButtons, column, first_on_the_right, flat_button, quiet, strong
from desktop.joins_results import badge_of
from desktop.joins_workers import DetailsReader, volume_of
from genizah_core import CURRENT_LANG, tr
from shared.lab_measures import OWN_NOT_MEASURED
from shared.web_links import web_browse_url


class Side(QWidget):
    """One of the two: the fragment's head, its image and its text."""

    def __init__(self, wb: Any, actions: tuple = (), find: Any = None) -> None:
        super().__init__()
        self._wb = wb
        self.library = self.title = ""
        self._reader: Optional[DetailsReader] = None
        self._details: dict = {}
        self.card = FragmentCard(actions, beside=True)
        self.links = Group(quiet(tr("Open in:")), gap=0)
        self._link_buttons: list = []
        self.card.layout().addWidget(line(self.links))
        self.pages = PagePane(wb, find)
        self.pages.turned.connect(self._page_turned)
        self.turn = turn_slider(self.pages)     # to lay the lines of the two level with each other
        layout = QVBoxLayout(self)
        first_on_the_right(layout)
        layout.setSpacing(5)
        layout.addWidget(self.card)
        layout.addWidget(self.pages, 1)

    def open(self, sys_id: str, page: int, shelfmark: str, library: str, title: str, said: str = "", volume: str = "") -> None:
        self.library, self.title = library, title
        self.card.show_shelfmark(shelfmark or sys_id)
        self.card.said.setText(said)
        self.card.show_what(what_it_is(library, None, title))
        self._details = {}
        self.pages.open(sys_id, page, volume)
        self._page_turned()

    def _page_turned(self, _page: int = 0) -> None:
        self._show_links()                  # our own link is to this page at once
        self._read_details()

    def _read_details(self) -> None:
        _retire_worker(self._reader, "done")
        reader = self._reader = DetailsReader(self._wb.meta_mgr, self.pages.sys_id, self.pages.page)
        reader.done.connect(self._details_came)
        reader.start()

    def _details_came(self, sys_id: str, page: int, details: dict) -> None:
        if (sys_id, page) == (self.pages.sys_id, self.pages.page):
            self._details = details
            self.card.show_what(what_it_is(self.library, details, self.title))
            self._show_links()

    def _show_links(self) -> None:
        """The other sites that have it: Ktiv, its library, PGP, and our own at this page."""
        for button in self._link_buttons:
            button.hide()
            button.setParent(None)
            button.deleteLater()
        links = [(link.get("label") or "", link.get("url") or "") for link in self._details.get("links") or []]
        links.append((tr("Website"), web_browse_url(self.pages.sys_id, self.pages.page, self.pages.volume) or ""))
        self._link_buttons = []
        for label, address in links:
            if label and address:
                button = flat_button(label, "open_in_new", lambda a=address: QDesktopServices.openUrl(QUrl(a)), tip=address)
                self._link_buttons.append(button)
                self.links.add_widget(button)

    def stop(self) -> None:
        _retire_worker(self._reader, "done")
        self._reader = None
        self.pages.stop()


class CompareDialog(QDialog):
    """See the module docstring. *start*: which of ``wb.filtered`` is shown first."""

    def __init__(self, wb: Any, start: int) -> None:
        super().__init__(wb)
        self.wb = wb
        self.shown, self._run = list(wb.filtered), wb._candidate_pane.run()
        self.idx = max(0, min(start, len(self.shown) - 1))
        self.setWindowTitle(tr("Compare"))
        self.setWindowFlags(self.windowFlags() | Qt.WindowType.WindowMaximizeButtonHint)
        self.setModal(False)
        self.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose)
        help_key(self, "joins-lab")
        self.resize(1280, 860)

        he = CURRENT_LANG == "he"
        self.prev_btn = flat_button(tr("Previous result"), "chevron_right" if he else "chevron_left", lambda: self.step(-1))
        self.nxt_btn = flat_button(tr("Next result"), "chevron_left" if he else "chevron_right", lambda: self.step(1))
        self.where = strong()
        self.marks = MarkButtons(self._mark)
        self.join = flat_button(tr("Add a join"), "add_link", lambda: self.wb.open_result_as_join(self.current()))
        self.puzzle = flat_button(tr("Open both in the Fragment Puzzle"), "tool:puzzle",
                                  lambda: self.wb.open_result_in_puzzle(self.current()))
        about = help_button(self, "joins-lab")
        top = Panel(line(Group(self.prev_btn, self.where, self.nxt_btn, gap=6),
                         Group(quiet(tr("Does it join your fragment?")), self.marks, gap=6),
                         after=(Group(self.join, self.puzzle, about, gap=4),)), card=True)
        self.signs = Signs(top)         # how the lines of the two are spaced: under the question it helps to answer

        own = flat_button(tr("Browse"), "auto_stories", self.wb._anchor_browse)
        self.anchor = Side(wb, (own,))
        browse = flat_button(tr("Browse"), "auto_stories", lambda: self.wb.open_result_in_browse(self.current(), self.found.pages.page))
        self.list_btn = flat_button(tr("List"), "star_border",
                                    lambda: self.wb.open_result_in_list(self.current(), self.list_btn))
        work = flat_button(tr("Work from it"), "swap_horiz", self._work_from_it)
        self.found = Side(wb, (browse, self.list_btn, work), self._found_on)
        # What is done to the two images together, on one line over them; None while their scale is switched off.
        self.pair = pair_of((self.anchor.pages, self.found.pages), self.signs)
        if self.pair is not None:
            top.layout().addWidget(self.pair.strip)
            if self.pair.guides.controls:
                self.btn_compare_lines = self.pair.guides.switch        # by this name it is marked as new
                new_controls.mark_in(self)
            for before, after in zip((about, self.pair.switch), (self.pair.switch, *self.pair.guides.controls)):
                self.setTabOrder(before, after)
        split = QSplitter(Qt.Orientation.Horizontal)
        split.setChildrenCollapsible(False)
        split.setHandleWidth(10)
        split.addWidget(self.anchor)
        split.addWidget(self.found)
        split.setSizes([10_000, 10_000])        # halves: from small numbers Qt gives each the width it likes
        layout = QVBoxLayout(self)
        layout.setContentsMargins(8, 8, 8, 8)
        layout.setSpacing(6)
        layout.addWidget(top)
        layout.addWidget(column((split, 1)), 1)
        for key, by in ((Qt.Key.Key_Left, 1 if he else -1), (Qt.Key.Key_Right, -1 if he else 1)):
            QShortcut(QKeySequence(key), self).activated.connect(lambda by=by: self.step(by))
        self._open_anchor()
        self.paint()

    def current(self) -> Any:
        return self.shown[self.idx]

    def _fit(self, c: Any) -> Optional[dict]:
        return self._run.fits.get(c.key) if self._run is not None else None

    def _open_anchor(self) -> None:
        library, title = self.wb.anchor_library_and_title()
        self.anchor.open(self.wb._anchor_sid, self.wb.anchor_page(), self.wb.anchor_shelfmark(), library, title, tr("Your fragment"),
                         self.wb.anchor_volume())

    def paint(self) -> None:
        """The result of the moment."""
        c, many = self.current(), len(self.shown)
        self.where.setText(tr("{n} of {total}").format(n=f"{self.idx + 1:,}", total=f"{many:,}"))
        self.prev_btn.setEnabled(self.idx > 0)
        self.nxt_btn.setEnabled(self.idx < many - 1)
        self.show_mark()
        self.show_measures()
        fit = self._fit(c)
        said = [badge_of(c)[1], tr("{n} of {all} places").format(n=fit["places"], all=fit["of"]) if fit else ""]
        self.found.open(c.sys_id, c.page or 1, c.shelfmark, c.library_code, c.title, " · ".join(filter(None, said)),
                        volume_of(c.sys_id, c.uid))

    def show_mark(self) -> None:
        self.marks.set_mark(self.wb.triage.get(self.current().sys_id))

    def show_measures(self) -> None:
        """The result's line spacing beside the fragment's, or that the fragment was not measured: there is no line
        over the results here to say it. Again when the lab's measurements change."""
        measures = self.wb._candidate_pane.measures
        if measures is not None:
            self.signs.show_match(measures.of(self.current().sys_id), tr(OWN_NOT_MEASURED) if measures.own == () else "",
                                  wait=bool(measures.own))

    def step(self, by: int) -> None:
        to = self.idx + by
        if 0 <= to < len(self.shown):
            self.idx = to
            self.paint()

    def _mark(self, value: str) -> None:
        self.wb.mark(self.current().sys_id, value)      # a second press takes the mark off
        self.show_mark()

    def _found_on(self, text: str, _page: int) -> list:
        """The words the search looked for, on whichever page of the result is shown."""
        c = self.current()
        return found_spans(text, c, self._run.ask.hits if self._run is not None else (), self._fit(c))

    def _work_from_it(self) -> None:
        self.wb.work_from(self.current())
        self.close()

    def keyPressEvent(self, event) -> None:  # noqa: N802 - Qt API
        """Enter presses no button, as a dialog's would."""
        if event.key() not in (Qt.Key.Key_Return, Qt.Key.Key_Enter):
            super().keyPressEvent(event)

    def done(self, result: int) -> None:
        """Closed, by its frame or by Escape: nothing goes on being read for it."""
        self.anchor.stop()
        self.found.stop()
        super().done(result)


__all__ = ["CompareDialog", "Side"]
