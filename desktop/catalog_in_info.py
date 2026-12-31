# -*- coding: utf-8 -*-
"""A Catalog search's result, opened: its words are marked in Info, and a box has what Info does not show.

One for each window that opens results, Browse and the Manuscript Viewer. The matching records are looked up
(``desktop/catalog_search.py``), Info finds them among what is known about the manuscript
(``InfoPane.look_for``), and opens at the first of them. A record that is nowhere in Info -- some notes, a
translation into the other language -- is in the box "Found in the catalogue records", as are all of them while
Info is closed.

Info opens by itself for these results alone: that is not kept as the reader's choice, and it closes with the
last of them. Once the reader closes it on one, it stays closed for the results of that search.

Tests: tests/test_desktop_catalog_in_info_qt.py, tests/test_desktop_catalog_search.py.
"""
from __future__ import annotations

from typing import Any, Callable, Optional

from PyQt6.QtCore import QEvent, QObject, QTimer
from PyQt6.QtWidgets import QAbstractButton

from desktop import startup_tips
from desktop.catalog_search import FoundLookupQueue, cached_found, found_lookup
from desktop.info_pane import BRIEF, CATALOGUES, InfoPane

#: The box waits this long before it appears: Princeton's record, or Ktiv's, may bring what it would show.
BOX_WAITS_MS = 500
_NOTHING: tuple = ([], 0)


class CatalogInInfo(QObject):
    """*pane* and *button* are the window's Info. *fill(answer)* draws the box from ``(matches, count)``, and
    hides it when there are none. *pressing*: Info's button is pressed here and not by the reader."""

    _answer: Optional[tuple] = None          # so once Python's collector has emptied it, before the pane goes

    def __init__(self, pane: InfoPane, button: QAbstractButton, fill: Callable[[tuple], None], parent: QObject) -> None:
        super().__init__(parent)
        self._pane, self._button, self._fill = pane, button, fill
        self._queue = FoundLookupQueue(self._answered)
        self._lookup: Optional[tuple] = None
        self._title = ""
        self._answer = None
        self._led = False                           # Info was brought to this result's words
        self._opened = False                        # Info is open for the result, not by the reader
        self._refused: Optional[tuple] = None       # the search on whose result the reader closed it
        self._was: Optional[tuple] = None           # Info's page before, and the one it was brought to
        self._boxed = False
        self.pressing = False
        self._soon = QTimer(self)
        self._soon.setSingleShot(True)
        self._soon.setInterval(BOX_WAITS_MS)
        self._soon.timeout.connect(self._draw_box)
        pane.placed.connect(self._placed)
        pane.installEventFilter(self)
        button.toggled.connect(self._toggled)

    def show(self, row: Any) -> bool:
        """The result that is opened now, or None: whether it is a Catalog search's."""
        lookup = found_lookup(row)
        if lookup is not None and lookup == self._lookup and (
                self._answer is None or self._pane.sought is self._answer[0]):
            return True                             # it is shown, or being looked up
        before, self._lookup, self._answer, self._led = self._lookup, lookup, None, False
        if before is None and lookup is None:
            return False                            # the box may be another's: it is left alone
        self._hide_box()
        if lookup is None:
            self._pane.look_for(before[0], None)
            self._leave()
            return False
        self._title = str((row.get("display") or {}).get("title") or "")
        answer = cached_found(lookup)
        if answer is not None:
            self._look_for(answer)
        else:
            self._queue.request(lookup)
        return True

    def stop(self) -> None:
        """The window closes."""
        self._soon.stop()
        self._lookup = self._answer = None
        self._queue.stop()

    # -- the words, in Info ---------------------------------------------------------------------------

    def _answered(self, lookup: tuple, answer: tuple) -> None:
        if lookup == self._lookup:
            self._look_for(answer)

    def _look_for(self, answer: tuple) -> None:
        self._answer = answer
        if answer[0]:
            self._pane.look_for(self._lookup[0], answer[0], self._title)

    def _placed(self) -> None:
        found = self._pane.found
        if found is None or self._answer is None or self._pane.sought is not self._answer[0]:
            return
        if found.marks and not self._led:
            self._led = True
            self._lead(CATALOGUES if found.sources else BRIEF)
        self._settle()

    def _lead(self, tab: str) -> None:
        self._was = (self._was[0] if self._was else self._pane.tab(), tab)
        self._pane.show_tab(tab, at_mark=True)
        if self._button.isChecked():
            startup_tips.mark_used("catalog_found")     # its startup tip is no longer needed
        elif self._refused != self._lookup[1:]:
            startup_tips.mark_used("catalog_found")
            self._press(True)
            self._opened = True

    def _leave(self) -> None:
        """No Catalog result is open any more: Info is as the reader left it."""
        if self._opened:
            self._opened = False
            self._press(False)
        if self._was is not None:
            before, led = self._was
            self._was = None
            if self._pane.tab() == led:
                self._pane.show_tab(before)

    def _press(self, on: bool) -> None:
        self.pressing = True
        try:
            self._button.setChecked(on)
        finally:
            self.pressing = False

    def _toggled(self, on: bool) -> None:
        """The reader opened or closed Info."""
        if not self.pressing:
            self._opened = False
            self._refused = None if on or self._lookup is None else self._lookup[1:]

    # -- the rest, in the box ---------------------------------------------------------------------------

    def _left(self) -> tuple:
        """What Info does not show: ``(matches, count)``."""
        if self._answer is None:
            return _NOTHING
        matches, count = self._answer
        found = self._pane.found
        if self._pane.isHidden() or found is None:
            return self._answer
        return found.rest, count - (len(matches) - len(found.rest))

    def _settle(self) -> None:
        if not self._left()[0]:
            self._hide_box()
        elif self._boxed:
            self._draw_box()
        elif not self._soon.isActive():
            self._soon.start()

    def _draw_box(self) -> None:
        left = self._left()
        self._boxed = bool(left[0])
        self._fill(left)

    def _hide_box(self) -> None:
        self._soon.stop()
        self._boxed = False
        self._fill(_NOTHING)

    def eventFilter(self, watched: QObject, event: QEvent) -> bool:  # noqa: N802 - Qt API
        if event.type() in (QEvent.Type.ShowToParent, QEvent.Type.HideToParent) and self._answer is not None \
                and self._pane.found is not None:
            self._settle()
        return super().eventFilter(watched, event)
