# -*- coding: utf-8 -*-
"""Go to, in sight beside the tabs: the website's box at the top of every page.

A field that opens a shelfmark or a system number in Browse and searches any other words, from whichever tab is in
front, with the shelf's button (Pick from the shelf, as Ctrl+W) beside it. What the text is, is decided as in Ctrl+G's
window and on the website (``shared/quick_open.py``; ``GenizahGUI.go_to`` acts on it).

Where the tab names and the row's other buttons leave no room for the field, a magnifying glass is in its place and
opens Ctrl+G's window (``desktop/go_to_dialog.py``). The tab names come first, whole, then the field, then the name of
the website on its button: ``fit`` says how wide the field is, whenever the row's contents or the window change. In the
side menu the row is not shown, and Go to is one of the menu's entries.
"""
from __future__ import annotations

from PyQt6.QtCore import QEvent, QObject, Qt
from PyQt6.QtWidgets import QLineEdit, QPushButton

from desktop import browse_bars, edit_mode, shelfmark_lookup, theme
from desktop.go_to_dialog import own_completer
from desktop.widgets.icons import icon, set_icon
from desktop.widgets.shelf_pick_button import EMOJI, ICON, ShelfPickButton, tree_state
from desktop.widgets.side_nav import ltr
from genizah_core import tr
from shared.quick_open import quick_open_target

#: What the field is wide enough for at its narrowest; at its widest it shows its hint whole.
LEAST_TEXT = "T-S NS 298.123"
#: The magnifying glass in the field, the cross that empties it and its frame, in pixels at the usual text size.
AROUND = 58


def as_row_icon(button) -> None:
    """The look of an icon in the row beside the tabs: flat, close to its neighbours, 16 px beside 9 pt (12 px) text and
    larger with it, in a button 30 px wide."""
    button.setFlat(True)
    button.setCursor(Qt.CursorShape.PointingHandCursor)
    button.setStyleSheet("padding: 1px 2px;")
    theme.follow_text_size(button, 3, width=30)


class TopGoTo(QObject):
    """The field, the magnifying glass and the shelf's button, added to the corner *row* of the window *win*."""

    def __init__(self, win, row):
        super().__init__(row)
        self._win, self._row, self._waits = win, row, None
        said = tr("Search text or go to a shelfmark...")
        tip = tr("A shelfmark or system number opens the manuscript. Hebrew or Arabic words are searched.")

        self.field = box = QLineEdit()
        box.setPlaceholderText(said)
        box.setAccessibleName(tr("Go to"))
        box.setToolTip(tip)
        box.setClearButtonEnabled(True)
        box.installEventFilter(browse_bars.ArrowKeysToTheWindow(box))
        box.returnPressed.connect(self.go)
        self._glass_in_field = box.addAction(icon("search", box), QLineEdit.ActionPosition.LeadingPosition)
        self._glass_in_field.setToolTip(tr("Go"))
        self._glass_in_field.triggered.connect(self.go)

        self.glass = QPushButton()
        set_icon(self.glass, "search", label=False, side=18)
        self.glass.clicked.connect(win.open_go_to)
        self.glass.setToolTip(f"{tr('Go to')} ({ltr('Ctrl+G')})")
        self.glass.setAccessibleName(tr("Go to"))
        self.shelf = ShelfPickButton(None, on_several=lambda _service: self._pick())
        set_icon(self.shelf, ICON, label=False, side=18, emoji=EMOJI)
        self.shelf.setToolTip(f"{tr('Pick from the shelf')} ({ltr('Ctrl+W')})")
        for button in (self.glass, self.shelf):
            as_row_icon(button)

        # In a row too narrow for all of it, the last to go into "More".
        row.add(box, 0)
        row.add(self.glass, 0)
        row.add(self.shelf, 1)
        self.shelf.refresh()
        box.hide()
        win.corner_go_to_box = self.glass
        row.installEventFilter(self)
        tree_state().changed.connect(self._again)

    # ---- its width ----

    def fit(self, left, share) -> int:
        """The field, as wide as there is room for, or the magnifying glass. *left*: the room the whole tab names
        leave the row; *share*: how much of the window the rest of the row may take. Returns what the box takes."""
        gap, chars = self._row.row.spacing(), self.field.fontMetrics().horizontalAdvance
        around = round(AROUND * theme.text_grown())
        least, most = chars(LEAST_TEXT) + around, chars(self.field.placeholderText()) + around
        shelf = 0 if self.shelf.isHidden() else self.shelf.width() + gap
        rest = self._row.width_without(self.field, self.glass, self.shelf)
        room = min(left - rest, share - rest + most + gap + shelf) - shelf - gap
        width = min(most, room) if room >= least else 0
        if width and width != self.field.width():
            self.field.setFixedWidth(width)
        for widget, shown in ((self.field, bool(width)), (self.glass, not width)):
            if widget.isHidden() is shown:
                widget.setVisible(shown)
        self._win.corner_go_to_box = self.field if width else self.glass     # what What's New points at
        return shelf + gap + (width or self.glass.width())

    def _again(self):
        self._win._fit_corner_row()

    def eventFilter(self, _row, event):  # noqa: N802 - Qt API
        if event.type() == QEvent.Type.LayoutRequest:       # another name on Login, a button that came or went
            self._again()
        return False

    # ---- what it does ----

    def offer(self, completer):
        """The shelfmarks of *completer*, offered as one is typed here too."""
        self.field.setCompleter(own_completer(completer, self.field))

    def go(self):
        """Open or search what is typed. The field is emptied once that is done, and keeps a shelfmark that was not
        found, as Browse's own box does."""
        win, typed = self._win, self.field.text()
        target = quick_open_target(typed, win._catalogue_has_shelfmark)
        if target is None:
            self.field.setFocus(Qt.FocusReason.OtherFocusReason)
            return
        searched = target[0] == "search"
        # The catalogue, read in the first seconds, has the shelfmarks, and tells some of them from words.
        if (target[0] == "shelfmark" or searched and typed.isascii() and any(map(str.isdigit, typed))) and self._wait(typed):
            return
        if target[0] == "shelfmark" and shelfmark_lookup.ask(win, self.field, self.go, target[1]):
            return
        # The question about an unsaved edit comes first: "Keep editing" leaves the page as it is.
        if not searched and (not win.searcher or not edit_mode.leave_browse(win)):
            return
        win.go_to(typed)
        if searched or getattr(win, "current_browse_sid", None):
            self.field.clear()
            where = win.query_input if searched else win.browse_text
            where.setFocus(Qt.FocusReason.OtherFocusReason)
        else:
            self.field.setFocus(Qt.FocusReason.OtherFocusReason)
            self.field.selectAll()

    def _wait(self, typed) -> bool:
        """What was typed before the catalogue is read is acted on when it is, if it is still in the field."""
        if self._waits == typed:
            return True

        def again():
            self._waits = None
            if self.field.text() == typed and self.field.isVisible():
                self.go()
        if not browse_bars.when_catalogue_read(self._win, again):
            return False
        self._waits = typed
        self._win.statusBar().showMessage(tr("The catalogue is still loading. {shelfmark} will open in a moment.").format(
            shelfmark=f"\u2068{typed.strip()}\u2069"), 5000)
        return True

    def _pick(self):
        """The shelf, at what is typed, else at the manuscript Browse shows; a pick opens in Browse."""
        win = self._win
        if win.open_shelf_picker(self.field.text().strip() or win._browse_shelf_start()):
            self.field.clear()
