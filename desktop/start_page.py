# -*- coding: utf-8 -*-
"""A page that stands where there is nothing to show yet and says how to start: the Search tab's
(``desktop/search_idle.py``) and Browse by Shelfmark's (``desktop/browse_idle.py``).

An icon, a line, and rows of choices in the middle of the room (``StartPage``). What the reader opened
or searched last may be private, so its row has an x: "Hide for now" (until the program is next opened)
and "Don't show again", which Settings, General takes back (``SHOW_RECENT``): one choice for both pages.
"""
from __future__ import annotations

from PyQt6.QtCore import QPoint, Qt
from PyQt6.QtGui import QPalette, QTextDocumentFragment
from PyQt6.QtWidgets import QLabel, QMenu, QPushButton, QVBoxLayout, QWidget

from desktop import theme
from desktop.browse_bars import QuietLabel, flat
from desktop.search_chips import plain
from desktop.widgets import ElidingButton
from desktop.widgets.flow_layout import FlowText, FlowWidget, ScrollPane
from desktop.widgets.icons import set_icon
from genizah_core import load_app_config, save_app_config, tr

#: The setting: recent searches and manuscripts shown before a search. On unless turned off.
SHOW_RECENT = 'show_recent_searches'
#: The longest text a button says whole, in characters; its tooltip says the rest.
LONGEST = 40
ICON_SIDE, CLOSE_SIDE = 40, 14


def pill(text, icon, pressed, tip=None):
    """A rounded button that starts something at once."""
    short = text if len(text) <= LONGEST else text[:LONGEST].rstrip() + '…'
    button = ElidingButton(plain(short), whole=text if short != text else None)
    set_icon(button, icon, label=True)
    theme.set_role(button, theme.PILL_ROLE)
    button.setCursor(Qt.CursorShape.PointingHandCursor)
    if tip:
        button.setToolTip(tip)
    button.clicked.connect(lambda _checked=False: pressed())
    return button


def link(text, icon, pressed):
    button = flat(ElidingButton(plain(text)), icon)
    button.clicked.connect(lambda _checked=False: pressed())
    return button


def row(*widgets, gap=8):
    line = FlowWidget(margin=0, h_spacing=gap, v_spacing=6)
    line.flow.centred = True
    for widget in widgets:
        line.add_widget(widget)
    return line


class StartPage(ScrollPane):
    """The page. A subclass says what it holds (``put``) and where the cursor goes (``_focus``)."""

    def __init__(self, window):
        inner = QWidget()
        inner.setForegroundRole(QPalette.ColorRole.WindowText)     # not a table's, which no muted label sets
        column = QVBoxLayout(inner)
        column.setContentsMargins(12, 28, 12, 12)
        column.setSpacing(12)
        self._window, self._rows = window, []
        self._icon = QPushButton()
        self._icon.setEnabled(False)
        self._icon.setFocusPolicy(Qt.FocusPolicy.NoFocus)
        self._lead = QLabel()
        self._lead.setTextFormat(Qt.TextFormat.RichText)
        self._lead.setWordWrap(True)
        self._lead.setAlignment(Qt.AlignmentFlag.AlignHCenter | Qt.AlignmentFlag.AlignTop)
        theme.follow_text_size(self._lead, 1)
        column.addWidget(self._icon, 0, Qt.AlignmentFlag.AlignHCenter)
        column.addWidget(self._lead)
        column.addStretch(1)
        super().__init__(inner)
        self.setVisible(False)

    def put(self, icon, lead, rows) -> None:
        """Show *icon*, *lead* (rich text) and *rows*, in the place of the rows before them."""
        column = self.widget().layout()
        for old in self._rows:
            column.removeWidget(old)
            old.hide()
            old.deleteLater()
        self._rows = rows
        flat(self._icon, icon, side=ICON_SIDE)
        self._lead.setText(lead)
        self._icon.setAccessibleName(QTextDocumentFragment.fromHtml(lead).toPlainText())
        for new in rows:
            column.insertWidget(column.count() - 1, new)
        self.verticalScrollBar().setValue(0)

    def refresh(self, again=False) -> None:
        """The page as things are now."""
        raise NotImplementedError

    def _focus(self) -> None:
        """The cursor in the box the page is about."""
        raise NotImplementedError

    # -- what was opened or searched last ---------------------------------------------------------

    def recent_rows(self, name, hide_tip, find) -> list:
        """*name* with its x, over the buttons ``find()`` gives; nothing where they are hidden or there
        are none, and the way back right after "Don't show again"."""
        window = self._window
        if not load_app_config().get(SHOW_RECENT, True):
            if not getattr(window, '_recent_searches_gone', False):
                return []
            return [row(FlowText(tr("Recent searches and manuscripts will not be shown here. You can turn them "
                                    "back on in Settings.")), link(tr("Undo"), "undo", self._show_again))]
        shown = [] if getattr(window, '_recent_hidden_now', False) else find()
        if not shown:
            return []
        self._close = flat(QPushButton(), "close", tip=hide_tip, side=CLOSE_SIDE)
        self._close.clicked.connect(lambda _checked=False: self._ask_to_hide())
        return [row(QuietLabel(name + ":", whole=True), self._close, gap=2), row(*shown)]

    def hide_menu(self) -> QMenu:
        """The x's two choices."""
        menu = QMenu(self)
        menu.setAttribute(Qt.WidgetAttribute.WA_DeleteOnClose)
        menu.addAction(tr("Hide for now")).triggered.connect(lambda _checked=False: self._hide_recent(False))
        menu.addAction(tr("Don't show again")).triggered.connect(lambda _checked=False: self._hide_recent(True))
        return menu

    def _ask_to_hide(self) -> None:
        menu, at = self.hide_menu(), QPoint(0, self._close.height())
        if self.layoutDirection() == Qt.LayoutDirection.RightToLeft:
            at.setX(self._close.width() - menu.sizeHint().width())
        menu.popup(self._close.mapToGlobal(at))

    def _hide_recent(self, for_good) -> None:
        if for_good:
            save_app_config({SHOW_RECENT: False})
            self._window._recent_searches_gone = True
        else:
            self._window._recent_hidden_now = True
        self._recent_changed()

    def _show_again(self) -> None:
        self._window._recent_searches_gone = False
        save_app_config({SHOW_RECENT: True})
        self._recent_changed()

    def _recent_changed(self) -> None:
        self._focus()
        refresh_all(self._window)


def refresh_all(window) -> None:
    """Both pages drawn again: the choice about what was opened last is one for both."""
    for name in ('search_empty', 'browse_empty'):
        page = getattr(window, name, None)
        if page is not None:
            page.refresh(again=True)
