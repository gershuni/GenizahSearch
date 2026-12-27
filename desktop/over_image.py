# -*- coding: utf-8 -*-
"""What lies over a manuscript's image with buttons of its own: a dark panel, the words and the buttons on it, and the
"×" that closes it. The look is ``theme.over_image_sheet``'s, the same in light and dark: a photograph is under it.

``Notice``: a sentence on an image, such as that the photograph's scale is not known. What the reader closed is not said
on the next image either. The website's side: ``web/static/js/image_scale.js``.

Tests: tests/test_desktop_joins_pair.py, tests/test_desktop_puzzle_true_size.py.
"""
from __future__ import annotations

from typing import Any, Callable

from PyQt6.QtCore import Qt
from PyQt6.QtWidgets import QFrame, QHBoxLayout, QLabel, QPushButton, QWidget

from desktop import theme
from genizah_core import tr


class Panel(QFrame):
    """A child of the view and not of its viewport, which carries its own along when it scrolls."""

    def __init__(self, view: QWidget) -> None:
        super().__init__(view)
        self.setObjectName(theme.OVER_IMAGE)
        self.setStyleSheet(theme.over_image_sheet())
        self.hide()


def label(panel: QFrame, offset: float, text: str = "") -> QLabel:
    made = QLabel(text, panel)
    made.setTextFormat(Qt.TextFormat.PlainText)
    theme.follow_text_size(made, offset)
    return made


def button(panel: QFrame, text: str, act: Callable[[], Any], *, tip: str = "", offset: float = 0.0) -> QPushButton:
    made = QPushButton(text, panel)
    made.setCursor(Qt.CursorShape.PointingHandCursor)
    made.setToolTip(tip or text)
    made.setAccessibleName(tip or text)
    made.setAutoDefault(False)
    made.clicked.connect(lambda: act())
    theme.follow_text_size(made, offset)
    return made


def closer(panel: QFrame, act: Callable[[], Any]) -> QPushButton:
    made = button(panel, "\u00d7", act, tip=tr("Close"), offset=2.0)
    made.setProperty(theme.OVER_IMAGE_BARE, True)
    return made


class Notice(Panel):
    """*text* on *view*'s image, at the top (*top*) or in the left corner under it, where a scale bar would be. *about*
    names what it says: closed on one image, it is not said on another until ``again``."""

    closed: set[str] = set()

    def __init__(self, view: Any, about: str, text: str, top: bool, heard: Callable[[], Any]) -> None:
        super().__init__(view)
        self._view, self._about, self._top, self._heard = view, about, top, heard
        self.words = label(self, 0.0, text)
        self.close_button = closer(self, self.shut)
        row = QHBoxLayout(self)
        row.setContentsMargins(8, 1, 2, 1)
        row.setSpacing(4)
        row.addWidget(self.words, 1)
        row.addWidget(self.close_button)

    def shut(self) -> None:
        """The reader closed it, on this image and on the others that say it."""
        self.closed.add(self._about)
        self._heard()

    @classmethod
    def again(cls, about: str) -> None:
        cls.closed.discard(about)

    def say(self, true: bool) -> None:
        """Whether it is so of the image that is there now. Also when the view has another size."""
        if not true or self._about in self.closed:
            self.hide()
            return
        port = self._view.viewport().geometry()
        room = max(80, port.width() - 20)
        self.words.setWordWrap(False)
        wide, high = self.sizeHint().width(), self.sizeHint().height()
        if wide > room:
            self.words.setWordWrap(True)
            wide, high = room, self.layout().totalHeightForWidth(room)
        if self._top:
            self.setGeometry(port.left() + (port.width() - wide) // 2, port.top() + 8, wide, high)
        else:
            self.setGeometry(port.left() + 10, port.bottom() - 9 - high, wide, high)
        self.show()
        self.raise_()


__all__ = ["Notice", "Panel", "button", "closer", "label"]
