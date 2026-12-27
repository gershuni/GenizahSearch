# -*- coding: utf-8 -*-
"""The amber dot on a new control of the program (``shared/new_controls.py`` has the rules).

A desktop stop's ``mark`` holds names of controls: each the attribute of the window that has it, the main
one or another. ``begin`` finds what to mark, once, when the program has settled; ``mark_in`` puts the
dots on a window's controls. A window built later calls ``mark_in`` for itself.

A dot is painted over its control's corner and takes no room, so no row changes its width. It goes
when the control is used, and for good: the names of the used ones are kept in the program's settings
(``USED_KEY``; a preview of What's New keeps nothing).
"""
from __future__ import annotations

import logging
from collections.abc import Iterable
from datetime import date

from PyQt6 import sip
from PyQt6.QtCore import QEvent, QRectF, Qt
from PyQt6.QtGui import QColor, QPainter, QPen
from PyQt6.QtWidgets import QAbstractButton, QComboBox, QWidget

from desktop import theme
from genizah_core import _read_app_config, save_app_config
from shared.new_controls import still_new, to_mark
from shared.whats_new_tour import Stop, preview_version

logger = logging.getLogger("genizah." + __name__)

#: The settings key that holds the names of the marked controls that were used.
USED_KEY = 'used_new_controls'
#: The dot with its light edge, in pixels.
SIZE = 11

_marked: set[str] = set()       # what is new and not used yet, once ``begin`` found it


def begin(window: QWidget, shown: Iterable[Stop]) -> None:
    """Find what is new to this user among the stops *shown*, and mark it in the main *window*."""
    cfg, problem = _read_app_config()
    if problem == 'busy':               # nothing is known of what was used
        return
    used = () if preview_version() else cfg.get(USED_KEY)
    _marked.clear()
    _marked.update(to_mark(still_new(shown, date.today()), used if isinstance(used, list) else ()))
    mark_in(window)


def mark_in(window: QWidget) -> None:
    """Put the dot on each new control that is an attribute of *window*."""
    for name in _marked:
        control = getattr(window, name, None)
        if isinstance(control, QWidget) and not sip.isdeleted(control) and dot_of(control) is None:
            Dot(control, name)


def dot_of(control: QWidget) -> Dot | None:
    return next((child for child in control.children() if isinstance(child, Dot)), None)


def used(name: str) -> None:
    """The control *name* was used: it is not new any more, in any window."""
    if name not in _marked:
        return
    _marked.discard(name)
    if preview_version():
        return
    cfg, problem = _read_app_config()
    if problem != 'busy':
        before = cfg.get(USED_KEY)
        save_app_config({USED_KEY: [*(before if isinstance(before, list) else ()), name]})


class Dot(QWidget):
    """The dot on *control*, shown while the control can be used."""

    def __init__(self, control: QWidget, name: str):
        super().__init__(control)
        self._name = name
        self.setAttribute(Qt.WidgetAttribute.WA_TransparentForMouseEvents)
        self.setFixedSize(SIZE, SIZE)
        control.installEventFilter(self)
        # A group of buttons is used by any of them.
        for button in ([control] if isinstance(control, QAbstractButton) else control.findChildren(QAbstractButton)):
            button.clicked.connect(self._use)
        if isinstance(control, QComboBox):
            control.activated.connect(self._use)
        self._place()
        self.setVisible(control.isEnabled())

    def _use(self, *_args) -> None:
        used(self._name)
        self.hide()
        self.deleteLater()

    def _place(self) -> None:
        control = self.parentWidget()
        rtl = control.layoutDirection() == Qt.LayoutDirection.RightToLeft
        self.move(0 if rtl else control.width() - SIZE, 0)
        self.raise_()

    def eventFilter(self, control, event):  # noqa: N802 - Qt API
        kind = event.type()
        if kind in (QEvent.Type.Resize, QEvent.Type.LayoutDirectionChange):
            self._place()
        elif kind == QEvent.Type.EnabledChange:
            self.setVisible(control.isEnabled())
        elif kind == QEvent.Type.MouseButtonPress and isinstance(control, QComboBox):
            self._use()                 # its list opens
        return False

    def paintEvent(self, _event):  # noqa: N802 - Qt API
        if self._name not in _marked:   # used in another window meanwhile
            return
        painter = QPainter(self)
        painter.setRenderHint(QPainter.RenderHint.Antialiasing)
        painter.setPen(QPen(QColor('#ffffff'), 1.5))
        painter.setBrush(QColor(theme.NEW_DOT))
        painter.drawEllipse(QRectF(self.rect()).adjusted(1, 1, -1, -1))
