# -*- coding: utf-8 -*-
"""The "?" that opens Help at a section, and F1 in a window of its own.

Search, Parallels Search and Browse by Shelfmark had a "?" (Help at their section); the
other tabs had only F1, which nothing on screen showed. And F1 is the main window's key: in a
window of its own (Settings, the Joins Lab, the Fragment Puzzle, Pick from the shelf) it did
nothing. ``help_button`` makes the "?", ``help_key`` the F1 of such a window; both open Help
through the main window's ``open_help_center``, found up the widget's parents (or among the
top-level windows, for a window opened without one).

The section is an id in Help.html, or a function returning one (a window whose section depends
on what it shows, such as the tab open in Settings).
"""
from __future__ import annotations

from PyQt6.QtCore import QEvent, QObject
from PyQt6.QtGui import QKeySequence, QShortcut
from PyQt6.QtWidgets import QApplication, QPushButton

from genizah_core import tr

#: The round "?": a square of this side, with a radius of half of it. Qt drops a radius larger
#: than half the button's height, so the old style (radius 15 on a 30-wide button that the style
#: sheet left 16 high) drew a flat rectangle. ``margin: 0`` because a parent's style sheet reaches
#: its children: Lab Mode's panel gives every child a 5 px bottom margin, which would leave the
#: circle 15 px high.
HELP_BUTTON_SIZE = 20
#: An orange ring with a deeper orange "?", semibold, which read on a light and a dark window
#: alike; a pale orange inside under the mouse and with the keyboard focus. It was a filled orange
#: circle with a bold white "?", which stood out more than the buttons beside it.
HELP_RING = "#f39c12"
HELP_MARK = "#d97706"


def _help_style(side: int) -> str:
    return (
        f"QPushButton {{ background-color: transparent; color: {HELP_MARK}; font-weight: 600; "
        f"border: 1px solid {HELP_RING}; border-radius: {side // 2}px; padding: 0; margin: 0; }}"
        f"QPushButton:hover, QPushButton:focus {{ background-color: rgba(243, 156, 18, 40); border-color: {HELP_MARK}; }}"
        "QPushButton:pressed { background-color: rgba(243, 156, 18, 90); }")


HELP_BUTTON_STYLE = _help_style(HELP_BUTTON_SIZE)


class _KeepRound(QObject):
    """Measures the "?" again when its font changes (Settings > Text size, desktop/theme.py)."""

    def eventFilter(self, watched, event):  # noqa: N802 - Qt API
        if event.type() == QEvent.Type.FontChange:
            _fit_help_button(watched)
        return False


def _fit_help_button(button: QPushButton, side: int = 0) -> None:
    """``HELP_BUTTON_SIZE`` square, or the least the "?" needs where its font is larger (the text
    size's largest levels, a large system font): at a 20 pt system font the "?" was cut in a
    20 px circle. The radius follows the side, so the circle stays a circle. *side*, given, is
    taken as it is (the first look, before there is a style to measure the "?" in)."""
    if not side:
        hint = button.minimumSizeHint()
        side = max(HELP_BUTTON_SIZE, hint.width(), hint.height())
    if (button.minimumWidth(), button.maximumHeight()) != (side, side) or not button.styleSheet():
        button.setFixedSize(side, side)
        button.setStyleSheet(_help_style(side))


def shape_help_button(button: QPushButton) -> QPushButton:
    """``button`` as the round "?", the one look every "?" opening Help has."""
    _fit_help_button(button, HELP_BUTTON_SIZE)      # the look first: its border and padding are measured
    button.installEventFilter(_KeepRound(button))
    _fit_help_button(button)
    return button


def help_owner(widget):
    """The main window that opens Help: the first of ``widget`` and its parents with
    ``open_help_center``, else such a top-level window, a shown one first; None when there is
    none."""
    w = widget
    while w is not None:
        if hasattr(w, "open_help_center"):
            return w
        w = w.parentWidget()
    tops = [top for top in QApplication.topLevelWidgets() if hasattr(top, "open_help_center")]
    tops.sort(key=lambda top: not top.isVisible())
    return tops[0] if tops else None


def open_help(widget, section):
    """Help at ``section`` (an id, or a function returning one), from ``widget``'s main window."""
    owner = help_owner(widget)
    if owner is not None:
        owner.open_help_center(anchor=section() if callable(section) else section)


def help_button(widget, section):
    """The round "?" opening Help at ``section`` from ``widget``'s main window (``widget`` is
    the main window, or the tab or window the button is in)."""
    button = shape_help_button(QPushButton("?"))
    button.setToolTip(f"{tr('Help')} (F1)")
    button.setAccessibleName(tr("Help"))
    button.setAutoDefault(False)     # Enter in the window's fields never opens Help
    button.clicked.connect(lambda: open_help(widget, section))
    return button


def help_key(window, section):
    """F1 in ``window``, a window of its own, opening Help at ``section``."""
    shortcut = QShortcut(QKeySequence("F1"), window)
    shortcut.activated.connect(lambda: open_help(window, section))
    return shortcut
