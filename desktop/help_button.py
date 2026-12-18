# -*- coding: utf-8 -*-
"""The "?" that opens Help at a section, and F1 in a window of its own.

Search, Parallels Search and Browse by Shelfmark had the orange "?" (Help at their section); the
other tabs had only F1, which nothing on screen showed. And F1 is the main window's key: in a
window of its own (Settings, the Joins Lab, the Fragment Puzzle, Pick from the shelf) it did
nothing. ``help_button`` makes the "?", ``help_key`` the F1 of such a window; both open Help
through the main window's ``open_help_center``, found up the widget's parents (or among the
top-level windows, for a window opened without one).

The section is an id in Help.html, or a function returning one (a window whose section depends
on what it shows, such as the tab open in Settings).
"""
from __future__ import annotations

from PyQt6.QtGui import QKeySequence, QShortcut
from PyQt6.QtWidgets import QApplication, QPushButton

from genizah_core import tr

#: The orange round "?": a square of this side, with a radius of half of it. Qt drops a radius
#: larger than half the button's height, so the old style (radius 15 on a 30-wide button that the
#: style sheet left 16 high) drew a flat rectangle. ``margin: 0`` because a parent's style sheet
#: reaches its children: Lab Mode's panel gives every child a 5 px bottom margin, which would leave
#: the circle 19 px high.
HELP_BUTTON_SIZE = 24
HELP_BUTTON_STYLE = ("QPushButton { background-color: #f39c12; color: white; font-weight: bold; border: none; "
                     f"border-radius: {HELP_BUTTON_SIZE // 2}px; padding: 0; margin: 0; }}")


def shape_help_button(button: QPushButton) -> QPushButton:
    """``button`` as the orange round "?", the one look every "?" opening Help has."""
    button.setFixedSize(HELP_BUTTON_SIZE, HELP_BUTTON_SIZE)
    button.setStyleSheet(HELP_BUTTON_STYLE)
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
    """The orange "?" opening Help at ``section`` from ``widget``'s main window (``widget`` is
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
