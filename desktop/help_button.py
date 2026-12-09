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

#: The orange round "?" the Search, Parallels Search and Browse tabs have had.
HELP_BUTTON_STYLE = ("background-color: #f39c12; color: white; font-weight: bold; "
                     "border-radius: 15px;")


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
    button = QPushButton("?")
    button.setFixedWidth(30)
    button.setStyleSheet(HELP_BUTTON_STYLE)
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
