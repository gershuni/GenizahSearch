# -*- coding: utf-8 -*-
"""The dated lines of the web What's New menu, each release's shown for 30 days.

12.0.0: two lines (the desktop app's lean installer, and the simpler search modes), until
``SHOWN_UNTIL``. 12.1.0: one line (the navigation bar for Parallels Search results on Browse),
until ``BAR_SHOWN_UNTIL``. 12.2.0: one line (the video tour, its chapters on the Start page),
until ``TOUR_SHOWN_UNTIL``. 12.3.0: one line (the new Settings page, defaults for a new search),
until ``SETTINGS_SHOWN_UNTIL``. 12.4.0: one line (Browse's reading mode, the Quick View
improvements), until ``READING_SHOWN_UNTIL``. Newest on top. They leave the menu by themselves after their date;
nothing needs to be deployed for that.

The unread dot's key gets ``KEY_SUFFIX`` for good, not only while the lines are shown: the
dot compares the key as a string with the one a reader dismissed, so a suffix that went away
with the lines would light the dot again, for nothing new, on the day they leave.
"""

from __future__ import annotations

from datetime import date

SHOWN_UNTIL = date(2027, 1, 9)
KEY_SUFFIX = '+12.0.0'
BAR_SHOWN_UNTIL = date(2027, 1, 9)
BAR_KEY_SUFFIX = '+12.1.0'
TOUR_SHOWN_UNTIL = date(2027, 1, 10)
TOUR_KEY_SUFFIX = '+12.2.0'
SETTINGS_SHOWN_UNTIL = date(2027, 1, 11)
SETTINGS_KEY_SUFFIX = '+12.3.0'
READING_SHOWN_UNTIL = date(2027, 1, 12)
READING_KEY_SUFFIX = '+12.4.0'


def _today() -> date:
    return date.today()


def shown() -> bool:
    """Whether the 12.0.0 lines are in the menu today."""
    return _today() <= SHOWN_UNTIL


def bar_shown() -> bool:
    """Whether the 12.1.0 line is in the menu today."""
    return _today() <= BAR_SHOWN_UNTIL


def tour_shown() -> bool:
    """Whether the 12.2.0 line is in the menu today."""
    return _today() <= TOUR_SHOWN_UNTIL


def settings_shown() -> bool:
    """Whether the 12.3.0 line is in the menu today."""
    return _today() <= SETTINGS_SHOWN_UNTIL


def reading_shown() -> bool:
    """Whether the 12.4.0 line is in the menu today."""
    return _today() <= READING_SHOWN_UNTIL


def whats_new_suffix() -> str:
    """What the dated lines add to the unread dot's key (for good; see the module docstring)."""
    return KEY_SUFFIX + BAR_KEY_SUFFIX + TOUR_KEY_SUFFIX + SETTINGS_KEY_SUFFIX + READING_KEY_SUFFIX
