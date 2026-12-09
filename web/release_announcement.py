# -*- coding: utf-8 -*-
"""The 12.0.0 lines of the web What's New menu, shown for 30 days from the release.

Two lines (the desktop app's lean installer, and the simpler search modes), newest on top.
They leave the menu by themselves after ``SHOWN_UNTIL``; nothing needs to be deployed for that.

The unread dot's key gets ``KEY_SUFFIX`` for good, not only while the lines are shown: the
dot compares the key as a string with the one a reader dismissed, so a suffix that went away
with the lines would light the dot again, for nothing new, on the day they leave.
"""

from __future__ import annotations

from datetime import date

SHOWN_UNTIL = date(2027, 1, 9)
KEY_SUFFIX = '+12.0.0'


def _today() -> date:
    return date.today()


def shown() -> bool:
    """Whether the 12.0.0 lines are in the menu today."""
    return _today() <= SHOWN_UNTIL


def whats_new_suffix() -> str:
    """What the 12.0.0 lines add to the unread dot's key (for good; see the module docstring)."""
    return KEY_SUFFIX
