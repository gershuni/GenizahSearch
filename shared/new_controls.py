# -*- coding: utf-8 -*-
"""Which controls are marked as new, for a while after the release that brought them.

A stop of What's New (``shared/whats_new_stops.py``) that names controls in ``mark`` has them marked in
the app: an amber dot, on the website the control's icon in amber too. It asks nothing of the reader:

- the mark leaves a control once the reader uses it, and every control ``MARK_DAYS`` days after the
  release;
- in one part of an app (a stop's ``area``) at most ``MOST`` stops are marked at once, the first in the
  file's order; the next one's turn comes when one of them was used.

Each app keeps which controls its reader used: the website in their browser
(``web/new_controls.py``), the desktop in the program's settings (``desktop/new_controls.py``).
"""
from __future__ import annotations

from collections import Counter
from collections.abc import Collection, Iterable
from datetime import date
from typing import Optional

from shared.whats_new_history import HISTORY
from shared.whats_new_tour import Stop

#: How many days after its release a control is new.
MARK_DAYS = 30
#: How many stops are marked at once in one part of an app.
MOST = 3


def released_on(version: str) -> Optional[date]:
    """The day *version* came out; None for one with no entry in the version history yet, as in a preview."""
    day = next((entry['date'] for entry in HISTORY if entry['version'] == version), None)
    return date.fromisoformat(day) if day else None


def still_new(found: Iterable[Stop], today: date) -> list[Stop]:
    """Those of *found* that have controls to mark, and whose release is not older than ``MARK_DAYS``."""
    out = []
    for stop in found:
        if stop.mark:
            day = released_on(stop.version)
            if day is None or (today - day).days <= MARK_DAYS:
                out.append(stop)
    return out


def to_mark(new: Iterable[Stop], used: Collection[str]) -> list[str]:
    """The controls to mark now, for a reader who has used *used*. (The website's script does the same in
    the browser.)"""
    out: list[str] = []
    marked: Counter[str] = Counter()
    for stop in new:
        left = [name for name in stop.mark if name not in used]
        if left and marked[stop.area] < MOST:
            marked[stop.area] += 1
            out += left
    return out
