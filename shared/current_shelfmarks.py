# -*- coding: utf-8 -*-
"""The manuscripts whose library has numbered them twice, and the number in use: ``current_shelfmarks.csv``.

``libraries.csv`` writes both numbers out under the library's name and does not say which is the old one:
Mosseri's "Ms. L 241" is "Ms. VII 173.3" now, the Freer's "Ms. F 43" is "Ms. F 1908.44QQ". The list is made from
FGP's shelf by ``scripts/build_current_shelfmarks.py``, which says when a manuscript is in it.
``shared/shown_shelfmark.py`` shows a listed number only where it is still one of the record's call numbers.

No Qt, no NiceGUI.
"""
from __future__ import annotations

import functools
import logging
from csv import Error, reader
from pathlib import Path

LOGGER = logging.getLogger(__name__)
_FILE = Path(__file__).with_name("current_shelfmarks.csv")


@functools.lru_cache(maxsize=1)
def listed() -> dict:
    """``{sys_id: the call number in use}``; empty where the file is missing or damaged: the shortest is shown
    then, and the catalogue, which asks this row by row, still loads."""
    try:
        with open(_FILE, encoding="utf-8", newline="") as f:
            rows = reader(f)
            if next(rows, None) != ["sys_id", "shelfmark"]:
                raise ValueError("not the list")
            return {sys_id: shelfmark for sys_id, shelfmark in rows}
    except (OSError, ValueError, Error) as e:          # ValueError: also bytes that are not UTF-8, a short row
        LOGGER.warning("%s could not be read, old numbers are shown: %s", _FILE.name, e)
        return {}


def current_shelfmark(sys_id) -> str:
    """The number in use of a record whose library has two for it; '' for every other."""
    return listed().get(str(sys_id or ""), "")
