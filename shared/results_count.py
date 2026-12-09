# -*- coding: utf-8 -*-
"""How a results count is worded, once for both apps.

"133 Results, in 113 shelfmarks" / "133 תוצאות, ב־113 מספרי מדף": the results, and the
shelfmarks (catalogue records, sys_ids) they are in, which are what Search within searches.
One shelfmark can hold several results, so the two numbers differ.

- One is singular: "1 Result", "in 1 shelfmark", "Searching within 1 shelfmark".
- A list that leaves matches out says "+" on both numbers and stays plural:
  "1+ Results, in 1+ shelfmarks".

Each function takes the visitor's ``tr``: the website translates per visitor, the desktop
through ``genizah_core.tr``.
"""
from __future__ import annotations

from typing import Callable

Tr = Callable[[str], str]


def number(n: int, capped: bool = False, sep: bool = False) -> str:
    """A count as shown: "25,000" with *sep*, "+" after it when the list was cut off."""
    text = f"{n:,}" if sep else str(n)
    return text + "+" if capped else text


def results_text(n: int, tr: Tr, capped: bool = False, sep: bool = False) -> str:
    """"12 Results", "1+ Results", or "1 Result"."""
    if n == 1 and not capped:
        return tr("1 Result")
    return f"{number(n, capped, sep)} {tr('Results')}"


def in_shelfmarks_text(shelfmarks: int, tr: Tr, capped: bool = False, sep: bool = False) -> str:
    """"in 113 shelfmarks", "in 1+ shelfmarks", or "in 1 shelfmark"; '' for none."""
    if not shelfmarks:
        return ""
    if shelfmarks == 1 and not capped:
        return tr("in 1 shelfmark")
    return tr("in {} shelfmarks").format(number(shelfmarks, capped, sep))


def results_in_text(n: int, shelfmarks: int, tr: Tr, capped: bool = False, sep: bool = False) -> str:
    """The count line: "133 Results, in 113 shelfmarks" (no shelfmarks: "133 Results")."""
    where = in_shelfmarks_text(shelfmarks, tr, capped, sep)
    return results_text(n, tr, capped, sep) + (", " + where if where else "")


def searching_within_text(shelfmarks: int, tr: Tr, capped: bool = False, sep: bool = False) -> str:
    """The badge after Search within: "Searching within 113 shelfmarks" (one: singular)."""
    if shelfmarks == 1 and not capped:
        return tr("Searching within 1 shelfmark")
    return f"{tr('Searching within')} {number(shelfmarks, capped, sep)} {tr('shelfmarks')}"
