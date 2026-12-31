# -*- coding: utf-8 -*-
"""Names of the Friedberg bibliography, set right for the reader: ``bibliography_names.csv``.

The list reached us with a "?" where a letter had a dot, a line or an accent ("Hama?ranut", "hebr?isch"), and has
some articles by their Hebrew name in one row and by their English one in another. The file, made by
``scripts/build_bibliography_names.py``, gives the first their letters (``whole``) and each of the second the other's
name (``other``). No Qt, no NiceGUI.
"""
from __future__ import annotations

import functools
import logging
import re
from csv import Error, reader
from pathlib import Path
from typing import Optional

LOGGER = logging.getLogger(__name__)
_FILE = Path(__file__).with_name("bibliography_names.csv")
HEADER = ["listed", "name", "other"]


def squeezed(name: Optional[str]) -> str:
    """A name as the file has it: one space between words, no full stop at its end."""
    return re.sub(r"\s+", " ", name or "").strip(" .")


@functools.lru_cache(maxsize=1)
def _listed() -> dict:
    """{a name as the list has it: (with its letters or '', in the other language or '')}; empty where the file is
    missing or damaged: the names are then shown as the list has them."""
    try:
        with open(_FILE, encoding="utf-8", newline="") as f:
            rows = reader(f)
            if next(rows, None) != HEADER:
                raise ValueError("not the list")
            return {listed: (name, other) for listed, name, other in rows}
    except (OSError, ValueError, Error) as e:          # ValueError: also bytes that are not UTF-8, a short row
        LOGGER.warning("%s could not be read, names are shown as listed: %s", _FILE.name, e)
        return {}


@functools.lru_cache(maxsize=1)
def _others() -> dict:
    """``other`` by the name with its letters too."""
    return {known: other for listed, (name, other) in _listed().items() if other for known in (listed, name) if known}


def whole(name: Optional[str]) -> Optional[str]:
    """*name* with the letters it lost; as it was given where nothing is known of it."""
    found = _listed().get(squeezed(name)) if name and "?" in name else None
    if not found or not found[0]:
        return name
    return found[0] + "." * (name.rstrip().endswith(".") and not found[0].endswith("."))        # "Guill?n, F."


def other(name: Optional[str]) -> str:
    """The article's name in the other language, '' where the list has only this one."""
    return _others().get(squeezed(name), "")
