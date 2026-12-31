# -*- coding: utf-8 -*-
"""The resolution of the John Rylands Library's photographs (Manchester), read from the ruler in each.

FGP's own figure (``computed_measurements.DisplayDPI``) is right for most of them, and for a few hundred it is
twice the real one, or half of it, and so are the lengths FGP measured on those photographs. Nothing in the
data tells them apart, and the camera had no one resolution to hold them to. But nearly every photograph has a
ruler of ten centimetres in it, with a long mark at each centimetre and a short one between, so the resolution
was read from the marks (2026-12-28).

``manchester_photo_dpi.csv`` has a row for each photograph FGP measured that could be given a size: its number
and the resolution by its ruler, or nothing where the ruler could not be read.
"""
from __future__ import annotations

import csv
import logging
from functools import lru_cache
from pathlib import Path
from typing import Optional

logger = logging.getLogger(__name__)

_FILE = Path(__file__).with_name("manchester_photo_dpi.csv")
_SAME = 0.06            # FGP's lengths are kept where its figure is this near the ruler's


@lru_cache(maxsize=1)
def _read() -> dict[str, Optional[int]]:
    try:
        with open(_FILE, encoding="utf-8", newline="") as file:
            return {row["fgp"]: int(row["dpi"]) if row["dpi"] else None for row in csv.DictReader(file)}
    except (OSError, KeyError, ValueError) as e:
        logger.error("The resolutions of Manchester's photographs could not be read: %s", e)
        return {}


def photo_dpi(fgp_image_number: str) -> Optional[int]:
    """The resolution of the photograph of this number, or None where it is not known."""
    return _read().get(str(fgp_image_number))


def right_lengths(page: dict, fgp: str, given: Optional[float]) -> dict:
    """*page*, what FGP measured on a photograph (*fgp*: 'C' and its number) for which it has the resolution
    *given*, with its lengths (``.._cm``, ``.._mm``), and what is counted to a length (``.._per10cm``), as they are
    by the ruler. Another library's page stays as it
    is; one whose ruler could not be read is flagged, as FGP flags those that are not to be relied on."""
    number = str(fgp or "").removeprefix("C")
    if number not in _read():
        return page
    real = photo_dpi(number)
    if not real or not given:
        return {**page, "flagged": True}
    if abs(given / real - 1) <= _SAME:
        return page
    times = given / real
    return {name: value if not value else value * times if name.endswith(("_cm", "_mm"))
            else value / times if name.endswith("_per10cm") else value for name, value in page.items()}
