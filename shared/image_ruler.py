# -*- coding: utf-8 -*-
"""The arithmetic of the scale bar, of the measuring tool on an image, and of two images at one scale. No user
interface.

The desktop's (``desktop/image_scale.py``, ``desktop/image_measure.py``, ``desktop/joins_pair.py``); the website does
the same sums in the browser (``web/static/js/image_scale.js``), and ``tests/test_image_ruler.py`` holds the two to the
same numbers. The length of a bar is chosen here for the Fragment Puzzle too (``shared/puzzle_true_size.py``).

A place on an image is in shares of its width, along it and down it: the same place on a small preview and on the
full image, and what ``shared/line_measure.py`` gives the lines of writing in.
"""
from __future__ import annotations

import re
from decimal import ROUND_HALF_UP, Decimal
from math import atan2, degrees, hypot
from typing import Any, Callable, Mapping, NamedTuple, Optional, Sequence

from shared.line_spacing import possible_spacing
from shared.word_positions import aspect_agrees

Place = tuple[float, float]

LENGTHS = (1, 2, 5, 10, 20, 50, 100)        # what a bar may stand for, in millimetres
#: How many scales set by hand are kept; the oldest go first.
MOST_KEPT = 300

_TYPED = re.compile(r"\d*\.?\d+", re.ASCII)
_COUNTED = re.compile(r"\d{1,2}", re.ASCII)
_NLI_IMAGE = re.compile(r"\bFL(\d+)", re.IGNORECASE)
_IIIF_SIZE = re.compile(r"/[^/]+/[^/]+/!?[\d.]+/(?:default|native|color|gray|bitonal)\.\w+$")


def width_mm(size: Any, width: float, height: float) -> Optional[float]:
    """How many millimetres the width of an image of *width* by *height* pixels covers (*size*: a
    ``shared.image_scale.PhotoSize``), or None: its proportions are not this photograph's."""
    if size is None or width <= 0 or height <= 0:
        return None
    if aspect_agrees(size.width_mm / size.height_mm, width, height):
        return size.width_mm
    if aspect_agrees(size.height_mm / size.width_mm, width, height):        # a quarter turn
        return size.height_mm
    return None


def bar_for(pixels_per_mm: float, room: float, most: float) -> Optional[tuple[int, float]]:
    """The longest bar that fits in *room*, else the shortest there is: (its millimetres, its pixels). None where
    even that is over *most*."""
    if not pixels_per_mm > 0:
        return None
    fits = [mm for mm in LENGTHS if mm * pixels_per_mm <= room]
    mm = fits[-1] if fits else LENGTHS[0]
    return (mm, mm * pixels_per_mm) if mm * pixels_per_mm <= most else None


def share(a: Place, b: Place) -> float:
    """The length of a line between two places, as a share of the image's width."""
    return hypot(b[0] - a[0], b[1] - a[1])


def angle(a: Place, b: Place) -> float:
    """A line's angle to the horizontal, 0 to 90: of its two ends as they are seen, in pixels of the screen."""
    return degrees(atan2(abs(b[1] - a[1]), abs(b[0] - a[0])))


def fixed(value: float, digits: int) -> str:
    """The number with so many digits, a half rounded up, as JavaScript's ``toFixed`` writes it."""
    return str(Decimal(value).quantize(Decimal(1).scaleb(-digits), rounding=ROUND_HALF_UP))


def in_cm(mm: float) -> str:
    return fixed(mm / 10, 2 if mm < 10 else 1)


def length_text(mm: float, cm: str) -> str:
    """"12.3 cm", *cm* the word for it."""
    return f"{in_cm(mm)} {cm}"


def bar_text(mm: int, cm: str, small: str) -> str:
    """"5 cm", or "5 mm" for one under a centimetre."""
    return f"{mm} {small}" if mm < 10 else f"{mm // 10} {cm}"


def typed_mm(text: str) -> Optional[float]:
    """A length typed in centimetres, as millimetres; None for anything else."""
    typed = text.strip().replace(",", ".", 1)
    return float(typed) * 10 if _TYPED.fullmatch(typed) and float(typed) > 0 else None


def typed_gaps(text: str) -> int:
    """How many gaps between lines of writing a line drawn over them covers, as typed: two at least, for one alone
    may be a third off. 0 for anything else."""
    typed = text.strip()
    return int(typed) if _COUNTED.fullmatch(typed) and int(typed) >= 2 else 0


def spacing_of(long: float, mm: float, gaps: int) -> Optional[float]:
    """The distance from one line of writing to the next, in millimetres: a line drawn over *gaps* of them, *long* as a
    share of the image's width, which covers *mm*. None for what cannot be one."""
    return long * mm / gaps if gaps and possible_spacing(long * mm / gaps) else None


class Side(NamedTuple):
    """One of two images shown at one scale. ``one``: its pixels to the millimetre at no zoom; ``fit``: the zoom at
    which it is whole in its view; ``least`` and ``most``: how far it can be zoomed."""
    one: float
    fit: float
    least: float
    most: float


def together(sides: Sequence[Side], wanted: float = 0) -> float:
    """The scale two images are shown at, in pixels to the millimetre: *wanted*, as far as both can be zoomed; 0: the
    largest at which both are whole."""
    k = wanted if wanted > 0 else min(side.fit * side.one for side in sides)
    k = min(k, *(side.most * side.one for side in sides))
    return max(k, *(side.least * side.one for side in sides))


def photograph_of(address: str) -> str:
    """An image's address without the size it is asked for in: one for a page's small preview and its full image.
    The National Library's is known by its number, whichever of its servers gives it. '' for no address."""
    address = (address or "").strip()
    number = _NLI_IMAGE.search(address) if "nli.org.il" in address.lower() else None
    return f"nli FL{number.group(1)}" if number else _IIIF_SIZE.sub("", address)


class KeptScales:
    """The scales set by hand: for each photograph the millimetres its width covers, and its proportions, for the
    same address may one day give another image. *read* and *write*: where they are kept, as one dictionary."""

    def __init__(self, read: Callable[[], Any], write: Callable[[dict], Any], now: Callable[[], float]) -> None:
        self._read, self._write, self._now = read, write, now

    def _all(self) -> dict[str, Mapping[str, Any]]:
        got = self._read()
        return dict(got) if isinstance(got, Mapping) else {}

    def get(self, photograph: str, aspect: float) -> Optional[float]:
        one = self._all().get(photograph)
        try:
            return float(one["mm"]) if one and one["mm"] > 0 and aspect_agrees(one["aspect"], aspect, 1) else None
        except (KeyError, TypeError, ValueError):       # not as it was written here
            return None

    def set(self, photograph: str, mm: float, aspect: float) -> None:
        kept = {**self._all(), photograph: {"mm": mm, "aspect": aspect, "at": self._now()}}
        newest = sorted(kept, key=lambda one: (kept[one] or {}).get("at") or 0, reverse=True)[:MOST_KEPT]
        self._write({one: kept[one] for one in newest})

    def drop(self, photograph: str) -> None:
        self._write({one: kept for one, kept in self._all().items() if one != photograph})


__all__ = ["LENGTHS", "MOST_KEPT", "KeptScales", "Place", "Side", "angle", "bar_for", "bar_text", "fixed", "in_cm",
           "length_text", "photograph_of", "share", "spacing_of", "together", "typed_gaps", "typed_mm", "width_mm"]
