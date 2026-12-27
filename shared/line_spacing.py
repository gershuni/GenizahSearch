# -*- coding: utf-8 -*-
"""How far apart the lines of two manuscripts stand: a sign for, or against, their being one.

FGP measured the writing of each page: how many lines, how high the written area is and how high the letters
are (``computed_measurements`` in ``fjms_enrichment.db``). From these comes the distance from one line to the
next. A single measurement is often wrong (a torn page, a line missed), so only a STEADY page speaks: one of
``MIN_LINES`` lines or more, with another such page of the manuscript that says the same. A manuscript with
none is "not measured".

Two manuscripts are compared by the closest pair of their steady pages, since a codex may change its ruling.
How often that pair is within each bound (2026-12-27; pages as above):

    ==============================================  =====  =====  =====  =====
    pairs                                            15%    25%    35%    50%
    ==============================================  =====  =====  =====  =====
    known physical joins (525)                       91.2   95.4   97.1   99.4
    leaves of one codex (2,639)                      93.4   97.3   98.7   99.7
    known joins on the look-alike lists (348)        98.3   99.7  100    100
    look-alikes with no known join (60,000)          62.1   76.3   85.3   92.8
    two manuscripts at random (30,000)               43.3   57.7   68.7   80.0
    ==============================================  =====  =====  =====  =====

So "similar" says little and is no more than a sign, and "different" is kept for what joins almost never are:
of 100 true joins it is wrong for 3. Between the two there is no verdict, only the numbers. The height of the
letters separates no better, and asking for both loses more joins; the length of the lines, the width of the
page and the number of lines are not used at all, for a torn leaf has less of each.

Where the reader's own fragment has no steady page they may measure it themselves, over a few gaps between its
lines. On 1,684 pages the average of 2, 3, 5 and 10 gaps in a row was off the page's own by more than 20, 15, 11
and 6% in one case of 50, and there is one page to compare, not the closest of several. So the bounds are wider:
similar within 20%, different past 45%, which is wrong for as few of the true joins as above (2-3 of 100 physical
ones, 1 of 300 on the look-alike lists).
"""
from __future__ import annotations

from bisect import bisect_left
from dataclasses import dataclass
from functools import lru_cache
from typing import Any, Iterable, Mapping, Optional

MIN_LINES = 8
STEADY = 1.15           # two pages of one manuscript say the same: by this factor at most
SIMILAR = 1.15          # two manuscripts: similar up to here,
DIFFERENT = 1.35        # different from here on
BY_HAND = (1.20, 1.45)  # the same two where the reader measured their own fragment
_POSSIBLE_MM = (1, 40)

SIMILAR_SPACING, NO_VERDICT, NOT_MEASURED, DIFFERENT_SPACING = 'similar', 'between', 'unmeasured', 'different'
#: The order the sort puts them in: what is not known stands before what is known to be different.
VERDICTS = (SIMILAR_SPACING, NO_VERDICT, NOT_MEASURED, DIFFERENT_SPACING)


@dataclass(frozen=True)
class SpacingMatch:
    """How a manuscript's line spacing stands to the reader's fragment's, and the two in millimetres (none
    when it was not measured). *similar_page*: its whole page is written alike too (``shared/same_book.py``)."""
    verdict: str
    own_mm: Optional[float] = None
    other_mm: Optional[float] = None
    similar_page: bool = False


def page_writing(row: Mapping[str, Any]) -> Optional[tuple[float, float]]:
    """(line spacing, letter height) of one measured page in millimetres; None where they are not to be relied on."""
    lines, written_cm, letters = row['lines'], row['written_height_cm'], row['letter_height_mm']
    if row['flagged'] or not lines or lines < MIN_LINES or not written_cm or not letters or letters <= 0:
        return None
    spacing = (written_cm * 10 - letters) / (lines - 1)
    return (spacing, letters) if _POSSIBLE_MM[0] < spacing < _POSSIBLE_MM[1] else None


def possible_spacing(mm: Any) -> Optional[float]:
    """*mm*, a line spacing the reader measured, as a number of millimetres; None for what cannot be one."""
    good = isinstance(mm, (int, float)) and not isinstance(mm, bool) and _POSSIBLE_MM[0] < mm < _POSSIBLE_MM[1]
    return round(float(mm), 2) if good else None


def steady_spacings(rows: Iterable[Mapping[str, Any]]) -> list[float]:
    """The line spacings, in millimetres, of a manuscript's steady pages (*rows*:
    ``FjmsService.get_line_pages_batch``), each once, from the smallest."""
    pages = sorted(page for page in map(page_writing, rows) if page)

    def agree(a: tuple[float, float], b: tuple[float, float]) -> bool:
        return b[0] <= a[0] * STEADY and max(a[1], b[1]) <= min(a[1], b[1]) * STEADY

    steady = set()
    for i, page in enumerate(pages):
        for other in pages[i + 1:]:
            if other[0] > page[0] * STEADY:
                break
            if agree(page, other):
                steady.update((page[0], other[0]))
    return sorted({round(spacing, 2) for spacing in steady})


@lru_cache(maxsize=8192)
def _closest(own: tuple[float, ...], others: tuple[float, ...], by_hand: bool) -> SpacingMatch:
    pairs = [(max(a, b) / min(a, b), a, b) for a in own for i in (bisect_left(others, a),)
             for b in others[max(0, i - 1):i + 1]]
    apart, a, b = min(pairs)
    similar, different = BY_HAND if by_hand else (SIMILAR, DIFFERENT)
    return SpacingMatch(SIMILAR_SPACING if apart <= similar else DIFFERENT_SPACING if apart > different
                        else NO_VERDICT, a, b)


def compare_spacings(own: Iterable[float], others: Iterable[float], *, by_hand: bool = False) -> Optional[SpacingMatch]:
    """The closest pair of the two manuscripts' steady pages (``steady_spacings`` of each). *by_hand*: *own* is
    the reader's measurement. None when the reader's own fragment, *own*, was not measured: then there is
    nothing to compare with."""
    own, others = tuple(own), tuple(others)
    if not own:
        return None
    return _closest(own, others, by_hand) if others else SpacingMatch(NOT_MEASURED)
