# -*- coding: utf-8 -*-
"""Whether two manuscripts may be leaves of one book: pages written alike.

The scribe of a book kept to one written area, so its leaves agree in five things at once: the distance between
the lines (``shared/line_spacing.py``), the height of the letters, the width and the height of the written area
and the number of lines. FGP measured them (``computed_measurements`` in ``fjms_enrichment.db``).

Only a page that is WHOLE can be compared: what is left on a torn leaf is not the written area. A tear runs
through the writing or close to it, so a page counts when there is paper on all four sides of its writing,
``MARGIN_MM`` at the least; and, as with the line spacing, when another page of its manuscript says the same.
A fragment without such a page has no sign at all.

How often two manuscripts have a pair of pages within ``ALIKE`` in all five (2026-12-27):

    ============================================  ==========  ========  ==================
    pairs                                         both whole  of these  so, of all of them
    ============================================  ==========  ========  ==================
    leaves of one book (1,905)                      86%         63%          54%
    the same, on the look-alike lists (206)         89%         77%          68%
    known physical joins (306)                      46%         20%           9%
    look-alikes with no known join (60,000)         79%          8%           6%
    two manuscripts at random (30,000)              70%        1.5%           1%
    ============================================  ==========  ========  ==================

At 20% it is so for 21 of 100 look-alikes, too many to say anything. It is a sign for, never against: most
true physical joins, whose leaves are torn, do not have it.
"""
from __future__ import annotations

from functools import lru_cache
from typing import Any, Iterable, Mapping, Optional, Sequence

from shared.line_spacing import STEADY, page_writing

ALIKE = 1.10
MARGIN_MM = 5
_SAME = 1.03            # nearer than that, one page of a manuscript stands for both
_MOST = 60              # so many pages of one manuscript, no two the same, are enough

Page = tuple[float, float, float, float, float]    # line spacing, letters, written width and height (mm), lines


def _whole(row: Mapping[str, Any]) -> Optional[Page]:
    writing, margin, width = page_writing(row), row['least_margin_cm'], row['written_width_cm']
    if writing is None or margin is None or margin * 10 < MARGIN_MM or not width or width <= 0:
        return None
    return (*writing, width * 10, row['written_height_cm'] * 10, float(row['lines']))


def _alike(a: Sequence[float], b: Sequence[float], within: float) -> bool:
    return all(x <= y * within and y <= x * within for x, y in zip(a, b))


def whole_pages(rows: Iterable[Mapping[str, Any]]) -> list[list[float]]:
    """The written areas of a manuscript's whole pages (*rows*: ``FjmsService.get_line_pages_batch``), one for
    all those that are nearly the same; [] when it has none."""
    pages = [page for page in map(_whole, rows) if page]
    kept: list[Page] = []
    for i, page in enumerate(pages):
        if len(kept) == _MOST:
            break
        if not any(_alike(page, one, _SAME) for one in kept) and any(
                j != i and _alike(page, other, STEADY) for j, other in enumerate(pages)):
            kept.append(page)
    return [[round(value, 2) for value in page] for page in kept]


@lru_cache(maxsize=8192)
def _any_alike(own: tuple[Page, ...], others: tuple[Page, ...]) -> bool:
    return any(_alike(a, b, ALIKE) for a in own for b in others)


def similar_page(own: Iterable[Sequence[float]], others: Iterable[Sequence[float]]) -> bool:
    """Has one of the two manuscripts a whole page written as one of the other's is (``whole_pages`` of each)?"""
    return _any_alike(tuple(map(tuple, own)), tuple(map(tuple, others)))


__all__ = ['ALIKE', 'MARGIN_MM', 'similar_page', 'whole_pages']
