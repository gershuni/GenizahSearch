# -*- coding: utf-8 -*-
"""What the Joins Lab says of its results' line spacing and written area beside those of the reader's fragment: the
words, the sort's and the filter's answers, and the reader's own measurement of a fragment FGP did not measure. No
user interface; ``tr`` is the caller's translator. Neither is known of every fragment, which is said where the
results are sorted or filtered by them.

What is similar and what is different: ``shared/line_spacing.py``, ``shared/same_book.py``. The desktop's lab uses
this (``desktop/joins_measures.py``); the website's ``web/components/line_spacing.py`` says and does the same with its
own copy, and ``tests/test_lab_measures.py`` holds the two together.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, replace
from functools import lru_cache
from typing import Any, Callable, Iterable, Iterator, Mapping, Optional

from shared.line_spacing import (
    DIFFERENT_SPACING, NO_VERDICT, NOT_MEASURED, SIMILAR_SPACING, SpacingMatch, compare_spacings, computed_spacings,
    possible_spacing, steady_spacings,
)
from shared.same_book import similar_page, whole_pages

logger = logging.getLogger(__name__)

Translate = Callable[[str], str]

#: How many of a search's results are computed where FGP has no line spacing: the first ones, some 10 ms each.
MOST_COMPUTED = 300
WORDS = {SIMILAR_SPACING: 'Similar line spacing', NO_VERDICT: 'Line spacing',
         DIFFERENT_SPACING: 'Different line spacing', NOT_MEASURED: 'Line spacing not measured'}
#: Said once, for all the results: with nothing to compare them with they have no marks.
OWN_NOT_MEASURED = 'Line spacing was not measured on your fragment.'
OWN_BY_HAND = "Your fragment's line spacing: {n} mm, measured by you."
SAME_BOOK = 'Similar page: perhaps the same book'
UNREAD = 'The catalogue data could not be read: the filters that need it are not applied.'
#: What an order by similar page says where there is nothing to order by.
NO_WHOLE_PAGE = 'No whole page of your fragment was measured: there is no similar page to sort by.'
#: How much of the Genizah has them. The first is also each mark's tooltip.
SPACING_NOTE = ('Line spacing is the distance from one line of writing to the next. It is known for about a third of '
                'the Genizah fragments at most: one that was not measured may match too.')
PAGE_NOTE = ('Similar pages are looked for only among the fragments with a whole page that was measured, about a sixth of '
             'the Genizah fragments.')
HIDDEN = 'Hidden for a different line spacing: {n}'
STAY = 'Fragments that were not measured stay.'
#: The filter's box, with how many results it hides or would hide (the website's words too); its tooltip says the
#: whole of it.
HIDE = 'Hide a different line spacing ({n})'
HIDE_WHOLE = 'Hide fragments with a different line spacing'
#: The orders that need the measurements (``shared.joins_lab.ORDERS``).
MEASURED_ORDERS = ('spacing', 'book')


def _numbers(match: SpacingMatch, tr: Translate) -> str:
    first, *middle, last = tr('{n} mm, yours {own}').format(
        n=f'{match.other_mm:.1f}', own=f'{match.own_mm:.1f}').split(' ')
    # On a narrow card the line breaks between the two, not inside one.
    return f"{first}\u00a0{' '.join(middle)}\u00a0{last}"


def spacing_text(match: Optional[SpacingMatch], tr: Translate) -> str:
    """"Similar line spacing: 8.1 mm, yours 7.9"; '' while nothing is known."""
    if match is None:
        return ''
    words = tr(WORDS[match.verdict])
    return words if match.verdict == NOT_MEASURED else f'{words}: {_numbers(match, tr)}'


def spacing_cell(match: Optional[SpacingMatch], tr: Translate) -> str:
    """The same under the table's own heading "Line spacing": "Similar: 8.1 mm, yours 7.9"."""
    if match is None or match.verdict == NOT_MEASURED:
        return '—'
    words = {SIMILAR_SPACING: tr('Similar') + ': ', DIFFERENT_SPACING: tr('Different') + ': '}
    return words.get(match.verdict, '') + _numbers(match, tr)


def page_cell(match: Optional[SpacingMatch], tr: Translate) -> str:
    """Under the table's heading "Same book?"."""
    return tr('Similar page') if match is not None and match.similar_page else '—'


@dataclass(frozen=True)
class Writing:
    """The line spacings of a manuscript's steady pages and the written areas of its whole ones; empty where none
    was measured. *looked*: its lines were gone over too, or there was no need."""
    spacings: tuple = ()
    pages: tuple = ()
    looked: bool = True


@lru_cache(maxsize=8192)
def _computed(sys_id: str, lines: Any, nli: Any, fjms: Any) -> tuple[tuple[float, ...], ...]:
    return computed_spacings(sys_id, lines=lines, nli=nli, fjms=fjms)


def _lines_and_photos() -> Optional[tuple[Any, Any]]:
    """What the line spacing is computed from; None where the lines are not served."""
    from shared.nli_crossref_service import get_nli_crossref_service
    from shared.word_positions_service import get_word_positions_service
    lines = get_word_positions_service()
    return (lines, get_nli_crossref_service(thread_safe=True)) if lines.is_available() else None


def read_writing(sys_ids: Iterable[str], fjms: Any, stopped: Callable[[], bool] = lambda: False) -> Iterator[dict[str, Writing]]:
    """The writing of each of *sys_ids*, off the window's thread, in two goes: what FGP measured, and then what is
    computed for the first of those it has no steady page of, which takes longer. The first of *sys_ids*, the
    reader's own fragment, is whole in the first go: nothing can be said of the others before it is known. Nothing at
    all comes where the measurements cannot be read, which is not the same as none measured."""
    ids = list(dict.fromkeys(sys_ids))
    rows = fjms.get_line_pages_batch(ids) if ids else None
    if rows is None:
        return

    def writing(sys_id: str, computed: tuple = ()) -> Writing:
        own = rows.get(sys_id, ())
        return Writing(tuple(steady_spacings(own, computed)), tuple(map(tuple, whole_pages(own))))
    read = {sys_id: writing(sys_id) for sys_id in ids}
    without = [sys_id for sys_id in ids if not read[sys_id].spacings]
    try:
        served = _lines_and_photos() if without else None
        if served is not None and without[0] == ids[0]:
            read[ids[0]] = writing(ids[0], _computed(ids[0], *served, fjms))
    except Exception:
        logger.warning('line spacing: the lines could not be read', exc_info=True)
        served = None
    if served is None:
        yield read
        return
    left = [sys_id for sys_id in without if sys_id != ids[0]]
    now = left[:MOST_COMPUTED - (len(without) - len(left))]
    not_yet = {sys_id: replace(read[sys_id], looked=False) for sys_id in left}
    more = {sys_id: not_yet.pop(sys_id) for sys_id in now}
    yield {sys_id: not_yet.get(sys_id, found) for sys_id, found in read.items() if sys_id not in more}
    try:
        for sys_id in now:
            if stopped():
                return
            more[sys_id] = writing(sys_id, _computed(sys_id, *served, fjms))
    except Exception:
        logger.warning('line spacing: the lines could not be read', exc_info=True)
    if more:
        yield more


class LabMeasures:
    """One lab's. *fragment* gives the sys_id of the reader's fragment."""

    def __init__(self, fragment: Callable[[], Optional[str]]) -> None:
        self._fragment = fragment
        self._read: dict[str, Writing] = {}
        self._by_hand: Optional[tuple[str, float]] = None      # the last fragment measured by the reader, and its mm
        self.hide_different = False                             # the filter

    # -- what is known ------------------------------------------------------------------------------

    def take(self, read: Optional[Mapping[str, Writing]]) -> None:
        self._read.update(read or {})

    def clear(self) -> None:
        """Another fragment: what was read is given up. The reader's own measurement stays with its fragment."""
        self._read.clear()

    def unread(self, sys_ids: Iterable[str]) -> list[str]:
        """The fragment and those of *sys_ids* whose measurements are not at hand, or were not looked for in their
        lines."""
        return [one for one in dict.fromkeys((self._fragment() or '', *sys_ids))
                if one and not (one in self._read and self._read[one].looked)]

    @property
    def _stored(self) -> Optional[Writing]:
        return self._read.get(self._fragment() or '')

    @property
    def by_hand(self) -> Optional[float]:
        """The reader's own measurement of the fragment, in millimetres; only where there is no other."""
        sys_id, mm = self._by_hand or (None, None)
        stored = self._stored
        return mm if sys_id and sys_id == self._fragment() and stored is not None and not stored.spacings else None

    @property
    def own(self) -> Optional[tuple]:
        """The fragment's own spacings: () when it was not measured, None while that is not known."""
        if self.by_hand:
            return (self.by_hand,)
        return None if self._stored is None else self._stored.spacings

    def of(self, sys_id: str) -> Optional[SpacingMatch]:
        """How a manuscript's line spacing stands to the fragment's, and whether a page of it is written alike;
        None: nothing to say of it."""
        own, other = self.own, self._read.get(sys_id)
        match = compare_spacings(own, other.spacings, by_hand=bool(self.by_hand)) if own and other is not None else None
        if match is not None and similar_page(self._stored.pages, other.pages):
            return replace(match, similar_page=True)
        return match

    def is_different(self, sys_id: str) -> bool:
        """What the filter hides. What is not known never is."""
        match = self.of(sys_id)
        return match is not None and match.verdict == DIFFERENT_SPACING

    # -- the reader's own measurement ---------------------------------------------------------------

    def measured(self, mm: Any, sys_id: Optional[str] = None) -> bool:
        """The reader measured the line spacing of the fragment (*sys_id*: which one that was): whether it was taken.
        What cannot be a line spacing, or is of another fragment, is not."""
        good, fragment = possible_spacing(mm), self._fragment()
        if not good or not fragment or (sys_id is not None and sys_id != fragment):
            return False
        self._by_hand = (fragment, good)
        return True

    def forget_measured(self) -> None:
        self._by_hand = None

    # -- what the lab says --------------------------------------------------------------------------

    def own_text(self, tr: Translate) -> str:
        """Over the results: the fragment was not measured, or what the reader measured; '' where FGP measured it."""
        if self.by_hand:
            return tr(OWN_BY_HAND).format(n=f'{self.by_hand:.1f}')
        return tr(OWN_NOT_MEASURED) if self.own == () else ''

    def filter_note(self, tr: Translate) -> str:
        """What the filter's box adds: whom it never hides, or why it can hide none."""
        return tr(OWN_NOT_MEASURED if self.own == () else STAY)

    def notes(self, order: Optional[str], tr: Translate, *, ready: bool, hidden: int) -> list[str]:
        """What else is said over the results. *ready*: whether the measurements were asked for and the answer
        came; *hidden*: how many results the filter leaves out of those the others keep."""
        own = self.own
        if own is None:
            return [tr(UNREAD)] if ready and (self.hide_different or order in MEASURED_ORDERS) else []
        said = [tr(PAGE_NOTE if self._stored.pages else NO_WHOLE_PAGE)] if order == 'book' else []
        if own and (self.hide_different or order == 'spacing'):
            said.append(tr(SPACING_NOTE))
        if own and self.hide_different:
            said.append(tr(HIDDEN).format(n=hidden))
        return said

    # -- kept with the lab's session ----------------------------------------------------------------

    def to_state(self) -> dict:
        return {'hide_spacing': self.hide_different, 'own_spacing': list(self._by_hand) if self._by_hand else None}

    def from_state(self, state: Mapping[str, Any]) -> None:
        self.hide_different = state.get('hide_spacing') is True
        kept = state.get('own_spacing')
        good = isinstance(kept, (list, tuple)) and len(kept) == 2 and isinstance(kept[0], str) and kept[0]
        mm = possible_spacing(kept[1]) if good else None
        self._by_hand = (kept[0], mm) if mm else None


__all__ = ['LabMeasures', 'OWN_NOT_MEASURED', 'PAGE_NOTE', 'SAME_BOOK', 'SPACING_NOTE', 'Writing', 'page_cell',
           'read_writing', 'spacing_cell', 'spacing_text']
