# -*- coding: utf-8 -*-
"""What was improved in the texts, as this copy has it: the list of a release's main item in What's New, with the
numbers counted in the data and the examples that the data still has.

``shared/whats_new_stops.py`` writes the list (``Gain``, ``Look``). Here each gain's number is read from the data
it speaks of, so an update of the data brings its new number and its new examples with it, and one that takes a
page away takes its link away too. A gain whose data is not here, or has fewer than its text speaks of, is left
out. Both apps show the same (``web/pages/whats_new.py``, ``desktop/whats_new_window.py``), and their tours
offer the examples (``looks``).

Small reads of files that are open already; nothing is searched. Pure: no Qt, no NiceGUI.
"""
from __future__ import annotations

import logging
from typing import Callable, NamedTuple, Optional

from shared.whats_new_tour import Gain, Look, MainItem, in_language

logger = logging.getLogger(__name__)


class Shown(NamedTuple):
    """A gain of the list, as this copy has it."""
    gain: Gain
    count: int
    looks: tuple[Look, ...]

    def title(self, lang: str) -> str:
        return in_language(self.gain.title, lang).format(count=f'{self.count:,}')


# --- the numbers, and whether an example's page is there ------------------------------

def _readings() -> int:
    from shared.new_readings import open_readings
    readings = open_readings()
    return readings.count if readings is not None else 0


def _has_reading(uid: str) -> bool:
    from shared.new_readings import open_readings
    return bool(open_readings().get(uid))


def _new_pages() -> int:
    from shared.new_pages import opened
    pages = opened()
    return len(pages.placed()) if pages is not None else 0


def _is_new_page(uid: str) -> bool:
    from shared.new_pages import opened
    return uid in opened().placed()


def _corrected_pages() -> int:
    from shared.text_corrections import current
    corrections = current()
    return len(corrections.by_uid) if corrections is not None else 0


def _is_corrected(uid: str) -> bool:
    from shared.text_corrections import current
    return uid in current().by_uid


def _pgp_documents() -> int:
    from shared.document_service import get_pgp_service
    return get_pgp_service().count_documents()


def _pages_with_places() -> int:
    from shared.word_positions_service import get_word_positions_service
    service = get_word_positions_service()
    return int(service.meta('rows_page') or 0) if service.is_available() else 0


def _records_without_a_book() -> int:
    from shared.misbound_volumes import CORRECTIONS
    return len(CORRECTIONS)


#: By a gain's key: its number, and whether the data has the page an example is about.
COUNTS: dict[str, Callable[[], int]] = {
    'midrash-dicta': _readings,
    'new-pages': _new_pages,
    'other-manuscripts': _corrected_pages,
    'pgp': _pgp_documents,
    'word-places': _pages_with_places,
    'printed-books': _records_without_a_book,
}
HAS_PAGE: dict[str, Callable[[str], bool]] = {
    'midrash-dicta': _has_reading,
    'new-pages': _is_new_page,
    'other-manuscripts': _is_corrected,
}


def shown(main: Optional[MainItem]) -> list[Shown]:
    """The gains of *main* that this copy's data has, in their order. A count that fails leaves out its own gain only."""
    found = []
    for gain in main.gains if main is not None else ():
        try:
            count = COUNTS[gain.key]()
            if count >= gain.least:
                found.append(Shown(gain, count, tuple(
                    look for look in gain.looks if not look.uid or HAS_PAGE[gain.key](look.uid))))
        except Exception:  # noqa: BLE001 -- the list goes on without it
            logger.warning("What's New: %s could not be counted", gain.key, exc_info=True)
    return found


def looks(main: Optional[MainItem]) -> list[Look]:
    """The examples this copy can open, in the list's order."""
    return [look for one in shown(main) for look in one.looks]
