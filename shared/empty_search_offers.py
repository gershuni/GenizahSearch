# -*- coding: utf-8 -*-
"""What a text search that found nothing offers next, and in which order (pure).

The website's empty state (``web/pages/search_input_notice.py::render_empty_state_actions``)
and the desktop's (``desktop/empty_search_offers.py``) draw these, in the same order (no Qt
and no NiceGUI here).

Offered only after a text search (Exact, Variants, Fuzzy) with a query: Variants unless the
search ran in a Variants mode, Fuzzy unless it ran in Fuzzy, Advanced with ``#`` before the
first word (the word with grammatical prefixes too) for a query of Hebrew words, the catalogue
where it is served and ready, and Parallels Search where letter-level parallels are served and
the query is long enough to be searched as a passage there.

The order depends on the query; it follows an analysis of searches that found nothing:

* a letter in Latin, Greek or Arabic script: Catalog, Fuzzy, Variants;
* otherwise (Hebrew): Fuzzy, Variants, Advanced, Catalog;
* Parallels Search first for a query of ``PASSAGE_FIRST_WORDS`` words or more, else right
  after Fuzzy's place in that order (whether or not Fuzzy itself is offered).

Tests: ``tests/test_search_empty_state.py``.
"""
from __future__ import annotations

import re
import unicodedata
from typing import Optional, Tuple

from shared.passage_normalize import norm_stream_fast
from shared.passage_policy import ORDINARY_PAIR
from shared.search_box_input import TEXT_MODES

VARIANTS = 'variants'
FUZZY = 'fuzzy'
CATALOG = 'Catalog'
ADVANCED = 'responsa'   # the Advanced mode's value
PARALLELS = 'parallels'

#: The letters a query needs before Parallels Search can match it at all: the ordinary pair's
#: span. ``/parallels`` reads only ``text`` (no passage-length parameter), so its Passage
#: length is Normal, whose least span is this (``PassagePolicy.least_span``).
PASSAGE_MIN_LETTERS = ORDINARY_PAIR[0]

#: A query of this many words or more is more likely a pasted passage than a phrase.
PASSAGE_FIRST_WORDS = 8

_OTHER_SCRIPTS = ('LATIN', 'GREEK', 'ARABIC')

_ORDER_OTHER = (CATALOG, FUZZY, VARIANTS)
_ORDER_HEBREW = (FUZZY, VARIANTS, ADVANCED, CATALOG)

#: Hebrew words only (letters, the quote marks of an abbreviation, spaces): a query Advanced
#: reads as the same words, with no sign or wildcard of its own.
_HEBREW_WORDS_RE = re.compile(r'[\u05d0-\u05ea\s\'"\u05f3\u05f4]+')


def query_script(query: Optional[str]) -> str:
    """``'other'`` when *query* holds a letter in Latin, Greek or Arabic script, else
    ``'hebrew'``."""
    for ch in query or '':
        if unicodedata.category(ch).startswith('L'):
            name = unicodedata.name(ch, '')
            if name.startswith(_OTHER_SCRIPTS):
                return 'other'
    return 'hebrew'


def word_count(query: Optional[str]) -> int:
    """The query's words, split at whitespace."""
    return len((query or '').split())


def passage_letters(query: Optional[str]) -> int:
    """The letters Parallels Search reads in *query*: its own normalizer's stream
    (``shared/passage_normalize.py``: Hebrew letters, finals folded, nothing else)."""
    return len(norm_stream_fast(query or ''))


def advanced_query(query: Optional[str]) -> str:
    """*query* as the Advanced offer runs it: ``#`` before the first word, so it is found
    with a grammatical prefix too (ו, ה, ב, כ, ל, מ, ש: שלום also finds ושלום, השלום)."""
    return '#' + (query or '').strip()


def offers_advanced(query: Optional[str]) -> bool:
    """True for a query of Hebrew words whose first word has two letters or more."""
    words = (query or '').split()
    return (bool(words) and bool(_HEBREW_WORDS_RE.fullmatch(query.strip()))
            and len(norm_stream_fast(words[0])) >= 2)


def offer_order(mode: Optional[str], query: Optional[str], *, catalog_offered: bool,
                parallels_offered: bool = False) -> Tuple[str, ...]:
    """The offers after a search in page mode *mode* for *query* found nothing, in the order
    shown: ``'variants'``, ``'fuzzy'``, ``'responsa'`` (Advanced, run as ``advanced_query``),
    ``'Catalog'`` (the page modes they set) and ``'parallels'`` (a link to Parallels Search). Nothing after a mode other than Exact,
    Variants or Fuzzy, or for an empty query."""
    if mode not in TEXT_MODES or not (query or '').strip():
        return ()
    order = list(_ORDER_OTHER if query_script(query) == 'other' else _ORDER_HEBREW)
    if word_count(query) >= PASSAGE_FIRST_WORDS:
        order.insert(0, PARALLELS)
    else:
        order.insert(order.index(FUZZY) + 1, PARALLELS)
    out = []
    for target in order:
        if target == VARIANTS and mode.startswith('variants'):
            continue
        if target == FUZZY and mode == 'fuzzy':
            continue
        if target == CATALOG and not catalog_offered:
            continue
        if target == ADVANCED and not offers_advanced(query):
            continue
        if target == PARALLELS and not (parallels_offered
                                        and passage_letters(query) >= PASSAGE_MIN_LETTERS):
            continue
        out.append(target)
    return tuple(out)


def rerun_box_text(query: str, target: str) -> str:
    """What the search box is given to run *query* again in the page mode *target*: the query
    as it is, unless the page's sign parsing (``SearchEngine.parse_query_syntax``, the table
    ``shared/search_mode_signs.py::MODE_SIGNS``) would read a sign at its start -- then
    *target*'s own sign and a space before it (``? ?abc``: Variants, the query ``?abc``).
    In Advanced (``responsa``) the page reads no sign at all (``#`` is its own syntax there:
    ``parse_query_syntax(responsa_mode=True)``), so the query goes in as it is."""
    from shared.search_mode_signs import MODE_SIGNS
    if target == 'responsa':
        return query
    signs = {mode: sign for sign, mode in reversed(MODE_SIGNS)}
    reads_a_sign = any(query.startswith(sign) and (not sign.isalpha() or query[len(sign):][:1].isspace())
                       for sign, _mode in MODE_SIGNS)
    if not reads_a_sign or target not in signs:
        return query
    return f'{signs[target]} {query}'
