# -*- coding: utf-8 -*-
"""The search-mode signs: a sign before a query chooses its mode (``$ שלום`` is a Title search).

One table for every place that reads them:

* the engine's own prefix parsing (``shared/search_engine.py::parse_query_syntax``), which
  every search on the website and in the desktop app goes through;
* the website's /search box (``web/pages/search.py``), which switches its mode selector
  as the space after a sign is typed;
* the website's go-to boxes, the homepage box and the header box
  (``web/home_query.py::home_query_target``), which open /search in the sign's mode.

``%`` (the catalogue text search) is a sign only where that search is offered: the caller
says so (``catalog_served``; on the website ``web/catalog_assets.py::catalog_available``).

Pure (no app import), so both apps can share it. Tests: ``tests/test_search_mode_signs.py``.
"""
from __future__ import annotations

from typing import Optional, Tuple

from shared.query_clean import strip_format_chars, strip_leading_invisible

#: The mode the ``%`` sign chooses, offered only where the catalogue text search is served.
CATALOG_MODE = 'Catalog'

#: (sign, mode). Where one sign begins another, the longer comes first
#: (``???`` before ``??`` before ``?``). Where a mode has two, the one offered comes first
#: (``&`` before ``R``: the first is the one a box writes for the mode).
MODE_SIGNS: Tuple[Tuple[str, str], ...] = (
    ('???', 'variants_maximum'),
    ('??', 'variants_extended'),
    ('?', 'variants'),
    ('=', 'exact'),
    ('~', 'fuzzy'),
    ('/', 'Regex'),        # Advanced with its Regex switch on; still read (LEGACY_SIGNS)
    ('$', 'Title'),
    ('#', 'Shelfmark'),
    ('%', CATALOG_MODE),
    ('&', 'responsa'),     # Advanced (formerly Responsa): the same key on Hebrew and English keyboards
    ('R', 'responsa'),     # its old sign, still read (LEGACY_SIGNS)
)

#: Signs still read but no longer offered: the hints, tooltips and Help name the mode's other
#: sign. ``R`` was Advanced's (then Responsa's) only sign; a Hebrew keyboard types ר there.
#: ``/`` chose Regex, now the Advanced mode's Regex switch: it chooses Advanced with the switch on.
LEGACY_SIGNS = frozenset({'R', '/'})


def split_mode_sign(text: Optional[str], *, catalog_served: bool,
                    regex_box: bool = False) -> Tuple[Optional[str], str]:
    """``(mode, query)`` when *text* begins with a sign and a space, else ``(None, text)``.

    ``'$ שלום'`` -> ``('Title', 'שלום')``; ``'?? שלום'`` -> ``('variants_extended', 'שלום')``.
    The query is what follows, its leading spaces dropped, and may be empty (``'$ '`` chooses
    the mode alone, as typing it into the /search box does). A sign with no space after it
    (``'$שלום'``) is not split here: the /search box leaves it for the engine's own parsing.
    ``%`` counts only when *catalog_served*. A pasted direction mark or other invisible
    format character before the sign does not hide it (shared/query_clean.py); a Regex
    pattern after ``/`` is returned untouched.

    *regex_box*: the box is in Regex mode, so its text is a pattern: a sign is looked for in
    the text as it is, never past an invisible character (a pasted ``RLM + '= x'`` is the
    pattern's own), while a sign typed at its very start still switches the mode.
    """
    if not text:
        return None, text or ''
    visible = text if regex_box else strip_format_chars(text)
    lead = text if regex_box else strip_leading_invisible(text)   # the Regex sign is looked for here only: its
    for sign, mode in MODE_SIGNS:          # pattern is the reader's, never a cleaned one
        if mode == CATALOG_MODE and not catalog_served:
            continue
        source = lead if mode == 'Regex' else visible
        if source.startswith(sign + ' '):
            return mode, source[len(sign):].lstrip()
    return None, text
