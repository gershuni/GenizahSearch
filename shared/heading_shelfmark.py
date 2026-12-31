# -*- coding: utf-8 -*-
"""The shelfmark a website page about a record is headed with, where its shelfmark has no number (2026-12-14).

``libraries.csv`` gives each record several call numbers, and both apps showed the shortest as the
record's shelfmark (``MetadataManager._load_csv_bank``). For 652 records the shortest has no number:
it names a collection, not the record. 539 Manchester records were all ``Gaster, Moses Collection``
(each is ``Gaster Printed series <n>``); others ``Ms. Kaufmann GEN``, ``XXI``. Their pages on the
website had the same title, heading and description, and Google took them for copies of one another
("Duplicate, Google chose different canonical than user", reported 2026-12-14).

Since 2026-12-30 the shelfmark itself is the holding library's own number where the catalogue writes it
out under the library's name (``shared/shown_shelfmark.py``), in both apps. That covers all 563 records
below, with the same number, so today's catalogue gets no heading from here; this stays for a record
whose own number the catalogue does not write out so.

``headings`` gives such a record a heading: its one numbered call number, when it has exactly one and
no other record of its library holds it (563 records, measured 2026-12-14: Manchester 539, HAS 19,
Mosseri 4, NLI 1). Only the website's pages about the record name it so: Browse's heading, title,
description and structured data, and the plain record page (``heading_for``). The shelfmark itself
is not changed here: lookup, the Shelfmark search, joins, lists, exclusions, the CUDL identity, the
desktop app, results and exports keep it, and the record page lists it among the other call numbers.

What the rule keeps:

* **Only a shelfmark with no digit.** One with a number is a shelfmark, even where several records
  share it (JTS ``Ms. 2852`` for each ``ENA 2852.<n>``). Choosing among such a record's other call
  numbers showed numbers the catalogue itself contradicts (a British Library ``Or. 10578S`` beside its
  own ``Or. 10578G``; a Sassoon record headed with the Lehmann Foundation's number), so those stay.
* **Exactly one numbered call number.** A record with two (HAS ``Kaufmann GEN 36`` and ``GEN 446``)
  keeps its shelfmark: the catalogue does not say which comes first.
* **A number of its own:** no other record of the same library holds it (``key``). Libraries are
  apart: ``Ms. 13`` of Tel Aviv University and of the Hungarian Academy are different manuscripts.
* **Only a plain call number** (``plain``): never an image file name (``MSR1912_Color.tif``), a
  printed catalogue's reference (``Catalogue Brumer Rab. 1894``), or a form that writes out an owner
  or institution before the number (``Halpern, Joseph 16``, ``The University of Manchester Library
  Gaster Printed series 205``); the page names the library itself.
* **The same number written another way is the same call number:** ``key`` drops case, spacing, a
  leading ``Ms.`` and an institution written out before ``Ms.``.

Pure: standard library only, no I/O.
"""
from __future__ import annotations

import re
from collections import Counter
from typing import Mapping, Optional

# An institution written out before the call number: ``<head> Ms. <rest>`` (``Library of the Hungarian
# Academy of Sciences Ms. Kaufmann GEN 36``), searched for in the call number casefolded with single
# spaces. One linear search: ``key`` runs on every call number of a library with a candidate.
_MS_AFTER_HEAD = re.compile(r"[, ]ms\.? ")
# What makes a call number not plain (``plain``): an image file's name, a printed catalogue's
# reference, and, before the first digit, a comma (an owner's name) or an institution's name.
_FILE_NAME = re.compile(r"\.(?:tiff?|jpe?g|png|pdf)$|_", re.IGNORECASE)
_CATALOGUE = re.compile(r"^catalog(?:ue)?\b", re.IGNORECASE)
_BEFORE_DIGIT = re.compile(r"\D*")
_INSTITUTION_WORD = re.compile(
    r"^the\b|\b(?:library|seminary|university|institute|academy|college|foundation|museum)\b", re.IGNORECASE)
_DIGIT = re.compile(r"\d")


def _folded(variant: str) -> str:
    return " ".join((variant or "").split()).casefold()


def key(variant: str) -> str:
    """What two call numbers must share to be the same: no case, single spaces, no institution
    written out before ``Ms.`` and no leading ``Ms.``."""
    text = _folded(variant)
    m = _MS_AFTER_HEAD.search(text)
    if m:
        text = text[m.start() + 1:]
    if text.startswith("ms. "):
        return text[4:]
    if text.startswith("ms "):
        return text[3:]
    return text


def plain(variant: str) -> bool:
    """True when ``variant`` is a call number as a reader cites it: not a file name, a catalogue
    reference, or one with an owner or institution written out before its number."""
    if not variant or _FILE_NAME.search(variant) or _CATALOGUE.match(variant):
        return False
    head = _BEFORE_DIGIT.match(variant).group(0)
    return "," not in head and not _INSTITUTION_WORD.search(head) and not _MS_AFTER_HEAD.search(_folded(variant))


def headings(bank: Mapping[str, dict]) -> dict[str, str]:
    """``{sys_id: heading}`` for the records of ``bank`` that get one; the rest left out.

    ``bank`` has ``MetadataManager.csv_bank``'s shape: per sys_id ``shelfmark`` (the one
    shown), ``library_code`` and ``call_numbers_raw`` (every call number, stripped, or None). Only
    the libraries with a candidate are read for who else holds its number.
    """
    candidates: dict[str, tuple[str, str, str]] = {}
    for sid, data in bank.items():
        shelf = data.get("shelfmark") or ""
        if not shelf or _DIGIT.search(shelf):
            continue
        numbered: dict[str, str] = {}
        for variant in data.get("call_numbers_raw") or ():
            if variant and _DIGIT.search(variant) and plain(variant):
                numbered.setdefault(key(variant), variant)
        if len(numbered) == 1:
            (k, variant), = numbered.items()
            candidates[sid] = (data.get("library_code") or "", k, variant)
    if not candidates:
        return {}
    wanted: dict[str, set] = {}
    for lib, k, _variant in candidates.values():
        wanted.setdefault(lib, set()).add(k)
    holders: Counter = Counter()
    for data in bank.values():
        keys = wanted.get(data.get("library_code") or "")
        if not keys:
            continue
        for k in {key(v) for v in (data.get("call_numbers_raw") or ()) if v and _DIGIT.search(v)}:
            if k in keys:
                holders[(data.get("library_code") or "", k)] += 1
    return {sid: variant for sid, (lib, k, variant) in candidates.items() if holders[(lib, k)] == 1}


def heading_for(row: Optional[Mapping], shown: str) -> str:
    """What a page names the record of catalogue ``row`` with where it would show ``shown``: the
    record's heading (``heading_shelfmark``, set by ``MetadataManager._load_csv_bank``) when ``shown``
    is its numberless catalogue shelfmark, otherwise ``shown`` itself (an address's own shelfmark, an
    NLI one, a record with no heading)."""
    if row and shown and shown == row.get("shelfmark"):
        return row.get("heading_shelfmark") or shown
    return shown


def record_heading(meta_mgr, sys_id: str, shown: str) -> str:
    """``heading_for`` for record ``sys_id`` of ``meta_mgr``'s catalogue: what a website page names it
    with where it would show ``shown``. No catalogue, or a record not in it: ``shown``."""
    bank = getattr(meta_mgr, "csv_bank", None)
    try:
        row = bank.get(sys_id) if bank is not None and sys_id else None
    except Exception:  # a catalogue being replaced: the page keeps what it shows
        row = None
    return heading_for(row, shown)
