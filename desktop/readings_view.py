# -*- coding: utf-8 -*-
"""The newer readings (MiDRASH-Dicta, Dicta) in Browse and the Manuscript Viewer: a reading's item in the
"Version" chooser, when the page opens on it, and its search hits marked.

The chooser keeps the reading of the page it is for (``set_page``, before it is filled), so whatever
fills it again adds the reading above V0.8 (``add_automatic``). The choice is the website's
(``shared.new_readings.is_default``): a scholarly edition that would lead the page still does, the
reading comes before V0.8, and a search result opens on the text it was found in. Edit begins, as with
any version, from the text on screen.
"""
from __future__ import annotations

import re
from typing import Any, Dict, NamedTuple, Optional, Tuple

from desktop.widgets import mark_hits
from genizah_core import tr
from shared.new_readings import (SOURCES, found_in, is_default, name_of, only_inside_words, reading_for, row_reading,
                                 version_info, with_pointed)
from shared.text_corrections import published_text
from shared.transcription_credits import KIND_PENDING, KIND_USER, MIDRASH_V08_NAME, PUBLISHED_SOURCE

_HIT_RE = re.compile(r"\*([^*]+)\*")


class PageReading(NamedTuple):
    reading: Dict[str, Any]          # shared.new_readings.reading_for, with 'found' on a result's page
    phrase: Optional[str]            # the result's hit, on its own page
    phrases: Tuple[str, ...]         # what the search found, to be marked on any page
    pattern: Optional[str]


def set_page(combo, uid: Optional[str], *, snippet: Optional[str] = None, pattern: Optional[str] = None,
             found: Optional[str] = None, on_hit: bool = False) -> None:
    """The page *combo* is for from now on: its reading, and the search whose result it shows
    (*snippet*, *pattern*; *found*: the row's ``reading['in']``; *on_hit*: the page is the hit's own)."""
    combo.published = published_text(uid) if uid else None
    reading = reading_for(uid) if uid else None
    if not reading:
        combo.page_reading = None
        return
    phrases = tuple(p for p in _HIT_RE.findall(snippet or "") if p.strip())
    if on_hit:
        reading = found_in(reading, {"reading": {"in": found}})
    combo.page_reading = PageReading(reading, phrases[0] if on_hit and phrases else None, phrases, pattern)


def set_result_page(combo, uid: Optional[str], row: Optional[Dict[str, Any]], pattern: Optional[str]) -> None:
    """``set_page`` for the Manuscript Viewer: *row* is the result it shows."""
    row = row or {}
    set_page(combo, uid, snippet=row.get("snippet"), pattern=pattern, found=row_reading(row).get("in"),
             on_hit=bool(pattern) and not row.get("edition") and row.get("hit_page_uid", row.get("uid")) == uid)


def _held(combo) -> Optional[PageReading]:
    return getattr(combo, "page_reading", None)


def _item(held: PageReading) -> Dict[str, Any]:
    return {**version_info(held.reading), "content": held.reading["text"]}


def add_automatic(combo) -> None:
    """The page's automatic transcriptions at the end of *combo*: its reading, a corrected page's text as
    MiDRASH published it, and V0.8, unless the reading is all it has (shared/new_pages.py)."""
    held, published = _held(combo), getattr(combo, "published", None)
    if held:
        combo.addItem(name_of(held.reading), _item(held))
    if held and held.reading.get("only"):
        return
    if published:
        combo.addItem(f"{MIDRASH_V08_NAME} ({tr('Original')})", {"source": PUBLISHED_SOURCE, "content": published})
    combo.addItem(f"{MIDRASH_V08_NAME} ({tr('Corrected')})" if published else MIDRASH_V08_NAME, {"source": "original"})


def credited(combo, info: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """*info*, what a citation credits for the text *combo* names, which says too that it is corrected: MiDRASH's
    own text, of a corrected page (``transcription_credits.shown_info``, by the page the chooser is for). And what a
    reader corrected, where the page has no text of MiDRASH's."""
    held = _held(combo)
    if info and info.get("source") in (KIND_USER, KIND_PENDING) and held and held.reading.get("only"):
        return {**info, "of": version_info(held.reading)}
    data = combo.currentData() if combo is not None else None
    corrected = info is None and data == {"source": "original"} and getattr(combo, "published", None)
    return {**data, "corrected": True} if corrected else info


def offer(combo) -> None:
    """Put the page's reading above V0.8 in a chooser filled before the page was known."""
    held = _held(combo)
    if not held or find(combo) is not None:
        return
    at = next((i for i in range(combo.count()) if (combo.itemData(i) or {}).get("source") == "original"), 0)
    was = combo.blockSignals(True)
    combo.insertItem(at, name_of(held.reading), _item(held))
    if held.reading.get("only"):
        combo.removeItem(at + 1)
    combo.blockSignals(was)


def find(combo) -> Optional[int]:
    """Where the page's reading is in *combo*; None when it is not offered."""
    held = _held(combo)
    if not held:
        return None
    return next((i for i in range(combo.count()) if combo.itemData(i) == _item(held)), None)


def on_screen(combo) -> bool:
    """Does the chooser name the page's reading?"""
    return (combo.currentData() or {}).get("source") in SOURCES


def phrase(combo) -> Optional[str]:
    held = _held(combo)
    return held.phrase if held else None


def leads(combo, original: str, decision: Optional[Dict[str, Any]] = None,
          must_contain: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """Choose the page's reading in *combo* where the page opens on it, and return its item; None
    where another text leads. *decision*: ``choose_default_source``'s, once the page's scholarly
    sources are known."""
    at, held = find(combo), _held(combo)
    if at is None:
        return None
    decision = decision or {}
    hit = held.phrase or must_contain
    edition = bool(decision.get("eligible") and decision.get("source"))
    has_phrase = bool(decision.get("must_contain_matched")) and not only_inside_words(
        (decision.get("source") or {}).get("content"), held.reading, hit)
    if not is_default(held.reading, original or "", edition_leads=edition, edition_has_phrase=has_phrase, phrase=hit):
        return None
    was = combo.blockSignals(True)
    combo.setCurrentIndex(at)
    combo.setEnabled(True)
    combo.blockSignals(was)
    return combo.itemData(at)


def marked(combo, text: Optional[str]) -> Optional[str]:
    """*text* with the search's hits between ``*`` when it is the page's reading, its points and marks
    looked past; None for another text."""
    held = _held(combo)
    if not held or not text or text != held.reading["text"]:
        return None
    if not held.pattern:
        return text
    spans = []
    try:
        flags = re.IGNORECASE | (re.MULTILINE if "\\n" in held.pattern or "^" in held.pattern else 0)
        spans = [m.span() for m in re.finditer(held.pattern, text.replace("*", " "), flags) if m.end() > m.start()]
    except re.error:
        pass
    return mark_hits(text, with_pointed(text, spans, held.phrases), None)
