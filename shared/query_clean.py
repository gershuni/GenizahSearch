# -*- coding: utf-8 -*-
"""Invisible characters removed from a typed or pasted search query.

Text copied from a word processor, a web page or a PDF often carries characters that
are not seen. ``str.strip()`` keeps them, and a query that held one never matched the
plain word in the transcriptions: the verifier's pattern is built from the term as
given, so every candidate was dropped and the search said "0 results". A mark before
the query also hid a mode sign (``=``, ``?``, ``%`` ...), which is read with
``startswith``.

A named set, not the whole Unicode category Cf:

* removed: the bidi marks, embeddings, overrides and isolates (U+200E, U+200F,
  U+061C, U+202A-U+202E, U+2066-U+2069), the word joiner (U+2060), the byte-order
  mark (U+FEFF) and the soft hyphen (U+00AD);
* the zero-width space (U+200B) marks a word boundary: between two words it is a
  space (``שלום<ZWSP>עולם`` is the two words), at an edge of the query it is removed,
  and the whitespace around it collapses to one space;
* the joiners ZWNJ (U+200C) and ZWJ (U+200D) can belong to an Arabic-script spelling:
  one is kept when both its neighbours are Arabic-script letters (or marks), and
  removed anywhere else (an edge, beside a Hebrew letter).

The rule is "remove what is named", not "remove a category": every other format
character (Unicode category Cf: U+180E, the tag characters U+E0001-U+E007F, the
interlinear annotation marks U+FFF9-U+FFFB, the invisible operators U+2061-U+2064 ...)
is left alone.

There is no NFC here: the search index's text and its ``content_search`` field
(``shared/text_normalize.py::strip_search_diacritics``) are not NFC-normalized.

A Regex pattern is never cleaned (deleting a character changes the pattern: a class
holding only a literal ZWNJ would become ``[]``). The engine cleans a query only in
the other modes; the search boxes, which read the query before its mode is known,
use ``clean_query``, which drops the invisible characters at its START only (so the
mode sign is seen and a query of marks alone is empty) and leaves the rest to the
engine.

Pure (stdlib only). Callers: ``SearchEngine.execute_search`` / ``execute_search_leg``
(every mode but Regex) / ``parse_query_syntax`` (to find the sign) /
``metadata_search_ids`` / ``words_occur``, ``shared/search_mode_signs.py::split_mode_sign``,
and ``clean_query`` where the search boxes of both apps and the public API read the query.
Tests: ``tests/test_query_clean.py``.
"""
from __future__ import annotations

import re
import unicodedata

ZWSP = '​'
ZWNJ = '‌'
ZWJ = '‍'

#: Removed wherever they are.
REMOVED = frozenset(
    ['‎', '‏', '؜', '⁠', '﻿', '­']
    + [chr(c) for c in range(0x202A, 0x202F)]
    + [chr(c) for c in range(0x2066, 0x206A)])

#: Every character this module treats as invisible.
INVISIBLE = REMOVED | {ZWSP, ZWNJ, ZWJ}

_REMOVED_RE = re.compile('[' + ''.join(sorted(REMOVED)) + ']')
_ZWSP_EDGE_RE = re.compile(r'^[\s​]*​[\s​]*|[\s​]*​[\s​]*$')
_ZWSP_RUN_RE = re.compile(r'[\s​]*​[\s​]*')
_LEADING_RE = re.compile('^[\\s' + ''.join(sorted(INVISIBLE)) + ']+')

_ARABIC_RANGES = ((0x0600, 0x06FF), (0x0750, 0x077F), (0x0870, 0x08FF),
                  (0xFB50, 0xFDFF), (0xFE70, 0xFEFF))


def _is_arabic_letter(ch: str) -> bool:
    """An Arabic-script letter or mark (the joiners' only legitimate neighbours)."""
    if not ch:
        return False
    cp = ord(ch)
    return (any(lo <= cp <= hi for lo, hi in _ARABIC_RANGES)
            and unicodedata.category(ch)[0] in 'LM')


def _resolve_joiners(text: str) -> str:
    if ZWNJ not in text and ZWJ not in text:
        return text
    out = []
    for i, ch in enumerate(text):
        if ch in (ZWNJ, ZWJ):
            before = text[i - 1] if i > 0 else ''
            after = text[i + 1] if i + 1 < len(text) else ''
            if not (_is_arabic_letter(before) and _is_arabic_letter(after)):
                continue
        out.append(ch)
    return ''.join(out)


def strip_format_chars(text):
    """*text* (a query in any mode but Regex) with the invisible characters handled as the
    module docstring says. Anything that is not a non-empty string is returned as given."""
    if not text or not isinstance(text, str) or text.isascii():
        return text
    text = _REMOVED_RE.sub('', text)
    if ZWSP in text:
        text = _ZWSP_RUN_RE.sub(' ', _ZWSP_EDGE_RE.sub('', text))
    return _resolve_joiners(text)


def strip_leading_invisible(text):
    """*text* without the whitespace and invisible characters at its start, nothing else
    changed: what a mode sign is looked for in, and what follows a Regex sign."""
    if not text or not isinstance(text, str):
        return text
    return _LEADING_RE.sub('', text)


def clean_query(text, regex=False) -> str:
    """A search box's query: the invisible characters and whitespace at its start dropped,
    the whitespace at its end; the rest is the engine's, which knows the mode. The drop-in
    replacement for ``text.strip()`` where a query is read. A query of such characters
    alone is empty. None reads as ''.

    *regex*: the box is in Regex mode already (chosen in the mode selector, or by the live
    "/ " shortcut, which has removed the sign): its text is a pattern, read exactly as
    ``.strip()`` read it -- outer whitespace only, never an invisible character."""
    if regex:
        return (text or '').strip()
    return (strip_leading_invisible(text or '') or '').rstrip()


def clean_words(words):
    """A list of words (a search's NOT-words) with each word cleaned and the words left
    empty dropped. None or an empty list is returned as given."""
    if not words:
        return words
    out = []
    for w in words:
        if isinstance(w, str):
            out.extend((strip_format_chars(w) or '').split())   # a ZWSP inside is a word boundary
        elif w:
            out.append(w)
    return out
