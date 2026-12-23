"""A result filter's three ways to read its text: exact phrase, all the words, any of the words.

A user asked to filter search results by "תענית או תעניות או צום או צומות" in one go. The text
filters applied to a result list after the search have a mode beside their text (the title's
first, which named this module):

* ``PHRASE`` (ביטוי מדויק, the default): the text as typed is one case-insensitive
  substring of the title (or shelfmark, library, snippet...) -- what the filter always did,
  commas included.
* ``ALL_WORDS`` (כל המילים): every term is in it.
* ``ANY_WORD`` (אחת המילים): at least one term is.

In the two word modes the terms are the words, split on spaces; when the text holds a comma,
the commas split it instead, so a term may be several words ("צום גדליה, תענית"), as most
shelfmarks are ("T-S 12, ENA 2"). Quotation
marks group nothing: Hebrew titles hold them inside words (שו"ת, ר"ת). Each term is still a
substring, so "תענית" does not find "תעניות". Hebrew is compared as typed: nothing here
normalizes niqqud or other marks.

One rule for the title box of the website's Filter Results panel (web/pages/search.py), every
text column of the desktop Search table (desktop/result_view.py) and of the desktop Parallels
Search tree (desktop/comp_view_filter.py). "Does not contain" negates the mode's verdict: with "any of
the words" it hides a title holding any of them, with "all the words" one holding all.
"""
from __future__ import annotations

PHRASE = 'phrase'
ALL_WORDS = 'all'
ANY_WORD = 'any'
TITLE_MODES = (PHRASE, ALL_WORDS, ANY_WORD)

# The modes' names as both apps show them (translated in shared/genizah_translations.py).
MODE_LABELS = {PHRASE: 'Exact phrase', ALL_WORDS: 'All words', ANY_WORD: 'Any of the words'}

# The line both apps show for the word modes.
WORD_MODES_HINT = 'Words are separated by spaces; for terms of several words, separate them with commas'


def title_mode(mode: str | None) -> str:
    """*mode* if it is one of the three, else PHRASE (an old saved rule has none)."""
    return mode if mode in TITLE_MODES else PHRASE


def title_terms(needle: str | None, mode: str | None = PHRASE) -> list[str]:
    """The terms the filter text holds under *mode*, in order, empty ones dropped."""
    text = (needle or '').strip()
    if not text:
        return []
    if title_mode(mode) == PHRASE:
        return [text]
    parts = text.split(',') if ',' in text else text.split()
    return [p.strip() for p in parts if p.strip()]


def title_matches(title: str | None, needle: str | None, mode: str | None = PHRASE) -> bool:
    """Whether *title* passes the filter text *needle* read under *mode* (case-insensitive).

    A text with no term in it looks for nothing: True."""
    terms = title_terms(needle, mode)
    if not terms:
        return True
    haystack = (title or '').lower()
    hits = (t.lower() in haystack for t in terms)
    return all(hits) if title_mode(mode) == ALL_WORDS else any(hits)
