# -*- coding: utf-8 -*-
"""Hebrew text normalization helpers -- nikud stripping and diacritic folding.

Extracted from genizah_core.py (v8.3.0 God-File Decomposition).
genizah_core.py retains permanent same-object re-export shims so all
existing ``from genizah_core import ...`` callers continue working unchanged.

Dependencies: stdlib only (re). Zero Config, zero LOGGER, zero genizah_core.
"""

import re

# The whole block U+0591-U+05CF: points, cantillation AND the four word separators below.
# Only strip_nikud_joining_words uses it (genizah_core re-exports this object unchanged).
NIKUD_PATTERN = re.compile("[\u0591-\u05CF]")

# Hebrew punctuation inside that block. They separate words; none is part of a word.
MAQAF = "\u05BE"
PASEQ = "\u05C0"
SOF_PASUQ = "\u05C3"
NUN_HAFUKHA = "\u05C6"
WORD_SEPARATORS = MAQAF + PASEQ + SOF_PASUQ + NUN_HAFUKHA

# The block without the separators: the combining marks (points, cantillation, upper and
# lower dots, qamats qatan) and the unassigned U+05C8-U+05CF, as NIKUD_PATTERN had them.
HEBREW_MARKS_PATTERN = re.compile("[\u0591-\u05BD\u05BF\u05C1\u05C2\u05C4\u05C5\u05C7-\u05CF]")

# A gap: one or more separators, with every space or tab before, between and after them
# (never a line break). Matched after the marks are gone, so a point between two separators
# (``א־ְ־ב``) does not split one gap into two.
_SEPARATOR_GAP = re.compile("[ \t]*[{0}](?:[ \t]*[{0}])*[ \t]*".format(WORD_SEPARATORS))
# What the hebword tokenizer keeps inside a token (shared/search_tokenizer.py): two of these
# on either side of a separator would fuse into one word if the separator just vanished.
_IN_WORD = re.compile("[\\w\u0590-\u05FF\u0300-\u036F'\"\\[\\]]")
_SEPARATOR_SPACES = str.maketrans({ch: " " for ch in WORD_SEPARATORS})


def _separator_gap(match) -> str:
    text, start, end = match.string, match.start(), match.end()
    before = text[start - 1] if start else "\n"
    after = text[end] if end < len(text) else "\n"
    if before in "\r\n" or after in "\r\n":
        return ""  # at a line edge: no stray space
    if _IN_WORD.match(before) and _IN_WORD.match(after):
        return " "  # על־פי -> על פי
    if " " in match.group() or "\t" in match.group():
        return " "  # beside punctuation, where the text itself had a space: keep one
    return ""  # beside punctuation with no space (הדבר׃) -> הדבר)): it separates by itself


#: Alef and lamed written as one sign, and the two letters it stands for.
ALEF_LAMED, ALEF_LAMED_LETTERS = "\uFB4F", "\u05D0\u05DC"


def spell_alef_lamed(text: str) -> str:
    """*text* with alef-lamed written as one sign (U+FB4F) in its two letters, as the transcriptions that are
    searched have it. A page's text keeps the sign: this is for what is looked up in them."""
    return text.replace(ALEF_LAMED, ALEF_LAMED_LETTERS) if text else text


def strip_nikud(text: str) -> str:
    """Remove Hebrew points and cantillation marks; keep words apart at the separators.

    The combining marks of U+0591-U+05CF are deleted first. The four word separators in that
    block, maqaf (U+05BE), paseq (U+05C0), sof pasuq (U+05C3) and nun hafukha (U+05C6), are
    not marks. A gap -- one or more separators with all the spaces and tabs before, between and
    after them -- becomes:

    - nothing at a line edge (start or end of the text, or beside a line break);
    - one space between two word characters, so ``על־פי`` reads as the two words ``על פי``,
      the same as the phrase written with a space;
    - beside punctuation, one space if the gap held a space or tab, else nothing
      (``הדבר׃)`` -> ``הדבר)``, ``א ־ (ב)`` -> ``א (ב)``).

    So a gap never leaves more than one space, and line breaks are never touched. Whitespace
    with no separator in it is left as it is. Geresh and gershayim (U+05F3, U+05F4) are
    outside the block and stay.
    """
    if not text:
        return text
    text = HEBREW_MARKS_PATTERN.sub("", text)
    if any(ch in text for ch in WORD_SEPARATORS):
        text = _SEPARATOR_GAP.sub(_separator_gap, text)
    return text


def strip_nikud_joining_words(text: str) -> str:
    """The old ``strip_nikud``: deletes everything in U+0591-U+05CF, the word separators too,
    so ``על־פי`` becomes the one word ``עלפי``.

    Kept only where an index or a cache was built with it and a change would desynchronise
    queries from stored data: the Lab fingerprints (``genizah_core.encode_word_shmidman`` and
    Lab Mode's tokens), the editions index's ``search_fold`` and the novelty gate's
    ``normalize_free_text``. Everything else uses :func:`strip_nikud`.
    """
    if not text:
        return text
    return NIKUD_PATTERN.sub("", text)


def separate_words(text: str, keep: str = "") -> str:
    """*text* with each word separator (maqaf, paseq, sof pasuq, nun hafukha) not in *keep*
    turned into a space. Same length, so a match position in the result is a position in
    *text*: for tokenizers that report where each word came from."""
    if not text:
        return text
    if keep:
        return text.translate({ord(ch): " " for ch in WORD_SEPARATORS if ch not in keep})
    return text.translate(_SEPARATOR_SPACES)


# Matches combining diacritical marks (U+0300-U+036F), apostrophe variants (ASCII and curly),
# the ASCII double-quote (U+0022 -- the common typed substitute for Hebrew gershayim in
# abbreviations), and Hebrew geresh (U+05F3), gershayim (U+05F4), curly quotes (U+2018/U+2019).
# Does NOT match Hebrew nikud (U+05B0-U+05C7).
# Expressed via re.compile with explicit chr() to avoid source-encoding issues.
COMBINING_DIACRITICALS_PATTERN = re.compile(
    "[" + chr(0x0300) + "-" + chr(0x036F)
    + chr(0x0022)   # ASCII double-quote
    + chr(0x0027)   # ASCII apostrophe
    + chr(0x05F3)   # Hebrew geresh
    + chr(0x05F4)   # Hebrew gershayim
    + chr(0x2018)   # left single quotation mark
    + chr(0x2019)   # right single quotation mark
    + "]"
)


def strip_search_diacritics(text: str) -> str:
    """Strip combining diacritical marks, apostrophe variants, and geresh/gershayim from search text.

    Removes:
    - Combining diacritical marks (U+0300-U+036F)
    - ASCII double-quote (U+0022) -- the gershayim substitute in abbreviations
    - ASCII apostrophe (U+0027)
    - Hebrew geresh (U+05F3)
    - Hebrew gershayim (U+05F4)
    - Curly single quotes (U+2018, U+2019)

    Preserves:
    - Hebrew base letters, nikud/vowel points, Latin chars, digits, punctuation

    Folding U+0022 keeps the additive content_search field
    (built from strip_search_diacritics(content)) and the content_search:
    query clause symmetric for ASCII-quote abbreviations. The stored content
    field is unchanged (the hebword tokenizer still keeps the char inside
    the token), so display and the gershayim form are unaffected.
    """
    if not text:
        return text
    return COMBINING_DIACRITICALS_PATTERN.sub("", text)
