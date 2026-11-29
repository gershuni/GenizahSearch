# -*- coding: utf-8 -*-
"""What the /search box was given, when it is not Hebrew text.

The homepage box routes a shelfmark or a system number to /browse
(``web/home_query.py``); the /search box ran the same strings as text and found
nothing: ``ts 20.57``, ``t-s ns 307.61b``, ``add 3356``, ``ts k2.27``,
``t-s 10g4.5``, ``tad c2.1``, ``5559a.10`` (PostHog ``search_executed``,
2026-11-03). The page now opens a system number in Browse, as the homepage
does, and runs a shelfmark in its Shelfmark mode (what the ``#`` prefix
selects), saying so under the count with a way to run it as text instead.

``search_box_input_kind`` is the homepage's recogniser -- a corpus sys_id is
``CORPUS_SYS_ID_RE``, a Hebrew or Arabic letter means text -- narrowed for a box
that also takes words. A shelfmark here is ASCII, has a digit, and:

* is the NLI catalogue's own form (``looks_like_catalogue_form``:
  ``Cambridge University Library, Ms. T-S K 08.026``); or
* after a library name or code is taken off its front (``_strip_library_prefix``:
  ``Cambridge``, ``JTS``, ``British Library``), every run of four or more
  letters is a word catalogue shelfmarks carry (``SHELFMARK_WORDS``: ``Moss``,
  ``Misc``, ``Gaster``, ``Genizah``; counted over libraries.csv 2026-11-03) or
  a Roman numeral, and the rest has a shelfmark shape: a number with a dot in
  it (``20.57``, ``5559a.10``), a letter and a digit run together (``k2.27``,
  ``10g4``, ``307.61b``), a collection prefix first (``T-S``, ``ENA``,
  ``Add.``, ``Or.``), or a library taken off its front.

So ``Psalm 23``, ``version 1.2``, ``COVID19``, ``test123`` and a bare ``12``
(15,533 catalogue rows) stay text, as do ``dcuk`` (גבול typed on the English
layout, shared/keyboard_layout.py) and English words. The Shelfmark mode's own
lookup then decides what a shelfmark matches.

Pure (no NiceGUI import): ``tests/test_search_box_input.py``; the page's wiring
is ``tests/render_smoke/test_search_box_input_render_smoke.py``.
"""
from __future__ import annotations

import re
import unicodedata
from typing import Callable, Optional, Tuple

from shared.browse_map_utils import _strip_library_prefix
from shared.catalog_shelfmark import looks_like_catalogue_form
from shared.sys_id_patterns import CORPUS_SYS_ID_RE

# The page modes in which what was typed is words to find in the text: the only
# ones a shelfmark or a system number is recognised in, and the only ones the
# keyboard-layout suggestion is made for. Regex, Responsa, Title, Shelfmark and
# PGP tags mean what they say.
TEXT_MODES = frozenset({'exact', 'variants', 'variants_extended', 'variants_maximum', 'fuzzy'})

# The first token of a shelfmark as the catalogue writes it, lower-cased, its
# dots dropped: every token that heads 100 or more libraries.csv shelfmarks
# (2026-11-03), plus the spellings readers type for them (``ts``, ``lg``).
COLLECTION_PREFIXES = frozenset({
    't-s', 'ts', 'ena', 'adler', 'heb', 'gaster', 'evr', 'yevr', 'arab-yevr', 'yevr-arab', 'or', 'moss',
    'mosseri', 'ns', 'as', 'ar', 'arab', 'l-g', 'lg', 'lutzki', 'westminster', 'lon', 'kaufmann', 'genizah',
    'halper', 'add', 'misc', 'bib', 'lit', 'talm', 'freer', 'krengel', 'rainer', 'gen', 'bible', 'af',
})

# Runs of four or more letters that catalogue shelfmarks carry, institution names
# aside (30 or more manuscripts each in libraries.csv, 2026-11-03, after the
# library prefix is taken off), with the prefixes above. A longer letter run that
# is none of these is a word, and the query is text.
SHELFMARK_WORDS = COLLECTION_PREFIXES | frozenset({
    'series', 'antonin', 'printed', 'loan', 'brumer', 'frag', 'fragment', 'fragments', 'minute', 'arch',
    'halpern', 'glass', 'hebr', 'schechter', 'mingana', 'blau', 'guenzburg', 'grossmann', 'heid', 'camb',
    'bodl', 'lewis', 'gibson', 'firk', 'firkovich', 'arabica', 'biblica', 'liturgica', 'talmudica',
})

# Letters, digits and the marks shelfmarks are written with (``T-S NS 307.61b``,
# ``Halper 331``, ``Moss. IV,12.2``, ``MS Heb c 57``, ``ENA 2156.1``).
# ``=`` and ``_`` too: catalogue shelfmarks carry them (``Ms. Heb. 1149.5=24``,
# ``LON BL Or. 10126_2 f. 5-6``; 1,058 libraries.csv strings, Codex on #476).
# ``*`` and ``?`` (257 strings) stay out: in a search box they are a wildcard
# and a question.
_SHELFMARK_CHARS_RE = re.compile(r"^[A-Za-z0-9 .,:;'()\[\]/\-=_]+$")
_FIRST_TOKEN_RE = re.compile(r'^[A-Za-z][A-Za-z.\-]*')
_LETTER_RUN_RE = re.compile(r'[A-Za-z]+')
# A Roman numeral, or one with a letter after it: Mosseri volumes are ``IIIa``,
# ``IVb`` (``Moss. IIIa,20``, 22 libraries.csv shelfmarks; Codex on #476).
_ROMAN_RE = re.compile(r'^[ivxlcdm]+[a-z]?$')
_DOTTED_NUMBER_RE = re.compile(r'[0-9A-Za-z]\.\d')
_LETTER_DIGIT_RE = re.compile(r'[A-Za-z]\d|\d[A-Za-z]')


def has_hebrew_or_arabic_letter(text: str) -> bool:
    """True when ``text`` holds at least one Hebrew or Arabic LETTER.

    Letters only: niqqud, cantillation and Arabic-Indic digits do not count,
    so a string of them alone is not routed to full-text search. (Here since
    2026-11-04, from shared/quick_open.py, which re-exports it.)
    """
    for ch in text:
        if ch.isalpha() and unicodedata.name(ch, '').startswith(('HEBREW ', 'ARABIC ')):
            return True
    return False


_LATIN_LETTER_RE = re.compile('[A-Za-z]')


def is_latin_script_query(text: Optional[str]) -> bool:
    """True when ``text`` holds a Latin letter and no Hebrew or Arabic letter: a query the
    transcriptions cannot answer, which the search page searches in the catalogue (catalogue
    text search plan, D6). An accented Latin letter (Fusṭāṭ) counts through its base letter."""
    if not text or has_hebrew_or_arabic_letter(text):
        return False
    return bool(_LATIN_LETTER_RE.search(_without_accents(text)))


def asks_where_to_search_english(text: Optional[str], *, text_mode: bool, sources: Optional[str],
                                 translations_ready: bool, catalog_ready: bool) -> bool:
    """Should an English (Latin-letter) query in a text mode be met with the question "the
    catalogue records or the translations?" (the owner, 2026-11-29: both apps), rather than be
    searched as it is? Only when both can answer it, and the Transcriptions choice reads no
    translation already (``editions_search.TRANSLATION_SOURCES``: those are searched as
    asked). Otherwise each app keeps what it did before the translations: the website sends
    such a query to the catalogue, the desktop searches it as typed."""
    from shared.editions_search import TRANSLATION_SOURCES
    if not (text_mode and translations_ready and catalog_ready):
        return False
    if sources in TRANSLATION_SOURCES:
        return False
    # A shelfmark (T-S 12.123, Halper 331) is a shelfmark, not English words.
    return is_latin_script_query(text) and search_box_input_kind(text) == 'text'


def _words_are_shelfmark_words(text: str) -> bool:
    """No run of four or more letters that is neither a shelfmark word nor a Roman numeral."""
    for run in _LETTER_RUN_RE.findall(text):
        if len(run) >= 4:
            lowered = run.lower()
            if lowered not in SHELFMARK_WORDS and not _ROMAN_RE.match(lowered):
                return False
    return True


def _without_accents(text: str) -> str:
    """``text`` with the accents off its Latin letters (``Israélite`` -> ``Israelite``).

    NFD, not NFKD: a full-width digit stays non-ASCII, so it never reads as a number."""
    return ''.join(ch for ch in unicodedata.normalize('NFD', text) if not unicodedata.combining(ch))


def search_box_input_kind(query: Optional[str]) -> str:
    """``'sys_id'``, ``'shelfmark'`` or ``'text'`` for what the search box holds."""
    text = (query or '').strip()
    if not text or has_hebrew_or_arabic_letter(text):
        return 'text'
    if text.isascii() and CORPUS_SYS_ID_RE.fullmatch(text):
        return 'sys_id'
    # The NLI catalogue form names "the Alliance Israélite Universelle"
    # (3,321 libraries.csv strings); the rules below read ASCII.
    text = _without_accents(text)
    if not text.isascii():
        return 'text'
    if not _SHELFMARK_CHARS_RE.match(text) or not any(ch.isdigit() for ch in text):
        return 'text'
    if looks_like_catalogue_form(text):
        return 'shelfmark'
    rest = _strip_library_prefix(text)
    library_named = rest != text
    if not rest or not _words_are_shelfmark_words(rest):
        return 'text'
    if _DOTTED_NUMBER_RE.search(rest) or _LETTER_DIGIT_RE.search(rest) or library_named:
        return 'shelfmark'
    head = _FIRST_TOKEN_RE.match(rest)
    if head and head.group(0).lower().replace('.', '') in COLLECTION_PREFIXES:
        return 'shelfmark'
    return 'text'


def typed_as_shelfmark(query: Optional[str]) -> bool:
    """True when the search box holds a shelfmark (not a system number, not words)."""
    return search_box_input_kind(query) == 'shelfmark'


def go_to_kind(query: Optional[str], has_shelfmark: Optional[Callable[[str], bool]] = None) -> Optional[str]:
    """Where a go-to box sends ``query``: ``'sys_id'``, ``'shelfmark'`` or ``'text'``
    (None when blank). One rule for the website's homepage and header boxes
    (``web/home_query.py``) and the desktop's Go to box (``shared/quick_open.py``).

    ``search_box_input_kind`` decides, except that text with a digit and no Hebrew
    or Arabic letter is first looked up in the catalogue when ``has_shelfmark`` is
    given (``MetadataManager.has_shelfmark``): no set of rules knows every catalogue
    form (``Mingana 9``; Codex on #476). Words alone are never looked up."""
    text = (query or '').strip()
    if not text:
        return None
    kind = search_box_input_kind(text)
    if kind != 'text':
        return kind
    if (has_shelfmark is not None and any(ch.isdigit() for ch in text)
            and not has_hebrew_or_arabic_letter(text) and has_shelfmark(text)):
        return 'shelfmark'
    return 'text'


def split_placeholder(template: str, placeholder: str = '{query}') -> Tuple[str, str]:
    """``(before, after)`` the placeholder in a translated sentence, so the query
    can be rendered as a link between the two halves. A sentence without the
    placeholder is all ``before``."""
    before, found, after = template.partition(placeholder)
    return (before, after) if found else (template, '')
