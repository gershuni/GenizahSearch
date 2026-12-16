# -*- coding: utf-8 -*-
"""Links to the MiDRASH project's Hebrew Manuscripts Search (mssearch.midrash.eu).

MiDRASH, the project whose automatic transcriptions this site searches, also runs a search of
whole manuscripts that are not Genizah fragments: the next batch of its transcriptions, from
Paris, the Vatican and Oxford. That data is not in this site's index. Until it is (if it ever
is), the website sends a reader there: a line under the home page's search box, a line on the search page
before a search and after each one, and a link on the Parallels Search page. This module is the
one place that knows the site's addresses and how a search here becomes a search there;
``web/components/midrash_link.py`` draws the links.

The rules, and why:

- **Links only.** The site's API asks not to be read by script or AI agent until the
  transcriptions are released, so nothing here or in the web app calls it: no result count, no
  preview, no check that the site is up. The reader's browser opens the page in a new tab, and
  that page runs the search.
- **The query goes in the address's fragment** (``#q=...``), as the site's own links put it.
  A browser does not send the fragment to the server; the site's page reads it. The link also
  carries ``rel="noopener noreferrer"``, so this site's address, which holds the query, is not
  sent as the referrer either.
- **Only what carries over.** A search in Exact, Variants (any level) or Fuzzy becomes the same
  words there, in the site's nearest matching mode (``PRESETS``): Exact as its Basic, Variants
  as Tolerant, Extended and Maximum as Flexible, Fuzzy as Fuzzy. Its Gap and its excluded words
  go too, as the site's "Words between" and "Without the words". Advanced, Regex and the
  catalogue modes have no counterpart (their syntax is this site's), and the site searches
  Hebrew letters only, so a query without one, or in another mode, gets no link with its query:
  ``run_offer`` answers ``None``. A query of a passage's length goes to the site's Find
  parallels instead, as this site offers Parallels Search for one.
- **Hebrew is the one language asked for.** The site keeps a ``?lang=`` as the reader's choice
  there, and opens in English without one; so only a Hebrew page here asks for Hebrew, and a
  reader who reads the site in Hebrew is not switched to English by a link from an English page.
- **One switch.** ``MIDRASH_MSS_LINKS_ENABLED`` (default on) turns every link off at once:
  when the site moves, or when this site indexes the same manuscripts itself. Read on each
  call, so a restart is not needed for a test to change it.

When the site changes its addresses, this module is what changes; when MiDRASH adds a
collection, the phrase naming them (``web/components/midrash_link.py::MANUSCRIPTS``) and its
Hebrew; when the same manuscripts reach this site's index, the switch goes off and the links go.
"""
from __future__ import annotations

import os
import re
from typing import Mapping, NamedTuple, Optional
from urllib.parse import quote, urlencode

#: The site's home page.
SITE_URL = 'https://mssearch.midrash.eu/'

#: The site's match modes, as its address names them (``m=``): ``exact`` is its Basic (the words
#: as typed, with prefixes); ``tolerant`` allows the HTR's common misreadings (its default);
#: ``broad``, which it calls Flexible, is Tolerant plus other spellings (internal vav, yod and
#: alef, final alef/he, -im/-in, single or double letters, abbreviations); ``fuzzy`` is uniform
#: letter edits. Its page reads any other value as ``broad``, without a word, so only these are
#: ever written (a test holds ``PRESETS`` to them).
SITE_PRESETS = frozenset({'exact', 'tolerant', 'broad', 'fuzzy'})

#: This site's page modes -> the site's match mode. The Variants ladder keeps its step: Variants
#: (?) allows common letter swaps, as Tolerant allows common misreadings; Extended (??) and
#: Maximum (???) widen the search, as Flexible widens Tolerant. Fuzzy is the same method on both
#: sites. Every other mode has none.
PRESETS = {
    'exact': 'exact',
    'literal': 'exact',          # the engine's name for Exact, in runs saved before page_mode
    'variants': 'tolerant',
    'variants_extended': 'broad',
    'variants_maximum': 'broad',
    'fuzzy': 'fuzzy',
}

#: A Variants search's level (``shared/variants.py::variant_preset_of``) -> the site's mode. With
#: the level slider every level runs as page mode ``variants``; its pair count says which it was.
_LEVEL_PRESETS = {'basic': 'tolerant', 'extended': 'broad', 'maximum': 'broad'}
_VARIANT_MODES = ('variants', 'variants_extended', 'variants_maximum')

#: The site's "Words between": other words allowed between a phrase's words, in all, 0 to 3. Any
#: other value it reads as 0, so a wider Gap here is sent as its widest.
MAX_BETWEEN = 3
#: Its "Without the words": up to 10 words, Hebrew ones only.
MAX_WITHOUT = 10
#: Its Find parallels runs a text of 15 Hebrew letters or more (fewer: the page opens, idle).
PARALLELS_MIN_LETTERS = 15

#: What JavaScript's encodeURIComponent leaves as it is besides letters, digits and ``_.-~``, so
#: the address written here is the one the browser writes from the text box (``PARALLELS_JS``).
_URI_COMPONENT_SAFE = "!'()*"

_HEBREW_LETTER = re.compile('[\u05d0-\u05ea]')
#: This site's per-line position, ``L1:שלום`` (shared/search_engine.py): the site has none, and
#: the word alone is what it can search.
_LINE_POSITION = re.compile(r'^L\d+:')

FLAG = 'MIDRASH_MSS_LINKS_ENABLED'


class Offer(NamedTuple):
    """A search's offer: the address, and the site's mode for it (None: Find parallels)."""
    url: str
    preset: Optional[str]


def links_enabled() -> bool:
    """Whether the links are shown: ``MIDRASH_MSS_LINKS_ENABLED`` unset or true (1/true/yes/on)."""
    value = os.environ.get(FLAG)
    if value is None:
        return True
    return value.strip().lower() in {'1', 'true', 'yes', 'on'}


def _base(lang: Optional[str]) -> str:
    """The site's address; with ``?lang=he`` for a Hebrew page (see the module's rules)."""
    return f'{SITE_URL}?lang=he' if lang == 'he' else SITE_URL


def home_address(lang: Optional[str] = None) -> str:
    """The site's home page."""
    return _base(lang)


def preset_for(mode: Optional[str], pairs_count=None) -> Optional[str]:
    """The site's match mode for this site's page *mode*, or None when it has none. A Variants
    search goes by its pair count when it has one (the level slider)."""
    if mode in _VARIANT_MODES and pairs_count:
        from shared.variants import variant_preset_of
        return _LEVEL_PRESETS[variant_preset_of(pairs_count)]
    return PRESETS.get(mode or '')


def _words(query: Optional[str]) -> list:
    """*query*'s words, each without this site's line position; none without a Hebrew letter."""
    words = [_LINE_POSITION.sub('', word) for word in (query or '').split()]
    words = [word for word in words if word]
    return words if _HEBREW_LETTER.search(''.join(words)) else []


def _count(value) -> int:
    try:
        return max(int(value or 0), 0)
    except (TypeError, ValueError):
        return 0


def search_address(query: Optional[str], mode: Optional[str], lang: Optional[str] = None, *,
                   gap=0, without=(), pairs_count=None) -> Optional[str]:
    """The same search on the site: ``#q=<query>&m=<preset>``, with ``between=`` for a *gap*
    and ``without=`` for words left out, or None when *query* has no Hebrew letter or *mode* no
    counterpart there. *query* is the search's own, without this site's mode sign.

    *gap* is this site's, between each two words; the site's counts them in all, so a phrase of
    n words may have gap x (n - 1), up to its 3. *without* is left out on the page here (any
    word holding one), so ``without_in=page``."""
    words = _words(query)
    preset = preset_for(mode, pairs_count)
    if not words or preset is None:
        return None
    params = {'q': ' '.join(words), 'm': preset}
    between = min(_count(gap) * (len(words) - 1), MAX_BETWEEN)
    if between:
        params['between'] = between
    left_out = [word for word in without or () if _HEBREW_LETTER.search(str(word))][:MAX_WITHOUT]
    if left_out:
        params.update(without=' '.join(left_out), without_in='page')
    return f'{_base(lang)}#{urlencode(params)}'


def parallels_address(text: Optional[str] = None, lang: Optional[str] = None) -> str:
    """The site's Find parallels page, with *text* in it when given (``#parallels&text=...``):
    the site runs it on opening. Its lines are kept, the space around them dropped, as the site
    does with a text handed to it. ``web/components/midrash_link.py`` builds the same address in
    the browser from the text box as it stands at the click (``PARALLELS_JS``)."""
    lines = [line.strip() for line in (text or '').splitlines()]
    body = '\n'.join(line for line in lines if line)
    if not body:
        return f'{_base(lang)}#parallels'
    return f'{_base(lang)}#parallels&text={quote(body, safe=_URI_COMPONENT_SAFE)}'


def run_offer(run: Optional[Mapping], lang: Optional[str] = None) -> Optional[Offer]:
    """The offer after a search, from its record (the web search page's ``last_run``: ``query``,
    ``page_mode`` or ``mode``, ``gap``, ``exclude_words``, ``variant_settings``), or None.

    A query of a passage's length (``PASSAGE_FIRST_WORDS`` words, and the letters Find parallels
    needs) is offered to the site's Find parallels, as this site offers Parallels Search for one:
    as a phrase it would have to stand word for word in a manuscript there."""
    from shared.empty_search_offers import PASSAGE_FIRST_WORDS
    if not isinstance(run, Mapping):
        return None
    query = run.get('query') if isinstance(run.get('query'), str) else ''
    mode = run.get('page_mode') or run.get('mode')
    words = _words(query)
    if not words or preset_for(mode) is None:
        return None
    if len(words) >= PASSAGE_FIRST_WORDS and len(_HEBREW_LETTER.findall(query)) >= PARALLELS_MIN_LETTERS:
        return Offer(parallels_address(' '.join(words), lang), None)
    settings = run.get('variant_settings')
    pairs = settings.get('variant_pairs_count') if isinstance(settings, Mapping) else None
    url = search_address(query, mode, lang, gap=run.get('gap'),
                         without=run.get('exclude_words') or (), pairs_count=pairs)
    return Offer(url, preset_for(mode, pairs)) if url else None
