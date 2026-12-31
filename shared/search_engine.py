# -*- coding: utf-8 -*-
"""Full-text search execution, browse utilities, and LOCAL index management.

Extracted from genizah_core.py.
genizah_core.py retains a permanent same-object re-export shim so all
existing ``from genizah_core import SearchEngine`` callers continue working.
"""

import bisect
import copy
import functools
import sys
import logging
import os
import re
import threading
import time
import unicodedata
import weakref
import html
import json
import pickle
import uuid
from collections import defaultdict, deque, namedtuple
from dataclasses import dataclass
from typing import Optional

try:
    import tantivy
except ImportError:
    raise ImportError("Tantivy library missing. Please install it.")
from rapidfuzz.distance import OSA

from shared.config import Config
from shared.search_regex import (
    compile as compile_search_regex, compile_generated as compile_generated_regex,
    SearchBudgetExceeded, bounded_search, _check_deadline,
)
from shared.text_normalize import spell_alef_lamed, strip_nikud, strip_search_diacritics
from shared.query_clean import (clean_query, clean_words, strip_format_chars,  # noqa: F401 (clean_query: re-exported for genizah_app)
                                strip_leading_invisible)
from shared.browse_map_utils import natural_sort_key, dedupe_browse_map, page_places, _extract_ie_from_header
from shared.misbound_volumes import misbound_document, misbound_header
from shared import new_pages, same_manuscript, text_corrections
from shared.text_corrections import CorrectingSearcher, shown, shown_row
from shared.search_tokenizer import register_search_tokenizers
from shared.indexer import Indexer, in_edge_lines
from shared.index_format import read_index_format, seam_index_path
from shared.tantivy_commit import build_unfinished
from shared.index_seams import REVERSED_WORDS_FIELD, SEAM_SCOPE, reversed_ending_pattern
from shared.responsa import (
    parse_responsa_query, _parse_line_break_query,
    ResponsaComponent, _apply_explosion_guard,  # noqa: F401
    extract_per_pair_gaps, has_document_and,
)
from shared.responsa import _SOFIT_TO_NORMAL, _MAX_GAP_TOKEN
from shared.responsa_match import (
    build_patterns as build_responsa_patterns,
    compile_components as compile_responsa_components,
    compile_line_groups as compile_responsa_line_groups,
    component_query_string, expand_stems as expand_responsa_stems, plans_from_dicts,
    refuse_unsupported_stars, ResponsaQueryRefused, StarExclusion, GUARD_REFUSAL_TEXT,
)
from shared.search_mode_signs import MODE_SIGNS
from shared import background_work
from shared import fuzzy_profiles as _fuzzy_profiles
from shared.gc_pause import gc_paused

LOGGER = logging.getLogger("genizah." + __name__)

# LAB_LOGGER: this is the SAME named logger that configure_lab_logger() in
# genizah_core.py configured with file+console handlers and propagate=False.
# logging.getLogger returns the same instance by name -- NOT a new logger.
# Keep ALL LAB_LOGGER references in this file as LAB_LOGGER (never substitute LOGGER).
LAB_LOGGER = logging.getLogger("GenizahLab")


def _tr(text: str) -> str:
    """Translate text if current language is Hebrew.

    Mirrors genizah_core.tr() -- lazy import of CURRENT_LANG inside the
    function body so we always see the live value.
    Import-safe: the import is function-body-only, not module-level.
    """
    from genizah_core import CURRENT_LANG  # noqa: PLC0415 -- intentional lazy
    from shared.genizah_translations import TRANSLATIONS  # noqa: PLC0415 -- intentional lazy
    if CURRENT_LANG == 'he':
        return TRANSLATIONS.get(text, text)
    return text


# --- thread-local cascade-downgrade signal ---
# When a Responsa query triggers MAX_EXPANDED_TERMS downgrade, the cascade
# code sets this AND ALSO attaches responsa_warning to deduped[0] (legacy
# path, preserved for callers that read result rows). The /api/search handler
# reads this thread-local instead so warnings survive empty result sets.
#
# Naming: prefixed with _LAST_ to make obvious it's a one-shot signal that the
# next consumer should consume (read-and-clear). Per-thread because the search
# engine may be invoked concurrently from FastAPI threads.
_LAST_RESPONSA_DOWNGRADE = threading.local()

# Structured per-flag cascade outcome carried alongside the
# legacy string message. Skill consumer reads this to populate
# responsa_options_effective in the /api/search envelope echo.
_LAST_RESPONSA_DOWNGRADE_META = threading.local()


def _set_last_responsa_downgrade(message: str) -> None:
    """Record a Responsa downgrade signal on the current thread.

    Called from the cascade decision site so the
    /api/search handler can surface the warning even when results == [].
    """
    _LAST_RESPONSA_DOWNGRADE.value = message


def _consume_last_responsa_downgrade() -> Optional[str]:
    """Read-and-clear the per-thread downgrade signal. Returns None if unset.

    Called once per /api/search invocation in the finally
    branch of the response builder. Read-and-clear semantics ensure the signal
    is attributed to exactly one request.
    """
    msg = getattr(_LAST_RESPONSA_DOWNGRADE, 'value', None)
    if msg is not None:
        # Clear by deleting the attribute so subsequent calls return None.
        try:
            del _LAST_RESPONSA_DOWNGRADE.value
        except AttributeError:
            pass
    return msg


# Did the search just run on this thread leave matches out? 'capped':
# a query matched more than Config.SEARCH_LIMIT candidates, so some were not read (_top_hits);
# 'interrupted': Stop ended it early (it returns what it found). The desktop shows such a
# count as "N+" and completes the step before search-within or all-terms rely on it.
# Read and cleared like the Responsa signal; drained when each search starts.
_LAST_SEARCH_CUTOFF = threading.local()


def _note_search_failure() -> None:
    """A part of the search failed and was passed over (logged): what it returns may lack results,
    so what it lacks is no proof of absence (shared/new_readings.py)."""
    _LAST_SEARCH_CUTOFF.value = {**peek_search_cutoff(), 'failed': True}


def _note_search_cutoff(capped=False, interrupted=False, partial=False) -> None:
    """Add to the current search's cut-off signal (any part of it can say so).
    *partial*: matches across pages were left out by the search's own rule (a star
    query's crossings past the seams' K words, or in more manuscripts than can be read
    in time) -- "N+" like a cut, but reading every candidate
    (``ids_only``) would leave them out again, so a search-within does not try."""
    cur = getattr(_LAST_SEARCH_CUTOFF, 'value', None) or {'capped': False, 'interrupted': False}
    value = {'capped': cur['capped'] or bool(capped) or bool(partial),
             'interrupted': cur['interrupted'] or bool(interrupted)}
    if partial or cur.get('partial'):
        # 'limited': a candidate limit cut it too, which reading every candidate completes.
        value['partial'] = True
        value['limited'] = bool(cur.get('limited', cur['capped'] and not cur.get('partial')) or capped)
    if cur.get('failed'):
        value['failed'] = True      # _note_search_failure
    _LAST_SEARCH_CUTOFF.value = value


def _search_interrupted() -> bool:
    """Has the search running on this thread been stopped so far (without clearing the
    signal)? A stopped first leg starts no second."""
    return bool((getattr(_LAST_SEARCH_CUTOFF, 'value', None) or {}).get('interrupted'))


def _joined_warnings(*warnings):
    """The legs' warnings as one, each part once (both legs compile the same query, so
    the guard's downgrade is said by both)."""
    parts = []
    for w in warnings:
        for part in (w or '').split('; '):
            if part and part not in parts:
                parts.append(part)
    return '; '.join(parts) or None


def _all_star_count(row, regex, strip):
    """An all-star query's matches on a row: the count set as the row was built
    (``_matches``), else a whole-manuscript or seam row counts one, else the matches on its
    text. Pops ``_matches``."""
    n = row.pop('_matches', None)
    if n is not None:
        return n
    if row.get('cross_page') or row.get('scope', 'page') != 'page' or regex is None:
        return 1
    return _count_matches(regex, row.get('full_text') or '', strip)


def _group_legs(main_rows, edition_rows, main_leg, editions_leg, ids_only):
    """Two legs' rows as one result per page (shared/editions_search.py::group_results),
    My Library's rows fused in, an all-star query ordered by matches across the groups,
    and the warning said once on the first row, as on a one-index search. The legs' facts
    (``_leg``) may come from research workers, without their compiled pattern: an all-star
    row then carries its ``_matches`` (SearchEngine.execute_search_leg). Returns
    ``(rows, warning)``."""
    from shared.editions_search import group_results
    leg = main_leg if main_leg else editions_leg
    count = None
    if leg.get('all_star'):
        regex, strip = leg.get('regex'), leg.get('strip')

        def count(row):
            return _all_star_count(row, regex, strip)
    with gc_paused():
        rows = group_results(main_rows, edition_rows, main_leg.get('local') or [], ids_only=ids_only,
                             match_count=count, k=RRF_K)
    if count is not None:
        rows = SearchEngine._order_all_star(rows, leg.get('regex'), leg.get('strip'))
    warning = _joined_warnings(main_leg.get('warning'), editions_leg.get('warning'))
    if warning and rows:
        rows[0]['responsa_warning'] = warning
    if leg.get('responsa') and rows:
        rows[0]['responsa_expanded_count'] = leg.get('expanded')
        rows[0]['responsa_pattern_count'] = leg.get('pattern_count')
    return rows, warning


def consume_last_search_cutoff() -> dict:
    """Read and clear the cut-off signal of the last search on this thread:
    ``{'capped', 'interrupted'}``, and ``'partial'`` / ``'limited'`` when the search left
    crossings out by its own rule (_note_search_cutoff)."""
    value = getattr(_LAST_SEARCH_CUTOFF, 'value', None)
    _LAST_SEARCH_CUTOFF.value = None
    return value or {'capped': False, 'interrupted': False}


def peek_search_cutoff() -> dict:
    """The cut-off signal so far (consume_last_search_cutoff), left in place."""
    return dict(getattr(_LAST_SEARCH_CUTOFF, 'value', None) or {'capped': False, 'interrupted': False})


_EDITIONS_UNAVAILABLE = threading.local()


def consume_editions_unavailable() -> bool:
    """Read and clear whether the last search on this thread was asked to read the editions
    (``sources`` 'all' or 'editions', in a text mode) and had no editions index open: an
    editions-only search then searched nothing, an 'all' one the automatic transcriptions
    alone. A research worker hands it on (shared/research_worker.py), and the website says
    the scholarly transcriptions could not be searched rather than showing a plain "0
    results"."""
    value = bool(getattr(_EDITIONS_UNAVAILABLE, 'value', False))
    _EDITIONS_UNAVAILABLE.value = False
    return value


_LATIN_LETTER_RE = re.compile('[A-Za-z]')


def _top_hits(searcher, query, limit):
    """(the first `limit` hits of `query` in score order, whether more matched).

    Asks for one hit more than `limit`, so a query with exactly `limit` matches
    is not reported cut off (D8: nothing was left out); the extra hit is dropped,
    so the caller reads the same candidates as a search for `limit` would give."""
    res_obj = searcher.search(query, limit + 1)
    hits = list(res_obj.hits if hasattr(res_obj, 'hits') else res_obj)
    return hits[:limit], len(hits) > limit


def _variants_noting_cutoff(var_mgr, term, mode, limit):
    """*term*'s first *limit* spellings (var_mgr.get_variants). When the word has
    more within the settings than that (variants_overflowed), the pages only the
    others reach are not searched: the search is marked cut off (D8, "N+"). Cheap:
    every limit is a cut of the word's one cached list. A stand-in without
    variants_overflowed, or one that does not answer True, marks nothing."""
    forms = var_mgr.get_variants(term, mode, limit=limit)
    overflowed = getattr(var_mgr, 'variants_overflowed', None)
    if overflowed is not None and overflowed(term, mode, limit=limit) is True:
        _note_search_cutoff(capped=True)
    return forms


def _set_last_responsa_downgrade_meta(meta: dict) -> None:
    """Record a structured per-flag cascade outcome.

    `meta` is a dict with the four ResponsaOptions field names as keys and
    booleans indicating whether each was applied (True) or cascade-disabled
    (False). The skill consumer compares this to the request's
    responsa_options to detect server-side downgrades.
    """
    _LAST_RESPONSA_DOWNGRADE_META.value = meta


def _consume_last_responsa_downgrade_meta() -> Optional[dict]:
    """Read-and-clear the structured cascade outcome.

    Returns None when no downgrade occurred OR when already consumed
    on the current thread.
    """
    meta = getattr(_LAST_RESPONSA_DOWNGRADE_META, 'value', None)
    if meta is not None:
        try:
            del _LAST_RESPONSA_DOWNGRADE_META.value
        except AttributeError:
            pass
    return meta



# execute_search calls progress_callback (the desktop worker's pause/cancel
# checkpoint + a cross-thread Qt signal) once per this many hits. It was every
# 5 hits: 10,000 signals for a 50,000-candidate search.
_PROGRESS_TICK_EVERY = 200
# ...and at the next candidate once this long has passed since the last tick (one
# candidate's own check is not interrupted). A worker's time limit and the
# desktop's Stop act only at a tick: Maximum's 200 candidates took 209 s
# (2026-10-11), so the website's 180 s limit stopped the search at 277 s.
_PROGRESS_TICK_SECONDS = 0.5

# execute_search(preview_callback=...) hands over result rows while the search is
# still running, so the desktop can show them at once: the rows so far at most
# every _PREVIEW_AFTER_S seconds, up to the first _PREVIEW_ROWS (a rare phrase or a
# variants/fuzzy search may find only a few rows over a long run).
_PREVIEW_ROWS = 50
_PREVIEW_AFTER_S = 0.5
_LINE_PREVIEW_ROWS = 60      # a line search hands over no more early rows than these
# A grouped preview (a search with editions) is worked out when the main leg has settled this
# many rows, then each time it has twice as many, and in between every _PREVIEW_AFTER_S.
_FEED_FIRST = 25
_EarlyHit = namedtuple('_EarlyHit', 'key at most score addr seam')

# Why a Responsa search did not read every match across a page break.
# Each one marks the search incomplete ("N+")
# and is said in the results line beside the guard's downgrades.
CROSSING_NOTE_LONG = ("Matches across a page break with more than {k} words on one side of it "
                      "were not searched (a query with *).")
CROSSING_NOTE_TOO_MANY = ("Matches that run across pages were not searched: a query with * reached "
                          "{n:,} shelfmarks, more than the {limit:,} that can be read in time.")
CROSSING_NOTE_FAILED = "Matches across a page break could not be searched; the list may be incomplete."

# Every message the engine translates and then fills with numbers. On the website the engine
# writes in English (the process's language, which the API wants), and the page can no
# longer look a message up once its numbers are in it: web/translations.py::
# tr_engine_message recognises these templates and fills the visitor's language instead.
# A new numbered message belongs here (tests/test_engine_message_translation.py checks).
FILLED_MESSAGE_TEMPLATES = (CROSSING_NOTE_LONG, CROSSING_NOTE_TOO_MANY, GUARD_REFUSAL_TEXT)


def _count_unique_chunks(chunk_hits):
    """Count distinct source-chunk contents from a chunk_hits list.

    Used by both search_composition_logic and lab_composition_search to derive
    the user-facing `chunk_count` (the basis for the `min chunks` filter).
    Counting by chunk_text dedupes (a) sliding-window indices with identical
    content from repeated source phrases and (b) cross-Tantivy-segment hits
    that already share (i, ms_snip) after the per-rec dedup step in each
    caller. Defensive against malformed inputs.
    """
    return len({
        hit[1]
        for hit in (chunk_hits or ())
        if isinstance(hit, (tuple, list)) and len(hit) > 1 and hit[1]
    })



@dataclass
class _ChunkPlan:
    """Per-chunk precomputed plan for search_composition_logic (dedup).

    Computed ONCE in a pre-pass over chunks_data before the index loops begin,
    then shared by both the Genizah loop and the LOCAL loop.

    The two query strings genuinely differ: the LOCAL pass applies diacritic
    folding so local_query_str / compiled_regex_local are built
    from the folded chunk while genizah_query_str / compiled_regex_genizah are
    built from the raw chunk.  build_tantivy_query / build_regex_pattern are
    each still called once per (chunk x flavor) — the dedup does NOT reduce that
    count; it prevents each loop from independently re-iterating chunks_data.
    """
    token_idx: int                      # start token index in the source
    chunk: list                         # raw (unfolded) chunk token list
    chunk_crossed_bounds: object        # boundary info (set or None)
    genizah_query_str: str              # build_tantivy_query(chunk, mode, content_search_field=_cs_field)
    compiled_regex_genizah: object      # build_regex_pattern(chunk, mode, 0) — re.Pattern or None
    local_query_str: str                # build_tantivy_query(folded_chunk, mode) — diacritic-folded
    compiled_regex_local: object        # build_regex_pattern(folded_chunk, mode, 0) — re.Pattern or None
    local_chunk_q: list                 # the folded chunk (for LOCAL _query_has_brackets check)


@dataclass
class _LabChunkPlan:
    """Per-chunk fingerprint plan for lab_composition_search (dedup).

    Computed ONCE per qualifying chunk before the two LAB loops (Genizah-LAB and
    LOCAL-LAB).  The fingerprint prep is genuinely index-independent: fp_str,
    fp_list, needed_unique_fps, and core_query are identical for both passes.

    final_query_str is NOT stored here because the Genizah-LAB loop adds a
    source boost (``AND (source:"V0.8"^10 OR source:"V0.7")``) while the
    LOCAL-LAB loop uses core_query directly.  Each loop builds final_query_str
    from plan.core_query.
    """
    token_start_idx: int                # start token index in the source
    chunk_tokens: list                  # raw chunk token list
    chunk_text: str                     # " ".join(chunk_tokens)
    chunk_crossed_bounds: object        # boundary info (set or None)
    fp_str: str                         # text_to_fingerprint(chunk_text)
    fp_list: list                       # fp_str.split()
    needed_unique_fps: set              # set(fp_list)
    core_query: str                     # " OR ".join([f'{target_field}:{t}' for t in fp_str.split()])



# ==============================================================================
#  RESPONSA REGEX HELPERS
# ==============================================================================

def _make_flex_spacing_pattern(term: str) -> str:
    """Create a flex-spacing regex pattern for a term.

    Inserts \\s* between each character of the term, allowing flexible
    whitespace between characters (handles OCR/HTR word boundary errors).

    Example: "abc" -> "a\\s*b\\s*c"
    """
    if not term:
        return term
    chars = [re.escape(ch) for ch in term]
    return r'\s*'.join(chars)


def _build_wildcard_regex(component: dict) -> str:
    """Build a regex pattern for a component with wildcard type.

    Returns the regex string (NOT compiled) for the wildcard pattern.
    """
    wildcard = component.get('wildcard')
    wildcard_pattern = component.get('wildcard_pattern')

    if wildcard == 'pattern' and wildcard_pattern:
        # Character pattern: *a*b*c* -> \S*a\S*b\S*c\S*
        # Split on '*', escape each part, join with \S*
        parts = wildcard_pattern.split('*')
        escaped_parts = [re.escape(p) for p in parts]
        return r'\S*'.join(escaped_parts)

    if wildcard == 'suffix':
        # Suffix wildcard: term\S*
        # For Hebrew suffix wildcards, the trailing letter may be a sofit (final-form)
        # letter. When followed by \S*, the sofit form will never match text where
        # the stem continues with more letters (Hebrew uses normal form mid-word).
        # Replace trailing sofit with a character class matching BOTH forms.
        # Example: שלום -> שלו[םמ]\S* (matches both standalone שלום and continuation שלומ-)
        regex_terms = component.get('regex_terms', [])
        if regex_terms:
            # Sort by length descending, escape
            sorted_terms = sorted(set(regex_terms), key=len, reverse=True)
            escaped = []
            for t in sorted_terms:
                if t and t[-1] in _SOFIT_TO_NORMAL:
                    # Replace trailing sofit with char class matching both forms
                    normal = _SOFIT_TO_NORMAL[t[-1]]
                    sofit = t[-1]
                    base = re.escape(t[:-1])
                    escaped.append(f'{base}[{sofit}{normal}]' + r'\S*')
                else:
                    escaped.append(re.escape(t) + r'\S*')
            return f"({'|'.join(escaped)})"
        return ''

    if wildcard == 'prefix':
        # Prefix wildcard: \S*term
        regex_terms = component.get('regex_terms', [])
        if regex_terms:
            sorted_terms = sorted(set(regex_terms), key=len, reverse=True)
            escaped = [r'\S*' + re.escape(t) for t in sorted_terms]
            return f"({'|'.join(escaped)})"
        return ''

    return ''


def _first_position_valid_match(regex, text, first_match, text_position, line_constraints,
                                strip_brackets):
    """Return the first occurrence of *regex* in *text* that meets *text_position*, or None.

    A page can hold the term several times: the first occurrence may sit
    mid-line while a later one ends the line. Checking only the first dropped
    such pages. 'start' can only be met by the earliest
    occurrence, and L<n>: line constraints do not depend on the occurrence, so
    both check one match. Uses repeated ``search(pos=...)``: the budgeted
    Pattern wrapper has no ``finditer``.
    """
    match = first_match
    while match is not None:
        if Indexer._validate_position_match(text, match, text_position, line_constraints,
                                            strip_brackets=strip_brackets):
            return match
        if line_constraints or text_position == 'start':
            return None
        match = regex.search(text, pos=match.start() + 1)
    return None


# Whole words (Exact, Variants and Fuzzy): a match inside a
# longer Hebrew word is not a match -- that kind of search is Responsa mode's job.
# Marks (nikud, cantillation, the Judeo-Arabic dot), quotes/geresh and lacuna brackets
# belong to the word they sit in (ו[שלום is one word), so they are looked past. Any
# other neighbour is a boundary. That is lenient on purpose: the hebword tokenizer and
# Python's \w disagree on chars like '²', and a page the index returned for a whole
# token must not be lost to that.
_IN_WORD_QUOTES = frozenset('\'"\u05F3\u05F4\u2018\u2019[]')
_WHOLE_WORD_MODES = frozenset({'literal', 'variants', 'variants_extended', 'variants_maximum', 'fuzzy'})
_HEB_LETTER_RUN_RE = re.compile(r'[\u05D0-\u05EA]+')


def _looked_past(ch):
    return ch in _IN_WORD_QUOTES or unicodedata.category(ch)[0] == 'M'


def _continues_word(ch):
    """A character a word goes on through: a letter or a decimal digit of any script,
    or '_' -- the hebword tokenizer's word class, so Exact's tokens agree. Hebrew letters
    alone missed `abc` inside `xabc` and `שלום` before a digit."""
    cat = unicodedata.category(ch)
    return cat[0] == 'L' or cat in ('Nd', 'Pc')


# Between the windows of the joined crossing pass: no separator can span it (the gap
# regex's separator excludes word characters, and it is one), and it neither goes on a
# word (category No, not a letter or a decimal digit) nor is looked past -- so the
# whole-word test sees a window's edge as an edge. '_' did until '_' began to count
# as a word character (it is one in the tokenizer).
_WINDOW_JOINER = chr(0xB2)


def _starts_word(text, start):
    """True unless text[start] continues a word that began before it."""
    i = start - 1
    while i >= 0 and _looked_past(text[i]):
        i -= 1
    return not (i >= 0 and _continues_word(text[i]))


def _ends_word(text, end):
    """True unless the word ending at *end* goes on after it."""
    j = end
    while j < len(text) and _looked_past(text[j]):
        j += 1
    return not (j < len(text) and _continues_word(text[j]))


def _whole_word_span(text, start, end):
    """True unless the span text[start:end] continues a word on either side."""
    return _starts_word(text, start) and _ends_word(text, end)


def _local_match_accept(whole_words, text_position, query_str):
    """What a My Library row may use as its match, as the main index's _accept: a
    whole word (Exact, Variants, Fuzzy) at the text position, when one is set. None
    when neither applies. The LOCAL rows took the first regex match anywhere, so
    `בשלום עולם` was a hit for `שלום עולם` and a start-position search ignored the
    position."""
    if not whole_words and not text_position:
        return None
    strip_br = not _query_has_brackets(query_str)

    def accept(text, m):
        if whole_words and not _whole_word_span(text, m.start(), m.end()):
            return False
        return not text_position or Indexer._validate_position_match(
            text, m, text_position, None, strip_brackets=strip_br)
    return accept


def _page_in_restriction(page, page_uids, sys_ids):
    """A page of an aggregate (its boundaries entry, or a _map_span_to_pages
    overlap) inside a search-within restriction: its uid among the restricted
    manuscripts' pages, or its own manuscript among *sys_ids*."""
    return page.get('uid') in page_uids or (sys_ids is not None and page.get('sys_id') in sys_ids)


def _matched_page_text(content, span, boundaries):
    """The text of the pages *span* covers in a whole-manuscript / part doc (its page, or
    for a match across a break, every page the span touches): what an excluded word is
    looked for in.
    The whole document when the span touches no page."""
    s, e = span
    parts = [content[b.get('start', 0):b.get('end', 0)] for b in boundaries
             if not (e <= b.get('start', 0) or s >= b.get('end', 0))]
    return '\n'.join(parts) if parts else content


def _exclusion_test(words):
    """A test of a text for the excluded *words* (their letters anywhere),
    or None when there are none. A Responsa ``-כ*נים`` (StarExclusion) is matched with
    its star as letters; any other word is a substring, as it always was (the "Exclude
    Words" box of Exact, Variants and Fuzzy has no wildcards)."""
    plain = [w.lower() for w in words or [] if w and not isinstance(w, StarExclusion)]
    stars = [w for w in words or [] if isinstance(w, StarExclusion)]
    if not (plain or stars):
        return None

    def excluded(text):
        lowered = text.lower()
        return any(w in lowered for w in plain) or any(w.found_in(lowered) for w in stars)
    return excluded


def _without_excluded(rows, words):
    """*rows* without those whose matched page holds the letters of one of *words*,
    anywhere inside a word (every mode). The page: a page row's own text;
    a whole-manuscript row's matched page(s) (``_page_text``, set when the row is
    built); an ids_only row decided as it was built (``_excluded``). It was the
    row's snippet and full_text -- for a row found through its whole manuscript, the
    whole manuscript, so `-X` hid a row whose page never held X. The private keys go."""
    excluded = _exclusion_test(words)
    out = []
    for r in rows:
        if '_excluded' in r:
            if not r.pop('_excluded'):
                out.append(r)
            continue
        text = r.pop('_page_text', None)
        if text is None:
            text = r.get('full_text') or ''
        if excluded is not None and excluded(text):
            continue
        out.append(r)
    return out


def _first_accepted_match(regex, text, first_match, accept):
    """The first occurrence of *regex* in *text*, from *first_match* on, that *accept*
    takes, or None. Repeated ``search(pos=...)``: the budgeted Pattern has no finditer."""
    match = first_match
    while match is not None:
        if accept(match):
            return match
        match = regex.search(text, pos=match.start() + 1)
    return None


def _count_matches(regex, text, strip):
    """The accepted matches of *regex* (a Responsa check) on *text*, one after another
    (the order for an all-star query). *strip*: the text with its brackets out."""
    if strip:
        text = _strip_brackets(text)
    n, m = 0, regex.search(text)
    while m is not None:
        n += 1
        m = regex.search(text, max(m.end(), m.start() + 1))
    return n


def _add_bracket_variants(term: str) -> list:
    """Return bracket-adorned variants of *term* for Tantivy OR expansion.

    The hebword tokenizer keeps bracketed words as single tokens
    (e.g., ``]הנתשנ``), so a bare query needs the plausible bracket positions
    so Tantivy returns them as candidates.

    Only expand a term that has NO bracket of its
    own. A query that already contains ``[`` / ``]`` is an *exact* bracket
    search (``[סגן`` must return only ``[סגן``), so it is returned unchanged
    — never broadened to the bare/other-bracket forms. A bare ``סגן`` still
    expands to ``[סגן`` etc. so it reaches bracketed tokens on pages that
    contain it.

    ``]term[`` is a word standing between two lacunae (the text before it ends
    in a gap, the text after it opens one). Without this:
    for שלום, 10 V0.8 pages carry the token ``]שלום[`` and none was reachable
    from a bare query. Brackets INSIDE a word (``ש[לום``) are still not
    expanded here.
    """
    variants = [term]
    if not term:
        return variants
    if '[' in term or ']' in term:
        return variants  # exact bracket query — do not expand
    for v in (f'[{term}', f'{term}]', f'[{term}]', f']{term}', f'{term}[', f']{term}['):
        if v not in variants:
            variants.append(v)
    return variants


# Cross-page windows. A "chunk" is a whitespace-delimited run; it can hold a
# regex word (Config.WORD_TOKEN_PATTERN) only if it has one of these chars.
# A word chunk is [non-word chars][word char][anything]; the split is unique,
# so the possessive patterns below never backtrack inside a chunk.
_WCH = r"\w\u0590-\u05FF'"
_WORD_CHUNK = rf"[^\s{_WCH}]*+[{_WCH}]\S*+"
_NONWORD_CHUNK = rf"[^\s{_WCH}]++"
_WINDOW_RES = {}


def _words_head_re(words):
    """Matches from the start of a text through its *words*-th word chunk.
    Chunks and word chars do not depend on direction, so the same pattern on a
    REVERSED text finds the *words*-th last chunk -- anchored, one call."""
    rx = _WINDOW_RES.get(words)
    if rx is None:
        rx = _WINDOW_RES[words] = re.compile(
            rf"\s*+(?:{_NONWORD_CHUNK}\s++)*+{_WORD_CHUNK}"
            rf"(?:\s++(?:{_NONWORD_CHUNK}\s++)*+{_WORD_CHUNK}){{{words - 1}}}")
    return rx


def _left_window_start(content, cut, words):
    """Start of the *words*-th last chunk holding a word char before *cut*
    (0 if there are fewer). Measured in words, not characters, so a long run
    of dots, brackets or spaces at a page end cannot push a match out. This
    runs for every page break of every candidate manuscript, hence one
    anchored regex call per probe."""
    head = _words_head_re(max(1, words))
    size = 256
    while True:
        lo = max(0, cut - size)
        rev = content[lo:cut][::-1]
        m = head.match(rev)
        # The reversed text ends at lo: a chunk cut through by lo only looks complete.
        if m is not None and (m.end() < len(rev) or lo == 0 or content[lo - 1].isspace()):
            return cut - m.end()
        if lo == 0:
            return 0
        size *= 4


def _right_window_end(content, cut, words):
    """End of the *words*-th chunk holding a word char from *cut* on
    (len(content) if there are fewer)."""
    head = _words_head_re(max(1, words))
    size = 256
    while True:
        hi = min(len(content), cut + size)
        m = head.match(content, cut, hi)
        # endpos acts as the end of the text: a chunk cut through by hi only looks complete.
        if m is not None and (m.end() < hi or hi == len(content) or content[hi].isspace()):
            return m.end()
        if hi == len(content):
            return len(content)
        size *= 4


def _query_has_brackets(query_str: str) -> bool:
    """Return True if *query_str* contains literal square brackets.

    Responsa gap operators like ``[3]`` and ``[|2]`` are NOT literal
    bracket searches — strip them before checking.
    """
    stripped = re.sub(r'\[\|?\d+\]', '', query_str)
    return '[' in stripped or ']' in stripped


def _strip_brackets(text: str) -> str:
    """Remove all square brackets from *text*."""
    return text.replace('[', '').replace(']', '')


_BRACKET_RE = re.compile(r'[\[\]]')


def _unstripped_span(text, start, end):
    """Where the span [start, end) of _strip_brackets(text) stands in *text*: the
    same characters, with any brackets among them (של[ו]ם for שלום); a bracket that
    closes or opens a pair right at its edge is kept with it (ב[ג], not ב[ג), never
    a letter outside the span."""
    if 0 <= start < end:
        # The k-th kept character stands at k plus the brackets before it. A page has
        # few brackets and thousands of letters: walk the brackets, not the letters
        # (the letter walk below was a third of a Responsa search's time, 2026-11-25).
        s0 = e0 = None
        brackets = 0
        for m in _BRACKET_RE.finditer(text):
            b = m.start()
            if s0 is None and b > start + brackets:
                s0 = start + brackets
            if b > end - 1 + brackets:
                e0 = end + brackets
                break
            brackets += 1
        if s0 is None:
            s0 = start + brackets
        if e0 is None:
            e0 = end + brackets
        if e0 <= len(text):
            seg = text[s0:e0]
            if seg.count('[') > seg.count(']') and text[e0:e0 + 1] == ']':
                e0 += 1
            if seg.count(']') > seg.count('[') and s0 and text[s0 - 1] == '[':
                s0 -= 1
            return s0, e0
    kept, s0, e0 = 0, None, None
    for i, ch in enumerate(text):
        if ch in '[]':
            continue
        if kept == start:
            s0 = i
        kept += 1
        if kept == end:
            e0 = i + 1
            break
    s0 = len(text) if s0 is None else s0
    e0 = len(text) if e0 is None else e0
    # A pair closed or opened right at the edge stays whole: ב[ג] rather than ב[ג.
    seg = text[s0:e0]
    if seg.count('[') > seg.count(']') and text[e0:e0 + 1] == ']':
        e0 += 1
    if seg.count(']') > seg.count('[') and s0 and text[s0 - 1] == '[':
        s0 -= 1
    return s0, e0


def _index_has_field(index, field_name: str) -> bool:
    """Compat gate: True if *index*'s schema defines *field_name*.

    tantivy-py 0.25 ``Schema`` exposes no field introspection, so we probe via
    ``parse_query`` — querying a missing field raises ``ValueError`` mentioning
    'does not exist' / 'not defined in the schema'. Any other outcome (parse OK,
    or an unrelated error such as an unregistered tokenizer) is treated as
    "field present" so we never disable a working field by accident. Register
    tokenizers BEFORE calling this so a hebword field does not look absent.
    """
    if index is None:
        return False
    try:
        index.parse_query(f'{field_name}:probe', [field_name])
        return True
    except ValueError as exc:
        msg = str(exc).lower()
        if 'does not exist' in msg or 'not defined' in msg:
            return False
        return True
    except MemoryError:
        raise
    except Exception:
        return True


def content_search_staleness_messages(genizah_present: bool,
                                      local_present):
    """Human-readable staleness diagnostics for the
    ``content_search`` compat gate.

    The compat gate (:func:`_index_has_field`) lets search keep working against an
    index built before the ``content_search`` field existed — but it does so by
    *silently* degrading Hebrew punctuation/diacritic retrieval to the old
    whitespace-tokenized ``content`` field. This helper turns that silent state
    into one actionable remediation string per degraded index so the condition is
    visible (logged at open + queryable via
    :meth:`SearchEngine.index_staleness_report`).

    Args:
        genizah_present: the main GENIZAH index defines ``content_search``.
        local_present: the LOCAL side-index defines it, or ``None`` when no LOCAL
            index is open (so it contributes no message).

    Returns:
        list[str]: one message per degraded index; empty when nothing is stale.
    """
    messages = []
    if not genizah_present:
        messages.append(
            "GENIZAH index predates the content_search field (SEED-006): Hebrew "
            "punctuation/diacritic retrieval is degraded to whitespace-tokenized "
            "content-only. Rebuild the index via create_index (web: rebuild + "
            "redeploy; desktop: Settings -> Build / Rebuild Index)."
        )
    if local_present is False:
        messages.append(
            "LOCAL (My Library) index predates the content_search field "
            "(SEED-006): Hebrew punctuation/diacritic retrieval is degraded for "
            "local documents. Re-index via My Library -> Re-index All."
        )
    return messages


# Inserted between regex tokens to allow optional combining marks and apostrophe/quote variants.
# U+0022 (ASCII double quote) is included so the second-phase regex filter stays
# symmetric with strip_search_diacritics / COMBINING_DIACRITICALS_PATTERN (which fold U+0022).
# Without it, a clean query retrieves the stored quoted abbreviation via content_search but the
# filter then drops it (no tolerated quote between letters).
MARK_TOLERANT_INSERTER = '[\u0300-\u036F\u0022\u0027\u05F3\u05F4\u2018\u2019]*'


def make_mark_tolerant_pattern(escaped_term: str, inserter: str = MARK_TOLERANT_INSERTER) -> str:
    """Insert optional combining mark matchers between characters of an escaped regex term.

    Takes an already-escaped regex term (from re.escape) and inserts optional
    combining mark matchers between each token. Escape sequences like \\. are
    treated as single tokens.

    Example: re.escape("abc") -> "a[\\u0300-\\u036F]*b[\\u0300-\\u036F]*c"
    """
    if not escaped_term:
        return escaped_term
    # Split escaped string into tokens: \\X (escape sequences) or single chars
    tokens = re.findall(r'\\.|.', escaped_term)
    return inserter.join(tokens)


_PREFIX_TREE_MAX_FORM = 64


def _prefix_tree(forms, inserter=MARK_TOLERANT_INSERTER):
    """The alternation of *forms*, all of one length (each mark-tolerant), as a
    prefix tree: forms that begin with the same characters share their branch.
    Being of one length, a form ends only where no other continues. *inserter*:
    what may stand between two letters (a Responsa highlight lets brackets too)."""
    tree = {}
    for form in forms:
        node = tree
        for char in form:
            node = node.setdefault(char, {})

    def after(node):
        # What follows a character: nothing at a form's end, else a mark gap
        # and the next characters.
        branches = [re.escape(char) + after(node[char]) for char in sorted(node)]
        if not branches:
            return ''
        return inserter + (branches[0] if len(branches) == 1
                           else '(?:' + '|'.join(branches) + ')')

    return '|'.join(re.escape(char) + after(tree[char]) for char in sorted(tree))


def _variant_alternation(forms, inserter=MARK_TOLERANT_INSERTER):
    """build_regex_pattern's alternation of *forms* -- each mark-tolerant, longest
    first -- written as one prefix tree per form length, longest first.

    It matches the same texts, and it tries the forms of each length before any
    shorter one, as the flat alternation does. Among forms of one length the flat
    order was set order (it changes with each process's string hashing); the tree
    tries those forms in another order, so where two of them match at the same
    place it gives a span the flat alternation could give too. Maximum's spellings
    of אתה זכור מעשה עולם (19,000), flat: 904,000 characters, about 22 s to
    compile, 3.6 s (regex) and 0.36 s (re) to search one 4,000-character page; as
    trees: 238,000 characters, 3-4 s, 0.06 s and 0.001 s (2026-10-11).

    Forms are joined flat as before when one is empty, longer than
    _PREFIX_TREE_MAX_FORM (a tree nests a group per character: regex's compiler
    fails between 100 and 200 levels, and the renderer recurses), or holds a
    newline (make_mark_tolerant_pattern's tokenizer does not read one as a
    character, so a tree would match it differently).
    """
    if _tree_falls_back(forms):
        return '|'.join(make_mark_tolerant_pattern(re.escape(form), inserter) for form in forms)
    by_length = {}
    for form in forms:
        by_length.setdefault(len(form), []).append(form)
    return '|'.join(_prefix_tree(by_length[n], inserter) for n in sorted(by_length, reverse=True))


def _tree_falls_back(forms):
    """Whether _variant_alternation joins *forms* flat instead of as prefix trees."""
    return any(not form or len(form) > _PREFIX_TREE_MAX_FORM or '\n' in form for form in forms)


# --- Native matching (stdlib re in process) for engine-built patterns ---------
# The regex module is ~60x slower
# than stdlib re on Extended/Maximum prefix trees, but re holds the GIL and cannot
# be stopped, so only shapes whose cost per start position is bounded go native,
# under a subject cap derived from that cost (search_regex.compile_generated).

# The class the gap-0 separator is built from (its complement, plus the
# apostrophe, is a word character for the separator).
_SEPARATOR_CLASS = r'[^\w\u0590-\u05FF\']'
_INSERTER_CLASS = MARK_TOLERANT_INSERTER[:-1]
# Cost of one failing attempt at a start position: measured 2026-10-12 on
# degenerate text at 12-17 ns per tree level (inserter checks included) and
# 1.1-1.7 ns per sibling branch tried at full CPU clock; under sustained load
# a level cost up to ~30 ns, so the budget in search_regex is a target.
_NS_PER_LEVEL = 20
_NS_PER_SIBLING = 5


@functools.lru_cache(maxsize=1)
def _shared_chars_re():
    """The characters BOTH the inserter class and the separator class match under
    IGNORECASE -- today `"`, U+2018-2019 and U+0300-036F -- derived from the two
    classes over all of Unicode (0.1 s, once per process) so the set cannot drift
    from them. A multi-part native pattern falls back to the regex route on a
    subject holding one: at every part boundary such a character can be read as
    inside a form or between two parts, 2**parts parses on a failing match."""
    inserter = re.compile(_INSERTER_CLASS, re.IGNORECASE)
    separator = re.compile(_SEPARATOR_CLASS, re.IGNORECASE)
    shared = [c for c in map(chr, range(sys.maxunicode + 1))
              if inserter.fullmatch(c) and separator.fullmatch(c)]
    return re.compile('[' + ''.join(re.escape(c) for c in shared) + ']')


def _native_eligible_forms(forms, flags=re.IGNORECASE):
    """Whether one part's spellings *forms* may be matched with stdlib re:
    every form is non-empty, at most _PREFIX_TREE_MAX_FORM characters, without a
    newline (the prefix-tree conditions), holds no inserter-class and no
    separator-class character anywhere -- tested under *flags*, since IGNORECASE
    folds U+0399/U+03B9/U+1FBE into the inserter class -- and is caseless, so
    under IGNORECASE no two tree branches can match the same text."""
    inserter = re.compile(_INSERTER_CLASS, flags)
    separator = re.compile(_SEPARATOR_CLASS, flags)
    for form in forms:
        if not form or len(form) > _PREFIX_TREE_MAX_FORM or '\n' in form:
            return False
        for ch in form:
            if inserter.fullmatch(ch) or separator.fullmatch(ch):
                return False
            if not (ch == ch.lower() == ch.upper()):
                return False
    return True


def _compile_typed_term(term):
    """The pattern for a Fuzzy word matched as typed (not plain Hebrew letters):
    native when its one form is eligible (digits, say), else the interruptible
    route (Latin letters are cased; brackets are separator characters)."""
    pattern = make_mark_tolerant_pattern(re.escape(term))
    if _native_eligible_forms([term]):
        return compile_generated_regex(pattern, re.IGNORECASE,
                                       cost_per_start_ns=_tree_cost_ns([term]))
    return compile_search_regex(pattern, re.IGNORECASE)


def compile_form_scanner(forms, inserter):
    """The places a word's *forms* can begin, for a Responsa fast search
    (shared/responsa_match.py::_Scanner): their prefix trees (_variant_alternation)
    with *inserter* between letters and nothing around them, without IGNORECASE (the
    forms are caseless; *inserter* lists every character it stands for). Native when
    the forms are eligible, as the engine's other trees, else the interruptible route."""
    pattern = _variant_alternation(forms, inserter=inserter)
    if _native_eligible_forms(forms, flags=0):
        return compile_generated_regex(pattern, 0, cost_per_start_ns=_tree_cost_ns(forms))
    return compile_search_regex(pattern, 0)


def _tree_cost_ns(forms):
    """Nanoseconds of one failing attempt of *forms* as _variant_alternation
    matches them (one prefix tree per form length, longest first): per tree its
    depth in levels, plus the siblings a walk may try before the matching
    branch -- the maximum over root-to-leaf paths of the children counts along
    the path. A single form is a tree of one branch per level."""
    by_length = {}
    for form in forms:
        by_length.setdefault(len(form), []).append(form)
    total = 0
    for group in by_length.values():
        tree = {}
        for form in group:
            node = tree
            for char in form:
                node = node.setdefault(char, {})

        def worst(node):
            if not node:
                return 0, 0
            siblings = depth = 0
            for child in node.values():
                s, d = worst(child)
                siblings = max(siblings, s)
                depth = max(depth, d)
            return len(node) + siblings, 1 + depth

        siblings, depth = worst(tree)
        total += _NS_PER_LEVEL * depth + _NS_PER_SIBLING * siblings
    return total


# The word gap is capped in the regular modes (Exact/
# Literal, Variants, Fuzzy -- the ones that can match natively); Responsa [N]
# tokens and Regex mode keep any gap and stay on the interruptible route.
MAX_WORD_GAP = 10
# The modes that never read the word gap: a Regex pattern spells out its own spacing,
# Title, Shelfmark and Catalog search the catalogue records, PGP Tags the tags. No limit
# applies in them, and both apps hide the Gap field there (its value stays, for the next
# mode that reads it).
MODES_WITHOUT_GAP = frozenset({'Regex', 'Title', 'Shelfmark', 'Catalog', 'pgp_tags'})
# The modes that search no transcription text: Title, Shelfmark and Catalog the catalogue
# records, PGP Tags the tags. Both apps hide the Tabular Search button there: the builder
# writes a query on the text.
MODES_WITHOUT_TEXT = frozenset({'Title', 'Shelfmark', 'Catalog', 'pgp_tags'})
# The modes with no Tabular Search button: those, and Regex (the Advanced mode's Regex switch,
# which hides the Advanced row's other controls).
MODES_WITHOUT_TABULAR = MODES_WITHOUT_TEXT | {'Regex'}


def _validate_word_gap(mode, gap, responsa_options=None):
    """Reject a gap over MAX_WORD_GAP in a capped mode with a clear message --
    never clamp: a changed gap is a changed query. Checked at execute_search
    entry, before the LOCAL branch (whose handler swallows a ValueError) and
    the Fuzzy matcher (which never reaches build_regex_pattern)."""
    if gap is None:
        return
    # re's own repeat-count ceiling applies to every mode: one more and the
    # Responsa builder's broad handler turns the OverflowError into an empty
    # result. The [N] token has the same check.
    if int(gap) > _MAX_GAP_TOKEN:
        raise ValueError(f"The gap {gap} is too large; the most is {_MAX_GAP_TOKEN}.")
    if responsa_options and responsa_options.get('responsa_mode'):
        return
    if mode in MODES_WITHOUT_GAP:
        return
    if int(gap) > MAX_WORD_GAP:
        raise ValueError(
            f"The word gap is at most {MAX_WORD_GAP} in Exact, Variants and Fuzzy "
            f"searches (got {gap}); Responsa and Regex searches have no limit.")


def _escape_phrase_backslashes(query):
    """A query string whose every term sits inside "..." (its own quote marks removed),
    with each backslash doubled: in a quoted phrase the query parser reads ``\\`` as an
    escape, so a term ending in one (``שלום\\``) escaped the closing quote and the whole
    query was a syntax error, "0 results" in Exact and an exception in Variants. Doubled,
    it is the literal backslash the term holds, which the verifier still requires."""
    return query.replace('\\', '\\\\')


def _gap_separator(max_gap):
    """The regex between two query words: non-word chars, with up to *max_gap* words between."""
    max_gap = int(max_gap)
    if max_gap == 0:
        # Flexible separator (any non-word char)
        return _SEPARATOR_CLASS + '+'
    # Gap logic
    return rf'(?:{_SEPARATOR_CLASS}+{Config.GAP_WORD_PATTERN}){{0,{max_gap}}}{_SEPARATOR_CLASS}+'


# _add_bracket_variants of a bare word, as (before, after) around it.
_BRACKET_AFFIXES = tuple(tuple(v.split('|')) for v in _add_bracket_variants('|'))


# Fuzzy = near spellings: every whole word
# within a few edits of the query word -- a letter added, dropped or replaced, or two
# neighbours swapped (OSA distance, which is how Tantivy's own fuzzy query counts).
# One edit for a word of 3-4 letters, two from 5 letters. A word of one or two letters,
# which would have none, takes Variants Maximum's spellings instead (_fuzzy_spellings). A
# prefix letter is an edit like any other, so ושלום is a near spelling of שלום ("It's
# fuzzy"); ושלומות, three edits away, is not.
_HEB_LETTERS = 'אבגדהוזחטיכלמנסעפצקרשתךםןףץ'
# Between the letters of a near spelling: the marks and quotes every search
# tolerates, and lacuna brackets -- ו[שלום is the word ושלום.
_FUZZY_INSERTER = MARK_TOLERANT_INSERTER[:-2] + r'\[\]]*'


def _fuzzy_distance(term):
    """The edits a near spelling of *term* may have."""
    if len(term) < 3:
        return 0
    return 1 if len(term) < 5 else 2


@functools.lru_cache(maxsize=256)
def _near_spellings(term):
    """Every string of Hebrew letters within ``_fuzzy_distance(term)`` edits of
    *term*, *term* included -- or None when *term* is not plain Hebrew letters (a
    bracket search, digits, Latin), which is then matched as typed. הצדיק has
    39,687 (0.03 s), of which the index holds 4,262."""
    if not _HEB_LETTER_RUN_RE.fullmatch(term):
        return None
    d = _fuzzy_distance(term)
    found = {term}
    for _ in range(d):
        grown = set(found)
        for w in found:
            for i in range(len(w) + 1):
                if i < len(w):
                    grown.add(w[:i] + w[i + 1:])
                    if i + 1 < len(w):
                        grown.add(w[:i] + w[i + 1] + w[i] + w[i + 2:])
                for ch in _HEB_LETTERS:
                    grown.add(w[:i] + ch + w[i:])
                    if i < len(w):
                        grown.add(w[:i] + ch + w[i + 1:])
        found = grown
    # Two edits can reach a string three apart under OSA (swap two letters, then
    # insert between them); Tantivy's fuzzy query does not count it.
    return frozenset(w for w in found if w and OSA.distance(term, w, score_cutoff=d) <= d)


@functools.lru_cache(maxsize=256)
def _near_spelling_tiers(term):
    """*term*'s near spellings by distance: (0 edits, 1 edit[, 2 edits]) -- so
    retrieval can rank the word itself above one edit, and one edit above two.
    A word Fuzzy matches as typed is its own only tier."""
    spellings = _near_spellings(term)
    if spellings is None:
        return (frozenset({term}),)
    tiers = [set() for _ in range(_fuzzy_distance(term) + 1)]
    for w in spellings:
        tiers[OSA.distance(term, w)].add(w)
    return tuple(frozenset(t) for t in tiers)


#: Fuzzy gives a word shorter than this Variants Maximum's spellings: it has no near spellings
#: (_fuzzy_distance 0), and the letter pairs find what the transcription misreads it as.
FUZZY_MAXIMUM_BELOW = 3
#: The Variants level those spellings come from, at its own pairs and x1-x3.
_FUZZY_SHORT_MODE = 'variants_maximum'
#: Fuzzy's rule, numbered for the search recall harness, which names Fuzzy's configuration by it
#: (scripts/search_recall.py): 1, near spellings for every word; 2, a word under
#: FUZZY_MAXIMUM_BELOW letters takes Variants Maximum's spellings (the harness's fuzzy-maxshort-v1).
FUZZY_RULE_VERSION = 2
# What a Maximum spelling may hold besides letters (a custom pair's dotted letter): Fuzzy
# compares letters only.
_NOT_A_HEB_LETTER_RE = re.compile(f'[^{_HEB_LETTERS}]')
# VariantManagers at Maximum's settings, by the rest of the settings (_maximum_variant_manager).
_MAXIMUM_MANAGERS = {}
_MAXIMUM_MANAGERS_LOCK = threading.Lock()
_MAXIMUM_MANAGERS_KEPT = 16


def _maximum_variant_manager(var_mgr):
    """A VariantManager at Variants Maximum's own pairs and default x1-x3, with *var_mgr*'s
    other settings: its custom letter pairs, its short-word length and aggressive. The search's
    own manager is at the level the search ran with (the website runs Fuzzy at the visitor's
    level), which must not decide a Fuzzy word's spellings. One per such settings, the last
    _MAXIMUM_MANAGERS_KEPT kept. *var_mgr* None: Maximum's settings alone."""
    from types import SimpleNamespace
    from shared.variants import DEFAULT_MAX_CHANGES_BY_PRESET, VariantManager
    settings = getattr(var_mgr, '_settings', None)
    custom = getattr(settings, 'custom_variants', None)
    custom = dict(custom) if isinstance(custom, dict) else {}
    min_len = getattr(settings, 'variant_min_word_len', 2)
    aggressive = bool(getattr(settings, 'variant_aggressive', False))
    # In the pairs' own order, not sorted: VariantManager applies multi-letter pairs in order
    # and keeps the first MAX_MULTICHAR_VARIANTS spellings, so two orders can differ.
    key = (min_len, aggressive, tuple(custom))
    with _MAXIMUM_MANAGERS_LOCK:
        mgr = _MAXIMUM_MANAGERS.get(key)
        if mgr is None:
            if len(_MAXIMUM_MANAGERS) >= _MAXIMUM_MANAGERS_KEPT:
                _MAXIMUM_MANAGERS.pop(next(iter(_MAXIMUM_MANAGERS)))
            mgr = _MAXIMUM_MANAGERS[key] = VariantManager(settings=SimpleNamespace(
                variant_pairs_count=VariantManager._MODE_PAIRS_COUNT[_FUZZY_SHORT_MODE],
                variant_max_changes=DEFAULT_MAX_CHANGES_BY_PRESET['maximum'],
                variant_min_word_len=min_len, variant_aggressive=aggressive, custom_variants=custom))
    return mgr


def _fuzzy_spellings(term, var_mgr):
    """*term*'s spellings under Fuzzy, *term* included, or None when *term* is not plain Hebrew
    letters (matched as typed): its near spellings (_near_spellings), or for a word under
    FUZZY_MAXIMUM_BELOW letters Variants Maximum's spellings, letters only (with *var_mgr*'s
    custom pairs and preferences: _maximum_variant_manager). Per word, so a phrase that mixes
    short and long words gives each its own set. A word with more Maximum spellings than the
    regex budget marks the search cut off, as Variants does (_variants_noting_cutoff)."""
    near = _near_spellings(term)
    if near is None or len(term) >= FUZZY_MAXIMUM_BELOW:
        return near
    forms = _variants_noting_cutoff(_maximum_variant_manager(var_mgr), term, _FUZZY_SHORT_MODE,
                                    Config.REGEX_VARIANTS_LIMIT)
    return frozenset({term} | {w for w in (_NOT_A_HEB_LETTER_RE.sub('', f) for f in forms) if w})


def _fuzzy_tiers(term, var_mgr):
    """((score, spellings), ...) of *term*'s retrieval tiers under Fuzzy, best first, scored
    _FUZZY_TIER_SCORES: the word itself, then one edit, then two -- a Maximum spelling of a
    short word by its distance from the word, two or more counting as two."""
    scores = SearchEngine._FUZZY_TIER_SCORES
    if _near_spellings(term) is None or len(term) >= FUZZY_MAXIMUM_BELOW:
        return tuple(zip(scores, _near_spelling_tiers(term)))
    tiers = [set() for _ in scores]
    for w in _fuzzy_spellings(term, var_mgr):
        tiers[min(OSA.distance(term, w), len(scores) - 1)].add(w)
    return tuple((score, frozenset(t)) for score, t in zip(scores, tiers))


def _spellings_now(term, var_mgr):
    """*term*'s spellings for the Fuzzy search running now, with the search's VariantManager:
    Fuzzy's own (_fuzzy_spellings), unless the search recall harness runs one of its candidates
    (shared/fuzzy_profiles.py: only with its switch on, and only inside its harness_profile)."""
    profile = _fuzzy_profiles.active()
    return _fuzzy_spellings(term, var_mgr) if profile is None else profile.spellings(term)


def _tiers_now(term, var_mgr):
    """((score, spellings), ...) of *term*'s retrieval tiers, best first: Fuzzy's
    (_fuzzy_tiers) unless a harness candidate runs."""
    profile = _fuzzy_profiles.active()
    return _fuzzy_tiers(term, var_mgr) if profile is None else profile.tiers(term)


@functools.lru_cache(maxsize=4096)
def _fuzzy_pattern(forms_per_term, as_typed, max_gap):
    """Regex text for these forms: per query word an alternation of its forms,
    longest first, the words joined as Exact joins them. *as_typed[i]*: word i is
    matched as typed (marks and quotes tolerated, as in Exact), not as a near
    spelling. Only handed to result rows to highlight with; never compiled here."""
    parts = []
    for forms, typed in zip(forms_per_term, as_typed):
        alts = [_fuzzy_form_pattern(f, typed) for f in sorted(forms, key=lambda f: (-len(f), f))]
        parts.append(f"({'|'.join(alts)})")
    return _gap_separator(max_gap).join(parts)


@functools.lru_cache(maxsize=65536)
def _fuzzy_form_pattern(form, typed):
    """One form of _fuzzy_pattern: escaped, with the inserter between its characters."""
    inserter = MARK_TOLERANT_INSERTER if typed else _FUZZY_INSERTER
    return inserter.join(re.findall(r'\\.|.', re.escape(form)))


_HEB_LETTER = _HEB_LETTER_RUN_RE.pattern[:-1]
# A Hebrew word as Fuzzy reads it: letters, with the marks, quotes and lacuna
# brackets a word holds between them; its letters are what is compared.
_FUZZY_WORD_RE = re.compile(f'{_HEB_LETTER}(?:{_FUZZY_INSERTER}{_HEB_LETTER})*')
_FUZZY_FOLD_RE = re.compile(_FUZZY_INSERTER[:-1])
# The same characters as a set, for a quick look at the one after a letter run.
_FUZZY_HELD_CHARS = frozenset(ch for ch in map(chr, range(0x2100)) if _FUZZY_FOLD_RE.match(ch))
# Between the words of a phrase: Exact's separator, and Exact's gap words.
_PHRASE_SEP_RE = re.compile(_gap_separator(0))
_GAP_WORD_RE = re.compile(Config.GAP_WORD_PATTERN)


class _Span:
    """A phrase match, with what callers read from a match object."""
    __slots__ = ('_start', '_end')

    def __init__(self, start, end):
        self._start, self._end = start, end

    def start(self):
        return self._start

    def end(self):
        return self._end

    def span(self):
        return (self._start, self._end)


class _FuzzyMatcher:
    """Fuzzy's verifier, where the other modes have one compiled regex. The near
    spellings run to tens of thousands of strings, far too many for one pattern
    (Fuzzy used the 8,000-form Variants alternation instead, and הצדיק ran out its
    regex budget on a whole manuscript), and a regex per page cost 10 ms to compile
    (אהרן הכהן: 7,000 of them, 70 of its 92 s). So it walks the words of a text
    and looks each up in the set of near spellings: a whole word whose letters are
    one, and for a phrase the next word after Exact's separator and up to *gap*
    words between.

    It has what the callers use -- ``search(text, pos)``, ``pattern`` (the words as
    typed) -- so their bracket, position, page-break and highlight handling apply
    as they are; and ``pattern_for(text)``, the regex a result row for *text*
    highlights with: the near spellings that are words in it. *var_mgr*: the search's
    VariantManager, whose custom pairs and preferences a short word's spellings take
    (_fuzzy_spellings).
    """

    def __init__(self, terms, max_gap, var_mgr=None):
        self._terms = tuple(terms)
        self._spellings = tuple(_spellings_now(t, var_mgr) for t in self._terms)
        typed = tuple(s is None for s in self._spellings)
        # A word that is not plain Hebrew letters is matched as typed, as Exact does.
        self._typed_rx = tuple(
            _compile_typed_term(t) if is_typed else None
            for t, is_typed in zip(self._terms, typed))
        self._typed = typed
        self._gap = max_gap
        self.pattern = _fuzzy_pattern(tuple((t,) for t in self._terms), typed, max_gap)
        self._last_forms = (None, None)

    def _word_end(self, k, text, pos, endpos):
        """Where query word *k* ends when it starts at *pos*, else None."""
        rx = self._typed_rx[k]
        if rx is not None:
            m = rx.match(text, pos, endpos)
            return m.end() if m is not None else None
        m = _FUZZY_WORD_RE.match(text, pos, endpos)
        if m is None:
            return None
        w = m.group()
        return m.end() if (w if w.isalpha() else _FUZZY_FOLD_RE.sub('', w)) in self._spellings[k] else None

    def _rest_end(self, text, end, k, endpos):
        """Where query words k.. end when word k-1 ends at *end*, else None. As the
        regex's greedy gap does, more gap words are tried first; a choice whose
        last word is not whole is passed over for the next."""
        starts = []
        p = end
        for _ in range(self._gap + 1):
            sep = _PHRASE_SEP_RE.match(text, p, endpos)
            if sep is None:
                break
            starts.append(sep.end())
            word = _GAP_WORD_RE.match(text, sep.end(), endpos)
            if word is None:
                break
            p = word.end()
        for q in reversed(starts):
            e = self._word_end(k, text, q, endpos)
            if e is None:
                continue
            if k + 1 == len(self._terms):
                if _ends_word(text, e):
                    return e
                continue
            e = self._rest_end(text, e, k + 1, endpos)
            if e is not None:
                return e
        return None

    def _first_words(self, text, pos, endpos):
        """Every place query word 0 occurs from *pos* on, in text order. Walks the
        letter runs and stops where the caller does (most pages hold the word
        early); a run that a mark, quote or bracket joins to more letters is read
        as the whole word and folded. A word that continues one before it is
        dropped by the caller's whole-word test."""
        rx = self._typed_rx[0]
        if rx is not None:
            m = rx.search(text, pos, endpos)
            while m is not None:
                yield m
                m = rx.search(text, m.start() + 1, endpos)
            return
        spellings = self._spellings[0]
        after = pos                     # runs inside a word already read are skipped
        for run in _HEB_LETTER_RUN_RE.finditer(text, pos, endpos):
            if run.start() < after:
                continue
            e = run.end()
            if e < endpos and text[e] in _FUZZY_HELD_CHARS:
                word = _FUZZY_WORD_RE.match(text, run.start(), endpos)
                if word.end() > e:
                    after = word.end()
                    if _FUZZY_FOLD_RE.sub('', word.group()) in spellings:
                        yield word
                    continue
            if run.group() in spellings:
                yield run

    def search(self, text, pos=0, endpos=None):
        _check_deadline()          # the API's time budget (compiled patterns check it per call)
        endpos = len(text) if endpos is None else endpos
        for m in self._first_words(text, pos, endpos):
            if not _starts_word(text, m.start()):
                continue
            if len(self._terms) == 1:
                if _ends_word(text, m.end()):
                    return m
                continue
            e = self._rest_end(text, m.end(), 1, endpos)
            if e is not None:
                return _Span(m.start(), e)
        return None

    def closest(self, text, first, accept):
        """For one query word: of the matches from *first* on that *accept* takes,
        the one nearest the word as typed -- the word itself before one edit, one
        edit before two; the earliest among equals. A page holding the word itself
        then shows it, not an earlier two-edit word (הצדיק showed בדיק)."""
        if len(self._terms) != 1 or self._typed_rx[0] is not None:
            return first
        term = self._terms[0]

        def distance(m):
            return OSA.distance(term, _FUZZY_FOLD_RE.sub('', text[m.start():m.end()]))

        forms = self._forms(text)
        # The nearest any word of this text can be: the walk stops when it is met.
        nearest = min((OSA.distance(term, f) for f in forms[0]), default=0) if forms else 0
        best, best_distance = first, distance(first)
        m = first
        while best_distance > nearest:
            m = self.search(text, m.start() + 1)
            if m is None:
                break
            if accept(m):
                d = distance(m)
                if d < best_distance:
                    best, best_distance = m, d
        return best

    def nearness(self, text, m):
        """How far the occurrence *m* is from the word as typed (0 for a query of several
        words, or one matched as typed): an edition page shows its nearest occurrence, as
        ``closest`` does for a page row."""
        if len(self._terms) != 1 or self._typed_rx[0] is not None:
            return 0
        return OSA.distance(self._terms[0], _FUZZY_FOLD_RE.sub('', text[m.start():m.end()]))

    def exact_occurrence(self, text, pos, endpos):
        """The word as typed, whole, in text[pos:endpos] (one C regex, not the near-spelling
        walk), or None; None also for a query of several words or a typed pattern. An edition
        page that first matched a near spelling shows the word itself when it holds it."""
        if len(self._terms) != 1 or self._typed_rx[0] is not None:
            return None
        rx = getattr(self, '_exact_rx', None)
        if rx is None:
            rx = self._exact_rx = re.compile(
                '(?<![\u05D0-\u05EA])' + re.escape(self._terms[0]) + '(?![\u05D0-\u05EA])')
        return rx.search(text, pos, endpos)

    def _forms(self, text):
        """Per query word, its near spellings that are words of *text* (the word
        itself for one matched as typed), or None when one has none: the text's
        letter runs with marks, quotes and brackets folded away. The last text is
        kept: a row asks for it twice (closest, pattern_for)."""
        if self._last_forms[0] is text:
            return self._last_forms[1]
        words = _HEB_LETTER_RUN_RE.findall(strip_search_diacritics(_strip_brackets(text)))
        forms = []
        for term, spellings in zip(self._terms, self._spellings):
            hits = (term,) if spellings is None else tuple(sorted(spellings.intersection(words)))
            if not hits:
                forms = None
                break
            forms.append(hits)
        forms = None if forms is None else tuple(forms)
        self._last_forms = (text, forms)
        return forms

    def pattern_for(self, text):
        forms = self._forms(text)
        return self.pattern if forms is None else _fuzzy_pattern(forms, self._typed, self._gap)


_POSITION_FIELDS = {
    'start': 'content_head',
    'end': 'content_tail',
    'line_start': 'line_starts',
    'line_end': 'line_ends',
    'whole_line': 'line_starts',        # its first word; _accept holds the match to both ends
}


def _fuzzy_matcher(terms, max_gap, var_mgr=None):
    """A _FuzzyMatcher for *terms*, or None when there are none (as build_regex_pattern).
    *var_mgr*: the search's VariantManager (None: Variants Maximum's settings alone)."""
    terms = [t for t in terms if t]
    return _FuzzyMatcher(terms, max_gap, var_mgr) if terms else None



# ==============================================================================
#  SEARCH ENGINE
# ==============================================================================
# Reciprocal Rank Fusion constant: BM25 scores from two
# independent indexes are not comparable, so LOCAL + Genizah hits are fused by
# rank. k=60 is the Cormack/Clarke (2009) default.
RRF_K = 60

# Progress PHASES, reported through the optional `phase_callback` that
# execute_search / _query_local_index accept.  Deliberately a small closed
# vocabulary of stable codes, NOT free text: the UI maps the code to a
# translated label and switches the progress bar to indeterminate, so it must
# never have to pattern-match on prose.  A phase is not a status message.
PHASE_LOCAL_SEARCH = 'local_search'
# The editions leg of a search with editions: the desktop ignores phases
# it does not know.
PHASE_EDITIONS_SEARCH = 'editions_search'


#: Padding (characters) kept either side of a matched span in composition
#: snippets.
COMPOSITION_SNIPPET_PAD = 60


def build_marked_composition_fragment(content, span_start, span_end,
                                      pad=COMPOSITION_SNIPPET_PAD):
    """Return one composition snippet with the matched span in ``*`` markers.

    Extracted from ``search_composition_logic`` so the marker contract can be
    tested without a Tantivy index (PR #325 workflow review: the fix below
    shipped unproven because nothing could reach these two lines cheaply).

    A literal ``*`` already present in the manuscript text is replaced with a
    space FIRST: every consumer treats ``*`` as a highlight delimiter -- the
    parallels xlsx export splits on it to build red+bold runs, and one stray
    marker restyles the remainder of the cell. ``highlight`` and
    ``_highlight_by_span`` in this module already apply the same rule; the
    composition builder did not, and the xlsx highlighting work made the gap
    visible.
    """
    if not content:
        return ''
    start = max(0, span_start - pad)
    end = min(len(content), span_end + pad)
    return (content[start:span_start].replace('*', ' ')
            + '*' + content[span_start:span_end].replace('*', ' ')
            + '*' + content[span_end:end].replace('*', ' '))


def mark_word_highlights(snippet, highlights):
    """Wrap each (start, end) character span of ``snippet`` in ``*`` markers.

    Extracted for the same reason as ``build_marked_composition_fragment``
    above: the marker contract must be testable without a Tantivy index.

    The source-context builder inserted markers into
    the user's PASTED text verbatim, so a literal ``*`` already in it (a
    copied footnote marker, say) toggled the xlsx rich-text state and styled
    the rest of the cell as matched. Neutralize literal asterisks FIRST --
    ``.replace`` is length-preserving, which is what keeps the span offsets
    (measured on the raw snippet) valid -- then insert in reverse order so
    earlier offsets survive the splices. Same rule as ``highlight``,
    ``_highlight_by_span`` and the composition-fragment builder above.
    """
    result = snippet.replace('*', ' ')
    for word_start, word_end in reversed(highlights):
        result = (result[:word_start] + '*' + result[word_start:word_end]
                  + '*' + result[word_end:])
    return result


@dataclass
class _CrossingPlan:
    """Where a Responsa search reads the matches that run across pages, after its page
    documents (SearchEngine._responsa_crossings)."""
    route: Optional[str] = None     # 'aggregates' (whole-manuscript / part docs), 'seams', or None
    side: int = 0                   # word chunks each side of a break: the seams' window, or *windows*'
    windows: bool = False           # aggregates: only the matches across a break, break by break
    bounded: bool = False           # aggregates: read only when at most RESPONSA_STAR_AGGREGATE_LIMIT
    note: Optional[str] = None      # why some were not searched (the search is marked "N+")


# A page header's FL id (MetadataManager.parse_full_id_components: the first FL\d+).
_FL_ID_RE = re.compile(r'FL(\d+)')


def _page_text(engine, uid):
    """``{'text'}`` of a page; with ``reading`` where the text is its reading's, the index having none
    (shared/new_pages.py)."""
    text = engine.get_full_text_by_id(uid)
    only = None if text else new_pages.only_text(uid)
    if not only:
        return {'text': text}
    return {'text': only['text'], 'reading': {'in': 'new', **{k: only[k] for k in ('batch', 'added', 'source', 'only')}}}


class SearchEngine:
    """Run searches, build queries, and provide browsing utilities."""
    # Editions search, as class defaults so an engine made without __init__
    # (tests' stand-ins) is a main engine with no editions child. Never mutated in place.
    _edition_leaf = False
    _editions = None
    _editions_dir = None
    _editions_wanted = False
    _edition_entries = {}
    _edition_generation = {}

    def __init__(self, meta_mgr, variants_mgr, *, worker_mode=False, open_local=True,
                 index_path=None, edition_leaf=False, build_fl_index=True):
        self._worker_mode = worker_mode
        self.meta_mgr = meta_mgr
        self.var_mgr = variants_mgr
        self.index = None
        self.searcher = None
        # Editions search: *index_path* opens another index than
        # <INDEX_DIR>/tantivy_db; *edition_leaf* makes this engine the editions index's leaf
        # (its own browse map, every edition uid kept, no seams, no child, no My Library).
        # A main engine holds the leaf as its child (attach_editions).
        self._index_path = index_path
        self._edition_leaf = bool(edition_leaf)
        self._editions = None
        self._readings = None           # the readings' index (install_readings: the desktop)
        self._editions_dir = None
        self._editions_wanted = False
        self._edition_generation = {}
        self._edition_entries = {}
        if self._edition_leaf:
            self._browse_map_cache = None
        # The seam index and the reversed-words field, when the
        # open index has them (_open_index_format); off for an old index.
        self.index_format = None
        self.seam_index = None
        self.seam_searcher = None
        self.seam_words = 0
        self._has_reversed_words = False
        # Compat gate: whether the on-disk main / LOCAL indexes carry
        # the additive content_search field. Set at open time; gates the Stage 2
        # OR-fallback so the NEW query code never crashes against an OLD index
        # built before content_search existed (graceful degradation to content).
        self._has_content_search = False
        # FL ID index for O(1) browse lookup (built in background)
        self._fl_id_index = None  # dict: fl_digits_str -> list of (sys_id, page_idx)
        self._fl_id_index_building = False
        self._fl_id_index_lock = threading.Lock()
        # Bumped by browse_map_replaced(): a build that started from the old map stores
        # nothing and goes again from the new one.
        self._fl_id_index_generation = 0
        self.reload_index()
        # The desktop passes build_fl_index=False: its startup queue builds the lookup once the
        # restored manuscript is shown (desktop/startup_work.py, build_fl_id_index_now).
        if not worker_mode and not self._edition_leaf and build_fl_index:
            self.start_fl_id_index_build()
        # Open LOCAL side-index alongside main.
        self.local_index = None            # tantivy.Index for LOCAL side-index
        self.local_searcher = None         # tantivy.Searcher snapshot
        self._local_has_content_search = False  # compat gate (LOCAL)
        self.local_lab_searcher = None     # tantivy.Searcher for LOCAL LAB side-index
        self._local_lab_index = None       # tantivy.Index for LOCAL LAB side-index (parse_query)
        self.local_lab_searcher_stale = False  # True when weights_hash mismatch
        self._lab_local_meta = None        # dict from .meta.json, or None
        # Instrumentation for test spies.
        self._last_local_query_regex = None
        # Per-sys_id page-list cache for get_local_browse_page.
        self._local_pages_cache = {}
        # Weakref to MyLibraryTab for is_searchable gate.
        # Default True when no tab attached (e.g. standalone CLI / tests).
        self._my_library_tab_ref: weakref.ref | None = None
        # Error from last atomic rebuild attempt; surfaced in UI banner.
        self._local_open_error: str | None = None
        if open_local and not self._edition_leaf:
            self._open_local_searcher()

    # --- Editions: the leaf engine on the editions index ----------------------

    def set_edition_generation(self, gen_dir, meta, edition_map):
        """A leaf's generation (shared/editions_search.py::open_editions_engine, after its
        readiness check): its browse map (sys_id -> edition documents, never passed
        through dedupe_browse_map or the automatic-page repair) and the build it is of."""
        self._editions_dir = gen_dir
        self._browse_map_cache = {str(k): v for k, v in (edition_map or {}).items()}
        self._edition_entries = {e.get('uid'): e for pages in self._browse_map_cache.values()
                                 for e in pages if e.get('uid')}
        inputs = (meta or {}).get('inputs') or {}
        self._edition_generation = {'build_id': (meta or {}).get('build_id'),
                                    'cleaner_version': inputs.get('cleaner_version')}
        # Translations (from builder 3): counted by the meta and told apart by the index's
        # relation field. Either missing: the generation holds editions only, and a search
        # that asks for the translations finds none of them here (translations plan).
        from shared.editions_indexer import translation_count
        self._edition_has_relation = _index_has_field(getattr(self, 'index', None), 'relation')
        self._edition_translations = (translation_count(meta) if self._edition_has_relation else 0)
        # Builder 3 lower-cases content_search: the lookups the field's analyzer does not
        # lower-case (Responsa's patterns, bracketed forms) are lower-cased for it.
        try:
            builder = int(inputs.get('builder_version') or 0)
        except (TypeError, ValueError):
            builder = 0
        self._edition_fold_case = builder >= 3 and self._edition_has_relation
        # Builder 4 lower-cases the head, tail and line fields too: a position search looks its
        # words up lower-cased there (_position_folds_case), never on a builder-3 generation,
        # whose position fields keep the text's case.
        self._edition_position_fold_case = builder >= 4 and self._edition_has_relation

    def attach_editions(self, gen_dir=None):
        """Open the editions generation at *gen_dir* (default <INDEX_DIR>/Editions) as this
        engine's child when it is ready (shared/editions_search.py::check_generation).
        Returns whether it is open. Never from __init__ or the UI thread: it opens an index."""
        from shared.editions_search import open_editions_engine
        if self._edition_leaf:
            return False
        self.close_editions()
        return self.install_editions(open_editions_engine(self.meta_mgr, self.var_mgr, gen_dir), gen_dir)

    def install_editions(self, child, gen_dir=None):
        """Put *child* -- a leaf opened elsewhere on the generation at *gen_dir*
        (``open_editions_engine``, which the desktop runs in a background thread: it opens an
        index) -- in place as this engine's editions child, closing the one before. Returns
        whether one is open; None installs nothing (and reload_index still reopens
        *gen_dir*). Called on the thread that owns the engine's lifecycle (the desktop's UI
        thread), never while a search reads the child it replaces."""
        if self._edition_leaf:
            return False
        self.close_editions()
        self._editions_dir = gen_dir
        self._editions_wanted = True      # reload_index reopens it
        self._editions = child
        return child is not None

    def install_readings(self, child):
        """The desktop's second automatic transcription (shared/new_readings.py): *child*, an engine
        on its index, is searched beside this one's (``_main_leg``) until another, or None, takes
        its place. On the thread that owns the engine, as install_editions."""
        before, self._readings = self._readings, child
        if before is not None:
            before.close_index()

    def _main_leg(self, query_str, mode, gap, *, _leg=None, preview_callback=None, _feed=None, **args):
        """The main index's leg of a search, with the readings' results joined in where their index
        is open. No early rows then: they are the start of the finished list, which the readings'
        rows change."""
        child = getattr(self, '_readings', None)
        if (child is None or child.searcher is None or mode in ('Title', 'Shelfmark')
                or args.get('corpus_scope') == 'local' or args.get('max_rows')):
            return self._execute_search_leg(query_str, mode, gap, _leg=_leg, preview_callback=preview_callback,
                                            _feed=_feed, **args)
        from shared.new_readings import join_in_process
        rows = self._execute_search_leg(query_str, mode, gap, _leg=_leg, **args)
        if child.var_mgr is not self.var_mgr:       # as _editions_for_request
            child = copy.copy(child)
            child.var_mgr = self.var_mgr
        own = {k: v for k, v in args.items() if k not in ('metadata_sys_ids', 'near_spellings', 'max_rows')}
        return join_in_process(child, rows, query_str, mode, gap, own, grouped=_leg is not None)

    def detach_editions(self):
        """Close the editions child for good: reload_index no longer reopens it."""
        self._editions_wanted = False
        self.close_editions()

    def set_editions_reopen(self, reopen):
        """Whether reload_index reopens the editions child after it reopens the main index.
        The child open now is left as it is. The desktop turns it off
        while a main-index build or a sidecar update runs: the generation it would reopen,
        on the thread that reloads (the UI thread), was built from the inputs being replaced
        and is closed again when they are (desktop/editions_index.py).
        install_editions turns it on again."""
        self._editions_wanted = bool(reopen) and not self._edition_leaf

    def close_editions(self):
        """Release the editions child (before its generation is promoted)."""
        child = getattr(self, '_editions', None)
        self._editions = None
        if child is not None:
            child.close_index()

    def reload_editions(self):
        """Reopen the editions child from its directory (after a promotion)."""
        return self.attach_editions(getattr(self, '_editions_dir', None))

    def editions_ready(self) -> bool:
        """An editions index is open beside this one."""
        child = getattr(self, '_editions', None)
        return child is not None and child.searcher is not None

    def translations_ready(self) -> bool:
        """The editions index open beside this one (or this leaf) holds the translations
        (builder 3: its meta counts them and its documents say which they are)."""
        leaf = self if self._edition_leaf else getattr(self, '_editions', None)
        return (leaf is not None and getattr(leaf, 'searcher', None) is not None
                and getattr(leaf, '_edition_translations', 0) > 0)

    def _relation_filter(self, relations):
        """``(occur, query)`` that keeps a leaf's search to *relations* (``edition`` /
        ``translation``), or None when nothing is left out. None of them asked for: editions
        only (every caller before the translations). An index without the field holds
        editions only: nothing to leave out (its callers never ask it for the translations:
        execute_search and execute_search_leg check ``translations_ready`` first)."""
        from shared.editions_indexer import RELATION_EDITION, RELATION_TRANSLATION
        wanted = set(relations or (RELATION_EDITION,))
        if not self._edition_leaf or not getattr(self, '_edition_has_relation', False):
            return None
        if wanted >= {RELATION_EDITION, RELATION_TRANSLATION}:
            return None
        term = self.index.parse_query(f'relation:{RELATION_TRANSLATION}', ['relation'])
        return (tantivy.Occur.Must if wanted == {RELATION_TRANSLATION} else tantivy.Occur.MustNot), term

    def _with_relations(self, query, relations):
        """*query* kept to *relations* (``_relation_filter``)."""
        flt = self._relation_filter(relations)
        if flt is None or query is None:
            return query
        return tantivy.Query.boolean_query([(tantivy.Occur.Must, query), flt])

    def edition_entry(self, sys_id, version):
        """The editions index's entry for *version* (``fgp:<id>`` / ``pgp:<id>``, an edition
        record's ``version``) on manuscript *sys_id*: ``{uid, full_header, source, edition_id,
        also_ids, page_uid, credit}``, or None when that edition of that manuscript is not in the
        open generation (or no editions index is open). An id merged into another text's
        document (``also_ids``) finds that document."""
        from shared.editions_search import INDEX_SOURCE_KINDS
        leaf = self if self._edition_leaf else getattr(self, '_editions', None)
        m = re.match(r'^(fgp|pgp):(\d+)$', str(version or ''))
        if leaf is None or m is None:
            return None
        kind, eid = m.groups()
        # An edition of the manuscript's other record is opened on the record with the pages.
        held = getattr(leaf, '_browse_map_cache', None) or {}
        for entry in [*(held.get(str(sys_id)) or ()), *(held.get(same_manuscript.also(sys_id)) or ())]:
            if INDEX_SOURCE_KINDS.get(entry.get('source')) != kind:
                continue
            if str(entry.get('edition_id')) == eid or eid in {str(i) for i in entry.get('also_ids') or []}:
                return dict(entry)
        return None

    def _editions_for_request(self):
        """The child bound to this engine's variant and metadata managers: a request-scoped
        copy of the engine (desktop engine_with_variant_settings) gets a copy of the child
        that expands variants with the same settings."""
        child = getattr(self, '_editions', None)
        if child is None or child.searcher is None:
            return None
        if child.var_mgr is self.var_mgr and child.meta_mgr is self.meta_mgr:
            return child
        view = copy.copy(child)
        view.var_mgr = self.var_mgr
        view.meta_mgr = self.meta_mgr
        return view

    def attach_my_library_tab(self, tab) -> None:
        """Attach a weakref to the MyLibraryTab for is_searchable gate.

        Called from MyLibraryTab.__init__ after engine reference is available.
        The gate at _query_local_index checks is_searchable via this weakref.
        Default-True when weakref is dead (engine running standalone / tests).
        """
        self._my_library_tab_ref = weakref.ref(tab)

    def close_local_searcher(self) -> None:
        """Close BOTH main + LAB searcher + index handles.

        Called BEFORE os.rename in rebuild_main_index_atomic to prevent
        Windows os error 5 (Access denied) from an open reader handle.
        Closes the FULL handle graph:
          local_searcher, local_index, local_lab_searcher, _local_lab_index
        (note underscore prefix on _local_lab_index — verified at genizah_core.py:6745).
        """
        self.local_searcher = None
        self.local_index = None
        self.local_lab_searcher = None
        self._local_lab_index = None  # exact attribute name (line 6745)

    def close_local_lab_searcher(self) -> None:
        """LAB-only variant used by rebuild_lab_index_atomic."""
        self.local_lab_searcher = None
        self._local_lab_index = None

    def _open_local_searcher(self) -> None:
        """Open LOCAL side-index with atomic-rebuild recovery.

        Replaces a silent None fallback.
        On Index.open exception OR schema-mismatch, attempts atomic rebuild from
        cached_text via LocalIndexer. On rebuild failure, logs + sets both to None
        AND records error in self._local_open_error for UI banner consumption.
        Does NOT silently create a fresh empty index on corruption.
        """
        self.local_index = None
        self.local_searcher = None
        self._local_open_error = None

        if not os.path.isdir(Config.LOCAL_INDEX_DIR):
            LOGGER.info(
                "LOCAL side-index dir not present (no scan yet?): %s",
                Config.LOCAL_INDEX_DIR,
            )
            return

        from shared.local_indexer import (
            build_local_schema,
            LocalIndexer,
            migrate_legacy_local_db,
            _compute_schema_marker,
            _read_schema_marker,
        )

        # Check schema marker
        expected_marker = _compute_schema_marker(build_local_schema)
        actual_marker = _read_schema_marker(Config.LOCAL_INDEX_DIR)
        schema_mismatch = (actual_marker != expected_marker)

        try:
            schema = build_local_schema()
            local_index = tantivy.Index(schema, path=Config.LOCAL_INDEX_DIR)
            register_search_tokenizers(local_index)  # hebword + builtins
            if schema_mismatch:
                raise RuntimeError(
                    f"Schema marker mismatch (actual={actual_marker!r}, "
                    f"expected={expected_marker!r})"
                )
            self.local_index = local_index
            self.local_searcher = local_index.searcher()
            self._local_has_content_search = _index_has_field(local_index, "content_search")
            self._warn_if_local_index_stale()
            LOGGER.info("LOCAL side-index opened: %s", Config.LOCAL_INDEX_DIR)
        except MemoryError:
            raise
        except Exception as open_exc:
            if getattr(self, '_worker_mode', False):
                raise RuntimeError('Local index needs maintenance before it can be searched.') from open_exc
            LOGGER.warning(
                "LOCAL index open/schema-check failed: %r — attempting atomic rebuild",
                open_exc,
            )
            try:
                import gc as _gc
                # Drop the probe Tantivy handle opened above BEFORE
                # constructing the indexer. The LocalIndexer constructor performs the
                # atomic rebuild from cached_text on the mismatch/open-failure it
                # re-detects (which renames LOCAL_INDEX_DIR); a live read handle here
                # would block os.rename on Windows.
                local_index = None
                _gc.collect()
                # DB must live OUTSIDE the atomically-swapped LocalIndex
                # dir; migrate any legacy in-dir DB out before constructing.
                db_path = migrate_legacy_local_db(Config.LOCAL_INDEX_DIR)
                # The constructor already does the SINGLE atomic rebuild
                # on the same mismatch — do NOT call rebuild_main_index_atomic() again
                # (the prior code rebuilt twice: once in __init__, once explicitly).
                indexer = LocalIndexer(
                    index_dir=Config.LOCAL_INDEX_DIR,
                    lab_index_dir=Config.LOCAL_LAB_INDEX_DIR,
                    db_path=db_path,
                )
                # Close the temp indexer's writer + index handles before
                # opening the live searcher below, so its writer lock is released
                # (a still-live writer would block writer acquisition on the dir).
                try:
                    indexer._close_internal_writer_index()
                except MemoryError:
                    raise
                except Exception:
                    LOGGER.exception("temp indexer close failed (continuing)")
                schema2 = build_local_schema()
                local_index2 = tantivy.Index(schema2, path=Config.LOCAL_INDEX_DIR)
                register_search_tokenizers(local_index2)
                self.local_index = local_index2
                self.local_searcher = local_index2.searcher()
                self._local_has_content_search = _index_has_field(local_index2, "content_search")
                self._warn_if_local_index_stale()
                LOGGER.info(
                    "LOCAL side-index: atomic rebuild succeeded, reopened: %s",
                    Config.LOCAL_INDEX_DIR,
                )
            except MemoryError:
                raise
            except Exception as rebuild_exc:
                LOGGER.error("LOCAL atomic rebuild failed: %r", rebuild_exc)
                self._local_open_error = str(rebuild_exc)
                self.local_index = None
                self.local_searcher = None

    def reload_local_indexes(self) -> None:
        """Reopen LOCAL Tantivy searchers (main + LAB) so newly
        committed docs become visible in the live session.

        Called by MyLibraryTab AFTER every refresh / delete / rebuild /
        recovery commit. Idempotent + defensive: on any open failure, the searcher
        falls back to None.
        """
        # Invalidate page-list cache so get_local_browse_page
        # sees fresh docs after a rebuild/refresh.
        self._local_pages_cache = {}
        self._open_local_searcher()
        self.reload_local_lab_index()

    def reload_local_lab_index(self) -> None:
        """LAB-only narrow reload. Reopens self.local_lab_searcher
        and re-reads the .meta.json staleness sentinel.

        Also reads .meta.json for the weights_hash freshness check.
        """
        self.local_lab_searcher = None
        self._lab_local_meta = None
        try:
            if os.path.isdir(Config.LOCAL_LAB_INDEX_DIR):
                from shared.local_indexer import build_local_lab_schema, LocalIndexer
                schema = build_local_lab_schema()
                local_lab_index = tantivy.Index(schema, path=Config.LOCAL_LAB_INDEX_DIR)
                # Mirror of LabEngine.reload_local_lab_index:
                # the LOCAL LAB schema's fingerprint / fingerprint_dyn / content
                # fields use tokenizer_name="simple" (text_ngram uses "whitespace").
                # Without registering them on this freshly-opened Index, any
                # parse_query against those fields raises
                # ValueError('The tokenizer "simple" ... is unknown'). Register
                # before creating the searcher / running any query.
                for _tk_name, _tk in (
                    ("simple", tantivy.Tokenizer.simple()),
                    ("whitespace", tantivy.Tokenizer.whitespace()),
                ):
                    try:
                        local_lab_index.register_tokenizer(
                            _tk_name, tantivy.TextAnalyzerBuilder(_tk).build()
                        )
                    except MemoryError:
                        raise
                    except Exception:
                        pass  # May fail on reopen — non-fatal, like _ensure_lab_tokenizers
                self.local_lab_searcher = local_lab_index.searcher()
                # Read .meta.json for weights_hash freshness check
                self._lab_local_meta = LocalIndexer.read_lab_meta(Config.LOCAL_LAB_INDEX_DIR)
                self._local_lab_index = local_lab_index  # kept for parse_query
                LOGGER.info(
                    "HIGH-1 reload: LOCAL LAB side-index reopened: %s",
                    Config.LOCAL_LAB_INDEX_DIR,
                )
            else:
                LOGGER.info(
                    "HIGH-1 reload: LOCAL LAB side-index dir absent; searcher=None"
                )
        except MemoryError:
            raise
        except Exception as e:
            LOGGER.warning(
                "HIGH-1 reload: LOCAL LAB side-index unavailable: %r", e
            )
            self.local_lab_searcher = None
            self._lab_local_meta = None

    def _current_lab_weights_hash(self) -> str:
        """Compute hash of current LAB weights for the staleness check.

        ``dynamic_rank_map`` and ``settings`` are NOT defined on
        :class:`SearchEngine` — they live on :class:`LabEngine`.  Until the
        two classes share a registry, ``getattr`` with safe defaults is the
        smallest correctness fix:

          * On a real :class:`SearchEngine` (no LAB attrs) the function returns
            a deterministic hash of "no weights" → never crashes.
          * On a :class:`LabEngine` instance (or a SearchEngine that has been
            wired to a LabEngine and forwards attribute access), the real LAB
            weights are picked up via ``getattr`` and the hash matches what
            ``build_lab_side_index`` writes into ``.meta.json``.
        """
        # Standard composition uses the LabEngine's hash;
        # SearchEngine.dynamic_rank_map is always None → would never match
        # .meta.json otherwise. The app injects
        # searcher._lab_weights_hash_override = lab_engine._current_lab_weights_hash()
        # (at GenizahGUI init + after every LOCAL LAB rebuild) so the
        # standard-composition freshness check compares against the SAME hash the
        # index was built with, letting 'all'-scope LOCAL LAB hits through.
        _override = getattr(self, '_lab_weights_hash_override', None)
        if _override:
            return _override
        import hashlib as _hashlib
        import json as _json
        # Use getattr defaults so missing attrs don't raise.
        dyn_map = getattr(self, "dynamic_rank_map", None)
        settings = getattr(self, "settings", None)
        weights_dict = {
            "dynamic_rank_map": dyn_map if dyn_map else None,
            "use_dynamic_weights": (
                getattr(settings, "use_dynamic_weights", False)
                if settings is not None
                else False
            ),
        }
        return _hashlib.sha256(
            _json.dumps(weights_dict, sort_keys=True, default=str).encode("utf-8")
        ).hexdigest()

    def _check_local_lab_freshness(self) -> bool:
        """Return True if LOCAL LAB index is fresh; False if stale or missing.

        Side effect: sets self.local_lab_searcher_stale.
        Compares current LAB weights_hash to value stored in .meta.json.
        """
        if self.local_lab_searcher is None:
            return False
        meta = self._lab_local_meta
        if not meta:
            self.local_lab_searcher_stale = True
            LOGGER.info("LOCAL LAB index has no .meta.json — treating as stale")
            return False
        current_hash = self._current_lab_weights_hash()
        if meta.get("weights_hash") != current_hash:
            self.local_lab_searcher_stale = True
            LOGGER.info(
                "LOCAL LAB index stale (weights changed); banner surface required"
            )
            return False
        self.local_lab_searcher_stale = False
        return True

    def rebuild_local_lab_index(self, local_indexer, lab_engine=None) -> None:
        """Trigger LOCAL LAB rebuild via LocalIndexer, passing fingerprint helpers
        as callbacks. Called from MyLibraryTab Refresh
        and Tools→Rebuild LAB.

        The three bound-method callbacks (_compute_fingerprint_dyn,
        _compute_fingerprint_static, _normalize_text) are thin wrappers around
        the existing text_to_fingerprint / lab_index_normalize helpers in this class.

        The LAB weights (``dynamic_rank_map`` + ``settings``) live on
        :class:`LabEngine`, NOT on :class:`SearchEngine` (same split as
        for ``_current_lab_weights_hash``). The caller passes the live LabEngine
        as ``lab_engine`` so the weights — and therefore the build-time
        fingerprints and the ``weights_hash`` written into ``.meta.json`` —
        match what the LabEngine freshness check recomputes. Falling back to
        ``self`` with ``getattr`` defaults keeps a plain SearchEngine from
        raising ``AttributeError``; sourcing weights from ``self`` (None map)
        would make the freshness check see a different hash and judge the index
        perpetually stale.
        """
        weights_source = lab_engine if lab_engine is not None else self
        dyn_map = getattr(weights_source, "dynamic_rank_map", None)
        settings = getattr(weights_source, "settings", None)
        # Normalize identically to LabEngine._current_lab_weights_hash so the
        # weights_hash written here matches the freshness check exactly.
        lab_weights = {
            "dynamic_rank_map": dyn_map if dyn_map else None,
            "use_dynamic_weights": (
                getattr(settings, "use_dynamic_weights", False)
                if settings is not None else False
            ),
        }
        local_indexer.build_lab_side_index(
            lab_weights=lab_weights,
            fingerprint_dyn_fn=self._compute_fingerprint_dyn,
            fingerprint_static_fn=self._compute_fingerprint_static,
            normalize_text_fn=self._normalize_text,
            lab_schema_version=1,
            dynamic_rank_map=dyn_map,
        )
        # Reload so newly built index is visible in live session
        self.reload_local_lab_index()

    def _compute_fingerprint_dyn(self, content: str, dynamic_rank_map) -> str:
        """Compute fingerprint_dyn for a content string using the given rank map.
        Callback — wraps text_to_fingerprint with dynamic weights."""
        from genizah_core import text_to_fingerprint  # noqa: PLC0415 -- lazy
        return text_to_fingerprint(content, freq_map=dynamic_rank_map)

    def _compute_fingerprint_static(self, content: str) -> str:
        """Compute static fingerprint for a content string using HEBREW_FREQ.
        Callback — wraps text_to_fingerprint with static weights."""
        from genizah_core import text_to_fingerprint, HEBREW_FREQ  # noqa: PLC0415 -- lazy
        return text_to_fingerprint(content, freq_map=HEBREW_FREQ)

    def _normalize_text(self, content: str) -> str:
        """Normalize content for the text_normalized field (passed in as a callback).

        Wraps ``LabEngine.lab_index_normalize`` — a pure ``@staticmethod`` that
        lives on :class:`LabEngine`, NOT on :class:`SearchEngine`. The previous
        ``self.lab_index_normalize`` raised ``AttributeError`` whenever this
        callback ran on a SearchEngine, which aborted every LOCAL LAB rebuild at
        ``build_lab_side_index``'s pre-flight probe — so ``.meta.json`` was never
        written, the index stayed perpetually "stale", and a doomed rebuild was
        re-attempted on every startup/refresh (console churn + wasted reloads)."""
        from shared.lab_engine import LabEngine  # noqa: PLC0415 -- lazy; avoids module cycle
        return LabEngine.lab_index_normalize(content)

    @bounded_search
    def _query_local_index(self, query_str: str, mode: str, gap: int,
                           limit=None, regex=None, tantivy_query_str=None,
                           progress_callback=None, phase_callback=None, tantivy_query=None,
                           accept=None, pattern_str=None, strip_brackets=False):
        """Query the LOCAL side-index. Returns [] if local_searcher is None.

        Note: this uses a simplified parse_query (not the full Responsa
        expansion pipeline used by the main searcher). The full builder is not extracted yet.

        Accept an optional `regex` parameter so each hit dict
        can carry `highlight_pattern` + asterisk-marker `snippet`, matching
        the Genizah hit shape. When `regex` is None (legacy callers), hits
        are returned with raw snippets (back-compat).

        LOAD-BEARING: when
        `regex` is provided AND `_build_local_result_dict` returns None (regex
        didn't match), the candidate is SKIPPED. Visible LOCAL hits all satisfy
        the regex — same algebra as Genizah hits (genizah_core.py:8335-8345
        `if hl_c:` filter-out pattern).

        Records the last-passed regex
        object on `self._last_local_query_regex` so test spies can assert the
        merge call site genuinely threaded regex (rather than passing None
        silently). Cleared on each call entry to avoid stale state.
        """
        # Instrumentation — record what we got passed.
        self._last_local_query_regex = regex

        # is_searchable gate — FIRST executable check.
        # Returns [] while MyLibraryTab recovery modal is unresolved.
        # Default-True if weakref is dead (engine running standalone / CLI / tests).
        tab = self._my_library_tab_ref() if self._my_library_tab_ref is not None else None
        if tab is not None and not getattr(tab, "is_searchable", True):
            return []

        if self.local_searcher is None or self.local_index is None:
            return []
        # Declared before the try so every handler below can hand back whatever
        # was materialised — a cancel must never cost the user their partial hits.
        results = []
        try:
            # Use self.local_index (kept alongside local_searcher) for parse_query.
            # tantivy.Searcher has no .index attribute — Index must be stored separately.
            # The full query builder (variants/Responsa) is not extracted yet.
            # Fan field-less terms across content_search too (the
            # diacritic-folded field) so צמאן / צ'מאן reach צ̇מאן. query_str is
            # already diacritic-stripped by both callers. Gated on the compat flag
            # so an OLD LOCAL index (no content_search) keeps working.
            _fields = ["content", "content_head", "content_tail"]
            if getattr(self, "_local_has_content_search", False):
                _fields.append("content_search")
            # Responsa-over-LOCAL: when the caller supplies
            # a pre-expanded candidate query (the SAME operator-expanded query the
            # main index uses for Responsa #/*/%/(a/b)), parse THAT — the simplified
            # parse_query below strips operator metacharacters and returns nothing,
            # which is why LOCAL Responsa came back empty. Defensive fall-back to the
            # simplified path if the pre-built query somehow fails to parse.
            # Variants / Fuzzy: every form as a whole token (_local_forms_query); the
            # typed word alone missed a page holding only another form.
            tantivy_q = tantivy_query
            if tantivy_q is None and tantivy_query_str:
                try:
                    tantivy_q = self.local_index.parse_query(tantivy_query_str, _fields)
                except (ValueError, Exception):
                    LOGGER.warning(
                        "LOCAL pre-built query failed to parse; falling back to simplified: %.200s",
                        tantivy_query_str,
                    )
                    tantivy_q = None
            if tantivy_q is None:
                try:
                    tantivy_q = self.local_index.parse_query(query_str, _fields)
                except (ValueError, Exception):
                    # v7.16: Tantivy's query parser chokes on syntax metacharacters,
                    # which appear naturally in Hebrew abbreviations — the geresh in
                    # אמ' and the gershayim in רמב"ם both raise "Syntax Error" and the
                    # whole LOCAL search returned 0 results. Strip the metacharacters
                    # (`'"` + structural chars) so the term query parses; the precise
                    # match is still enforced by the regex filter below.
                    _safe = re.sub(r"[+\-&|!(){}\[\]^\"~*?:\\/']", " ", query_str).strip()
                    if not _safe:
                        return []
                    tantivy_q = self.local_index.parse_query(_safe, _fields)
            search_limit = limit or Config.SEARCH_LIMIT
            hits, capped = _top_hits(self.local_searcher, tantivy_q, search_limit)
            _note_search_cutoff(capped=capped)
            # *pattern_str*: the rows' highlight pattern when it is not the check's
            # own (Responsa); *strip_brackets*: match the text with its brackets out.
            pattern_str = pattern_str or (regex.pattern if regex is not None else "")
            # The LOCAL pass is a distinct phase, not more of the Genizah one: its
            # hit counts are unrelated, so reporting them on the same numeric
            # channel would rewind the bar. Announce the phase and let the UI go
            # indeterminate; the ticks below are then only a cancel/pause carrier.
            if phase_callback:
                try:
                    phase_callback(PHASE_LOCAL_SEARCH)
                except (InterruptedError, KeyboardInterrupt):
                    raise
                except MemoryError:
                    raise
                except Exception:
                    pass
            _local_total = len(hits) if hasattr(hits, '__len__') else 0
            # Scoped tightly to the loop: a cancel here means "stop scanning
            # and keep what you found", matching _execute_metadata_search,
            # search_composition_logic and lab_search. Before this the raise
            # travelled all the way out to SearchThread, which emitted [] — so
            # a stopped My Library search showed nothing under a UI label that
            # explicitly reads "(Partial results)".
            try:
                for _i_loc, (score, doc_address) in enumerate(hits):
                    # Until now this loop had no callback at all, so a LOCAL or ALL
                    # scope search ignored Stop entirely.
                    if progress_callback and _i_loc % 5 == 0:
                        try:
                            progress_callback(_i_loc, _local_total)
                        except (InterruptedError, KeyboardInterrupt):
                            raise
                        except MemoryError:
                            raise
                        except Exception:
                            pass  # progress is advisory; cancellation is not
                    doc = self.local_searcher.doc(doc_address)
                    # strip_brackets only when set (a Responsa row), so a stand-in
                    # with the old signature still serves every other search.
                    hit = self._build_local_result_dict(
                        doc, score, regex=regex, pattern_str=pattern_str, accept=accept,
                        **({'strip_brackets': True} if strip_brackets else {}),
                    )
                    # Filter-out: skip candidates whose regex didn't match.
                    # _build_local_result_dict returns None for those.
                    if hit is None:
                        continue
                    results.append(hit)
            except InterruptedError:
                _note_search_cutoff(interrupted=True)
                return results  # cancelled mid-scan — keep the hits we built
            return results
        except InterruptedError:
            _note_search_cutoff(interrupted=True)
            # Still not an index failure, so still ahead of the broad handler —
            # but hand back what was gathered instead of re-raising. Telemetry
            # correctness does NOT depend on the exception escaping: perf_signal
            # is suppressed by the worker's cancel_flag, and the "(Partial
            # results)" suffix comes from the UI's own _search_was_cancelled.
            return results
        except SearchBudgetExceeded:
            raise
        except MemoryError:
            raise
        except Exception as e:
            LOGGER.warning("LOCAL index query failed: %r", e)
            return []

    def _build_local_result_dict(self, doc, score, regex=None, pattern_str=None, accept=None,
                                 strip_brackets=False):
        """Construct a result row from a LOCAL Tantivy doc.

        When `regex` is provided, populate snippet + raw_file_hl
        + highlight_pattern so the LOCAL hit shape matches Genizah hits and
        downstream UI (format_snippet, ResultDialog highlight branch) works
        without per-source branching. Mirrors genizah_core.py:8335-8345.

        LOAD-BEARING: when `regex` is provided AND the regex does NOT match
        `content`, this function returns **None** to signal the caller to FILTER
        OUT this candidate. This matches the Genizah two-phase model — Tantivy
        candidates that fail the regex are silently dropped from the result list.
        No fallback display of unhighlighted content.

        Back-compat: when `regex` is None (legacy callers), the function ALWAYS
        returns a dict (old shape — snippet = content[:200]).

        *accept* (_local_match_accept): with a regex, the row needs a match it takes
        -- a whole word at the text position -- not just any match.

        *strip_brackets* (Responsa, a bracket-free query): the match is made on the
        text with its brackets out and marked where it stands in the original, as
        on the main index -- one bracket rule (the LOCAL index reads the raw text).

        Returns:
            - dict (the hit) when regex matches OR regex is None
            - None when regex is provided AND regex does NOT match content
              → caller MUST skip this candidate
        """
        unique_id = doc.get_first("unique_id") or ""
        full_header = doc.get_first("full_header") or ""
        content = doc.get_first("content") or ""
        shelfmark = doc.get_first("shelfmark") or ""
        # chunk_locator — location string set by extractor
        # (e.g. "p. 3" for PDF, "paragraphs 1-20" for DOCX, "§ Introduction" for HTML).
        chunk_locator = doc.get_first("chunk_locator") or ""
        # Parse sys_id + p_num from full_header (format: {sys_id}_LOCAL_P{page}_F{file_id})
        sys_id = ""
        p_num = "1"
        if full_header:
            parts = full_header.split("_LOCAL_P")
            if len(parts) == 2:
                sys_id = parts[0]
                # p_num is before the _F suffix
                p_part = parts[1].split("_F")[0]
                p_num = p_part

        # Compute snippet via self.highlight when regex provided.
        # Filter-out signal when regex doesn't match (return None).
        if regex is not None:
            if accept is not None or strip_brackets:
                text = _strip_brackets(content) if strip_brackets else content
                first = regex.search(text)
                accepted = first and (first if accept is None else _first_accepted_match(
                    regex, text, first, lambda m: accept(text, m)))
                if not accepted:
                    return None
                # Mark the occurrence accepted, not the first one -- which may sit
                # inside a longer word or away from the position.
                span = ((accepted.start(), accepted.end()) if text is content
                        else _unstripped_span(content, accepted.start(), accepted.end()))
                hl_c, hl_f = self._highlight_pair(content, span)
            else:
                hl_c = self.highlight(content, regex, for_file=False)
                hl_f = self.highlight(content, regex, for_file=True) if hl_c else None
            if not hl_c:
                # Tantivy matched but regex didn't.
                # SILENTLY DROP this candidate by returning None.
                # _query_local_index will skip it.
                return None
            snippet = hl_c
            raw_file_hl = hl_f or ""
            # Fuzzy's regex differs per text (_FuzzyMatcher): this row's own.
            effective_pattern = (regex.pattern_for(content) if isinstance(regex, _FuzzyMatcher)
                                 else pattern_str or regex.pattern)
        else:
            # Back-compat path (no regex passed by caller — old behaviour).
            # Always returns a dict; no filter-out.
            snippet = content[:200] if content else ""
            raw_file_hl = ""
            effective_pattern = ""

        return {
            "uid": unique_id,
            "full_text": content,
            "snippet": snippet,
            "raw_file_hl": raw_file_hl,
            "highlight_pattern": effective_pattern,
            "sys_id": sys_id,
            "p_num": p_num,
            # Populate 'img' with p_num (page/chunk number).
            # Genizah hits use 'img' for the folio page number; LOCAL hits must
            # mirror this so ResultDialog.load_result and _open_local_browse can
            # both open at the correct page (not always page 1).
            "img": p_num,
            "score": float(score),
            # chunk_locator for human-readable position in source file.
            "chunk_locator": chunk_locator,
            "display": {
                "id": sys_id,
                "source": "LOCAL",
                "library_code": "LOCAL",
                "shelfmark": shelfmark,
                # Img column: search results render the Img
                # column from meta.get('img') where meta = res['display'].
                # Genizah hits populate 'img' inside the display dict via
                # get_display_data().  LOCAL hits must mirror this so the Img
                # column shows the page/chunk number instead of a blank cell.
                "img": p_num,
            },
            "full_header": full_header,
        }

    def _rrf_merge(self, genizah_hits, local_hits, k: int = RRF_K, limit=None):
        """Reciprocal Rank Fusion merger. BM25 scores from two
        independent indexes are NOT comparable; RRF fuses by rank (Cormack/Clarke 2009).

        Tie-break: Genizah first when LOCAL and Genizah hits have identical scores.
        The tie-break is content-driven (display.source != 'LOCAL' → Genizah) so it
        is ORDER-INDEPENDENT — passing (local, genizah) vs (genizah, local) gives the
        same result (W7 requirement).
        """
        rrf: dict = {}
        for rank, hit in enumerate(genizah_hits, start=1):
            uid = hit["uid"]
            rrf.setdefault(uid, {"hit": hit, "score": 0.0})
            rrf[uid]["score"] += 1.0 / (k + rank)
        for rank, hit in enumerate(local_hits, start=1):
            uid = hit["uid"]
            rrf.setdefault(uid, {"hit": hit, "score": 0.0})
            rrf[uid]["score"] += 1.0 / (k + rank)
        # Tie-break: Genizah (non-LOCAL) first at equal score.
        # display.source == 'LOCAL' → local (lower priority on tie).
        # Any other source (V0.8, V0.7) → Genizah (higher priority on tie).
        # True > False → non-LOCAL sorts higher at equal score (reverse=True).
        fused = sorted(
            rrf.values(),
            key=lambda r: (r["score"], r["hit"].get("display", {}).get("source") != "LOCAL"),
            reverse=True,
        )
        out = [r["hit"] for r in fused]
        return out[:limit] if limit else out

    # ------------------------------------------------------------------
    #  FL ID Index (background build for O(1) browse-by-FL lookup)
    # ------------------------------------------------------------------
    def _build_fl_id_index(self):
        """Build FL ID -> (sys_id, page_idx) index from browse_map. Called in background thread.
        Returns False when the browse map was replaced meanwhile (browse_map_replaced), in
        which case nothing was stored and the caller builds again."""
        generation = self._fl_id_index_generation
        browse_map = self._load_browse_map()
        if not browse_map:
            return True
        # One compiled search per page, not parse_full_id_components (four searches): its
        # fl_id is the digits of the header's first FL\d+, which is this group exactly.
        # 11.0 s -> 2.75 s over the corpus, the same 973,091 keys (measured 2026-11-23).
        search = _FL_ID_RE.search
        index = {}
        for n, (sys_id, pages) in enumerate(browse_map.items()):
            if not n & 1023:
                background_work.checkpoint()
            for idx, page in enumerate(pages):
                match = search(page.get('full_header', ''))
                if match:
                    index.setdefault(match.group(1), []).append((sys_id, idx))
        with self._fl_id_index_lock:
            if generation != self._fl_id_index_generation:
                LOGGER.info("FL ID index built from a browse map since replaced; building again")
                return False
            self._fl_id_index = index
        LOGGER.info("FL ID index built: %d entries", len(index))
        return True

    def build_fl_id_index_now(self):
        """Build the FL ID index in the calling thread (the desktop's startup queue,
        desktop/startup_work.py). Nothing when it is built or a build is running."""
        if self._fl_id_index is not None or self._fl_id_index_building:
            return
        self._fl_id_index_building = True
        self._build_fl_id_index_thread()

    def start_fl_id_index_build(self):
        """Start building FL ID index in background. Non-blocking."""
        if self._fl_id_index is not None or self._fl_id_index_building:
            return
        self._fl_id_index_building = True
        t = threading.Thread(target=self._build_fl_id_index_thread, daemon=True)
        t.start()

    def browse_map_replaced(self):
        """After an index rebuild replaced browse_map.pkl (shared/index_swap.py, or the
        in-place build): forget the map in memory, both caches, and the FL-id lookup built
        from it, and build that lookup again. A build running from the old map stores
        nothing and goes again (otherwise Browse by FL id answered from
        the old map's offsets until a restart)."""
        if getattr(self, '_edition_leaf', False):
            return              # its map is its generation's: replaced only with it
        SearchEngine._shared_browse_map = None
        self._browse_map_cache = None
        # The cross-manuscript order Browse walks (get_browse_page / the neighbour lookup)
        # is the old map's key order: forgotten too.
        self._ordered_sys_ids = []
        self.pages_changed()

    def pages_changed(self):
        """The page map has other pages (``browse_map_replaced``, shared/new_pages.py): build the FL-id
        lookup again."""
        with self._fl_id_index_lock:
            self._fl_id_index_generation += 1
            self._fl_id_index = None
        self.start_fl_id_index_build()

    def _build_fl_id_index_thread(self):
        try:
            while self._build_fl_id_index() is False:
                pass                          # the browse map changed under it: once more
        except MemoryError:
            raise
        except Exception as e:
            LOGGER.warning("Failed to build FL ID index: %s", e)
        finally:
            self._fl_id_index_building = False

    @staticmethod
    def format_snippet(text, style='html_class'):
        """
        Format snippet with highlighted matches, safely escaping HTML.
        style: 'html_class' (Web: span class="highlight-match") or 'html_inline' (Desktop: span style="color:...")
        """
        if not text:
            return ""

        # First escape HTML to prevent XSS
        escaped = html.escape(text)

        # Style ‖ line-break indicators
        escaped = escaped.replace('\u2016', '<span class="line-break-sep">\u2016</span>' if style == 'html_class'
                                  else '<span style="color:#888; font-weight:bold;">\u2016</span>')

        # Convert *word* to highlighted span (after escaping, markers are safe)
        if style == 'html_class':
            return re.sub(r'\*(.*?)\*', r'<span class="highlight-match">\1</span>', escaped)
        else:
            # Desktop style (inline) - Red/Bold
            return re.sub(r'\*(.*?)\*', r'<span style="color:#ff0000; font-weight:bold;">\1</span>', escaped)

    def close_index(self):
        """Release Tantivy index and searcher to unlock files (required before rebuild on Windows).
        The editions child too."""
        self.searcher = None
        self.index = None
        self.seam_searcher = None
        self.seam_index = None
        if getattr(self, '_editions', None) is not None:
            self._editions.close_index()
            self._editions = None
        import gc
        gc.collect()

    def _open_index_format(self, db_path):
        """What the open index holds beyond format 1: the
        reversed-words field (in the schema) and the seam index (the marker, the seam
        marker of the same build, and the seam index opening with its fields). Anything
        less is an old index: the attributes stay off and every search keeps today's
        route. Never raises."""
        self.index_format = None
        self.seam_index = self.seam_searcher = None
        self.seam_words = 0
        self._has_reversed_words = False
        try:
            self.index_format = read_index_format(db_path)
            field = (self.index_format or {}).get('reversed_field')
            self._has_reversed_words = bool(field == REVERSED_WORDS_FIELD
                                            and _index_has_field(self.index, REVERSED_WORDS_FIELD))
            seam_path = seam_index_path(db_path, self.index_format)
            if seam_path is not None:
                seam_index = tantivy.Index.open(seam_path)
                register_search_tokenizers(seam_index)
                if all(_index_has_field(seam_index, f) for f in ('content', 'content_search', 'sys_ids')):
                    self.seam_index = seam_index
                    self.seam_searcher = seam_index.searcher()
                    if isinstance(self.searcher, CorrectingSearcher):
                        self.seam_searcher = CorrectingSearcher(self.seam_searcher, pages=self.searcher.pages)
                    self.seam_words = int(self.index_format['seams']['words_each_side'])
                else:
                    LOGGER.warning("Seam index [%s] lacks its fields; searching without seams", seam_path)
            elif (self.index_format or {}).get('seams'):
                LOGGER.warning("Index [%s] names seams that do not open (missing, or another build's); "
                               "searching without seams", db_path)
        except MemoryError:
            raise
        except Exception as e:
            LOGGER.warning("Index format of %s not read; searching without seams: %r", db_path, e)
            self.seam_index = self.seam_searcher = None
            self.seam_words = 0

    def index_format_status(self) -> dict:
        """The open main index's format (§6.1), for the desktop's Settings line and the
        logs: ``{'format': 1 | 2, 'reversed_words': bool, 'seams': bool,
        'seam_words': int, 'current': bool}``. ``current``: everything this version
        builds is there; False means a rebuild (the user's click) would add it."""
        seams = self.seam_searcher is not None
        reversed_words = bool(getattr(self, '_has_reversed_words', False))
        fmt = (getattr(self, 'index_format', None) or {}).get('format', 1)
        # An editions index has no seams by design: current with its
        # reversed words.
        current = reversed_words if getattr(self, '_edition_leaf', False) else bool(seams and reversed_words)
        return {'format': fmt, 'reversed_words': reversed_words, 'seams': seams,
                'seam_words': getattr(self, 'seam_words', 0) if seams else 0,
                'current': current}

    def reload_index(self):
        db_path = getattr(self, '_index_path', None) or os.path.join(Config.INDEX_DIR, "tantivy_db")
        if build_unfinished(db_path):
            # Its build stopped part way (shared/tantivy_commit.py): whatever the folder holds,
            # empty or half written, is not opened, as if there were no index.
            LOGGER.error("The index at %s is from a build that did not finish: not opened. Build the "
                         "index again, or download it.", db_path)
        elif os.path.exists(db_path):
            try:
                self.index = tantivy.Index.open(db_path)
                # Register hebword (content field) BEFORE searcher use,
                # then detect content_search for the compat gate.
                register_search_tokenizers(self.index)
                self._has_content_search = _index_has_field(self.index, "content_search")
                if not self._has_content_search:
                    # The GENIZAH main index has no schema
                    # marker, so nothing else detects that it predates this fix.
                    # Surface it loudly — the punctuation/diacritic retrieval fix is
                    # INERT (degrades to whitespace-tokenized content-only) until the
                    # index is rebuilt. Message centralized in
                    # content_search_staleness_messages so this log and the queryable
                    # index_staleness_report() never drift apart.
                    for _msg in content_search_staleness_messages(False, None):
                        LOGGER.warning("Stale index [%s]: %s", db_path, _msg)
                self.searcher = self.index.searcher()
                if not getattr(self, '_edition_leaf', False) and not getattr(self, '_index_path', None):
                    # MiDRASH's own texts, read with their corrections (shared/text_corrections.py).
                    self.searcher = CorrectingSearcher(self.searcher, index=self.index)
                    text_corrections.serve(self.searcher.pages)
                self._page_scope_complete = None  # re-checked for the new index
                self._open_index_format(db_path)
                if getattr(self, '_editions_wanted', False) and not getattr(self, '_edition_leaf', False):
                    # The main index was reopened (after a rebuild's close_index): its
                    # editions child with it.
                    self.attach_editions(self._editions_dir)
                return True
            except MemoryError:
                raise
            except Exception as e:
                LOGGER.error("Failed to reload Tantivy index from %s: %s", db_path, e)
        return False

    def _every_doc_has_scope(self):
        """True when every document of the open index carries scope page/system/part,
        so ``AND scope:page`` cannot silently drop a document that has no scope.
        Checked once per index load (three counts, ~25 ms on the real index)."""
        if getattr(self, '_page_scope_complete', None) is None:
            try:
                total = sum(self.searcher.search(self.index.parse_query(f'scope:{s}', ['content']),
                                                 1, count=True).count
                            for s in ('page', 'system', 'part'))
                self._page_scope_complete = total > 0 and total == self.searcher.num_docs
            except MemoryError:
                raise
            except Exception:
                self._page_scope_complete = False
        return self._page_scope_complete

    def index_staleness_report(self) -> dict:
        """Queryable verdict on the ``content_search`` compat
        gate, so a degraded (stale) index is visible beyond the one-shot WARNING
        emitted at index open.

        The gate keeps search working against an index that predates the
        ``content_search`` field, but silently degrades Hebrew
        punctuation/diacritic retrieval. This report exposes that state for ops /
        health surfaces (and the desktop rebuild prompt) instead of leaving it to a
        single startup log line.

        Returns:
            dict: ``{'genizah_content_search': bool,
                     'local_content_search': bool | None,   # None = no LOCAL index
                     'stale': bool,                          # any index degraded
                     'messages': list[str]}``               # remediation per index
        """
        genizah_present = bool(getattr(self, "_has_content_search", False))
        local_present = (
            bool(getattr(self, "_local_has_content_search", False))
            if getattr(self, "local_index", None) is not None
            else None
        )
        messages = content_search_staleness_messages(genizah_present, local_present)
        return {
            "genizah_content_search": genizah_present,
            "local_content_search": local_present,
            "stale": bool(messages),
            "messages": messages,
        }

    def _warn_if_local_index_stale(self) -> None:
        """Log a remediation warning when a freshly-opened LOCAL
        side-index predates the ``content_search`` field. LOCAL normally
        self-heals via its schema marker (a mismatch triggers an atomic rebuild),
        so this is a defensive catch for the rare case where it opened degraded —
        parity with the GENIZAH warning in :meth:`reload_index`.
        """
        if getattr(self, "_local_has_content_search", True) is False:
            for _msg in content_search_staleness_messages(True, False):
                LOGGER.warning("Stale LOCAL index: %s", _msg)

    # Class-level browse_map shared across all instances (loaded once)
    _shared_browse_map = None
    _browse_map_lock = threading.Lock()

    def _load_browse_map(self):
        """The page map: the index's pages (``base_browse_map``) and, where the readings have them, those
        with no transcription in the index (shared/new_pages.py). A manuscript the catalogue has twice has its
        pages under both its records (shared/same_manuscript.py)."""
        base = self.base_browse_map()
        return base if getattr(self, '_edition_leaf', False) else same_manuscript.joined(new_pages.added_to(base))

    def base_browse_map(self):
        """Load the browse map, deduplicate it, and persist corrections if needed.

        Uses class-level cache shared across all SearchEngine instances to avoid
        redundant file I/O, repair scans, and pickle write race conditions.

        An editions leaf answers with its own map (set_edition_generation): sys_id -> the
        manuscript's edition documents, so a search within manuscripts keeps their uids.
        """
        if getattr(self, '_edition_leaf', False):
            return self._browse_map_cache or {}
        if SearchEngine._shared_browse_map is not None:
            return SearchEngine._shared_browse_map

        if hasattr(self, '_browse_map_cache') and self._browse_map_cache is not None:
            return self._browse_map_cache

        if not os.path.exists(Config.BROWSE_MAP):
            return {}

        with SearchEngine._browse_map_lock:
            # Double-check after acquiring lock (another thread may have loaded)
            if SearchEngine._shared_browse_map is not None:
                return SearchEngine._shared_browse_map

            with open(Config.BROWSE_MAP, 'rb') as f:
                raw_map = pickle.load(f)

            cleaned_map, changed = dedupe_browse_map(raw_map)
            if changed:
                # Atomic write: this runs off the FL-ID background thread, which
                # no app-close drain waits on, so a process killed mid-write must
                # never leave a truncated/corrupt browse_map.pkl behind -- only
                # ever the old file or the new one, via os.replace. The lock
                # above is process-local, so a second desktop process racing
                # this same write needs its OWN temp name -- a shared fixed
                # name lets one process's tmp file get truncated, replaced,
                # or removed out from under the other.
                tmp_path = "{}.{}.tmp".format(Config.BROWSE_MAP, uuid.uuid4().hex)
                try:
                    with open(tmp_path, 'wb') as f:
                        pickle.dump(cleaned_map, f)
                    os.replace(tmp_path, Config.BROWSE_MAP)
                except MemoryError:
                    raise
                except Exception as e:
                    LOGGER.warning("Failed to write deduplicated browse map to %s: %s", Config.BROWSE_MAP, e)
                    try:
                        os.remove(tmp_path)
                    except OSError:
                        pass

            SearchEngine._shared_browse_map = cleaned_map
            self._browse_map_cache = cleaned_map
            return cleaned_map

    def _get_or_compute_variants(self, terms, mode):
        """Compute each search term's variants once, before the query and the
        regex ask for them (VariantManager caches one list per word, and every
        limit is a cut of it), and mark the search cut off when a word has more
        spellings within the settings than the 8,000 budget holds (D8).
        """
        if not self.var_mgr or not terms:
            return
        max_limit = Config.REGEX_VARIANTS_LIMIT  # 8000
        regex_mode = 'variants_maximum' if mode == 'fuzzy' else mode
        for term in terms:
            # Every term, AND / OR / NOT included: both builders take them as words.
            _variants_noting_cutoff(self.var_mgr, term, mode, max_limit)
            if regex_mode != mode:
                self.var_mgr.get_variants(term, regex_mode, limit=max_limit)

    def _compile_responsa(self, query_str, responsa_options, gap):
        """The compiled Responsa query (shared/responsa_match.py) for a query without
        line-break syntax, or None when it has no components. Raises
        ResponsaQueryRefused for a star shape not searched yet, and ValueError when
        the guard cannot bring it under its limit -- on every path, before any
        handler that would turn an error into no results."""
        components = parse_responsa_query(query_str)
        if not components:
            return None
        return compile_responsa_components(
            components, responsa_options, self.var_mgr, gap, extract_per_pair_gaps(query_str),
            query_has_brackets=_query_has_brackets(query_str))

    def _local_responsa_hits(self, compiled, query_str, mode, gap, text_position, *,
                             progress_callback=None, phase_callback=None, limit=None, regex=None):
        """*compiled*'s rows in the LOCAL index: its lookup on LOCAL's own schema,
        the same check, the same whole-word rule and the same bracket rule as the
        main index (a bracket-free query matches the text with its brackets out)."""
        position = _local_match_accept(False, text_position, query_str)

        def accept(text, m):
            return compiled.accept(text, m) and (position is None or position(text, m))

        query = compiled.retrieval(
            self.local_index, has_content_search=getattr(self, '_local_has_content_search', False),
            flex_spacing=bool(compiled.flex_spacing))
        if query is None:
            return []
        return self._query_local_index(
            query_str, mode, gap, regex=regex or compiled.compile_check(), tantivy_query=query,
            progress_callback=progress_callback, phase_callback=phase_callback, limit=limit,
            accept=accept, pattern_str=compiled.highlight_pattern,
            strip_brackets=not _query_has_brackets(query_str))

    def _build_local_responsa_query_and_regex(self, query_str, mode, gap, responsa_options):
        """The LOCAL index's lookup and the check regex for a Responsa query, from the
        word compiler (shared/responsa_match.py) -- the same one the main index uses.

        Returns ``(query, regex)``, or ``(None, None)`` when the query has no positive
        components or uses line-break (``|``) syntax, whose search runs on the main
        index only. Raises ResponsaQueryRefused for an unsupported star shape.
        """
        responsa_options = dict(responsa_options, within_document=has_document_and(query_str))
        line_groups, _ = _parse_line_break_query(query_str)
        if line_groups is not None:
            return None, None
        compiled = self._compile_responsa(query_str, responsa_options, gap)
        if compiled is None or not compiled.plans:
            return None, None
        local = getattr(self, 'local_index', None)
        index = local if local is not None else getattr(self, 'index', None)
        has_cs = (getattr(self, '_local_has_content_search', False) if local is not None
                  else getattr(self, '_has_content_search', False))
        query = compiled.retrieval(index, has_content_search=has_cs,
                                   flex_spacing=bool(compiled.flex_spacing)) if index is not None else None
        return query, compiled.compile_check()


    def build_tantivy_query(self, terms, mode, responsa_components=None, responsa_options=None,
                            content_search_field=None, note_cutoff=True):
        # *note_cutoff*: a word whose spellings do not all fit the query's 200 marks
        # the search cut off (D8). False where the query is not the retrieval: the
        # whole-word Variants path retrieves every verifier form (build_variant_query).
        # When *content_search_field* is supplied (only by the
        # plain word-search + composition retrieval sites, NOT position /
        # line-break / responsa), each term gets an extra lower-weighted
        # ``content_search:"<diacritic-folded>"`` OR-clause so צמאן / צ'מאן reach
        # the corpus form צ̇מאן. The exact-content ^5 boost is preserved, so a
        # doc carrying the original form still ranks above a fold-only match.
        # --- Responsa branch ---
        if responsa_components is not None:
            # One clause per component (shared/responsa_match.py, the word compiler,
            # builds the same clause into each index's query object).
            flex_spacing = responsa_options.get('flex_spacing', False) if responsa_options else False
            parts = [component_query_string(comp, flex_spacing) for comp in responsa_components]
            return " AND ".join(p for p in parts if p)

        if mode == 'Regex':
            # A query string cannot hold Regex mode's candidates without losing
            # matches (it made every Hebrew run a required whole word): use
            # _regex_candidate_query.
            raise ValueError('Regex mode has no query-string form; use _regex_candidate_query')

        # AND / OR / NOT and a lone parenthesis are words here, quoted like any
        # other: the parts are joined with AND, so one passed bare never worked as
        # an operator, only as a parse error ("x AND OR AND y"), and the regex
        # already requires it as a word. Latin text in a composition chunk
        # (headers, shelfmarks, apparatus) lost its chunk to that error.
        parts = []
        for term in terms:
            # A raw ASCII double-quote inside a term (the typed
            # gershayim substitute, e.g. רמב"ם) would break the quoted Tantivy
            # clauses below (f'"{term}"' -> "רמב"ם" = a parse error). The normal
            # entry points already fold it via strip_search_diacritics, but
            # sanitize defensively here too so direct callers (tests/API) are
            # safe and the exact clause matches the diacritic-folded variants.
            term = term.replace('"', '')
            if not term:
                continue

            if mode == 'fuzzy':
                if len(term) < 3: parts.append(f'"{term}"')
                elif len(term) < 5: parts.append(f'"{term}"~1')
                else: parts.append(f'"{term}"~2')
            else:
                # 1. Get variants (limit 200 is usually enough if quality is good)
                all_vars = (_variants_noting_cutoff(self.var_mgr, term, mode, 200) if note_cutoff
                            else self.var_mgr.get_variants(term, mode, limit=200))

                # 2. Prepare list
                clean_vars = []
                seen_vars = set()

                # Add EXACT term with BOOST (^5)
                # This tells Tantivy: "If you find the exact word, it's 5x more important"
                clean_vars.append(f'"{term}"^5')

                # Add variants
                for v in all_vars:
                    if v == term: continue # Skip exact (already added)

                    if len(term) > 1 and len(v) < 2:
                        continue

                    # Clean quotes
                    v_clean = v.replace('"', '')
                    if v_clean:
                        # Multi-char variants (different length) get medium boost
                        # This ensures they rank higher and don't get cut off at search limit
                        if len(v_clean) != len(term):
                            clean_vars.append(f'"{v_clean}"^3')
                        else:
                            clean_vars.append(f'"{v_clean}"')

                # Bracket variants: add bracket-adorned forms so Tantivy
                # returns documents where the term appears with scholarly
                # brackets (e.g., ]הנתשנ for query הנתשנ).
                for bv in _add_bracket_variants(term):
                    if bv != term and bv not in seen_vars:
                        clean_vars.append(f'"{bv}"')
                        seen_vars.add(bv)

                # Lower-weighted diacritic-folded fallback so a
                # query like צמאן / צ'מאן reaches the corpus form צ̇מאן (U+0307).
                # Explicit field clause (works without content_search being in the
                # parse_query default list — verified on tantivy 0.25); strip
                # quotes/diacritics defensively. ^0.5 keeps it below the ^5 exact.
                if content_search_field:
                    cs_term = strip_search_diacritics(term).replace('"', '')
                    if cs_term:
                        clean_vars.append(f'{content_search_field}:"{cs_term}"^0.5')
                    if getattr(self, '_edition_fold_case', False) and _LATIN_LETTER_RE.search(cs_term):
                        # A lower-cased content_search (the editions index, builder 3): an
                        # English word's bracketed forms there too, so "fustat" finds
                        # "[Fustat]" (the content field keeps the case). A Hebrew word's
                        # retrieval is left as it was.
                        for bv in _add_bracket_variants(cs_term):
                            if bv != cs_term:
                                clean_vars.append(f'{content_search_field}:"{bv}"^0.5')

                parts.append(f'({" OR ".join(clean_vars)})')

        return _escape_phrase_backslashes(" AND ".join(parts))

    # Extra phrase slop for stray tokens between two words: the hebword tokenizer
    # keeps a lone lacuna bracket, quote or mark ("ברוך [\nאתה") as its own token,
    # while the verification regex strips or skips it. Measured 2026-09-30 on the
    # real index: +2 missed 0 whole-word matches over six phrases; +3 is margin.
    _PHRASE_EXTRA_SLOP = 3
    _PHRASE_TERM_RE = re.compile(r"^[\w֐-׿̀-ͯ'\"\[\]]+$")

    def build_phrase_candidate_query(self, terms, max_gap, content_search_field=None):
        """Tantivy candidates for a multi-word Literal query: every ADJACENT pair of
        terms must occur as a near phrase (slop = gap + _PHRASE_EXTRA_SLOP).

        The AND-of-terms query returns every document holding the words anywhere
        -- whole manuscripts included -- and the regex then discards most of them
        (אהרן כהן: 8,897 candidates, 252 verified). Pairs instead of one phrase
        keep the bracket-form expansion linear in the query length.
        Literal matches exact words, in phrases too, so a
        pair found only inside a longer word (לאהרן כהן) is not a match.

        Returns None when the fast path does not apply (a term that is not one
        plain token); the caller then uses build_tantivy_query.
        """
        if len(terms) < 2:
            return None
        cleaned = [t.replace('"', '') for t in terms]
        if not all(t and self._PHRASE_TERM_RE.match(t) for t in cleaned):
            return None
        slop = max_gap + self._PHRASE_EXTRA_SLOP
        pairs = []
        for a, b in zip(cleaned, cleaned[1:]):
            clauses = [f'content:"{x} {y}"~{slop}'
                       for x in _add_bracket_variants(a) for y in _add_bracket_variants(b)]
            if content_search_field:
                fa = strip_search_diacritics(a).replace('"', '')
                fb = strip_search_diacritics(b).replace('"', '')
                if fa and fb:
                    clauses.append(f'{content_search_field}:"{fa} {fb}"~{slop}')
            pairs.append(f'({" OR ".join(clauses)})')
        return " AND ".join(pairs)

    def _restriction_query(self, restrict_sys_ids, pages_only=False):
        """The docs a search within these manuscripts may use: a page or whole-
        manuscript doc of one of them (its full_header holds the sys_id as a term,
        whatever the header's shape), or any Oxford part -- its header names only the
        part's first manuscript, so its pages are tested one by one after the match
        (_page_in_restriction). A term set: in the query at any size. The OR of
        full_header phrases it replaces cost 18.7 s at 50,000 ids, so above 500 the
        search ran unrestricted and filtered its first 50,000 hits afterwards
        (ישראל, then משה within it: about three quarters of the manuscripts lost).
        *pages_only*: only these manuscripts' page docs (Composition, which keeps page
        docs only: a whole-manuscript doc or an Oxford part naming one of them would
        take one of a chunk's 50 slots and be dropped afterwards)."""
        should = tantivy.Occur.Should
        sids = {str(s) for s in same_manuscript.both_records(restrict_sys_ids)}
        terms = sorted(s.lower() for s in sids if s.isalnum())   # as the default tokenizer indexes them
        clauses = [(should, tantivy.Query.term_set_query(self.index.schema, 'full_header', terms))]
        if not pages_only:
            clauses.append((should, self.index.parse_query('scope:part', ['content'])))
        odd = [s for s in sids if not s.isalnum() and '"' not in s]
        if odd:     # a header token sequence, as the phrase clauses matched it
            clauses.append((should, self.index.parse_query(
                ' OR '.join(f'full_header:"{s}"' for s in odd), ['content'])))
        query = tantivy.Query.boolean_query(clauses)
        if pages_only:
            query = tantivy.Query.boolean_query(
                [(tantivy.Occur.Must, query)]
                + [(tantivy.Occur.MustNot, self.index.parse_query(f'scope:{scope}', ['content']))
                   for scope in ('part', 'system')])
        return query

    def _linked_pages_query(self, pages, sys_ids):
        """The page docs on *pages* (uids) or in the manuscripts *sys_ids* -- and others: a page's
        uid is looked up by its last part, which another may share."""
        should = tantivy.Occur.Should
        ends = sorted({parts[-1].lower() for parts in (re.findall(r'[^\W_]+', p) for p in pages) if parts})
        clauses = [(should, tantivy.Query.term_set_query(self.index.schema, 'unique_id', ends))]
        if sys_ids:
            clauses.append((should, self._restriction_query(sys_ids, pages_only=True)))
        return tantivy.Query.boolean_query(clauses)

    def _reversed_words_field(self, index):
        """The reversed-words field of *index* (the main index or the seam index), where a
        Responsa word that begins with a star and ends with a letter is looked up,
        or None: an old index, a seam index built without the field, and
        My Library's LOCAL index keep the ``.*`` scan (LOCAL is small)."""
        if index is None or not getattr(self, '_has_reversed_words', False):
            return None
        if index is getattr(self, 'index', None):
            return REVERSED_WORDS_FIELD
        if index is getattr(self, 'seam_index', None) and _index_has_field(index, REVERSED_WORDS_FIELD):
            return REVERSED_WORDS_FIELD
        return None

    def reversed_ending_query(self, ending, *, seams=False):
        """The documents holding a word that ends with *ending*:
        a prefix lookup on the reversed-words field (``reversed_ending_pattern``: brackets
        and Hebrew marks looked past), where ``regex_query('.*X')`` walks the whole term
        dictionary (§3.6.1: 0.14-1.8 s against 4.6-6.1 s). *seams*: on the seam index.
        None when that index has no such field (an old index): the caller keeps today's
        route. The star lookups are built on this.
        The seams' field counts only when the build wrote the field (the marker, as for the
        main index): a seam index built with --no-reversed-field has none to look in."""
        if not getattr(self, '_has_reversed_words', False):
            index = None
        elif seams:
            index = self.seam_index if self.seam_searcher is not None else None
        else:
            index = self.index
        pattern = reversed_ending_pattern(ending)
        if index is None or pattern is None:
            return None
        return tantivy.Query.regex_query(index.schema, REVERSED_WORDS_FIELD, pattern)

    def _and_query(self, query, extra):
        """*query* (a Query object) AND the query string *extra*."""
        return tantivy.Query.boolean_query([(tantivy.Occur.Must, query),
                                            (tantivy.Occur.Must, self.index.parse_query(f'({extra})', ['content']))])

    def _verifier_forms(self, term, mode):
        """The forms build_regex_pattern accepts for *term* (Variants modes); for
        Fuzzy, its spellings under Fuzzy (VariantManager has no Fuzzy tier)."""
        if mode == 'fuzzy':
            return sorted(_spellings_now(term, self.var_mgr) or (term,))
        forms = set(_variants_noting_cutoff(self.var_mgr, term, mode, Config.REGEX_VARIANTS_LIMIT))
        forms.add(term)
        return sorted(f for f in forms if f)

    def _folded_forms(self, term, mode):
        """*term*'s forms folded as the index's content_search field is."""
        if mode == 'fuzzy':
            spellings = _spellings_now(term, self.var_mgr)
            if spellings is not None:
                return spellings            # Hebrew letters only: nothing to fold
        return frozenset(f for f in (strip_search_diacritics(v).lower() for v in self._verifier_forms(term, mode)) if f)

    # Constant scores of a near spelling by its distance: the word itself, one
    # edit, two. Each beats the next even matched in one field against two
    # (content and content_search), alone or added up: 9 > 3 + 3 > 1 + 1.
    _FUZZY_TIER_SCORES = (9.0, 3.0, 1.0)

    def _fuzzy_term_query(self, term, exact_field, fields, index=None):
        """Retrieval for one Fuzzy word: Exact's clause on *exact_field* (its BM25
        ranks the pages with the word itself) OR its near spellings, bracket forms
        included, as whole tokens of *fields*, scored by distance
        (_FUZZY_TIER_SCORES). Under a result limit the word comes first, then one
        edit, then two; with one score for all, הצדיק's 50,000 rows were mostly
        הדין and צדק. One flat Should list: every level of nesting copies the term
        sets (ירושלים: 529K tokens). *index*: the LOCAL index, else the main one."""
        index = index or self.index
        should = tantivy.Occur.Should
        clauses = [(should, index.parse_query(self.build_tantivy_query([term], 'fuzzy'), [exact_field]))]
        typed = _spellings_now(term, self.var_mgr) is None
        # (score, spellings) per tier: Fuzzy's by distance, or a harness candidate's (_tiers_now).
        for score, forms in _tiers_now(term, self.var_mgr):
            if not forms:
                continue
            # Near spellings are bare letters: _add_bracket_variants' forms are its
            # affixes around each, built in one comprehension.
            tokens = (_add_bracket_variants(term) if typed else
                      [a + f + z for f in forms for a, z in _BRACKET_AFFIXES])
            for field in fields:
                clauses.append((should, tantivy.Query.const_score_query(
                    tantivy.Query.term_set_query(index.schema, field, tokens), score)))
        return tantivy.Query.boolean_query(clauses)

    def _position_folds_case(self, text_position):
        """Does a *text_position* search here look its words up lower-cased? On the editions
        index from builder 4, whose head, tail and line fields are lower-cased as its
        content_search is (shared/editions_indexer.py), so an English translation's first or
        last word is found in any case. Hebrew has no case: unchanged."""
        return text_position in _POSITION_FIELDS and getattr(self, '_edition_position_fold_case', False)

    def _fuzzy_position_query(self, terms, text_position):
        """Fuzzy candidates for a position search: _fuzzy_term_query on the position
        field (whitespace tokens). None when the field is missing from the index;
        the parsed query then fails as it does for every mode on an old index."""
        field = _POSITION_FIELDS.get(text_position)
        if field is None:
            return None
        per_term = []
        try:
            for term in terms:
                clean = term.replace('"', '')
                if clean:
                    per_term.append((tantivy.Occur.Must, self._fuzzy_term_query(clean, field, [field])))
        except ValueError:
            return None
        return tantivy.Query.boolean_query(per_term) if per_term else None

    def _regex_candidate_query(self, pattern, index, *, stripped):
        """Regex mode's candidates in *index*: a query that every document the pattern
        can match satisfies (shared/regex_prefilter.py), or every document when the
        pattern cannot be narrowed. *stripped*: the regex runs on the text with its
        square brackets removed."""
        try:
            from shared.regex_prefilter import build_candidate_query
            query, _formula = build_candidate_query(pattern, index, stripped=stripped)
        except (MemoryError, SearchBudgetExceeded):
            raise
        except Exception as e:
            LOGGER.warning("Regex candidate query failed; every document is a candidate: %r", e)
            query = None
        return query if query is not None else tantivy.Query.all_query()

    def _local_forms_query(self, query_str, mode):
        """My Library candidates for Variants and Fuzzy: build_variant_query on the
        LOCAL index -- every form as a whole token, not the typed word alone (otherwise
        a local document holding only a near spelling or a
        variant was never found). Regex: _regex_candidate_query (the LOCAL regex runs
        on the stored text). None for other modes, which keep the typed query,
        and if the query cannot be built (then the typed query still runs)."""
        if mode == 'Regex' and getattr(self, 'local_index', None) is not None:
            return self._regex_candidate_query(query_str, self.local_index, stripped=False)
        if mode not in _WHOLE_WORD_MODES or mode == 'literal' or getattr(self, 'local_index', None) is None:
            return None
        cs = 'content_search' if getattr(self, '_local_has_content_search', False) else None
        try:
            return self.build_variant_query(query_str.split(), mode, content_search_field=cs, index=self.local_index)
        except MemoryError:
            raise
        except Exception as e:
            LOGGER.warning("LOCAL forms query failed; the typed query runs instead: %r", e)
            return None

    def _cross_page_term(self, term, mode):
        """What _cross_page_spans looks for before and after a break: the folded
        forms (Variants, Fuzzy), or the word itself when Fuzzy matches it as typed.
        A form with a Latin letter or a digit is never a run of Hebrew letters, so
        such forms come apart as (Hebrew forms, others), the others looked for as
        text (a crossing of `abc def` was never found)."""
        if mode == 'fuzzy' and _spellings_now(term, self.var_mgr) is None:
            return term
        forms = self._folded_forms(term, mode)
        others = frozenset(f.lower() for f in forms if not _HEB_LETTER_RUN_RE.fullmatch(f))
        return (forms, others) if others else forms

    def build_variant_query(self, terms, mode, content_search_field=None, index=None):
        """Tantivy candidates for whole-word Variants: per term, today's clause
        (the term boosted, its first 200 variants, its bracket forms) OR every form
        the verifier accepts, as whole tokens -- raw on ``content`` and folded on
        *content_search_field*. Term sets: 8,000 forms cost 0.45 s where the
        parsed OR of them cost 4 s (measured on the real index). Before this,
        a page holding only form 201+ was never retrieved. *index*: the LOCAL
        index (My Library), else the main one; the two schemas share these fields.
        """
        index = index or self.index
        schema = index.schema
        should = tantivy.Occur.Should

        def with_brackets(forms):
            # A token keeps an edge bracket (שלים[, ]אחה); the real-index gate found
            # 7 V0.8 pages whose only match was such a form. Both fields keep brackets.
            return sorted({b for f in forms for b in _add_bracket_variants(f)})

        per_term = []
        for term in terms:
            clean = term.replace('"', '')
            if not clean:
                continue
            if mode == 'fuzzy':
                # A near spelling is bare letters (with an edge bracket at most), which
                # content_search -- content with marks and quotes folded out -- holds
                # as the same token: one field finds every page the two would.
                per_term.append((tantivy.Occur.Must, self._fuzzy_term_query(
                    clean, 'content', [content_search_field or 'content'], index=index)))
                continue
            clauses = [(should, index.parse_query(
                self.build_tantivy_query([clean], mode, content_search_field=content_search_field,
                                         note_cutoff=False), ['content']))]
            clauses.append((should, tantivy.Query.term_set_query(
                schema, 'content', with_brackets(self._verifier_forms(clean, mode)))))
            if content_search_field:
                clauses.append((should, tantivy.Query.term_set_query(
                    schema, content_search_field, with_brackets(self._folded_forms(clean, mode)))))
            per_term.append((tantivy.Occur.Must, tantivy.Query.boolean_query(clauses)))
        return tantivy.Query.boolean_query(per_term) if per_term else None

    def build_regex_pattern(self, terms, mode, max_gap, responsa_components=None, responsa_options=None, per_pair_gaps=None):
        # --- Responsa branch ---
        if responsa_components is not None:
            # The word compiler's check pattern (shared/responsa_match.py): every word
            # bounded by Exact's whole-word edges, #X#'s forms as length-grouped trees.
            opts = responsa_options or {}
            plans = plans_from_dicts(responsa_components)
            if not plans:
                return None
            check, _highlight, _groups = build_responsa_patterns(
                plans, max_gap, per_pair_gaps, flex_spacing=opts.get('flex_spacing', False),
                bidirectional=opts.get('bidirectional', False),
                within_document=opts.get('within_document', False))
            try:
                return compile_search_regex(check, re.IGNORECASE)
            except SearchBudgetExceeded:
                raise
            except MemoryError:
                raise
            except Exception:
                return None  # Boundary data unavailable for this document

        # --- Existing path (unchanged) ---
        if mode == 'Regex':
            try: return compile_search_regex(" ".join(terms), re.IGNORECASE)
            except re.error: return None

        parts = []
        regex_mode = 'variants_maximum' if mode == 'fuzzy' else mode
        # Extended and Maximum spell a word up to 8,000 ways: written as a prefix
        # tree (_variant_alternation), which matches the same and compiles and
        # searches many times faster. Basic keeps its pattern as it was.
        level = getattr(self.var_mgr, 'variant_level', None)
        prefix_tree = callable(level) and level(regex_mode) in ('extended', 'maximum')
        # Native matching (stdlib re) needs gap 0 and, for every part, eligible
        # forms that are a single form or a prefix tree; its cost per start
        # position is summed over the parts' trees.
        native_ok = max_gap == 0
        native_cost_ns = 0
        for term in terms:
            # 1. Get variants
            vars_list = _variants_noting_cutoff(self.var_mgr, term, regex_mode, Config.REGEX_VARIANTS_LIMIT)

            # 2. Ensure exact term
            if term not in vars_list:
                vars_list.append(term)

            # 3. Sort by LENGTH (Descending)
            # This is the correct fix for the visual glitch.
            # Favor longer matches before short variants
            unique_vars = sorted(list(set(vars_list)), key=len, reverse=True)
            if native_ok:
                native_ok = ((len(unique_vars) == 1 or prefix_tree)
                             and _native_eligible_forms(unique_vars))
                if native_ok:
                    native_cost_ns += _tree_cost_ns(unique_vars)
            if prefix_tree and len(unique_vars) > 1:
                parts.append(f"({_variant_alternation(unique_vars)})")
                continue

            # 4. Escape special chars
            escaped = [make_mark_tolerant_pattern(re.escape(v)) for v in unique_vars]

            # 5. Simple Group (Removed strict Lookbehind/Lookahead)
            # Allow prefix matches when search term appears inside a word
            parts.append(f"({'|'.join(escaped)})")

        sep = _gap_separator(max_gap)

        try:
            if native_ok and parts:
                return compile_generated_regex(
                    sep.join(parts), re.IGNORECASE, cost_per_start_ns=native_cost_ns,
                    parts=len(parts), shared_chars=_shared_chars_re())
            return compile_search_regex(sep.join(parts), re.IGNORECASE)
        except re.error:
            return None

    def highlight(self, text, regex, for_file=False):
        m = regex.search(text)
        if not m: return None
        s, e = m.span()
        start = max(0, s - 60)
        end = min(len(text), e + 60)

        # Calculate indices relative to snippet
        rel_s = s - start
        rel_e = e - start

        # Grab raw snippet
        snippet = text[start:end]

        # Sanitize snippet to prevent interference with markers (replace with space to keep indices)
        snippet_safe = snippet.replace('*', ' ')

        # Insert Asterisks for Unified Highlighting
        hl_snippet = snippet_safe[:rel_s] + f"*{snippet_safe[rel_s:rel_e]}*" + snippet_safe[rel_e:]

        if not for_file:
            # For UI Table: Replace newlines with ‖ line-break indicator
            return hl_snippet.replace('\n', ' \u2016 ')

        # For File/Export: Keep newlines
        return hl_snippet

    def _highlight_pair(self, text, span):
        """(table snippet, file snippet) for one span, built once.

        Same output as ``_highlight_by_span(text, span, False)`` and
        ``(..., True)``: the two differ only in the newline replacement.
        """
        hl_f = self._highlight_by_span(text, span, True)
        if hl_f is None:
            return None, None
        return hl_f.replace('\n', ' \u2016 '), hl_f

    def _highlight_by_span(self, text, span, for_file=False):
        """Return a highlighted snippet around a specific span."""
        if not span:
            return None
        s, e = span
        start = max(0, s - 60)
        end = min(len(text), e + 60)

        rel_s = s - start
        rel_e = e - start

        snippet = text[start:end]
        snippet_safe = snippet.replace('*', ' ')
        hl_snippet = snippet_safe[:rel_s] + f"*{snippet_safe[rel_s:rel_e]}*" + snippet_safe[rel_e:]

        if not for_file:
            return hl_snippet.replace('\n', ' \u2016 ')
        return hl_snippet

    def _parse_boundaries(self, doc):
        raw = self._get_field(doc, 'boundaries', [""])
        if not raw or not raw[0]:
            return []
        try:
            return json.loads(raw[0])
        except MemoryError:
            raise
        except Exception as e:
            uid_val = None
            try:
                uid_val = doc['unique_id'][0]
            except MemoryError:
                raise
            except Exception:
                uid_val = '?'  # UID extraction failed; use placeholder for warning message
            LOGGER.warning("Failed to parse boundaries for doc %s: %s", uid_val, e)
            return []

    def _aggregate_result_row(self, doc, content, span, boundaries, pattern_str, scope, score,
                              page_text=False):
        """The result row for a match in a whole-manuscript / part doc: shown as
        the page the match starts on, with per-page highlight spans. *page_text*:
        keep the matched pages' text for the exclusion check (_without_excluded)."""
        span_map = self._map_span_to_pages(span, boundaries)
        primary = span_map.get('primary') or {}
        display_header = primary.get('full_header', doc['full_header'][0])
        source_label = primary.get('source', doc['source'][0])
        hl_c, hl_f = self._highlight_pair(content, span)
        meta = self.meta_mgr.get_display_data(display_header, source_label)
        page_highlights = []
        for ov in span_map.get('overlaps', []):
            if 'span' in ov and ov.get('uid'):
                page_highlights.append({
                    'uid': ov.get('uid'),
                    'p_num': ov.get('p_num'),
                    'span': ov.get('span'),
                    'full_header': ov.get('full_header', ''),
                    'source': ov.get('source', '')
                })
        return shown_row({
            'display': meta,
            'snippet': hl_c or "",
            'full_text': content,
            'uid': primary.get('uid') or doc['unique_id'][0],
            'raw_header': display_header,
            'raw_file_hl': hl_f or "",
            'highlight_pattern': pattern_str,
            'page_highlights': page_highlights,
            'cross_page': span_map.get('cross_page', False),
            'scope': scope,
            # Surface Tantivy relevance score so
            # serialize_search_payload emits non-zero scores.
            'score': float(score),
            **({'_page_text': _matched_page_text(content, span, boundaries)} if page_text else {}),
        })

    def _edition_members(self, doc, content, regex, accept, *, strip_br, score, pattern_for,
                         ids_only=False, excluded=None, page_text=False, count=False,
                         word_span=None, nearness=None):
        """The rows of one editions-index document: every
        occurrence of *regex* that *accept* takes, placed on the page its FIRST character
        lies on -- strictly: the part holding it, never _map_span_to_pages's fallback to the
        first part -- one member per page, its occurrences on that page counted
        (``_matches``). An occurrence in no located part is the edition's own: keyed by the
        edition uid, "page not identified". A match running from its part into the next is
        cross-page. Members keep their edition identity (uid, header, source, span) beside
        the separate ``group_key``. An occurrence starting in a part on another fragment of a
        joined text (``elsewhere``, builder 6) is not this copy's: that fragment's copy answers
        it (GS-323).

        The regex runs on the text as the index retrieves it -- points folded, and brackets
        out for a bracket-free query (*strip_br*): editions_search.MatchText, whose spans map
        back by binary search. Unless the occurrences are counted (an all-star query), the
        scan moves on once a page's occurrence is settled, to the next part on a page not yet
        found, even where that part starts inside the match (GS-324): one occurrence per page
        is what a member shows. Counted, a match running into the next part resumes at that
        part's start, so the part's own occurrence is counted there. *word_span*: the words of a
        match (a line-break match is whole lines). *nearness*: Fuzzy's distance of an
        occurrence: a page whose first hit is a near spelling shows the word itself when its
        part holds it (``_FuzzyMatcher.exact_occurrence``), else that first hit. *excluded*
        (ids_only) / *page_text*: what the exclusion step reads -- the member's own text, its
        page's parts of the edition (item 14), folded as the words are."""
        from shared.editions_indexer import search_fold
        from shared.editions_search import (MatchText, edition_record, key_text, member_header, part_index_at,
                                            span_fingerprint)
        boundaries = self._parse_boundaries(doc)
        uid = doc['unique_id'][0]
        source = doc['source'][0]
        sys_id = doc['full_header'][0].split('_ED_', 1)[0]
        exact = getattr(regex, 'exact_occurrence', None) if nearness is not None else None
        mt = MatchText(content, strip_br)
        match_content = mt.text
        # A part on another fragment (None) is never this copy's page, nor a page to resume at.
        part_keys = [None if b.get('elsewhere') else (b.get('uid') or uid) for b in boundaries]
        part_starts = [mt.to_match(b.get('start', 0)) for b in boundaries]
        settled = set()
        found = {}
        end = len(match_content)

        def resume_after(first, low):
            # The start of the first part after *first* that is this copy's and not yet settled,
            # never before *low*; None when there is none.
            nxt = next((part_starts[i] for i in range(first + 1, len(boundaries))
                        if part_keys[i] is not None and part_keys[i] not in settled), None)
            return None if nxt is None else max(low, nxt)

        m = regex.search(match_content)
        while m is not None:
            pos = m.start() + 1
            if accept(match_content, m):
                s0, e0 = word_span(m) if word_span is not None else (m.start(), m.end())
                span = mt.span(s0, e0)
                first = part_index_at(boundaries, span[0])
                if first is not None and part_keys[first] is None:
                    # On another fragment of a joined text: that fragment's copy answers it.
                    pos = resume_after(first, pos)
                    if pos is None or pos > end:
                        break
                    m = regex.search(match_content, pos)
                    continue
                page = boundaries[first].get('uid') if first is not None else None
                key = page or uid
                cross = part_index_at(boundaries, max(span[0], span[1] - 1)) != first
                near = nearness(match_content, m) if nearness is not None else 0
                entry = found.get(key)
                if entry is None:
                    entry = found[key] = {'span': span, 'n': 1, 'cross': cross, 'near': near, 'page': page}
                else:
                    entry['n'] += 1
                    if near < entry['near']:
                        entry.update(span=span, cross=cross, near=near)
                after = max(m.end(), pos)
                if first is not None and count and cross and first + 1 < len(part_starts):
                    # Counted: the next part's own occurrence may start inside this one (GS-324).
                    after = max(pos, min(after, part_starts[first + 1]))
                pos = after
                if not count and first is not None:
                    if entry['near'] > 0 and exact is not None:
                        # Fuzzy: the page's first hit is a near spelling; the word itself,
                        # if this part holds it, is what the page shows (one C regex: the
                        # near-spelling walk over the rest of a long edition cost Fuzzy
                        # searches more than the main index's whole leg).
                        x = exact(match_content, m.end(), mt.to_match(boundaries[first].get('end', 0)))
                        if x is not None and accept(match_content, x):
                            xspan = mt.span(x.start(), x.end())
                            entry.update(span=xspan, near=0, cross=part_index_at(
                                boundaries, max(xspan[0], xspan[1] - 1)) != first)
                    settled.add(key)
                    # The next unsettled part, even where it starts inside this match: a match
                    # running into it must not hide its own occurrence (GS-324).
                    pos = resume_after(first, m.start() + 1)
                    if pos is None:
                        break
            if pos > end:
                break
            m = regex.search(match_content, pos)
        rows = []
        for key, f in found.items():
            if ids_only:
                row = {'uid': key, 'display': {'id': sys_id, 'source': source}, 'scope': 'page',
                       'edition_uid': uid}
                if excluded is not None:
                    row['_excluded'] = excluded(search_fold(key_text(content, boundaries, key, uid)))
                rows.append(row)
                continue
            hl_c, hl_f = self._highlight_pair(content, f['span'])
            if not hl_c:
                continue
            header = member_header(uid, sys_id, f['page'])
            display = dict(self.meta_mgr.get_display_data(header, source) or {})
            if f['page'] is None:
                # No page could be named for this hit, so no page number either: never the
                # header parser's "Unknown", which the card, Quick View and the exports read
                # as one.
                display['img'] = ''
            # The edition's text on this hit's page (its unlocated parts when none). Its start is
            # the API's excerpt (500 characters), never another page's text from the edition's.
            hit_text = key_text(content, boundaries, key, uid)
            row = {
                'display': display, 'page_excerpt': hit_text[:500],
                'snippet': hl_c, 'full_text': content, 'uid': uid, 'raw_header': header,
                'raw_file_hl': hl_f, 'highlight_pattern': pattern_for(hit_text),
                'scope': 'page', 'score': float(score), 'group_key': key, 'cross_page': f['cross'],
                'edition': edition_record(uid, sys_id, page_uid=f['page'], span=f['span'],
                                          cross_page=f['cross'], entry=self._edition_entries.get(uid),
                                          generation=self._edition_generation,
                                          span_fp=span_fingerprint(content, f['span'])),
            }
            if count:
                row['_matches'] = f['n']
            if page_text:
                row['_page_text'] = search_fold(hit_text)
            rows.append(row)
        return rows

    def _cross_page_spans(self, regex, content, boundaries, first_term, last_term, side_words, gap, strip,
                          whole_words=False, page_start=None, accept=None):
        """Spans (in *content* coordinates) of every match that runs across a page
        break of a whole-manuscript / part doc.

        *first_term* / *last_term* are the query's words, or -- for Variants -- the
        sets of their forms, folded (``_folded_forms``); a set is checked against the
        window's runs of Hebrew letters, which a whole-word occurrence always is;
        a (forms, others) pair (``_cross_page_term``) also looks for *others* --
        forms with a Latin letter or a digit -- as text in the window.
        *whole_words*: a match must also pass ``_whole_word_span``.
        *page_start* (a seam, one break): only a match that starts there or later, on
        the page just before the break, counts; one from an earlier page crossed an
        earlier break first and is that break's.
        *accept*(span), in *content* coordinates: a match must pass it too (a text
        position); one that fails gives way to the next match over the same break.

        For a multi-word Literal query the page docs already give every match
        inside one page, so an aggregate adds only the matches that cross a
        break. Scanning the whole manuscript for them was most of the search
        time (לי מי לי: 2,146 manuscripts, ~14 s of regex). The regex now runs
        only in a window around a break, and only when the first term occurs
        before the break and the last term after it: a match across the break
        holds its newline and no term can, so this is a necessary condition.
        Both sides are folded with strip_search_diacritics, as the query was,
        and the pattern tolerates exactly those marks inside a word. *strip*
        removes brackets first, as the whole-text path does.

        The window is *side_words* word-holding chunks on each side: a match
        across the break holds at most that many words on one side (n - 1 terms
        and gap words between them), and the regex has no lookaround, so the
        window finds exactly the match the whole text would. A fixed
        number of characters lost a crossing after a
        long run of dots or lacuna brackets (333 V0.8 pages end
        with a non-word run over 60 characters).
        """
        if len(boundaries) < 2:
            return []

        def _occurs(term, folded):
            if isinstance(term, tuple):              # (Hebrew forms, others: as text)
                forms, others = term
                return (any(r in forms for r in _HEB_LETTER_RUN_RE.findall(folded))
                        or any(f in folded.lower() for f in others))
            if isinstance(term, frozenset):
                return any(r in term for r in _HEB_LETTER_RUN_RE.findall(folded))
            return term in folded.lower()

        first = first_term if isinstance(first_term, (frozenset, tuple)) else first_term.lower()
        last = last_term if isinstance(last_term, (frozenset, tuple)) else last_term.lower()
        head = _words_head_re(max(1, side_words))
        pieces = []        # (window text, break offset in it, content index of its start, original window)
        for b in boundaries[1:]:
            cut = b.get('start', 0)
            # Inline 64-char probe of _left_window_start (this loop runs for every
            # break: לי מי לי has 382K); the helper takes over when it is too short.
            lo = cut - 64 if cut > 64 else 0
            m = head.match(content[lo:cut][::-1])
            if m is not None and (m.end() < cut - lo or lo == 0 or content[lo - 1].isspace()):
                lo = cut - m.end()
            else:
                lo = _left_window_start(content, cut, side_words)
            left = content[lo:cut]
            s_left = _strip_brackets(left) if strip else left
            if not _occurs(first, strip_search_diacritics(s_left)):
                continue
            hi = _right_window_end(content, cut, side_words)
            right = content[cut:hi]
            s_right = _strip_brackets(right) if strip else right
            if not _occurs(last, strip_search_diacritics(s_right)):
                continue
            pieces.append((s_left + s_right, len(s_left), lo, left + right))
        if not pieces:
            return []

        def to_content(piece, start, end):
            _text, _cs, lo, orig = piece
            if not strip:
                return lo + start, lo + end
            # Map bracket-free offsets back onto the original window exactly.
            idx, kept, s_o, e_o = 0, 0, None, None
            while idx < len(orig) and e_o is None:
                if orig[idx] not in '[]':
                    if kept == start and s_o is None:
                        s_o = idx
                    kept += 1
                    if kept == end:
                        e_o = idx + 1
                idx += 1
            return lo + (s_o if s_o is not None else 0), lo + (e_o if e_o is not None else len(orig))

        def accepted(piece, start, end):
            return accept is None or accept(to_content(piece, start, end))

        spans = []
        if gap == 0 and len(pieces) > 1:
            # One pass over all windows joined by _WINDOW_JOINER: a gap-0 match
            # cannot hold it (it is neither a separator nor a letter of a term).
            offsets, pos = [], 0
            for text, _cs, _lo, _o in pieces:
                offsets.append(pos)
                pos += len(text) + 1
            joined = _WINDOW_JOINER.join(p[0] for p in pieces)
            m = regex.search(joined)
            while m is not None:
                j = bisect.bisect_right(offsets, m.start()) - 1
                cs = offsets[j] + pieces[j][1]
                # A window starts and ends at a whitespace edge and the joiner
                # ends a word, so the whole-word test sees the true neighbours.
                if (m.start() < cs < m.end() and (not whole_words or _whole_word_span(joined, m.start(), m.end()))
                        and accepted(pieces[j], m.start() - offsets[j], m.end() - offsets[j])):
                    spans.append(to_content(pieces[j], m.start() - offsets[j], m.end() - offsets[j]))
                    if j + 1 >= len(pieces):
                        break
                    m = regex.search(joined, offsets[j + 1])
                else:
                    m = regex.search(joined, m.start() + 1)
        else:
            for piece in pieces:
                text, cs = piece[0], piece[1]
                m = regex.search(text)
                # The first match that crosses the break (and is a whole-word match,
                # when asked); one that starts after the break cannot cross it.
                while m is not None and m.start() < cs and not (
                        cs < m.end() and (not whole_words or _whole_word_span(text, m.start(), m.end()))
                        and (page_start is None or to_content(piece, m.start(), m.end())[0] >= page_start)
                        and accepted(piece, m.start(), m.end())):
                    m = regex.search(text, m.start() + 1)
                if m is not None and m.start() < cs < m.end():
                    spans.append(to_content(piece, m.start(), m.end()))
        # Short pages: one match can straddle two breaks and show up twice.
        return sorted(set(spans))

    def _first_match_in_pages(self, regex, text, first_match, boundaries, page_uids, accept=None,
                              sys_ids=None, to_original=None, accept_raw=None):
        """First match (from *first_match* on) on a page inside the restriction, or None.

        Search-within over an aggregate (scope system/part) hit: the doc's own
        uid is ``sys:``/``part:``, so the restriction is tested on the pages the
        match falls in (_page_in_restriction: its uid, or its manuscript in
        *sys_ids*). An Oxford part can span manuscripts, so a later match may be the
        one inside the restriction -- and a match across the part's own page break
        counts when either page is inside.
        *accept* (e.g. a position check) must also hold.

        *to_original*: *text* is the bracket-stripped text the match was found in;
        each match is mapped onto the original (whose offsets the boundaries and
        *accept* use) and returned mapped. The scan goes on in *text*: in the
        original, an occurrence that needs its brackets out (של[ו]ם) is never found
        again, so a row whose first match fell outside the restriction was lost
       . *accept_raw* tests the match itself, in *text*,
        before it is mapped (a Responsa match: its words' groups are read).
        """
        if not boundaries or not any(_page_in_restriction(b, page_uids, sys_ids) for b in boundaries):
            return None  # no page of this aggregate is in the restriction
        match = first_match
        while match is not None:
            found = match if to_original is None else to_original(match)
            if (accept_raw is None or accept_raw(match)) and (accept is None or accept(found)):
                overlaps = self._map_span_to_pages(found.span(), boundaries).get('overlaps') or []
                if any(_page_in_restriction(o, page_uids, sys_ids) for o in overlaps):
                    return found
            match = regex.search(text, pos=match.start() + 1)
        return None

    def _map_span_to_pages(self, span, boundaries):
        """Return page overlaps and primary page for a match span."""
        overlaps = []
        primary = None
        if not span:
            return {'primary': primary, 'overlaps': overlaps, 'cross_page': False}

        s, e = span
        for b in boundaries:
            b_start = b.get('start', 0)
            b_end = b.get('end', 0)
            if e <= b_start or s >= b_end:
                continue
            overlap_start = max(s, b_start)
            overlap_end = min(e, b_end)
            if overlap_start >= overlap_end:
                continue
            # A seam's slice may start inside its page: 'offset' is where (§6.1).
            rel_start = overlap_start - b_start + b.get('offset', 0)
            rel_end = overlap_end - b_start + b.get('offset', 0)
            overlaps.append({
                'uid': b.get('uid'),
                'p_num': b.get('p_num'),
                'full_header': b.get('full_header', ''),
                'source': b.get('source', ''),
                'sys_id': b.get('sys_id', ''),
                'span': (rel_start, rel_end)
            })
            if not primary:
                primary = b
        cross_page = len({o.get('uid') for o in overlaps if o.get('uid')}) > 1
        return {'primary': primary or (boundaries[0] if boundaries else None), 'overlaps': overlaps, 'cross_page': cross_page}

    def _note_composition_match_page(self, rec, doc, span):
        """Composition: keep on *rec* the page a whole-manuscript / part doc's first match
        starts on -- ``rec['_first_match'] = (start, page)``, page being the boundary
        entry (uid, full_header, ...) holding the match's start, or None when the doc's
        boundaries do not place it (none, or the match in no page). Strictly the page
        that holds it: never _map_span_to_pages's fallback to the first page, which is
        what the row's raw_header already names. Boundaries are parsed once per doc."""
        first = rec.get('_first_match')
        if first is not None and first[0] <= span[0]:
            return
        if '_boundaries' not in rec:
            rec['_boundaries'] = self._parse_boundaries(doc)
        page = None
        if rec['_boundaries']:
            span_map = self._map_span_to_pages(span, rec['_boundaries'])
            if span_map.get('overlaps'):
                primary = span_map.get('primary') or {}
                if primary.get('uid') and primary.get('full_header'):
                    page = primary
        rec['_first_match'] = (span[0], page)

    # --- Crossings --------------------------

    def _seams_ready(self):
        """The open index has its seam index (format 2): crossings can come from it."""
        return getattr(self, 'seam_searcher', None) is not None and getattr(self, 'seam_words', 0) > 0

    @staticmethod
    def _responsa_side_words(compiled, per_pair_gaps, gap):
        """S of §6.1 point 2: the most word chunks one side of a crossing can hold -- each
        word's most chunks (a form one, a star word one, a typed word under flex spacing
        its letter count), plus every pair's effective gap (``[N]``, else the global
        gap), minus 1. Bidirectional reverses the order, not the sum."""
        spans = []
        for plan in compiled.plans:
            n = max([len(f.split()) for f in plan.finite if f] + [1])
            if compiled.flex_spacing:
                n = max([n] + [len(w) for w in plan.original_words])
            spans.append(n)
        pairs = max(0, len(spans) - 1)
        gaps = list(per_pair_gaps or [])[:pairs]
        gaps += [None] * (pairs - len(gaps))
        return sum(spans) + sum(gap if g is None else g for g in gaps) - 1

    def _responsa_crossings(self, compiled, options, text_position, per_pair_gaps, gap, line=False):
        """Where a Responsa query's matches across pages come from, after its pages:
        a _CrossingPlan.

        - one word without flex spacing (or a star word alone): none -- it cannot cross;
        - ``AND``, a text position or a line query: the whole-manuscript and part
          documents, each checked whole; with a star word only when they are few enough
          to read in time (*bounded*: ``Config.RESPONSA_STAR_AGGREGATE_LIMIT``);
        - a sequence on format 2: the seams when S <= K (finite words too);
          past K, finite words today's whole-manuscript documents, and a star word the
          seams, marked incomplete (never the whole manuscripts);
        - a sequence on format 1: finite words today's whole-manuscript documents; a star
          word their page breaks, a window of S words each side (*windows*), *bounded* --
          §3.5's billions of characters are what a broad star would read otherwise."""
        star = compiled.has_star
        flex = bool(options.get('flex_spacing'))
        if in_edge_lines(text_position) or (
                len(compiled.plans) == 1 and not (flex and compiled.plans[0].original_words)):
            return _CrossingPlan()
        if options.get('within_document') or line or text_position:
            return _CrossingPlan('aggregates', bounded=star)
        side = self._responsa_side_words(compiled, per_pair_gaps, gap)
        if self._seams_ready():
            if side <= self.seam_words:
                return _CrossingPlan('seams', side)
            if star:
                return _CrossingPlan('seams', self.seam_words,
                                     note=_tr(CROSSING_NOTE_LONG).format(k=self.seam_words))
        if not star:
            return _CrossingPlan('aggregates')
        return _CrossingPlan('aggregates', side, windows=True, bounded=True)

    def _seam_restriction(self, restrict_sys_ids):
        """The seams of these manuscripts: a seam's ``sys_ids`` names every manuscript its
        pages belong to (a part bridge, two). Each crossing is then tested by the pages
        its span covers (_page_in_restriction), as an aggregate's is."""
        sids = sorted({str(s).lower() for s in same_manuscript.both_records(restrict_sys_ids)})
        should = tantivy.Occur.Should
        clauses = [(should, tantivy.Query.term_set_query(self.seam_index.schema, 'sys_ids',
                                                         [s for s in sids if s.isalnum()]))]
        odd = [s for s in sids if not s.isalnum() and '"' not in s]
        if odd:
            clauses.append((should, self.seam_index.parse_query(
                ' OR '.join(f'sys_ids:"{s}"' for s in odd), ['sys_ids'])))
        return tantivy.Query.boolean_query(clauses)

    @staticmethod
    def _seam_crossing_spans(regex, content, cut, side_words, strip, page_start=None):
        """The first match of *regex* (a Responsa check: its search returns accepted
        matches only) that runs across the seam's central break *cut*, within
        *side_words* word chunks on each side: ``[(start, end)]`` in *content*'s
        coordinates, or ``[]``. The seam centred on the first break a match crosses holds
        it (§6.1 point 2), so each crossing is found at that seam. *page_start*: where the
        page just before *cut* begins in *content* -- only a match that starts on it
        counts here, so one from an earlier page (found at the earlier break, which it
        crossed first) cannot hide one that starts on this page.
        *strip*: matched on the text with its brackets out, the span mapped back
        (_unstripped_span)."""
        lo = _left_window_start(content, cut, side_words)
        hi = _right_window_end(content, cut, side_words)
        window = content[lo:hi]
        if strip:
            text, cs = _strip_brackets(window), len(_strip_brackets(window[:cut - lo]))
        else:
            text, cs = window, cut - lo
        m = regex.search(text)
        while m is not None and m.start() < cs:
            if m.end() > cs:
                s, e = _unstripped_span(window, m.start(), m.end()) if strip else m.span()
                if page_start is None or lo + s >= page_start:
                    return [(lo + s, lo + e)]
            m = regex.search(text, m.start() + 1)
        return []

    def _break_crossing_spans(self, regex, content, boundaries, side_words, strip):
        """Every match of *regex* (a Responsa check) that runs across a page break of a
        whole-manuscript / part document: at each break the first one that starts on the
        page before it, within *side_words* word chunks a side (``_seam_crossing_spans``),
        so a match inside a page earlier in the manuscript cannot hide one (a star query
        on an index without seams), nor can a crossing from an earlier page. Sorted."""
        spans = set()
        for prev, b in zip(boundaries, boundaries[1:]):
            spans.update(self._seam_crossing_spans(regex, content, b.get('start', 0), side_words, strip,
                                                   prev.get('start', 0)))
        return sorted(spans)

    def _evf_seam_query(self, terms, mode, query_str, by_forms, content_search_field, restrict_sys_ids):
        """Exact's, Variants' or Fuzzy's lookup on the seam index (its own schema), within
        the restriction: the phrase-pair query string Exact parses there, or the forms
        query Variants and Fuzzy build (*by_forms*) on the seam index's fields."""
        if by_forms:
            query = self.build_variant_query(terms, mode, content_search_field=content_search_field,
                                             index=self.seam_index)
        else:
            query = self.seam_index.parse_query(query_str, ['content'])
        if restrict_sys_ids is not None:
            query = tantivy.Query.boolean_query([(tantivy.Occur.Must, query),
                                                 (tantivy.Occur.Must, self._seam_restriction(restrict_sys_ids))])
        return query

    def _responsa_seam_query(self, compiled, options, restrict_sys_ids):
        """*compiled*'s lookup on the seam index (its own schema), within the restriction."""
        query = compiled.retrieval(self.seam_index, has_content_search=True,
                                   flex_spacing=bool(options.get('flex_spacing')),
                                   bidirectional=bool(options.get('bidirectional')),
                                   reversed_field=self._reversed_words_field(self.seam_index))
        if restrict_sys_ids is not None:
            query = tantivy.Query.boolean_query([(tantivy.Occur.Must, query),
                                                 (tantivy.Occur.Must, self._seam_restriction(restrict_sys_ids))])
        return query

    def _page_texts(self, pages, cache):
        """The stored text of each (uid, source) page of the main index, in order -- a
        crossing row from a seam carries its pages whole, never the seam's slices (§6.1
        point 4). *cache*: {(uid, source): text} for the search. '' for a page not found."""
        out = []
        for uid, source in pages:
            key = (uid, source)
            if key not in cache:
                text = ''
                try:
                    q = self.index.parse_query(f'unique_id:"{uid}" AND scope:page', ['content'])
                    found = self.searcher.search(q, 8)       # the page, under its V0.8 and V0.7 copies
                    for _score, addr in found.hits:
                        doc = self.searcher.doc(addr)
                        if misbound_document(doc):
                            continue
                        if doc['unique_id'][0] == uid and doc['source'][0] == source:
                            text = doc['content'][0]
                            break
                except MemoryError:
                    raise
                except Exception as e:
                    LOGGER.warning("Page text of %s (%s) not read: %r", uid, source, e)
                cache[key] = text
            out.append(cache[key])
        return out

    def _seam_pages_text(self, span, slices, content, cache):
        """The text a crossing row from a seam stands for: the whole pages its span covers,
        joined by line breaks (a page not found keeps the seam's slice of it)."""
        s, e = span
        covered = [b for b in slices if not (e <= b.get('start', 0) or s >= b.get('end', 0))]
        texts = self._page_texts([(b.get('uid'), b.get('source', '')) for b in covered], cache)
        return '\n'.join(t or content[b.get('start', 0):b.get('end', 0)].rstrip('\n')
                         for t, b in zip(texts, covered))

    def _seam_result_row(self, content, span, slices, pattern_str, score, cache, page_text=False):
        """The result row for a crossing found in a seam (scope 'seam'): shown as the page
        the match starts on, its ``page_highlights`` in page coordinates (each slice's
        ``offset``), its ``full_text`` the whole pages the span covers (§6.1 point 4)."""
        span_map = self._map_span_to_pages(span, slices)
        primary = span_map.get('primary') or {}
        hl_c, hl_f = self._highlight_pair(content, span)
        meta = self.meta_mgr.get_display_data(primary.get('full_header', ''), primary.get('source', ''))
        full_text = self._seam_pages_text(span, slices, content, cache)
        page_highlights = [{'uid': ov.get('uid'), 'p_num': ov.get('p_num'), 'span': ov.get('span'),
                            'full_header': ov.get('full_header', ''), 'source': ov.get('source', '')}
                           for ov in span_map.get('overlaps', []) if 'span' in ov and ov.get('uid')]
        return shown_row({
            'display': meta,
            'snippet': hl_c or "",
            'full_text': full_text,
            'uid': primary.get('uid'),
            'raw_header': primary.get('full_header', ''),
            'raw_file_hl': hl_f or "",
            'highlight_pattern': pattern_str,
            'page_highlights': page_highlights,
            'cross_page': span_map.get('cross_page', False),
            'scope': SEAM_SCOPE,
            'score': float(score),
            **({'_page_text': full_text} if page_text else {}),
        })

    @staticmethod
    def _order_all_star(rows, regex, strip):
        """Decision 2: a query whose every word holds a star has no score to order by, so
        its rows go by the matches on the row's page, most first (a row read through a
        whole manuscript or a seam counts one; a page row's count set as it was built,
        ``_matches``, else counted on its text), then by shelfmark in its natural order
        (T-S 2 before T-S 10, as the other shelfmark sort).
        Stable: equal rows keep their order."""
        keyed = [(-_all_star_count(r, regex, strip), natural_sort_key(str((r.get('display') or {}).get('shelfmark') or '')), i, r)
                 for i, r in enumerate(rows)]
        keyed.sort(key=lambda k: k[:3])
        return [k[3] for k in keyed]

    def _get_field(self, doc, field, default=None):
        try:
            return doc[field]
        except MemoryError:
            raise
        except Exception:
            return default  # Key missing or type mismatch; caller gets default value

    def _get_best_text_for_id(self, sys_id):
        """Find the first page with meaningful text for a given System ID."""
        if not self.searcher: return "", "", "", ""

        # Query index for all pages of this manuscript
        try:
            q = self.index.parse_query(f'full_header:"{sys_id}"', ["full_header"])
            # Fetch enough docs to cover a manuscript
            res = self.searcher.search(q, 2000)
        except (ValueError, RuntimeError):
            return "", "", "", ""

        pages = []
        for score, doc_addr in res.hits:
            doc = self.searcher.doc(doc_addr)
            if misbound_document(doc):
                continue
            full_header = doc['full_header'][0]

            # Verify this doc really belongs to the sys_id (strict check)
            parsed = self.meta_mgr.parse_header_smart(full_header)
            if parsed[0] != sys_id:
                continue

            p_num_str = parsed[1]
            try: p_num = int(p_num_str)
            except (ValueError, TypeError): p_num = 999999

            content = doc['content'][0]
            uid = doc['unique_id'][0]
            src = doc['source'][0]
            pages.append({'p': p_num, 'text': content, 'head': full_header, 'uid': uid, 'src': src})

        if not pages:
            return "", "", "", ""

        # Sort by page number
        pages.sort(key=lambda x: x['p'])

        # Heuristic: Find first page with sequence of 3 words, each > 3 chars
        best_page = pages[0] # Default to first page

        pattern = re.compile(r'[\w\u0590-\u05FF]{4,}\s+[\w\u0590-\u05FF]{4,}\s+[\w\u0590-\u05FF]{4,}')

        for p in pages:
            if pattern.search(p['text']):
                best_page = p
                break

        return shown(best_page['text']), best_page['head'], best_page['src'], best_page['uid']

    def parse_query_syntax(self, query, responsa_mode=False):
        """
        Parses search syntax prefix from query string.
        Returns (mode, clean_query). If no prefix, returns (None, query).

        When responsa_mode=True, all prefix shortcuts are bypassed and the raw
        query is returned unchanged. This prevents '#' from being interpreted as
        Shelfmark when Responsa mode is active.

        Prefixes:
        - ??? = variants_maximum (top 150 pairs)
        - ?? = variants_extended (top 70 pairs)
        - ? = variants (top 30 pairs, basic)
        - = = exact
        - ~ = fuzzy
        - / = Regex
        - $ = Title
        - # = Shelfmark
        - % = Catalog (the catalogue text search, shared/catalog_text_rows.py; the
          caller drops it where that search is not served)
        - & = responsa (Advanced)
        - R = responsa too (its old sign), only with a space after it (``R שלום``): the one
          letter among the signs, so ``Rashi`` stays a word. The others need no space.
        """
        if responsa_mode:
            return None, query
        if not query: return None, ""

        # The one table of signs (shared/search_mode_signs.py), longer prefixes first.
        # Here a symbol sign needs no space after it. A pasted direction mark before the
        # sign hid it: the sign is looked for past the invisible characters
        # (shared/query_clean.py). The Regex sign only in the query with its START cleaned,
        # and the pattern after it is the reader's, character for character: a fully cleaned
        # query (a zero-width space after "/" made a space, a ZWNJ class became "[]") is never
        # a pattern.
        visible = strip_format_chars(query)
        lead = strip_leading_invisible(query)
        for prefix, mode in MODE_SIGNS:
            source = lead if mode == 'Regex' else visible
            if source.startswith(prefix):
                rest = source[len(prefix):]
                # A letter sign (R) counts only with a space after it, as Help says:
                # without one it begins a word, and 'Rashi' is no Responsa search for 'ashi'.
                if prefix.isalpha() and not rest[:1].isspace():
                    continue
                clean = rest.lstrip()
                if clean:
                    return mode, clean

        return None, query

    def _expand_responsa_component(self, comp, responsa_options):
        """A component's finite forms through the one Responsa expansion
        (shared/responsa_match.py::expand_stems): its words, %, #, Judeo-Arabic,
        spelling variants, in that order. Returns the list of forms."""
        return expand_responsa_stems(
            comp, responsa_options.get('variants', False), responsa_options.get('ja', False),
            responsa_options.get('variant_mode', 'exact'), self.var_mgr)

    @bounded_search
    def _execute_line_break_search(self, line_groups, line_gaps, query_str,
                                    responsa_options=None, progress_callback=None,
                                    exclude_words=None, restrict_sys_ids=None,
                                    text_position=None, _leg=None, _relations=None, preview_callback=None):
        """Execute a line-break search using | syntax.

        Compiled by the word compiler (shared/responsa_match.py::compile_line_groups):
        the same refused stars, guard, whole words and bracket rule as the main path.
        Uses regex for both matching and highlighting.

        *_leg* (a dict): one leg of a search with editions (execute_search): the rows come
        back excluded but neither ordered nor carrying the warning, which the dict gets.
        *preview_callback*: the first rows while the search runs, where nothing after can
        drop or move them (execute_search's early rows).
        """
        if not self.searcher:
            return []
        opts = responsa_options or {}

        # The whole-query Text Position 'line_start'/'line_end' applies
        # to the FIRST / LAST line group in a line-break query. The line-break path
        # previously ignored text_position entirely, so the dropdown silently did
        # nothing once a query became multi-line.
        if text_position == 'line_start' and line_groups:
            line_groups[0].line_start = True
        elif text_position == 'line_end' and line_groups:
            line_groups[-1].line_end = True

        has_brackets = _query_has_brackets(query_str)
        compiled = compile_responsa_line_groups(line_groups, line_gaps, opts, self.var_mgr,
                                                query_has_brackets=has_brackets)
        if compiled.negated_words:
            exclude_words = list(exclude_words or []) + compiled.negated_words
        if not compiled.plans:
            return []
        regex = compiled.compile_check()
        pattern_str = compiled.highlight_pattern
        LOGGER.debug(f"Line-break regex: {compiled.check_pattern[:500]}")

        def ok(text, m):
            """Every word a whole word, and the text position when one is set."""
            if not compiled.accept(text, m):
                return False
            if self._edition_leaf and text_position in ('start', 'end'):
                # An edition's start and end are read past signs and points.
                from shared.editions_search import edition_position_ok
                return edition_position_ok(text, m, text_position,
                                           strip_brackets=not has_brackets)
            if text_position == 'start':
                pre = text[:m.start()]
                return not (pre if has_brackets else _strip_brackets(pre)).strip()
            if text_position == 'end':
                post = text[m.end():]
                return not (post if has_brackets else _strip_brackets(post)).strip()
            return not in_edge_lines(text_position) or Indexer._validate_position_match(text, m, text_position)

        try:
            # Every word on the content field, where its forms and the bracket-
            # tolerant pattern are looked up: the line fields hold a line's first or
            # last whitespace token raw (שלום, with its comma), which is narrower than
            # what the check accepts (retrieval is never narrower).
            # With flex spacing, a split word's halves too (של ום for שלום).
            query = compiled.retrieval(self.index, has_content_search=getattr(self, '_has_content_search', False),
                                       flex_spacing=compiled.flex_spacing,
                                       reversed_field=self._reversed_words_field(self.index),
                                       fold_case=getattr(self, '_edition_fold_case', False),
                                       position_fold_case=getattr(self, '_edition_position_fold_case', False))
            if query is None:
                return []
            if restrict_sys_ids is not None:   # in the query at any size: see execute_search
                query = tantivy.Query.boolean_query([(tantivy.Occur.Must, query), (
                    tantivy.Occur.Must, self._restriction_query(restrict_sys_ids))])
            query = self._with_relations(query, _relations)   # an editions leaf: its texts' kinds
            # Pages first, up to the Responsa page limit; then the
            # whole-manuscript documents for lines across a page break, with a limit of
            # their own (a star query: only when few enough to read in time).
            crossings = (self._responsa_crossings(compiled, opts, text_position, [], 0, line=True)
                         if self._every_doc_has_scope() and not self._edition_leaf else None)
            if crossings is not None:
                hits, capped = _top_hits(self.searcher, self._and_query(query, 'scope:page'),
                                         Config.RESPONSA_PAGE_LIMIT)
                # 'one_page' (the website's Joins Lab): lines torn at one tear stand on one
                # page, so no match may run over a page break and the manuscripts stay unread
                # (2,316 of them for one two-line search: 16 of its 17 seconds).
                agg_q = (self._and_query(query, 'scope:system OR scope:part')
                         if crossings.route == 'aggregates' and not opts.get('one_page') else None)
            else:
                hits, capped = _top_hits(self.searcher, query, Config.RESPONSA_PAGE_LIMIT)
                agg_q = None
        except (MemoryError, ResponsaQueryRefused):
            raise
        except Exception as e:
            LOGGER.warning("Line-break search query failed: %s", e)
            _note_search_failure()
            return []

        total_hits = len(hits)
        _note_search_cutoff(capped=capped)
        LOGGER.debug(f"Line-break Tantivy returned {total_hits} hits")
        crossing_notes = []

        def _pages_then_aggregates():
            nonlocal total_hits
            yield from hits
            if agg_q is None:
                return
            try:
                if crossings.bounded:
                    found = self.searcher.search(agg_q, 1, count=True).count
                    if found > Config.RESPONSA_STAR_AGGREGATE_LIMIT:
                        crossing_notes.append(_tr(CROSSING_NOTE_TOO_MANY).format(
                            n=found, limit=Config.RESPONSA_STAR_AGGREGATE_LIMIT))
                        _note_search_cutoff(partial=True)
                        return
                more, more_capped = _top_hits(self.searcher, agg_q, Config.SEARCH_LIMIT)
                _note_search_cutoff(capped=more_capped)
            except MemoryError:
                raise
            except Exception as e:
                LOGGER.warning("Line-break crossing query failed; page results kept, marked N+: %s", e)
                _note_search_cutoff(capped=True)
                crossing_notes.append(_tr(CROSSING_NOTE_FAILED))
                return
            total_hits += len(more)
            yield from more

        restrict_uids = None
        restrict_sids = None if restrict_sys_ids is None else {str(s) for s in same_manuscript.both_records(restrict_sys_ids)}
        if restrict_sys_ids is not None:
            browse_map = self._load_browse_map()
            restrict_uids = set()
            for sid in same_manuscript.both_records(restrict_sys_ids):
                for page in browse_map.get(sid, []):
                    restrict_uids.add(page['uid'])

        results = []
        regex_filtered = 0
        was_interrupted = False
        early = (preview_callback if (preview_callback is not None and _leg is None and not exclude_words
                                      and crossings is not None and not compiled.all_star) else None)
        early_at, early_rows = time.perf_counter(), 0

        def _aggregate_row(doc, content, span, boundaries, scope):
            """The row for a match *span* of a whole-manuscript / part document: shown as
            the page it starts on, its pages' highlights in page coordinates."""
            hl_c, hl_f = self._highlight_pair(content, span)
            span_map = self._map_span_to_pages(span, boundaries)
            primary = span_map.get('primary') or {}
            display_header = primary.get('full_header', doc['full_header'][0])
            source_label = primary.get('source', doc['source'][0])
            meta = self.meta_mgr.get_display_data(display_header, source_label)
            page_highlights = []
            for ov in span_map.get('overlaps', []):
                if 'span' in ov and ov.get('uid'):
                    page_highlights.append({
                        'uid': ov.get('uid'),
                        'p_num': ov.get('p_num'),
                        'span': ov.get('span'),
                        'full_header': ov.get('full_header', ''),
                        'source': ov.get('source', '')
                    })
            return shown_row({
                'display': meta,
                'snippet': hl_c or "",
                'full_text': content,
                'uid': primary.get('uid') or doc['unique_id'][0],
                'raw_header': display_header,
                'raw_file_hl': hl_f or "",
                'highlight_pattern': pattern_str,
                'page_highlights': page_highlights,
                'cross_page': span_map.get('cross_page', False),
                'scope': scope,
                # The matched lines' pages, for the exclusion check.
                '_page_text': _matched_page_text(content, span, boundaries),
            })

        try:
            for i, (score, doc_addr) in enumerate(_pages_then_aggregates()):
                if progress_callback and i % 5 == 0:
                    progress_callback(i, total_hits)
                if early and len(results) > early_rows and time.perf_counter() - early_at >= _PREVIEW_AFTER_S:
                    early(self._deduplicate(results[:_LINE_PREVIEW_ROWS], first_wins=True))
                    early_at, early_rows = time.perf_counter(), len(results)
                try:
                    doc = self.searcher.doc(doc_addr)
                    if misbound_document(doc):
                        continue
                    scope = (self._get_field(doc, 'scope', ['page']) or ['page'])[0]

                    # Aggregates (sys:/part: uids) are tested by page below.
                    if restrict_uids is not None and scope == 'page':
                        if doc['unique_id'][0] not in restrict_uids:
                            continue

                    content = self._get_field(doc, 'content', [""])[0]

                    # One bracket rule: a bracket-free query matches the text
                    # with its brackets out, and the row is kept, marked in the original.
                    match_content = content if has_brackets else _strip_brackets(content)

                    if self._edition_leaf:
                        # Every matching line pair of the edition, one member per page.
                        members = self._edition_members(
                            doc, content, regex, ok, strip_br=not has_brackets, score=score,
                            pattern_for=lambda _t: pattern_str, page_text=True,
                            count=compiled.all_star, word_span=compiled.word_span)
                        if not members:
                            regex_filtered += 1
                        results.extend(members)
                        continue

                    if scope != 'page' and crossings is not None and crossings.bounded:
                        # A star query: every match of the
                        # manuscript that runs across a page break, each its own row --
                        # not only its first match, which a page row may already show
                        #. Its matches inside one page are
                        # the page documents' rows.
                        boundaries = self._parse_boundaries(doc)
                        kept = 0
                        m = regex.search(match_content)
                        while m is not None:
                            if ok(match_content, m):
                                s_w, e_w = compiled.word_span(m)
                                span = (_unstripped_span(content, s_w, e_w) if match_content is not content
                                        else (s_w, e_w))
                                span_map = self._map_span_to_pages(span, boundaries)
                                if span_map.get('cross_page') and (restrict_uids is None or any(
                                        _page_in_restriction(o, restrict_uids, restrict_sids)
                                        for o in span_map.get('overlaps') or [])):
                                    results.append(_aggregate_row(doc, content, span, boundaries, scope))
                                    kept += 1
                            m = regex.search(match_content, m.start() + 1)
                        if not kept:
                            regex_filtered += 1
                        continue

                    match_obj = regex.search(match_content)
                    if match_obj is not None:
                        match_obj = _first_accepted_match(
                            regex, match_content, match_obj, lambda m, _t=match_content: ok(_t, m))
                    if match_obj is None:
                        regex_filtered += 1
                        continue

                    boundaries = self._parse_boundaries(doc) if scope != 'page' else []
                    # The row marks the matched words (the match itself is whole lines),
                    # where they stand in the original text.

                    def to_original(m, _t=content, _stripped=match_content is not content):
                        s, e = compiled.word_span(m)
                        return _Span(*_unstripped_span(_t, s, e)) if _stripped else _Span(s, e)
                    if restrict_uids is not None and scope != 'page':
                        match_obj = self._first_match_in_pages(
                            regex, match_content, match_obj, boundaries, restrict_uids,
                            sys_ids=restrict_sids, to_original=to_original,
                            accept_raw=lambda m, _t=match_content: ok(_t, m))
                        if match_obj is None:
                            regex_filtered += 1
                            continue
                    else:
                        match_obj = to_original(match_obj)
                    span = match_obj.span()

                    if boundaries:
                        results.append(_aggregate_row(doc, content, span, boundaries, scope))
                    else:
                        hl_c, hl_f = self._highlight_pair(content, span)
                        if hl_c:
                            meta = self.meta_mgr.get_display_data(doc['full_header'][0], doc['source'][0])
                            results.append(shown_row({
                                'display': meta, 'snippet': hl_c, 'full_text': content,
                                'uid': doc['unique_id'][0], 'raw_header': doc['full_header'][0],
                                'raw_file_hl': hl_f, 'highlight_pattern': pattern_str,
                                'scope': scope
                            }))

                except SearchBudgetExceeded:
                    raise
                except MemoryError:
                    raise
                except Exception as e:
                    LOGGER.warning("Line-break search: failed to process hit %s: %s", i, e)
                    _note_search_failure()
        except InterruptedError:
            was_interrupted = True
            _note_search_cutoff(interrupted=True)

        LOGGER.debug(f"Line-break search: {len(results)} results, filtered: {regex_filtered}, interrupted: {was_interrupted}")
        # First wins: pages are read first.
        deduped = self._deduplicate(results, first_wins=crossings is not None, pages_win=crossings is None)

        deduped = _without_excluded(deduped, exclude_words)
        if compiled.all_star and _leg is None:
            deduped = self._order_all_star(deduped, regex, not has_brackets)

        # The guard's downgrade, reported as on the main path, with what was
        # not searched across pages.
        warning = '; '.join(([compiled.warning] if compiled.warning else []) + crossing_notes) or None
        if _leg is not None:
            _leg.update(local=[], regex=regex, strip=not has_brackets, all_star=bool(compiled.all_star),
                        warning=warning, responsa=True, expanded=compiled.expanded_count,
                        pattern_count=compiled.pattern_count)
            if warning:
                _set_last_responsa_downgrade(warning)
                _set_last_responsa_downgrade_meta({
                    'variants': bool(compiled.options['variants_on']),
                    'ja': bool(compiled.options['ja_on']),
                    'flex_spacing': bool(opts.get('flex_spacing', False)),
                    'bidirectional': bool(opts.get('bidirectional', False)),
                })
            return deduped
        if warning:
            _set_last_responsa_downgrade(warning)
            _set_last_responsa_downgrade_meta({
                'variants': bool(compiled.options['variants_on']),
                'ja': bool(compiled.options['ja_on']),
                'flex_spacing': bool(opts.get('flex_spacing', False)),
                'bidirectional': bool(opts.get('bidirectional', False)),
            })
            if deduped:
                deduped[0]['responsa_warning'] = warning
        if deduped:
            deduped[0]['responsa_expanded_count'] = compiled.expanded_count
            deduped[0]['responsa_pattern_count'] = compiled.pattern_count
        return deduped


    def search_torn_lines(self, places, variants=False, exclude_sys_id=None, max_rows=100,
                          progress_callback=None, preview_callback=None, also=None,
                          prefixes=False, suffixes=False, gap=0, restrict_sys_ids=None):
        """The pages that could be the other piece of a torn leaf, the best fit first
        (shared/torn_lines.py): *places* are the words that stood at the tear, place by place;
        *also*: manuscripts read whatever their rank (the fragments that look alike); *prefixes*, *suffixes*:
        a word counts with them too; *gap*: how many other words may stand between two of a place;
        *restrict_sys_ids*: the manuscripts that alone are searched."""
        from shared.torn_lines import search
        return search(self, places, variants=variants, exclude_sys_id=exclude_sys_id, max_rows=max_rows,
                      progress_callback=progress_callback, preview_callback=preview_callback, also=also,
                      prefixes=prefixes, suffixes=suffixes, gap=gap, restrict_sys_ids=restrict_sys_ids)

    def metadata_search_ids(self, query_str, mode, restrict_sys_ids=None, near_spellings=False):
        """The manuscripts a Title/Shelfmark search is for: the sys_ids
        ``_execute_metadata_search`` builds its rows from, before it reads any text.

        The web app resolves them in the server process, whose catalogue is loaded
        and indexed, and hands them to ``execute_search`` as *metadata_sys_ids*: a
        lookup then skips the research worker (web/research_jobs.py), and a broad
        search's worker skips the catalogue.

        *near_spellings* (Title only): each word of the query is
        found as typed or as one of its near spellings, in any order
        (metadata_manager._title_matcher). Shelfmark mode has none.
        """
        query_str = strip_format_chars(query_str or '')
        # A title keeps its quote marks: the catalogue decides what they mean
        # (metadata_manager._title_matcher), and folding them out here lost them.
        if mode == 'Shelfmark':
            query_str = strip_search_diacritics(query_str)

        field_map = {'Title': 'title', 'Shelfmark': 'shelfmark'}
        target_field = field_map.get(mode)

        # Wildcard or empty query with restrict set: return all restricted IDs
        stripped = query_str.strip()
        if (stripped == '*' or stripped == '') and restrict_sys_ids:
            return sorted(restrict_sys_ids)
        if near_spellings and mode == 'Title':
            sys_ids = self.meta_mgr.search_by_meta(query_str, target_field, near_spellings=True)
        else:
            sys_ids = self.meta_mgr.search_by_meta(query_str, target_field)
        if restrict_sys_ids is not None:
            sys_ids = [s for s in sys_ids if s in restrict_sys_ids]
        return sys_ids

    def words_occur(self, query_str):
        """Whether every word of *query_str* occurs as a whole word in one document
        of the open main index: one count query against the term index, limit 1,
        no text read and no verifier run (milliseconds; never a research worker).

        The search page asks this before it offers the Hebrew a Latin-script query
        spells on the Hebrew keyboard layout (shared/keyboard_layout.py): a
        suggestion the corpus cannot answer is noise. Whole words, as the page's
        Exact retrieves them, on the diacritic-folded field too where the index has
        it. False without an index or for an empty query; never raises.
        """
        if self.searcher is None or self.index is None:
            return False
        words = [w.replace('"', '') for w in strip_search_diacritics(strip_format_chars(query_str or '')).split()]
        words = [w for w in words if w]
        if not words:
            return False
        try:
            clauses = []
            for word in words:
                forms = [f'content:"{word}"']
                if getattr(self, '_has_content_search', False):
                    forms.append(f'content_search:"{word}"')
                clauses.append('(' + ' OR '.join(forms) + ')')
            query = self.index.parse_query(_escape_phrase_backslashes(' AND '.join(clauses)), ['content'])
            return self.searcher.search(query, 1, count=True).count > 0
        except MemoryError:
            raise
        except Exception as e:
            LOGGER.debug("words_occur(%r) failed: %s", query_str, e)
            return False

    def _execute_metadata_search(self, query_str, mode, progress_callback=None, restrict_sys_ids=None,
                                 sys_ids=None, near_spellings=False):
        """Search by title or shelfmark via csv_bank. Returns results even for metadata-only records.

        *sys_ids*: the manuscripts, when the caller resolved them already
        (``metadata_search_ids``); otherwise resolved here, with *near_spellings*.
        """
        if sys_ids is None:
            sys_ids = self.metadata_search_ids(query_str, mode, restrict_sys_ids,
                                               near_spellings=near_spellings)
        results = []
        total_ids = len(sys_ids)

        # Wrapped so a cancel returns what was gathered instead of nothing.
        # This was the ONLY search loop without it: the raise escaped all the way
        # to SearchThread's `except InterruptedError` -> results_signal.emit([]),
        # so a stopped Title/Shelfmark search threw away every row it had, while
        # every other mode returned partial results.
        try:
            for i, sid in enumerate(sys_ids):
                if progress_callback and i % 5 == 0:
                    progress_callback(i, total_ids)

                # Try to get transcription text from Tantivy
                text, head, src, uid = '', '', '', ''
                if self.searcher:
                    text, head, src, uid = self._get_best_text_for_id(sid)

                metadata_only = not text

                if metadata_only:
                    # Build display from csv_bank metadata (no Tantivy needed)
                    meta_info = self.meta_mgr.get_meta_for_id(sid)
                    if isinstance(meta_info, tuple):
                        # get_meta_for_id returns (shelfmark, title) tuple
                        shelfmark, title = meta_info
                        meta_info = {'shelfmark': shelfmark, 'title': title}
                    display = {
                        'shelfmark': meta_info.get('shelfmark', f'ID: {sid}'),
                        'title': meta_info.get('title', ''),
                        'img': '',
                        'source': '',
                        'id': sid,
                        'library_code': meta_info.get('library_code', '') if isinstance(meta_info, dict) else '',
                    }
                    # For tuple returns, get library_code from csv_bank directly
                    if isinstance(meta_info, dict) and not display['library_code']:
                        display['library_code'] = self.meta_mgr.get_library_for_id(sid)
                    elif not display['library_code']:
                        display['library_code'] = self.meta_mgr.get_library_for_id(sid)
                    results.append({
                        'display': display,
                        'snippet': '',
                        'full_text': '',
                        'uid': '',
                        'raw_header': '',
                        'raw_file_hl': '',
                        'highlight_pattern': None,
                        'metadata_only': True,
                    })
                else:
                    meta = self.meta_mgr.get_display_data(head, src or "V0.8")
                    snippet = text[:300] + "..." if len(text) > 300 else text
                    results.append({
                        'display': meta,
                        'snippet': snippet,
                        'full_text': text,
                        'uid': uid,
                        'raw_header': head,
                        'raw_file_hl': text,
                        'highlight_pattern': None,
                        'metadata_only': False,
                    })

        except InterruptedError:
            # Cancelled mid-scan: fall through to the sort and return partials -- and
            # say so, or a refinement step built on them counts as complete.
            _note_search_cutoff(interrupted=True)

        results.sort(key=lambda r: natural_sort_key(r.get('display', {}).get('shelfmark', '')))
        return results

    def _execute_catalog_search(self, query_str, catalog_options=None, restrict_sys_ids=None,
                                progress_callback=None, ids_only=False):
        """A catalogue text search's rows (shared/catalog_text_rows.py), in the catalogue's rank
        order. The first row carries ``catalogue_search``: the near spellings searched and the
        exact count. Rows past ``CATALOG_MAX_ROWS`` are cut, and said to be (the cut-off signal),
        except for *ids_only* (a search-within completing), which gets every match as a light id
        row, with no card or snippet."""
        from shared.catalog_text_rows import CATALOG_MAX_ROWS, catalog_search_rows
        self._clear_search_state()
        rows, info = catalog_search_rows(query_str, catalog_options, self.meta_mgr, restrict_sys_ids,
                                         progress_callback=progress_callback,
                                         max_rows=CATALOG_MAX_ROWS, ids_only=ids_only)
        if info['capped']:
            _note_search_cutoff(capped=True)
        if rows:
            rows[0]['catalogue_search'] = {'near_forms': info['near_forms'], 'total': info['total']}
        return rows

    @bounded_search
    def execute_search(self, query_str, mode, gap, progress_callback=None, exclude_words=None,
                       responsa_options=None, restrict_sys_ids: set = None, text_position: str = None,
                       corpus_scope: str = "all", phase_callback=None, preview_callback=None, ids_only=False,
                       metadata_sys_ids=None, sources=None, catalog_options=None, max_rows=None):
        """Search the Genizah (and/or LOCAL) index; return the verified result rows.

        *max_rows* (the API's ``limit``): only the first *max_rows* rows are built and
        returned; every other match is checked and counted as it would be in the whole
        list, and the first row carries the count as ``result_total``
        (``_execute_search_leg``; with editions, ``_first_grouped_rows``: the editions leg
        first, then the main leg). None: every row, as before.

        Mode ``'Catalog'`` searches the catalogue text instead (plan
        CATALOGUE_TEXT_SEARCH_PLAN §4.3; ``_execute_catalog_search``): *catalog_options*
        carries its switches (``include_translations``, ``near_spellings``), and the
        transcription options (gap, NOT-words, position, sources) do not apply. In
        Title mode, *catalog_options*' ``near_spellings`` searches the titles with near
        spellings (``metadata_search_ids``); its other switch does not apply.

        *sources*: which texts are read -- ``'automatic'`` (or
        None: today's search, row for row), ``'all'`` (the automatic transcriptions, the
        scholarly editions and, where the editions index holds them, their translations),
        ``'editions'`` (editions only), ``'editions_translations'`` (the
        editions and their translations) or ``'translations'`` (the translations only; the
        editions index's own documents, kept or left out where the hits are read:
        ``_relation_filter``; translations plan). With editions, this is the
        one coordinator (§3.3 item 4): it clears the request's state once, runs the legs
        the choice asks for -- the main index, then the editions index (attach_editions) --
        and returns ONE RESULT PER PAGE (shared/editions_search.py::group_results): the
        automatic hit and every edition hit on a page are one row whose ``uid`` is the page,
        with ``members`` (each with its ``edition`` record), ordered with My Library's rows
        by reciprocal rank fusion. The editions leg runs only for the text modes in the
        Genizah / all scope; whenever it does not run (no editions index, Title/Shelfmark,
        My Library only), the search is today's. *preview_callback* with ``'all'``: the first
        grouped rows, as far as they are certain while the main leg runs
        (shared/editions_preview.py) -- the editions leg then runs first. With ``'editions'``
        there are no previews.
        """
        # Invisible characters pasted with the query (direction marks, zero-width spaces,
        # the BOM, soft hyphens) never match the text: every caller's query is cleaned here,
        # once (shared/query_clean.py) -- a Regex pattern never, it is the reader's own.
        if mode != 'Regex':
            query_str = strip_format_chars(query_str)
            if corpus_scope != 'local':     # a file of the reader's may have the sign itself
                query_str = spell_alef_lamed(query_str)
        exclude_words = clean_words(exclude_words)
        if mode == 'Catalog':
            if corpus_scope == 'local':
                return []   # My Library has no catalogue records
            return self._execute_catalog_search(query_str, catalog_options, restrict_sys_ids,
                                                progress_callback, ids_only=ids_only)
        from shared.editions_indexer import RELATION_TRANSLATION
        from shared.editions_search import (SOURCES_ALL, SOURCES_AUTOMATIC, TRANSLATION_SOURCES,
                                            normalize_sources, reads_main, relations_for)
        sources = normalize_sources(sources)
        _EDITIONS_UNAVAILABLE.value = False
        args = dict(progress_callback=progress_callback, exclude_words=exclude_words,
                    responsa_options=responsa_options, restrict_sys_ids=restrict_sys_ids,
                    text_position=text_position, corpus_scope=corpus_scope, phase_callback=phase_callback,
                    ids_only=ids_only)
        editions = None
        if sources != SOURCES_AUTOMATIC and mode not in ('Title', 'Shelfmark') and corpus_scope != 'local':
            editions = self._editions_for_request()
        # The editions index's texts the choice reads (translations plan): the translations
        # only where that index holds them; asked for where it does not, said as the editions
        # are, never passed off as their having no match.
        # "All" reads them where they are, and says nothing where they are not (an index from
        # before the translations): only the choices made for them say so.
        relations = relations_for(sources)
        translations_missing = False
        if editions is not None and RELATION_TRANSLATION in relations and not editions.translations_ready():
            relations = tuple(r for r in relations if r != RELATION_TRANSLATION)
            translations_missing = sources in TRANSLATION_SOURCES
            if not relations:
                editions = None
        if editions is None:
            # Asked for the editions where they are read (a text mode, the Genizah corpus) and
            # none is open: said, not passed off as their having no match.
            unavailable = (sources != SOURCES_AUTOMATIC and mode not in ('Title', 'Shelfmark')
                           and corpus_scope != 'local')
            if reads_main(sources) or mode in ('Title', 'Shelfmark') or corpus_scope == 'local':
                near = mode == 'Title' and bool((catalog_options or {}).get('near_spellings'))
                rows = self._main_leg(query_str, mode, gap, preview_callback=preview_callback,
                                      metadata_sys_ids=metadata_sys_ids, near_spellings=near,
                                      max_rows=max_rows, **args)
                _EDITIONS_UNAVAILABLE.value = unavailable
                return rows
            # Editions only, and no editions index open: nothing is searched.
            self._clear_search_state()
            _validate_word_gap(mode, gap, responsa_options)
            LOGGER.info("Editions-only search with no editions index: no rows")
            _EDITIONS_UNAVAILABLE.value = True
            return []
        self._clear_search_state()
        _validate_word_gap(mode, gap, responsa_options)
        _EDITIONS_UNAVAILABLE.value = translations_missing
        main_leg, editions_leg = {}, {}
        main_rows, edition_rows = [], []
        # Its own corpus: the editions index only (My Library is fused once, here), and in it
        # the texts the choice reads.
        edition_args = dict(args, corpus_scope='genizah', phase_callback=None, _relations=relations)
        if max_rows is not None and max_rows >= 1 and not ids_only:
            return self._first_grouped_rows(query_str, mode, gap, editions, sources == SOURCES_ALL,
                                            max_rows, args, edition_args)
        if (sources == SOURCES_ALL and preview_callback is not None and corpus_scope == 'genizah'
                and not exclude_words and not ids_only):
            return self._previewed_grouped_rows(query_str, mode, gap, editions, preview_callback, args, edition_args)
        if sources == SOURCES_ALL:
            main_rows = self._main_leg(query_str, mode, gap, _leg=main_leg, **args)
        if not _search_interrupted():
            if phase_callback is not None:
                phase_callback(PHASE_EDITIONS_SEARCH)
            edition_rows = editions._execute_search_leg(query_str, mode, gap, _leg=editions_leg, **edition_args)
        return self._grouped_rows(main_rows, edition_rows, main_leg, editions_leg, ids_only)

    def _previewed_grouped_rows(self, query_str, mode, gap, editions, preview_callback, args, edition_args):
        """A search with editions whose first grouped rows are shown while it runs (the desktop):
        the editions leg first (it is small), then the main leg, which hands over the start of
        the grouped list as it becomes certain (shared/editions_preview.py). The list is the one
        the legs give in the other order."""
        from shared.editions_preview import PreviewFeed, check_preview
        main_leg, editions_leg = {}, {}
        if args.get('phase_callback') is not None:
            args['phase_callback'](PHASE_EDITIONS_SEARCH)
        edition_rows = editions._execute_search_leg(query_str, mode, gap, _leg=editions_leg, **edition_args)
        main_rows, shown = [], []

        def preview(rows):
            shown[:] = [r['uid'] for r in rows]
            preview_callback(rows)
        if not _search_interrupted():
            main_rows = self._main_leg(query_str, mode, gap, _leg=main_leg,
                                       _feed=PreviewFeed(preview, edition_rows), **args)
        rows = self._grouped_rows(main_rows, edition_rows, main_leg, editions_leg, False)
        if not _search_interrupted():
            check_preview(shown, rows)
        return rows

    def _first_grouped_rows(self, query_str, mode, gap, editions, with_main, max_rows, args, edition_args):
        """A search with editions that shows its first *max_rows* results (execute_search's
        max_rows, the API's limit): those results built, every other one counted, the count on
        the first row (``result_total``), as on a one-index search.

        The editions leg (small: 7,551 rows for #שלום against the main leg's 51,208) runs first,
        whole. The main leg then builds full rows until *max_rows* of its own are settled, and
        id rows after them, except for the pages the grouping can put among the first results
        whatever their rank here (``editions_search.counterparts``): a page the editions found
        (its result holds an edition, and may be joined with another holding the same one), and
        every page of a manuscript where an edition's page was not identified (``fold_same_text``
        joins those by manuscript). Every other main row past the settled ones is a result of
        its own, ranked by the main leg alone below *max_rows* results that rank above it, so
        it never reaches the first *max_rows*. All the rows are grouped and folded -- the id
        rows carry what grouping and folding read of them (page, manuscript, source) -- then
        cut. A built row missing from the first results (which would be a flaw in that
        reasoning) is never shown: the main leg is run again whole. An all-star query's results
        are ordered by their matches once all are found: every row is built, none cut."""
        from shared.editions_search import counterparts
        phase_callback = args.get('phase_callback')
        main_leg, editions_leg = {}, {}
        if phase_callback is not None:
            phase_callback(PHASE_EDITIONS_SEARCH)
        edition_rows = editions._execute_search_leg(query_str, mode, gap, _leg=editions_leg, **edition_args)
        main_rows = []
        if with_main and not _search_interrupted():
            pages, sys_ids = counterparts(edition_rows)
            main_rows = self._execute_search_leg(query_str, mode, gap, _leg=main_leg, _full_rows=max_rows,
                                                 _full_pages=pages, _full_sys_ids=sys_ids, **args)
        rows = self._grouped_rows(main_rows, edition_rows, main_leg, editions_leg, False)
        if main_leg.get('all_star') or editions_leg.get('all_star'):
            return rows
        if any('snippet' not in m for r in rows[:max_rows] for m in (r.get('members') or [r])):
            LOGGER.error("A counted row reached the first %d results of a search with editions; "
                         "building the main leg whole", max_rows)
            main_leg = {}
            main_rows = self._execute_search_leg(query_str, mode, gap, _leg=main_leg, **args)
            rows = self._grouped_rows(main_rows, edition_rows, main_leg, editions_leg, False)
        found = len(rows)
        rows = rows[:max_rows]
        if rows:
            rows[0]['result_total'] = found
        return rows

    @staticmethod
    def _clear_search_state():
        """A new request: no downgrade, cascade or cut-off signal from an earlier one."""
        _consume_last_responsa_downgrade()
        _consume_last_responsa_downgrade_meta()
        consume_last_search_cutoff()

    def _grouped_rows(self, main_rows, edition_rows, main_leg, editions_leg, ids_only):
        """The legs' rows as one result per page (_group_legs), the warning also recorded for
        the request, as on a one-index search."""
        rows, warning = _group_legs(main_rows, edition_rows, main_leg, editions_leg, ids_only)
        if warning:
            _set_last_responsa_downgrade(warning)
        if getattr(self, '_readings', None) is not None:
            cut = peek_search_cutoff()
            if any(cut.get(k) for k in ('capped', 'limited', 'failed', 'interrupted')):
                from shared.new_readings import not_known_new
                not_known_new(rows)     # a text not searched to the end may have it (as the website)
        return rows

    @bounded_search
    def execute_search_leg(self, query_str, mode, gap, leg, progress_callback=None, exclude_words=None,
                           responsa_options=None, restrict_sys_ids: set = None, text_position: str = None,
                           corpus_scope: str = "all", phase_callback=None, ids_only=False,
                           preview_callback=None, edition_rows=None, relations=None):
        """One leg of a search with editions, for a research worker of its own beside the other
        leg's (the website's parallel worker). *leg*: ``'main'``
        (the main index and My Library, as ``execute_search(sources='all')`` runs it first) or
        ``'editions'`` (the editions index, attach_editions).

        Returns ``{'rows', 'leg'}``: the rows as the coordinator's leg returns them (excluded,
        not in all-star order, no warning on the first row), an all-star query's rows each with
        its ``_matches`` counted here, where the text is, and the leg's facts without its compiled
        pattern. ``merge_search_legs`` joins the two as ``execute_search(sources='all')`` would
        have; the legs are the coordinator's own (_execute_search_leg), so the two routes return
        the same rows. An editions leg with no editions index open raises ValueError.

        *preview_callback* / *edition_rows* (the main leg): the first grouped rows are handed over
        while it runs (shared/editions_preview.py), once *edition_rows* -- a callable, the other
        worker's -- gives the editions leg's rows.

        *relations* (the editions leg): the editions index's texts it reads
        (``editions_search.relations_for``: the website's parallel route sends "All"'s, the
        editions and the translations); None: the editions only. The translations are left
        out where the index holds none, and a leg left with nothing is refused."""
        if leg not in ('main', 'editions'):
            raise ValueError(f"Unknown search leg: {leg!r}")
        if mode != 'Regex':   # shared/query_clean.py; a Regex pattern is the reader's own
            query_str = spell_alef_lamed(strip_format_chars(query_str))
        exclude_words = clean_words(exclude_words)
        if mode in ('Title', 'Shelfmark') or corpus_scope == 'local':
            raise ValueError("A search with editions reads the text modes in the Genizah corpus only.")
        args = dict(progress_callback=progress_callback, exclude_words=exclude_words,
                    responsa_options=responsa_options, restrict_sys_ids=restrict_sys_ids,
                    text_position=text_position, corpus_scope=corpus_scope, phase_callback=phase_callback,
                    ids_only=ids_only)
        engine = self
        if leg == 'editions':
            # A worker of its own opens the editions index alone (no main index to load).
            engine = self if self._edition_leaf else self._editions_for_request()
            if engine is None:
                raise ValueError("The editions index is unavailable.")
            if 'translation' in (relations or ()) and not engine.translations_ready():
                # "All" on an index without them: the editions alone. Nothing left: refused.
                relations = tuple(r for r in relations if r != 'translation')
                if not relations:
                    raise ValueError("The editions index holds no translations.")
            args.update(corpus_scope='genizah', _relations=relations)
        elif self._edition_leaf:
            raise ValueError("The main leg reads the main index.")
        self._clear_search_state()
        _validate_word_gap(mode, gap, responsa_options)
        if leg == 'main' and preview_callback is not None and edition_rows is not None:
            from shared.editions_preview import PreviewFeed
            args['_feed'] = PreviewFeed(preview_callback, edition_rows)
        facts = {}
        rows = engine._execute_search_leg(query_str, mode, gap, _leg=facts, **args)
        regex = facts.pop('regex', None)
        if facts.get('all_star'):
            for row in list(rows) + list(facts.get('local') or []):
                row['_matches'] = _all_star_count(row, regex, facts.get('strip'))
        return {'rows': rows, 'leg': facts}

    @staticmethod
    def merge_search_legs(main, editions, ids_only=False):
        """The two legs of a search with editions (``execute_search_leg``, each run in a research
        worker of its own) as one result per page, what ``execute_search(sources='all')`` returns
        for the same legs. *main* / *editions*: a leg's ``{'rows', 'leg'}``, or None when it did
        not run or failed (the other leg's rows alone, still one result per page).

        Returns ``(rows, warning)``: the warning (the legs' Responsa notes joined) is also on the
        first row, as a one-index search puts it."""
        main = main or {'rows': [], 'leg': {}}
        editions = editions or {'rows': [], 'leg': {}}
        return _group_legs(main['rows'], editions['rows'], main['leg'], editions['leg'], ids_only)

    def _execute_search_leg(self, query_str, mode, gap, progress_callback=None, exclude_words=None, responsa_options=None, restrict_sys_ids: set = None, text_position: str = None, corpus_scope: str = "all", phase_callback=None, preview_callback=None, ids_only=False, metadata_sys_ids=None, near_spellings=False, _leg=None, max_rows=None, _full_rows=None, _full_pages=None, _full_sys_ids=None, _feed=None, _relations=None):
        """One index's search (execute_search's docstring, below); today's whole search
        when *_leg* is None. *_leg* (a dict): one leg of a search with editions -- the state
        is not cleared (the coordinator did), no previews, My Library's rows go to
        ``_leg['local']`` instead of being fused, the rows come back excluded but not in
        all-star order, and the warning and counts go to the dict instead of the first row.

        Search the Genizah (and/or LOCAL) index; return the verified result rows.

        *metadata_sys_ids* (Title/Shelfmark only): the manuscripts the search is
        for, resolved by the caller with ``metadata_search_ids`` (the web app, in the
        server process); the catalogue is then not searched again here.
        *near_spellings* (Title only): the titles are searched with near spellings
        (``metadata_search_ids``).

        *preview_callback(rows)*, when given, is called from this thread while the
        search is still running: with the rows found so far, at most every
        _PREVIEW_AFTER_S while new rows keep coming, and a last time with the
        first _PREVIEW_ROWS rows when they are found. Each call extends the one
        before and is the start of the final list, since rows keep their
        first-seen order. Only offered where no later step can drop or
        move those rows: Genizah scope (no LOCAL rank fusion), no exclude_words
        (a Responsa query's -words are some), no all-star order (Responsa).
        The rows are the first-seen V0.8 row per uid in hit order,
        which is the order _deduplicate keeps (V0.7 rows only go at the end),
        and it keeps these same first rows as well (first_wins: every search but
        Responsa on an index whose documents do not all carry a scope).

        *max_rows* (the API's ``limit``): the caller shows the first
        *max_rows* rows only. Full rows are built until the first *max_rows* of the
        final list are settled -- that many pages with a V0.8 row not excluded, in
        the order above, which no later row can move -- and every later candidate is
        checked as *ids_only* checks it (the same match, no snippet or metadata), only
        to be counted. The rows returned are the first *max_rows*, the first carrying
        ``result_total``: the length the whole list would have. A candidate for a page
        that already has its V0.8 row is not checked at all: first_wins drops it; a
        V0.7 page waits until every page hit is read, so that most are not. Where
        the order is not settled as rows are found (all-star, the last-row rule,
        ids_only, a leg of a search with editions), and in the searches with paths of
        their own (Title, Shelfmark, line-break ``|``, My Library alone), *max_rows*
        is ignored: every row is built and returned, with no ``result_total``.

        *_full_rows* (a leg of a search with editions, ``_leg`` set): *max_rows*' rule for one
        leg -- full rows until that many are settled, then id rows -- with every row returned,
        to be grouped and counted by the coordinator (execute_search). *_full_pages* /
        *_full_sys_ids*: pages, and manuscripts, whose rows are always built: those the
        grouping can lead with whatever their rank here (``_editions_counterparts``).

        *_feed* (the main leg of a search with editions): a ``PreviewFeed``
        (shared/editions_preview.py), given this leg's rows as they are found; the pages it asks
        for are checked out of turn, their rows kept for where they belong. Used where
        *preview_callback* would be without editions.

        *ids_only*: the COMPLETE set of matches, as light rows
        ({'uid', 'display': {'id', 'source'}, 'scope'}) -- every candidate read, no
        limit, and no snippets, metadata, highlight patterns or previews. What counts as
        a match is a normal search's, page by page (the same verifiers, the same drop of
        a page whose match the original text does not hold, NOT-words decided by the
        same winning copy of a page). The desktop runs it to complete a cut-off step
        before search-within or the all-terms filter rely on it.
        """
        search_started = time.perf_counter()
        if _leg is None:
            # R2-#1: discard any stale per-thread downgrade signal from a prior
            # invocation (e.g., a prior request that crashed before consuming).
            # Keeps the signal one-shot per execute_search call, so it cannot
            # leak across requests on the same worker thread.
            _consume_last_responsa_downgrade()
            # Drain the structured-meta channel
            # symmetrically so a direct-core caller cannot leave a stale meta
            # dict that a later web request would read as "the cascade fired."
            _consume_last_responsa_downgrade_meta()
            consume_last_search_cutoff()
        # --- Metadata Search Modes (csv_bank-backed, no Tantivy needed) ---
        if mode in ['Title', 'Shelfmark']:
            return self._execute_metadata_search(query_str, mode, progress_callback, restrict_sys_ids,
                                                 sys_ids=metadata_sys_ids, near_spellings=near_spellings)

        # The common entry for every corpus scope and mode: before the LOCAL
        # branch (its broad handler would swallow the ValueError) and the Fuzzy
        # matcher (which never reaches build_regex_pattern).
        _validate_word_gap(mode, gap, responsa_options)

        # corpus_scope gates which index is queried.
        # 'local' → query LOCAL side-index only (skip Genizah Tantivy).
        # 'genizah' → query Genizah only (LOCAL merge block below is skipped).
        # 'all' → current behavior: Genizah + LOCAL merged via RRF.
        if corpus_scope == "local":
            if getattr(self, "local_searcher", None) is None:
                return []
            # Strip diacritics here (the 'all' path strips at the
            # shared site below) so the LOCAL regex is built mark-tolerant
            # AND content_search retrieval folds צ'מאן -> צמאן. Mirrors the
            # main path; Regex mode is left untouched (user owns the pattern).
            if mode != 'Regex':
                query_str = strip_search_diacritics(query_str)
            # Responsa: the word compiler, as on the main index -- compiled out here,
            # before the handler below, so a refused star or a query over the guard's
            # limit is an error the user sees, not an empty list. Line-break (|) is
            # main-index only: the simplified path below runs instead.
            _local_compiled = None
            if responsa_options and responsa_options.get('responsa_mode'):
                _local_opts = dict(responsa_options, within_document=has_document_and(query_str))
                _local_lines = _parse_line_break_query(query_str)[0]
                if _local_lines is None:
                    _local_compiled = self._compile_responsa(query_str, _local_opts, gap)
                    if _local_compiled is None or not _local_compiled.plans:
                        return []
                else:
                    refuse_unsupported_stars([c for g in _local_lines for c in g.components])
            try:
                # ids_only (complete_chain completing a My Library step): every candidate;
                # Responsa: its page limit.
                _local_limit = (max(Config.SEARCH_LIMIT, self.local_searcher.num_docs + 1) if ids_only
                                else Config.RESPONSA_PAGE_LIMIT if _local_compiled is not None else None)
                if _local_compiled is not None:
                    rows = self._local_responsa_hits(
                        _local_compiled, query_str, mode, gap, text_position,
                        progress_callback=progress_callback, phase_callback=phase_callback,
                        limit=_local_limit)
                    # A -word excludes its letters from the page the row is (LOCAL rows
                    # are pages), as on the main index.
                    rows = _without_excluded(rows, list(exclude_words or []) + _local_compiled.negated_words)
                    if _local_compiled.all_star and not ids_only:
                        # As on the main path.
                        rows = self._order_all_star(rows, _local_compiled.compile_check(),
                                                    not _query_has_brackets(query_str))
                    if _local_compiled.warning:
                        _set_last_responsa_downgrade(_local_compiled.warning)
                        if rows:
                            rows[0]['responsa_warning'] = _local_compiled.warning
                    if rows:
                        rows[0]['responsa_expanded_count'] = _local_compiled.expanded_count
                        rows[0]['responsa_pattern_count'] = _local_compiled.pattern_count
                    return rows
                # Build regex here so LOCAL-only path also gets
                # filter-out + highlight_pattern, same as the RRF merge path.
                if mode == 'Regex':
                    _local_terms = [query_str]
                else:
                    _local_terms = query_str.split()
                _local_regex = (_fuzzy_matcher(_local_terms, gap, self.var_mgr) if mode == 'fuzzy'
                                else self.build_regex_pattern(_local_terms, mode, gap))
                # Excluded words, on the row's page (LOCAL rows are pages): the
                # LOCAL-only search used to return before the exclusion step.
                return _without_excluded(self._query_local_index(
                    query_str, mode, gap, regex=_local_regex or None,
                    progress_callback=progress_callback,
                    phase_callback=phase_callback,
                    tantivy_query=self._local_forms_query(query_str, mode),
                    limit=_local_limit,
                    accept=_local_match_accept(mode in _WHOLE_WORD_MODES, text_position, query_str),
                ), exclude_words)
            except SearchBudgetExceeded:
                raise
            except MemoryError:
                raise
            except Exception as _le:
                LOGGER.warning("LOCAL-only search failed: %r", _le)
                return []

        if not self.searcher: return []
        _line_constraints = {}  # Per-line position constraints (L3:word syntax)
        _has_wildcard_component = False  # Set True when any Responsa component has a wildcard
        _cross_page_terms = None  # (first, last) term when aggregates add only cross-page matches
        t_query_obj = None        # a Query object (Variants' term sets) used instead of t_query_str
        _cross_page_side_words = 0
        _page_only = False        # the query already excludes aggregate docs
        # The words are looked up in the position's own field (_POSITION_FIELDS); the page's first or
        # last lines have none: _accept keeps the matches that stand there.
        _in_position_field = text_position in _POSITION_FIELDS

        # Strip combining diacritical marks and geresh/gershayim from query
        # Skip for Regex mode -- user controls the pattern directly
        if mode != 'Regex':
            query_str = strip_search_diacritics(query_str)

        # --- Responsa Pipeline ---
        responsa_warning = None
        # The compiled Responsa query (shared/responsa_match.py): one check and one
        # whole-word rule for every index, its retrieval built per index -- the main
        # one below, the LOCAL one in the merge. None outside Responsa.
        _responsa = None
        if responsa_options and responsa_options.get('responsa_mode'):
            # a. Bypass prefix shortcuts
            responsa_options = dict(responsa_options, within_document=has_document_and(query_str))
            self.parse_query_syntax(query_str, responsa_mode=True)

            # b. Line-break syntax (| separators) has its own search, through the
            #    same compiler.
            line_groups, line_gaps = _parse_line_break_query(query_str)
            if line_groups is not None:
                return self._execute_line_break_search(
                    line_groups, line_gaps, query_str,
                    responsa_options=responsa_options,
                    progress_callback=progress_callback,
                    exclude_words=exclude_words,
                    restrict_sys_ids=restrict_sys_ids,
                    text_position=text_position,
                    _relations=_relations,
                    _leg=_leg,
                    preview_callback=preview_callback if corpus_scope == 'genizah' else None,
                )

            # c. Parse, refuse what is not searched yet, expand under the guard.
            _responsa = self._compile_responsa(query_str, responsa_options, gap)
            if _responsa is None:
                return []
            responsa_warning = _responsa.warning
            variants_on = _responsa.options['variants_on']
            ja_on = _responsa.options['ja_on']
            flex_spacing = responsa_options.get('flex_spacing', False)
            bidirectional = responsa_options.get('bidirectional', False)

            # d. Negated words are letters to exclude (on the matched page).
            if _responsa.negated_words:
                exclude_words = list(exclude_words or []) + _responsa.negated_words
            if not _responsa.plans:
                return []
            _has_wildcard_component = _responsa.has_star
            total_expanded = _responsa.expanded_count
            regex = _responsa.compile_check()
            # The query object is built per index once the field is known (below).
            t_query_str = '(Responsa: ' + ' | '.join(
                component_query_string(p.tantivy_dict(), flex_spacing)[:200] for p in _responsa.plans) + ')'

        else:
            # --- Existing path (unchanged) ---
            if mode == 'Regex': terms = [query_str]
            else: terms = query_str.split()

            # Per-line position search: parse L{n}:word constraints
            # e.g. "L1:שלום L3:עליכם" → Tantivy searches positional tokens,
            # regex matches the plain words, post-filter validates line positions
            _line_constraints = {}  # {line_num: word} for post-filter
            if text_position in ('line_start', 'line_end') and mode != 'Regex':
                _lc_pattern = re.compile(r'^L(\d+):(.+)$')
                has_line_prefixes = any(_lc_pattern.match(t) for t in terms)
                if has_line_prefixes:
                    tantivy_parts = []
                    regex_terms = []
                    _lower = self._position_folds_case(text_position)
                    for t in terms:
                        m = _lc_pattern.match(t)
                        if m:
                            line_num, word = int(m.group(1)), m.group(2)
                            _line_constraints[line_num] = word
                            # L{n}:word token; its word lower-cased where the field is
                            tantivy_parts.append(f'"L{line_num}:{word.lower()}"' if _lower else f'"{t}"')
                            regex_terms.append(word)         # plain word for regex
                        else:
                            tantivy_parts.append(f'"{t.lower()}"' if _lower else f'"{t}"')
                            regex_terms.append(t)
                    t_query_str = _escape_phrase_backslashes(" AND ".join(tantivy_parts))
                    regex = (_fuzzy_matcher(regex_terms, gap, self.var_mgr) if mode == 'fuzzy'
                             else self.build_regex_pattern(regex_terms, mode, gap))
                    if not regex: return []
                    # Skip the normal build path below
                    terms = None

            if terms is not None:
                # A line's first (last) word is all its position field holds, so of several
                # words only one can be there: with every word looked up in it, each had to
                # open (close) some line, and most pages were never read (`ברוך אתה` at a
                # line's start, 2026-12-24: 787 pages of 3,606). They are looked up as with no
                # position, and _accept keeps the matches that stand where they were asked for.
                if text_position in ('line_start', 'line_end', 'whole_line') and len(terms) > 1 and mode in _WHOLE_WORD_MODES:
                    _in_position_field = False
                # Compute each word's variants once (the query asks for 200, the regex
                # for 8,000: both are cuts of the one cached list). Fuzzy uses no
                # VariantManager forms here (near spellings instead).
                if mode not in ('Regex', 'fuzzy'):
                    self._get_or_compute_variants(terms, mode)
                # Variants match whole words too, so they get
                # Literal's paths: every verifier form retrieved as a whole token
                # (build_variant_query below), so the query string's first 200
                # spellings are not what retrieves them. Position searches keep the
                # old query (their fields hold head/tail tokens only).
                _by_forms = mode in _WHOLE_WORD_MODES and mode != 'literal' and not _in_position_field

                # Only fold-fallback for a plain content search.
                # In a position's field the query is reused against
                # content_head/tail/line_starts/ends, where a full-content
                # content_search clause would defeat the position filter.
                _cs_field = ('content_search'
                             if (not _in_position_field and getattr(self, '_has_content_search', False))
                             else None)
                t_query_str = None
                if mode == 'literal' and not _in_position_field:
                    t_query_str = self.build_phrase_candidate_query(terms, gap, content_search_field=_cs_field)
                    if t_query_str is not None:
                        # Aggregates then only contribute matches across a page break.
                        _cross_page_terms = (terms[0], terms[-1])
                        # Words a crossing match can hold on one side of the break.
                        _cross_page_side_words = (len(terms) - 1) * (gap + 1)
                if mode == 'Regex':
                    # Candidates that cannot lose a match: only what the pattern
                    # requires, read from the content field whatever the position
                    # (the position is checked on each candidate below).
                    t_query_obj = self._regex_candidate_query(
                        query_str, self.index, stripped=not _query_has_brackets(query_str))
                    t_query_str = '(Regex candidates)'
                elif t_query_str is None:
                    # A lower-cased position field (the editions index): its words lower-cased.
                    _query_terms = ([t.lower() for t in terms]
                                    if _in_position_field and self._position_folds_case(text_position) else terms)
                    t_query_str = self.build_tantivy_query(_query_terms, mode, content_search_field=_cs_field,
                                                           note_cutoff=not _by_forms)
                # Whole-word Variants: page docs for one word, aggregates only for
                # page-break crossings. Measured: שמעון הצדיק 19.8 s, אהרן הכהן
                # 150 s were regex over whole manuscripts.
                if _by_forms:
                    t_query_obj = self.build_variant_query(terms, mode, content_search_field=_cs_field)
                    if t_query_obj is not None and len(terms) > 1:
                        _cross_page_terms = (self._cross_page_term(terms[0], mode),
                                             self._cross_page_term(terms[-1], mode))
                        _cross_page_side_words = (len(terms) - 1) * (gap + 1)
                elif mode == 'fuzzy' and _in_position_field:
                    # The position fields hold whitespace tokens: the near spellings
                    # (and their bracket forms) as whole tokens there.
                    t_query_obj = self._fuzzy_position_query(
                        [t.lower() for t in terms] if self._position_folds_case(text_position) else terms,
                        text_position)
                # A single word cannot span a page break, so a whole-manuscript or
                # part doc only repeats a page hit -- or adds a match inside a
                # longer word, which is not a match.
                # Those docs averaged 62K chars and were most of the load time
                # (שלום: 15,490 of them, 9.7 s).
                # Nor is there anything to add for a page's first or last lines, in any mode: a
                # manuscript's own text has other ones, and runs from one page to the next.
                if self._every_doc_has_scope() and (in_edge_lines(text_position) or (
                        mode in _WHOLE_WORD_MODES and not text_position and len(terms) == 1)):
                    t_query_str = f'({t_query_str}) AND scope:page'
                    if t_query_obj is not None:
                        t_query_obj = self._and_query(t_query_obj, 'scope:page')
                    _page_only = True
                regex = (_fuzzy_matcher(terms, gap, self.var_mgr) if mode == 'fuzzy'
                         else self.build_regex_pattern(terms, mode, gap))
        if not regex: return []

        LOGGER.debug(f"Mode: {mode}, Query: {query_str[:200]}")
        LOGGER.debug(f"Tantivy query: {t_query_str[:500]}")
        LOGGER.debug(f"Regex pattern: {regex.pattern[:500]}")

        # Save pattern string for passing to results. A Responsa row carries the
        # highlight pattern: the check's words with fixed-width edges.
        pattern_str = _responsa.highlight_pattern if _responsa is not None else regex.pattern
        # Fuzzy's regex differs per text (_FuzzyMatcher): each row gets its own.
        def _row_pattern(text):
            return regex.pattern_for(text) if isinstance(regex, _FuzzyMatcher) else pattern_str

        # An id row's manuscript, without the display lookup (ids_only, and the rows
        # max_rows only counts).
        _parse_header = (getattr(type(self.meta_mgr), 'parse_header_smart', None)
                         if ids_only or max_rows is not None or _full_rows is not None else None)
        _excluded = _exclusion_test(exclude_words)
        if self._edition_leaf:
            from shared.editions_search import edition_position_ok as _position_check
        else:
            _position_check = Indexer._validate_position_match

        def _id_row_of_span(doc, content, span, boundaries, scope):
            """ids_only's row for a match: the identity a full row would carry -- the
            page the match falls in (an aggregate's primary page), its manuscript as
            get_display_data gives it -- and whether a NOT-word is in the text the full
            row's exclusion check reads (the page the match is on)."""
            header, source, uid = doc['full_header'][0], doc['source'][0], doc['unique_id'][0]
            if boundaries:
                primary = self._map_span_to_pages(span, boundaries).get('primary') or {}
                header = primary.get('full_header', header)
                source = primary.get('source', source)
                uid = primary.get('uid') or uid
            sys_id = (_parse_header(self.meta_mgr, header)[0] if _parse_header is not None
                      else self.meta_mgr.get_display_data(header, source).get('id'))
            row = {'uid': uid, 'display': {'id': sys_id, 'source': source}, 'scope': scope}
            if _excluded is not None:
                page = _matched_page_text(content, span, boundaries) if boundaries else content
                row['_excluded'] = _excluded(page)
            return row

        # Search within manuscripts: the restriction is part of every query, at any
        # size (_restriction_query). Oxford parts always pass here and are tested
        # per page below.
        restriction_q = (self._restriction_query(restrict_sys_ids)
                         if restrict_sys_ids is not None else None)

        def _restricted(q):
            q = q if restriction_q is None else tantivy.Query.boolean_query(
                [(tantivy.Occur.Must, q), (tantivy.Occur.Must, restriction_q)])
            # An editions leaf: the kinds of text asked for (translations plan; _relation_filter).
            return self._with_relations(q, _relations)

        # Choose search field based on text_position filter
        search_field = _POSITION_FIELDS.get(text_position, 'content') if _in_position_field else 'content'

        # Wildcard components with positional fields: fall back to content field.
        # Positional fields only contain exact tokens (first/last words or head/tail),
        # so suffix/prefix wildcards won't match extended forms. The regex +
        # _validate_position_match post-filter handles exact position validation.
        if search_field != 'content' and _has_wildcard_component:
            search_field = 'content'

        # Candidates read per query: the display's cut-off, or every doc (ids_only) --
        # one more than there are, so a query every doc matches is not reported cut off.
        _limit = max(Config.SEARCH_LIMIT, self.searcher.num_docs + 1) if ids_only else Config.SEARCH_LIMIT
        # Responsa's page candidates: a true * scores every match alike, so
        # a cut at 50,000 kept an arbitrary part. Its whole-manuscript documents and
        # seams read up to _limit of their own.
        _page_limit = _limit if (ids_only or _responsa is None) else Config.RESPONSA_PAGE_LIMIT
        # Where a Responsa search reads its matches across pages, after its pages
        # (_responsa_crossings), and Exact's, Variants' or Fuzzy's when they come from
        # the seams; otherwise None, as on an index whose documents do not
        # all carry a scope (the one mixed query, as before).
        _crossings = None
        _evf_seam_q = None      # Exact / Variants / Fuzzy: their lookup on the seam index
        crossing_notes = []     # what was not searched across pages, and why (said with "N+")

        tantivy_started = time.perf_counter()
        try:
            if _responsa is not None:
                # This index's lookup: scored terms on the search field, ORed on the
                # content field with the bracket-tolerant pattern of every form, and the
                # star words' patterns.
                t_query_obj = _responsa.retrieval(
                    self.index, field=search_field,
                    has_content_search=getattr(self, '_has_content_search', False),
                    flex_spacing=responsa_options.get('flex_spacing', False),
                    bidirectional=bool(responsa_options.get('bidirectional')),
                    within_document=bool(responsa_options.get('within_document')),
                    reversed_field=self._reversed_words_field(self.index),
                    fold_case=getattr(self, '_edition_fold_case', False),
                    position_fold_case=getattr(self, '_edition_position_fold_case', False))
                if t_query_obj is None:
                    return []
                if self._every_doc_has_scope() and not self._edition_leaf:
                    # An editions document holds its whole text: no crossings to read.
                    _crossings = self._responsa_crossings(
                        _responsa, responsa_options, text_position, extract_per_pair_gaps(query_str), gap)
                    if _crossings.note:          # some crossings cannot be read: "N+"
                        crossing_notes.append(_crossings.note)
                        _note_search_cutoff(partial=True)
            agg_q = None
            if _crossings is not None:
                # Responsa reads pages first, as Exact does: every match inside
                # one page, then -- only now, with a limit of their own -- the documents
                # that hold its matches across pages. One word cannot cross a page break,
                # so for it the pages are the whole answer (ספר read every manuscript).
                hits, capped = _top_hits(self.searcher, _restricted(self._and_query(t_query_obj, 'scope:page')),
                                         _page_limit)
                _note_search_cutoff(capped=capped)
                if _crossings.route == 'aggregates':
                    agg_q = _restricted(self._and_query(t_query_obj, 'scope:system OR scope:part'))
            # Page docs first, then whole-manuscript / part docs, within the same
            # total limit. In score order the long aggregate docs often came first
            # and took seconds before the first row (they rarely add one); now the
            # rows only an aggregate gives come after the page rows.
            elif (not _page_only and _responsa is None and self._every_doc_has_scope()
                  and not self._edition_leaf):
                if t_query_obj is not None:
                    page_q = self._and_query(t_query_obj, 'scope:page')
                else:
                    page_q = self.index.parse_query(f'({t_query_str}) AND scope:page', [search_field])
                hits, capped = _top_hits(self.searcher, _restricted(page_q), _limit)
                _note_search_cutoff(capped=capped)
                # Parsed now (a bad query fails here, as before) but run only after
                # the page hits: the first rows need not wait for it.
                if (_cross_page_terms is not None and not text_position and self._seams_ready()
                        and _cross_page_side_words <= self.seam_words):
                    # The matches across a page
                    # break from the seams, which hold every true junction and none of
                    # the false ones (the V0.8 -> V0.7 restart, a volume change).
                    _evf_seam_q = self._evf_seam_query(terms, mode, t_query_str, t_query_obj is not None,
                                                       _cs_field, restrict_sys_ids)
                    _crossings = _CrossingPlan('seams', _cross_page_side_words)
                elif t_query_obj is not None:
                    agg_q = self._and_query(t_query_obj, 'scope:system OR scope:part')
                else:
                    agg_q = self.index.parse_query(
                        f'({t_query_str}) AND (scope:system OR scope:part)', [search_field])
                if agg_q is not None:
                    agg_q = _restricted(agg_q)
            elif t_query_obj is not None:
                hits, capped = _top_hits(self.searcher, _restricted(t_query_obj), _page_limit)
                _note_search_cutoff(capped=capped)
            else:
                query = self.index.parse_query(t_query_str, [search_field])
                hits, capped = _top_hits(self.searcher, _restricted(query), _limit)
                _note_search_cutoff(capped=capped)
        except (MemoryError, ResponsaQueryRefused):
            raise
        except Exception as e:
            if text_position and search_field != 'content':
                raise RuntimeError(
                    _tr("Line/position search requires a rebuilt index. Please rebuild the index from Settings to use this feature.")
                ) from e
            LOGGER.warning("Search query failed to parse/execute for pattern %s: %s", t_query_str, e)
            _note_search_failure()
            return []

        tantivy_elapsed_ms = (time.perf_counter() - tantivy_started) * 1000.0
        total_hits = len(hits)
        LOGGER.debug(f"Tantivy returned {total_hits} hits")
        _from_seams = _crossings is not None and _crossings.route == 'seams'

        # max_rows: the V0.7 pages only counted, put aside until every page hit is read
        # (score, address, page uid); see the loop below.
        _put_aside = []

        _crossing_found = None   # _crossing_hits' answer, once asked
        _hit_at = (0, 0)         # where the hit being read stands: (0: a page, 1: a crossing; its place)
        # The hits a grouped preview needs read out of turn (_EarlyHit, *_feed*), and the rows
        # they gave, by key, until their turn.
        _early_queue = deque()
        _early_rows = {}

        def _crossing_hits():
            """The hits that hold matches across pages, read once: the whole-manuscript / part
            documents, or the seams, with a limit of their own. A step that fails, or that a
            star query may not read in time, leaves the search marked "N+" -- never silently complete."""
            nonlocal total_hits, tantivy_elapsed_ms, _crossing_found
            if _crossing_found is not None:
                return _crossing_found
            _crossing_found = []
            if agg_q is None and not _from_seams:
                return _crossing_found
            started = time.perf_counter()
            try:
                if _from_seams:
                    searcher = self.seam_searcher
                    query = (_evf_seam_q if _responsa is None
                             else self._responsa_seam_query(_responsa, responsa_options, restrict_sys_ids))
                else:
                    searcher, query = self.searcher, agg_q
                    if _crossings is not None and _crossings.bounded:
                        found = searcher.search(query, 1, count=True).count
                        if found > Config.RESPONSA_STAR_AGGREGATE_LIMIT:
                            crossing_notes.append(_tr(CROSSING_NOTE_TOO_MANY).format(
                                n=found, limit=Config.RESPONSA_STAR_AGGREGATE_LIMIT))
                            _note_search_cutoff(partial=True)
                            return _crossing_found
                more, more_capped = _top_hits(searcher, query, _limit)
                _note_search_cutoff(capped=more_capped)
            except (MemoryError, ResponsaQueryRefused):
                _crossing_found = None      # not answered: asked again, it says so again
                raise
            except Exception as e:
                LOGGER.warning("Crossing query failed; page results kept, marked N+: %s", e)
                _note_search_cutoff(capped=True)
                crossing_notes.append(_tr(CROSSING_NOTE_FAILED))
                return _crossing_found
            tantivy_elapsed_ms += (time.perf_counter() - started) * 1000.0
            total_hits += len(more)
            _crossing_found = more
            return _crossing_found

        def _page_hits_then_aggregates():
            """(score, address, from a seam, page uid of a hit put aside, a hit read out of turn)
            of the page hits, then the V0.7 pages max_rows put aside, then -- fetched only now,
            unless a grouped preview asked -- the whole-manuscript / part hits or the seams (_crossing_hits):
            they are the only source of a phrase's page-break matches, so page hits that
            fill the limit must not leave them no room."""
            nonlocal _hit_at
            for place, (score, addr) in enumerate(hits):
                while _early_queue:
                    early = _early_queue.popleft()
                    yield early.score, early.addr, early.seam, None, early
                _hit_at = (0, place)
                yield score, addr, False, None, None
            # Each V0.7 page row still comes after every page row before it and before
            # any whole-manuscript row: the V0.7 rows keep their order among themselves.
            for score, addr, uid in _put_aside:
                yield score, addr, False, uid, None
            if agg_q is None and not _from_seams:
                return
            if progress_callback and _crossing_found is None:
                # A checkpoint before the second query, which cannot be stopped.
                progress_callback(len(hits), total_hits)
            for place, (score, addr) in enumerate(_crossing_hits()):
                while _early_queue:
                    early = _early_queue.popleft()
                    yield early.score, early.addr, early.seam, None, early
                _hit_at = (1, place)
                yield score, addr, _from_seams, None, None
        results = []
        regex_filtered_count = 0
        was_interrupted = False

        # Pre-compute allowed unique_ids for fast O(1) filtering
        # instead of running parse_header_smart regex on every hit
        restrict_uids = None
        restrict_sids = None if restrict_sys_ids is None else {str(s) for s in same_manuscript.both_records(restrict_sys_ids)}
        if restrict_sys_ids is not None:
            browse_map = self._load_browse_map()
            restrict_uids = set()
            for sid in same_manuscript.both_records(restrict_sys_ids):
                for page in browse_map.get(sid, []):
                    restrict_uids.add(page['uid'])

        # Exact and Variants match whole words.
        _whole_words = (mode in _WHOLE_WORD_MODES
                        and not (responsa_options and responsa_options.get('responsa_mode')))

        def _accept(text, m, strip_br):
            """A match the row may use: a whole-word one (Exact, Variants; in
            Responsa every word of it, by the same predicate) that meets the text
            position, when one is set."""
            if _whole_words and not _whole_word_span(text, m.start(), m.end()):
                return False
            if _responsa is not None and not _responsa.accept(text, m):
                return False
            # An edition's position is read on its folded words.
            return (not text_position or _position_check(
                text, m, text_position, _line_constraints or None, strip_brackets=strip_br))

        # Responsa rows whose every word holds a star are ordered by their matches on the
        # page: a page row counts them as it is built.
        _count_rows = _responsa is not None and _responsa.all_star and not ids_only
        # The final list keeps the first row found for each page, V0.8 rows first, in the
        # order they are found (_deduplicate's first_wins): every search but Responsa on
        # an index whose documents do not all carry a scope. Then the rows found first are
        # the start of the final list, unless an all-star order moves them.
        _found_order_kept = (_responsa is None or _crossings is not None) and not _count_rows

        # Early rows (the desktop's and the website's; see the docstring): only where
        # nothing after this loop can drop or move them.
        _preview = (preview_callback
                    if (preview_callback is not None and not ids_only and _leg is None
                        and corpus_scope == 'genizah' and not exclude_words and _found_order_kept)
                    else None)
        _preview_rows = {}   # uid -> first V0.8 row, in hit order
        _preview_scanned = 0
        _preview_sent = 0                # rows in the last preview handed over
        _preview_last = search_started   # when it was handed over (or the search began)

        # max_rows (see the docstring): full rows until the first _row_cap rows of the
        # final list are settled, then id rows, only counted. A LOCAL merge keeps them
        # first: reciprocal rank fusion ranks a row below every row ranked above it in
        # its own list, and they are _row_cap.
        # A leg's cap is _full_rows: its rows are all returned, cut once grouped (execute_search).
        _cap = max_rows if _leg is None else _full_rows
        _row_cap = (_cap if (_cap is not None and _cap >= 1 and not ids_only
                             and not self._edition_leaf and _found_order_kept)
                    else None)
        _keep_pages = frozenset(_full_pages or ())
        _keep_sids = frozenset(str(s) for s in (_full_sys_ids or ()))

        def _kept_whole(uid, sys_id):
            """A row always built (*_full_pages*, *_full_sys_ids*), however far down."""
            return uid in _keep_pages or (sys_id is not None and str(sys_id) in _keep_sids)
        _v8_pages = {}       # uid -> its first V0.8 row is not excluded (the final list's row)
        _settled = 0         # pages with a V0.8 row that is not excluded
        _settle_scanned = 0  # rows of `results` read into _v8_pages

        def _row_excluded(r):
            """Whether _without_excluded drops row *r* (the same test, keys left in place)."""
            if '_excluded' in r:
                return bool(r['_excluded'])
            if _excluded is None:
                return False
            text = r.get('_page_text')
            return _excluded(r.get('full_text') or '' if text is None else text)

        materialize_started = time.perf_counter()
        document_load_seconds = 0.0
        candidate_match_seconds = 0.0
        last_tick = time.monotonic()
        _strip_q = not _query_has_brackets(query_str)
        _seam_pages = {}     # (uid, source) -> page text: a seam row carries its pages whole

        def _seam_hit(score, doc_addr, light):
            """The rows of one seam: the first match across its central break,
            shown as the page it starts on, carrying the pages it covers whole.
            Returns how many it gave."""
            nonlocal document_load_seconds, candidate_match_seconds
            load_started = time.perf_counter()
            doc = self.seam_searcher.doc(doc_addr)
            if misbound_document(doc):
                return 0
            document_load_seconds += time.perf_counter() - load_started
            content = self._get_field(doc, 'content', [""])[0]
            cut = int(self._get_field(doc, 'cut', [0])[0])
            slices = self._parse_boundaries(doc)
            # The page just before the break: a crossing that starts earlier is another seam's.
            page_start = max([b.get('start', 0) for b in slices if b.get('start', 0) < cut], default=None)
            match_started = time.perf_counter()
            try:
                if _responsa is None:
                    # Exact / Variants / Fuzzy: their own crossing test, at the seam's
                    # central break only.
                    spans = self._cross_page_spans(
                        regex, content, [{'start': 0}, {'start': cut}], _cross_page_terms[0],
                        _cross_page_terms[1], _crossings.side, gap, strip=_strip_q, whole_words=_whole_words,
                        page_start=page_start)
                else:
                    spans = self._seam_crossing_spans(regex, content, cut, _crossings.side, _strip_q, page_start)
            finally:
                candidate_match_seconds += time.perf_counter() - match_started
            kept = 0
            for span in spans:
                span_map = self._map_span_to_pages(span, slices)
                if restrict_uids is not None and not any(
                        _page_in_restriction(o, restrict_uids, restrict_sids) for o in span_map.get('overlaps') or []):
                    continue
                sys_id = None
                if light:
                    primary = span_map.get('primary') or {}
                    header, source = primary.get('full_header', ''), primary.get('source', '')
                    sys_id = (_parse_header(self.meta_mgr, header)[0] if _parse_header is not None
                              else self.meta_mgr.get_display_data(header, source).get('id'))
                if light and (ids_only or not _kept_whole(primary.get('uid'), sys_id)):
                    row = {'uid': primary.get('uid'), 'display': {'id': sys_id, 'source': source},
                           'scope': SEAM_SCOPE}
                    if _excluded is not None:
                        row['_excluded'] = _excluded(self._seam_pages_text(span, slices, content, _seam_pages))
                    results.append(row)
                else:
                    results.append(self._seam_result_row(content, span, slices, _row_pattern(content), score,
                                                         _seam_pages, page_text=bool(exclude_words)))
                kept += 1
            return kept

        # The grouped preview of a search with editions: offered where an early row of this
        # leg alone would be (_preview, above), on an index whose pages are found by themselves.
        if _feed is not None and (ids_only or _leg is None or corpus_scope != 'genizah' or exclude_words
                                  or not _found_order_kept or self._edition_leaf
                                  or not (_page_only or self._every_doc_has_scope())):
            _feed = None
        _fed, _fed_at = 0, (0, 0)    # rows of `results` the feed has seen; where the next ones' hit stands
        _reading = None              # the hit out of turn being read, if it is one
        _feed_due, _feed_last = _FEED_FIRST, search_started
        _feed_asked = None           # what was read for the feed's last question: (order, most, row)
        _places = None

        def _linked_hits(pages, sids, page_sids):
            """The hits not read yet that can give a row on *pages* or in the manuscripts *sids*
            (GroupedPrefix.wanted), in their order. The documents there are looked up and picked
            out of the hits: asking the search's own query again, for these documents alone,
            costs what it did the first time (seconds for a regex, or within a long list of
            manuscripts)."""
            nonlocal _places
            if progress_callback and _crossing_found is None and (agg_q is not None or _from_seams):
                # The checkpoint before the second query, as _page_hits_then_aggregates has it.
                progress_callback(min(_hit_at[1], total_hits), total_hits)
            more = _crossing_hits()
            if _places is None:
                _places = {(False, a.segment_ord, a.doc): ((0, n), s) for n, (s, a) in enumerate(hits)}
                _places.update({(_from_seams, a.segment_ord, a.doc): ((1, n), s) for n, (s, a) in enumerate(more)})
            lookups = [(self.searcher, self._linked_pages_query(pages, sids), False)]
            if more and _from_seams:
                lookups.append((self.seam_searcher, self._seam_restriction(sids | page_sids), True))
            elif more:
                lookups.append((self.searcher, self._restriction_query(sids | page_sids), False))
            found = []
            for searcher, linked, seam in lookups:
                there = searcher.search(linked, Config.SEARCH_LIMIT).hits
                if len(there) >= Config.SEARCH_LIMIT:
                    raise RuntimeError('too many linked pages to read ahead')
                for _score, addr in there:
                    key = (seam, addr.segment_ord, addr.doc)
                    # Past the candidate limit, it is not in the list either; read, it was given.
                    at, score = _places.get(key, (None, None))
                    if at is not None and at > _hit_at and key not in _early_rows:
                        most = (_feed.prefix.settled + at[1] - _hit_at[1] + 1
                                if at[0] == _hit_at[0] == 0 else None)
                        found.append(_EarlyHit(key, at, most, score, addr, seam))
            return sorted(found, key=lambda hit: hit.at)

        def _feed_rows(early):
            """Before a hit is read (*early*: out of turn): where the rows of the one before go."""
            nonlocal _fed, _fed_at, _reading
            if len(results) > _fed or _reading is not None:
                new = results[_fed:]
                if _reading is not None:
                    del results[_fed:]
                    _early_rows[_reading.key] = new
                    if _feed_asked is not None:
                        _feed_asked.extend((_reading.at, _reading.most, r) for r in new)
                else:
                    _fed = len(results)
                    if _feed is not None:
                        for r in new:
                            _feed.add_main(r, _fed_at)
            _reading = early
            if early is None:
                _fed_at = _hit_at

        def _feed_step():
            """Between two hits read in turn: ask for what the feed needs when it is time
            (_early_queue), or, once that is read, let it hand over the rows that are certain."""
            nonlocal _feed, _feed_due, _feed_last, _feed_asked
            if _feed_asked is None:
                now = time.perf_counter()
                if not (_feed.settled >= _feed_due or (_feed.settled and now - _feed_last >= _PREVIEW_AFTER_S)):
                    return
                if not _feed.ready():
                    return
                wanted = _feed.prefix.wanted()
                if any(wanted):
                    _feed_asked = []
                    _early_queue.extend(_linked_hits(*wanted))
                    if _early_queue:
                        return
            if _feed_asked is not None:
                _feed.prefix.checked(_feed_asked)
                _feed_asked = None
            done = _feed.send(_PREVIEW_ROWS)
            _feed_last = time.perf_counter()
            _feed_due = 0 if _feed.prefix.asks else 2 * _feed.settled
            if done:
                _feed = None

        _with_feed = _feed is not None
        i = 0       # read below when the checkpoint before the aggregates stops an empty run
        try:
            for i, (score, doc_addr, from_seam, set_aside_uid, early) in enumerate(_page_hits_then_aggregates()):
                if progress_callback and (i % _PROGRESS_TICK_EVERY == 0
                                          or time.monotonic() - last_tick >= _PROGRESS_TICK_SECONDS):
                    # A page put aside is read twice: the count does not pass the hits.
                    progress_callback(min(i, total_hits), total_hits)
                    last_tick = time.monotonic()
                if _with_feed:
                    _feed_rows(early)
                    if early is None:
                        if _feed is not None:
                            try:
                                _feed_step()
                            except (SearchBudgetExceeded, InterruptedError, MemoryError, ResponsaQueryRefused):
                                raise       # the search's own: the crossings it reads are asked for here
                            except Exception:
                                # Early rows are a convenience; the search goes on without them.
                                LOGGER.exception("Grouped preview failed")
                                _feed = None
                                _early_queue.clear()
                        if _early_rows:
                            read = _early_rows.pop((from_seam, doc_addr.segment_ord, doc_addr.doc), None)
                            if read is not None:
                                results.extend(read)
                                continue
                if set_aside_uid is not None and set_aside_uid in _v8_pages:
                    continue    # its page has a V0.8 row now: dropped unread (first_wins)
                if _preview is not None:
                    if len(results) > _preview_scanned:
                        for r in results[_preview_scanned:]:
                            if r['display'].get('source') == "V0.8":
                                _preview_rows.setdefault(r['uid'], r)
                        _preview_scanned = len(results)
                    if len(_preview_rows) >= _PREVIEW_ROWS:
                        _preview(list(_preview_rows.values())[:_PREVIEW_ROWS])
                        _preview = None
                    elif len(_preview_rows) > _preview_sent:
                        now = time.perf_counter()
                        if now - _preview_last >= _PREVIEW_AFTER_S:
                            # The rows so far; more follow as they are found.
                            _preview(list(_preview_rows.values()))
                            _preview_sent, _preview_last = len(_preview_rows), now
                if _row_cap is not None and len(results) > _settle_scanned:
                    for r in results[_settle_scanned:]:
                        if r['display'].get('source') == "V0.8" and r['uid'] not in _v8_pages:
                            _v8_pages[r['uid']] = shown = not _row_excluded(r)
                            _settled += shown
                    _settle_scanned = len(results)
                # An id row (checked, not built): ids_only, or max_rows' rows past the
                # settled start of the list.
                light = ids_only or (_row_cap is not None and _settled >= _row_cap)
                try:
                    if from_seam:
                        if not _seam_hit(score, doc_addr, light):
                            regex_filtered_count += 1
                        continue
                    load_started = time.perf_counter()
                    doc = self.searcher.doc(doc_addr)
                    if misbound_document(doc):
                        continue
                    document_load_seconds += time.perf_counter() - load_started

                    scope_list = self._get_field(doc, 'scope', ['page']) or ['page']
                    scope = scope_list[0]

                    # Pre-search filter: skip pages outside the restrict set. An
                    # aggregate (system/part) has a sys:/part: uid, never a page uid,
                    # so it is tested below by the page its match falls in.
                    if restrict_uids is not None and scope == 'page':
                        if doc['unique_id'][0] not in restrict_uids:
                            continue
                    if light and not ids_only and scope == 'page':
                        # Counted only. A page with a V0.8 row keeps that row (first_wins):
                        # this one's match is not needed. A V0.7 page, often found before
                        # its V0.8 copy, waits until every page hit is read: most then
                        # have their V0.8 row and are never checked (half the work of
                        # counting a common word, 2026-11-25).
                        page_uid = doc['unique_id'][0]
                        if page_uid in _v8_pages:
                            continue
                        if set_aside_uid is None and self._get_field(doc, 'source', [''])[0] == 'V0.7':
                            _put_aside.append((score, doc_addr, page_uid))
                            continue
                        if (_keep_pages or _keep_sids) and _kept_whole(
                                page_uid, _parse_header(self.meta_mgr, doc['full_header'][0])[0]
                                if _keep_sids else None):
                            light = False

                    content = self._get_field(doc, 'content', [""])[0]

                    if self._edition_leaf:
                        # Every accepted occurrence, one member per page (editions plan
                        # §3.3 item 13).
                        _strip_br = not _query_has_brackets(query_str)
                        match_started = time.perf_counter()
                        try:
                            members = self._edition_members(
                                doc, content, regex, lambda _t, _m: _accept(_t, _m, _strip_br),
                                strip_br=_strip_br, score=score,
                                pattern_for=_row_pattern, ids_only=ids_only, excluded=_excluded,
                                page_text=bool(exclude_words), count=_count_rows,
                                nearness=regex.nearness if isinstance(regex, _FuzzyMatcher) else None)
                        finally:
                            candidate_match_seconds += time.perf_counter() - match_started
                        if not members:
                            regex_filtered_count += 1
                        results.extend(members)
                        continue

                    # Multi-word Literal, and a Responsa sequence with a star on an index
                    # without seams: a whole-manuscript / part doc adds only the matches
                    # that cross a page break (page docs give the rest).
                    if scope != 'page' and (_cross_page_terms is not None
                                            or (_crossings is not None and _crossings.windows)):
                        boundaries = self._parse_boundaries(doc)
                        match_started = time.perf_counter()
                        try:
                            if _cross_page_terms is not None:
                                spans = self._cross_page_spans(
                                    regex, content, boundaries, _cross_page_terms[0], _cross_page_terms[1],
                                    _cross_page_side_words, gap, strip=_strip_q, whole_words=_whole_words,
                                    accept=(lambda span, _t=content: _position_check(
                                        _t, _Span(*span), text_position, None, strip_brackets=_strip_q))
                                    if text_position else None)
                            else:
                                spans = self._break_crossing_spans(regex, content, boundaries,
                                                                   _crossings.side, _strip_q)
                        finally:
                            candidate_match_seconds += time.perf_counter() - match_started
                        kept = 0
                        for span in spans:
                            if restrict_uids is not None:
                                overlaps = self._map_span_to_pages(span, boundaries).get('overlaps') or []
                                if not any(_page_in_restriction(o, restrict_uids, restrict_sids)
                                           for o in overlaps):
                                    continue
                            row = _id_row_of_span(doc, content, span, boundaries, scope) if light else None
                            if row is None or (not ids_only and _kept_whole(row['uid'], row['display']['id'])):
                                row = self._aggregate_result_row(
                                    doc, content, span, boundaries, _row_pattern(content), scope, score,
                                    page_text=bool(exclude_words))
                            results.append(row)
                            kept += 1
                        if not kept:
                            regex_filtered_count += 1
                        continue

                    # Bracket handling: strip brackets from content for
                    # bracket-free queries so e.g. הנתשנ matches ]הנתשנ
                    match_content = content if _query_has_brackets(query_str) else _strip_brackets(content)

                    # Check for match before any heavy parsing
                    match_started = time.perf_counter()
                    try:
                        match_obj = regex.search(match_content)
                    finally:
                        candidate_match_seconds += time.perf_counter() - match_started
                    if not match_obj:
                        regex_filtered_count += 1
                        continue

                    # Position post-filter: Tantivy uses broad fields (10-word head/tail),
                    # validate exact position (first word, last word, line boundary)
                    # against the first occurrence that satisfies it, not just the first.
                    # Whole words: the first occurrence that is not inside a longer word.
                    if _whole_words or _responsa is not None:
                        match_obj = _first_accepted_match(
                            regex, match_content, match_obj,
                            lambda m, _t=match_content: _accept(_t, m, not _query_has_brackets(query_str)))
                    elif text_position:
                        match_obj = _first_position_valid_match(
                            regex, match_content, match_obj, text_position, _line_constraints or None,
                            strip_brackets=not _query_has_brackets(query_str))
                    if match_obj is None:
                        regex_filtered_count += 1
                        continue

                    # For highlighting, re-search on original content to
                    # preserve scholarly bracket notation in snippets.
                    orig_match_missing = False
                    stripped_match = match_obj           # in match_content's offsets
                    if match_content is not content and _responsa is not None:
                        # Responsa marks the occurrence its check accepted, where it
                        # stands in the original text (e.g. שלום finds של[ו]ם): a later
                        # bracket-free occurrence must not take its place, or a crossing
                        # (כה[נים | גדולים) is filed under that later page and its page row
                        # drops it.
                        match_obj = _Span(*_unstripped_span(content, match_obj.start(), match_obj.end()))
                    elif match_content is not content:
                        first_orig = orig_match = regex.search(content)
                        if orig_match and _whole_words:
                            orig_match = _first_accepted_match(
                                regex, content, orig_match,
                                lambda m, _t=content: _accept(_t, m, True))
                        elif orig_match and text_position:
                            # The occurrence that met the position, when the original
                            # text has one.
                            orig_match = _first_position_valid_match(
                                regex, content, orig_match, text_position, _line_constraints or None,
                                strip_brackets=True)
                        if orig_match:
                            match_obj = orig_match
                        else:
                            # The accepted occurrence holds a bracket (של[ו]ם עולם): mark
                            # it where it stands in the original text, brackets included --
                            # not an earlier occurrence the rule rejected,
                            # nor the stripped text's offsets (a whole-manuscript
                            # row mapped those onto the wrong characters and page).
                            match_obj = _Span(*_unstripped_span(content, match_obj.start(), match_obj.end()))
                            # A page row whose original text holds no match at all is
                            # still dropped below, as before (membership unchanged).
                            orig_match_missing = first_orig is None

                    # Fuzzy: a page row shows the nearest spelling on the page.
                    if (isinstance(regex, _FuzzyMatcher) and scope == 'page' and not orig_match_missing
                            and not light):
                        match_obj = regex.closest(
                            content, match_obj,
                            lambda m, _t=content: _accept(_t, m, not _query_has_brackets(query_str)))

                    boundaries = self._parse_boundaries(doc) if scope != 'page' else []
                    if restrict_uids is not None and scope != 'page':
                        # Pages and acceptance are read in the original text's offsets.
                        position_ok = raw_ok = None
                        if _responsa is not None and match_content is not content:
                            # Responsa reads each word's group: accept the match itself,
                            # in the stripped text it was found in, before mapping it.
                            def raw_ok(m, _t=match_content):
                                return _accept(_t, m, True)
                        elif text_position or _whole_words or _responsa is not None:
                            def position_ok(m, _t=content):
                                return _accept(_t, m, not _query_has_brackets(query_str))
                        if match_content is content:
                            match_obj = self._first_match_in_pages(
                                regex, content, match_obj, boundaries, restrict_uids, position_ok,
                                sys_ids=restrict_sids)
                        else:
                            # Scan the stripped text, where a bracketed occurrence on a
                            # page inside the restriction can still be found.
                            match_obj = self._first_match_in_pages(
                                regex, match_content, stripped_match, boundaries, restrict_uids,
                                position_ok, sys_ids=restrict_sids,
                                to_original=lambda m, _t=content: _Span(*_unstripped_span(_t, m.start(), m.end())),
                                accept_raw=raw_ok)
                        if match_obj is None:
                            regex_filtered_count += 1
                            continue
                    span = match_obj.span()
                    if light:
                        # A page whose match the original text does not hold is dropped
                        # below with its snippet; drop it here the same way.
                        if boundaries or not orig_match_missing:
                            results.append(_id_row_of_span(doc, content, span, boundaries, scope))
                    elif boundaries:
                        results.append(self._aggregate_result_row(
                            doc, content, span, boundaries, _row_pattern(content), scope, score,
                            page_text=bool(exclude_words)))
                    else:
                        # match_obj already IS regex.search(content) here, except
                        # when brackets were stripped and the original text had no
                        # match -- the old highlight() re-search dropped that hit,
                        # so it is still dropped. Reusing the span saves two full
                        # regex passes per hit.
                        if orig_match_missing:
                            hl_c = hl_f = None
                        else:
                            hl_c, hl_f = self._highlight_pair(content, span)
                        if hl_c:
                            meta = self.meta_mgr.get_display_data(doc['full_header'][0], doc['source'][0])
                            results.append(shown_row({
                                'display': meta, 'snippet': hl_c, 'full_text': content,
                                'uid': doc['unique_id'][0], 'raw_header': doc['full_header'][0],
                                'raw_file_hl': hl_f, 'highlight_pattern': _row_pattern(content),
                                'scope': scope,
                                # Tantivy relevance score for JSON.
                                'score': float(score),
                                **({'_matches': _count_matches(regex, match_content, False)}
                                   if _count_rows else {}),
                            }))
                except (SearchBudgetExceeded, InterruptedError):
                    # InterruptedError is an OSError: a Stop raised inside a native
                    # match call (search_regex.cancel_check) must reach the handler
                    # below, not be logged as a failed hit.
                    raise
                except MemoryError:
                    raise
                except Exception as e:
                    LOGGER.warning("Failed to materialize search hit at position %s: %s", i, e)
                    _note_search_failure()
        except InterruptedError:
            was_interrupted = True
            if _reading is not None:
                del results[_fed:]      # read out of turn: not where it belongs
            _note_search_cutoff(interrupted=True)
            LOGGER.debug(f"Search interrupted at hit {i}/{total_hits}, found {len(results)} results so far")

        materialize_elapsed_ms = (time.perf_counter() - materialize_started) * 1000.0
        LOGGER.debug(f"Regex filtered out: {regex_filtered_count}, Results before dedup: {len(results)}, interrupted: {was_interrupted}")
        # First wins: pages are read first, so a page's own row; Responsa on
        # an index without scopes keeps its one mixed query, where the page row wins.
        deduped = self._deduplicate(
            results, first_wins=_responsa is None or _crossings is not None,
            pages_win=_responsa is not None and _crossings is None)

        # LOCAL hits merge AFTER _deduplicate.
        # The dedup body at _deduplicate() whitelists V0.8/V0.7 only and would
        # otherwise DROP LOCAL hits. RRF k=60 used (BM25 IDF from two independent
        # indexes is not comparable; raw score sort would mis-rank).
        # Skip LOCAL merge when corpus_scope='genizah'.
        local_merge_elapsed_ms = 0.0
        if corpus_scope != "genizah" and getattr(self, "local_searcher", None) is not None:
            local_merge_started = time.perf_counter()
            try:
                # Responsa: the same compiled query, its lookup built on the LOCAL
                # index's own schema (a query string cannot be reparsed against
                # another schema), its check and whole-word rule unchanged.
                # Non-Responsa: the simplified path. Line-break (|) returned early above.
                if _responsa is not None:
                    local_hits = self._local_responsa_hits(
                        _responsa, query_str, mode, gap, text_position,
                        progress_callback=progress_callback, phase_callback=phase_callback,
                        limit=(max(Config.SEARCH_LIMIT, self.local_searcher.num_docs + 1) if ids_only
                               else Config.RESPONSA_PAGE_LIMIT),
                        regex=regex)
                else:
                    local_hits = self._query_local_index(
                        query_str, mode, gap, regex=regex,
                        progress_callback=progress_callback,
                        phase_callback=phase_callback,
                        tantivy_query=self._local_forms_query(query_str, mode),
                        limit=(max(Config.SEARCH_LIMIT, self.local_searcher.num_docs + 1) if ids_only else None),
                        accept=_local_match_accept(_whole_words, text_position, query_str),
                    )
            except InterruptedError:
                # Defensive only: _query_local_index now returns its partial hits
                # rather than raising, so a cancel arrives here as a short list and
                # gets merged. Kept so that if it ever raises again, a user cancel
                # still does not get logged below as an index failure — and NOT a
                # re-raise, because the Genizah results already in `deduped` are
                # real and partial is the right semantics at this point.
                local_hits = []
            except SearchBudgetExceeded:
                raise
            except MemoryError:
                raise
            except Exception as _e:
                LOGGER.warning(
                    "LOCAL side-index query failed; main results unaffected: %r", _e
                )
                local_hits = []
            if local_hits:
                if _leg is not None:
                    # Fused once, by the coordinator, with the grouped results.
                    _leg['local'] = local_hits
                else:
                    deduped = self._rrf_merge(deduped, local_hits, k=RRF_K)
            local_merge_elapsed_ms = (time.perf_counter() - local_merge_started) * 1000.0
        # End LOCAL merge.

        # --- Apply Exclusion Filter (NOT Filter): on the page the match is on ---
        deduped = _without_excluded(deduped, exclude_words)
        if _leg is not None:
            _leg['local'] = _without_excluded(_leg.get('local') or [], exclude_words)
        # An all-star query has no score to order by: matches on the page,
        # then shelfmark.
        if _count_rows and _leg is None:
            deduped = self._order_all_star(deduped, regex, _strip_q)
        # What was not searched across pages joins the guard's note:
        # the results line, the API, MCP.
        if crossing_notes and _responsa is not None:
            responsa_warning = '; '.join(([responsa_warning] if responsa_warning else []) + crossing_notes)

        found = len(deduped)
        if _row_cap is not None and _leg is None:
            # The settled start of the list (all built rows), and the whole list's length.
            deduped = deduped[:_row_cap]
            if deduped:
                deduped[0]['result_total'] = found

        LOGGER.debug(f"Results after dedup & filtering: {found}")
        LOGGER.info(
            "search_perf mode=%s scope=%s candidates=%d regex_kept=%d final=%d "
            "tantivy_ms=%.0f materialize_ms=%.0f doc_load_ms=%.0f candidate_match_ms=%.0f "
            "local_merge_ms=%.0f total_ms=%.0f",
            mode, corpus_scope, total_hits, len(results), found,
            tantivy_elapsed_ms, materialize_elapsed_ms,
            document_load_seconds * 1000, candidate_match_seconds * 1000, local_merge_elapsed_ms,
            (time.perf_counter() - search_started) * 1000.0,
        )

        # --- Attach Responsa explosion guard warning to first result ---
        # ALSO record on the thread-local so the
        # /api/search handler can surface the warning even when deduped is
        # empty (the legacy results[0] attachment is preserved as a fallback).
        if responsa_warning:
            _set_last_responsa_downgrade(responsa_warning)
            # Structured per-flag effective state alongside the
            # legacy string channel. The local variables variants_on / ja_on /
            # flex_spacing / bidirectional are bound at lines ~7295-7298 from
            # the input responsa_options dict and are mutated by the cascade
            # at lines ~7332-7334 (variants_on, ja_on; variant_mode is
            # internal-only). flex_spacing and bidirectional are pass-through
            # in 81A scope (cascade tiers 4-6 are deferred).
            _set_last_responsa_downgrade_meta({
                'variants':      bool(variants_on),
                'ja':            bool(ja_on),
                'flex_spacing':  bool(flex_spacing),
                'bidirectional': bool(bidirectional),
            })
        if _leg is not None:
            _leg.update(regex=regex, strip=_strip_q, all_star=bool(_count_rows), warning=responsa_warning,
                        responsa=_responsa is not None,
                        expanded=total_expanded if _responsa is not None else None,
                        pattern_count=_responsa.pattern_count if _responsa is not None else None)
            return deduped

        if responsa_warning and deduped:
            deduped[0]['responsa_warning'] = responsa_warning

        # --- Attach Responsa expanded term count to first result ---
        if responsa_options and responsa_options.get('responsa_mode') and deduped:
            deduped[0]['responsa_expanded_count'] = total_expanded
            deduped[0]['responsa_pattern_count'] = _responsa.pattern_count

        return deduped

    def _deduplicate(self, results, first_wins=False, pages_win=False):
        if getattr(self, '_edition_leaf', False):
            # Every edition uid is kept: one member per
            # (page, edition), in hit order.
            seen, kept = set(), []
            for r in results:
                key = (r.get('group_key') or r.get('uid'), r.get('edition_uid') or r.get('uid'))
                if key not in seen:
                    seen.add(key)
                    kept.append(r)
            return kept
        # V0.8 wins outright on a uid collision. V0.7 rows must ALSO dedupe against
        # each other: the same uid arrives twice for one page -- once from the
        # aggregated scope='system' continuous doc and once from its scope='page'
        # doc -- and the old `uid not in v8` test let both through, rendering the
        # identical folio as two separate results.
        # A V0.8 uid keeps its FIRST position either way; *first_wins* also keeps
        # its first row (page docs are read before aggregates, so the page row),
        # instead of the last one. Responsa keeps the last-row rule, except that
        # with *pages_win* a page doc's row is never replaced by a row a whole-
        # manuscript doc gives for the same page (a match across a break, or one
        # whose snippet reads the whole manuscript): the page's own match, on the
        # page's own text.
        if first_wins:
            v8 = {}
            for r in results:
                if r['display']['source'] == "V0.8":
                    v8.setdefault(r['uid'], r)
        else:
            v8 = {}
            for r in results:
                if r['display']['source'] != "V0.8":
                    continue
                kept = v8.get(r['uid'])
                if (pages_win and kept is not None and kept.get('scope') == 'page'
                        and r.get('scope') != 'page'):
                    continue
                v8[r['uid']] = r
        final = list(v8.values())
        # V0.7: the first row of a uid, at its first position -- with *pages_win*, its
        # page row when one arrives (Responsa reads page and whole-manuscript docs in
        # one query, so either may come first).
        v7 = {}
        for r in results:
            if r['display']['source'] != "V0.7":
                continue
            uid = r['uid']
            if uid in v8:
                continue
            kept = v7.get(uid)
            if kept is None or (pages_win and kept.get('scope') != 'page' and r.get('scope') == 'page'):
                v7[uid] = r
        final.extend(v7.values())
        return final

    def _composition_match_span(self, doc, content, match_content, sm, regex, local=False):
        """(the span a composition row keeps for the match *sm* on *match_content*, whether
        *doc* is a whole-manuscript / part doc). The match on the original text when the
        brackets were not stripped, else its first match there, else *sm* mapped onto it --
        always the mapped match in a whole-manuscript / part doc, whose own first match may
        be a later occurrence on another page; the row is placed on the page of the one it
        shows. May search (and so be stopped); touches no row."""
        aggregate = (not local
                     and (self._get_field(doc, 'scope', ['page']) or ['page'])[0] != 'page')
        orig = (sm if match_content is content
                else None if aggregate else regex.search(content))
        if orig is None:
            orig = _Span(*_unstripped_span(content, sm.start(), sm.end()))
        return orig, aggregate

    def _record_composition_match(self, doc_hits, doc, content, match_content, sm, *, regex, chunk_index,
                                  chunk, token_idx, chunk_size, score, crossed_bounds,
                                  text_filtered=False, freq_filtered=False, local=False, span=None):
        """Composition: add one verified match of a chunk to its row in *doc_hits*.

        *sm* is the match on *match_content* (the text, brackets stripped unless the chunk
        has its own); the span kept is _composition_match_span's, or *span* (that pair,
        found earlier): then nothing here searches, and nothing can stop it halfway. Every
        search runs before the row is touched: a Stop between them must not leave a row
        without spans. *local*: a My Library document (its shelfmark is its filename)."""
        orig, aggregate = span if span is not None else self._composition_match_span(
            doc, content, match_content, sm, regex, local)
        uid = doc['unique_id'][0]
        rec = doc_hits[uid]
        if aggregate:
            self._note_composition_match_page(rec, doc, orig.span())
        if text_filtered or freq_filtered:
            rec['is_filtered'] = True
            rec['filter_reason'] = 'source_text' if text_filtered else 'high_frequency'
        rec['head'] = doc['full_header'][0]
        rec['src'] = doc['source'][0]
        if local:
            # The filename, for the row's shelfmark; only the regular LOCAL schema has it.
            try:
                shelf = doc['shelfmark']
                rec['shelfmark'] = shelf[0] if shelf else ''
            except (KeyError, IndexError, TypeError):
                rec['shelfmark'] = ''
        rec['content'] = content
        rec['matches'].append(orig.span())
        rec['src_indices'].update(range(token_idx, token_idx + chunk_size))
        rec['patterns'].add(regex.pattern)
        # chunk_hits: (chunk_index, chunk_text, score, snippet), the snippet a 60-character
        # window around the match (parallels JSON matches[*].manuscript_snippet). Tantivy can
        # return one uid twice from different segments: the highest score per (chunk, snippet)
        # is kept. chunk_count is derived from the distinct chunk texts in build_items.
        try:
            m_s, m_e = orig.span()
            snip = (content[max(0, m_s - 60):m_s] + f"*{content[m_s:m_e]}*"
                    + content[m_e:min(len(content), m_e + 60)])
        except MemoryError:
            raise
        except Exception:
            snip = ''
        seen = rec.setdefault('_chunk_hit_keys', {})
        key = (chunk_index, snip)
        existing = seen.get(key)
        new_score = float(score)
        if existing is None:
            seen[key] = len(rec['chunk_hits'])
            rec['chunk_hits'].append((chunk_index, ' '.join(chunk), new_score, snip))
        elif new_score > rec['chunk_hits'][existing][2]:
            rec['chunk_hits'][existing] = (chunk_index, ' '.join(chunk), new_score, snip)
        # Boundary-crossing matches: each boundary counted once.
        if crossed_bounds:
            rec['boundary_chunk_scores'].append(score)
            rec['crossed_boundaries'].update(crossed_bounds)
        return uid

    @bounded_search
    def search_composition_logic(self, full_text, chunk_size, max_freq, mode, filter_text=None, progress_callback=None,
                                   boundary_mode='full', boundary_delimiter='\n', boundary_boost=1.5,
                                   min_boundary_matches=0, min_delimiter_distance=3,
                                   restrict_sys_ids: set = None,
                                   corpus_scope: str = 'genizah'):
        """
        Scans composition chunks against the index.
        Returns aggregated results with WIDE source context.

        Boundary Search Modes:
        - 'full': Regular search, track boundary matches for display
        - 'boundary': Only return results with boundary-crossing matches
        - 'combined': Full search with score boost for boundary matches

        corpus_scope selects which index loop runs —
        'genizah' (Genizah Tantivy loop only), 'local' (regular My-Library index
        only), or 'all' (both, merged into the same doc_hits accumulator — NOT RRF).

        Standard composition queries the
        REGULAR My-Library index (self.local_searcher), the same index regular
        search scope=Local uses — NOT the LAB side-index. The LAB side-index is
        opt-in via Lab Mode (LabEngine.lab_composition_search). The default path
        has no weights-hash / no staleness; an empty LOCAL result is just "no
        results" (no staleness banner).

        'partial' is True when the run may have missed matches: Stop ended it
        ('cancelled'), or a word had more spellings within the variant settings
        than a chunk's query holds, so pages only the others reach were not
        searched ('capped', the cut-off signal execute_search reports as "N+").
        """
        # The cut-off signal of this run only: what an earlier search on this
        # thread left there must not mark it (execute_search drains it the same way).
        consume_last_search_cutoff()
        # Fail CLOSED — never expose LOCAL on a bad value.
        if corpus_scope not in ('genizah', 'local', 'all'):
            corpus_scope = 'genizah'
        _local_lab_stale = False  # Default so EVERY return path carries it

        # 1. Tokenize: points stripped, a maqaf/paseq/sof pasuq separates two words;
        # positions index full_text, for preserving formatting.
        from shared.composition_windows import composition_tokens, plan_standard  # noqa: PLC0415
        tokens, token_positions = composition_tokens(full_text)

        # Strip nikud from filter text for consistent matching
        if filter_text:
            filter_text = strip_nikud(filter_text)

        # Window placement: shared/composition_windows.py. A text shorter
        # than chunk_size is one window of all its words; under two words
        # nothing is searched. Either way the result says so.
        window_plan, min_boundary_matches, composition_notices = plan_standard(
            tokens, chunk_size, boundary_mode, min_boundary_matches)
        if not window_plan.starts:
            return {'main': [], 'filtered': [], 'partial': False, 'boundary_stats': None,
                    'corpus_scope': corpus_scope, 'local_lab_stale': _local_lab_stale,
                    'effective_chunk_size': None,
                    'composition_notices': composition_notices}
        chunk_size = window_plan.size

        # Get boundary stats (includes parsed boundaries to avoid double parsing)
        from genizah_core import get_boundary_stats, get_crossed_boundaries  # noqa: PLC0415 -- lazy
        # Words counted as composition_tokens reads them (get_boundary_stats, lab=False).
        boundary_stats = get_boundary_stats(full_text, boundary_delimiter, chunk_size, min_delimiter_distance)
        boundaries = boundary_stats.get('boundaries', [])

        # Build chunks with boundary tracking
        chunks_data = []
        for i in window_plan.starts:
            crossed_bounds = get_crossed_boundaries(i, i + chunk_size, boundaries)
            chunks_data.append((i, tokens[i:i + chunk_size], crossed_bounds))

        # Single map for all results - track filtering status per uid
        doc_hits = defaultdict(lambda: {
            'head': '', 'src': '', 'content': '', 'matches': [], 'src_indices': set(),
            # Carry the LOCAL doc's shelfmark (filename)
            # so build_items can emit it for the comp display. Empty for Genizah hits.
            'shelfmark': '',
            'patterns': set(), 'boundary_chunk_scores': [], 'crossed_boundaries': set(),
            # chunk_hits: per-chunk attribution mirrors lab_composition_search
            # at line 1366. Same tuple shape (chunk_index, chunk_text, score, snippet)
            # so shared.search_serializer consumes both producers uniformly.
            # chunk_count is derived from chunk_hits at build_items time via
            # _count_unique_chunks() so it reflects unique source-chunk contents,
            # not raw Tantivy hits (matters when source repeats a phrase).
            'chunk_hits': [],
            'is_filtered': False  # True if ANY match came from filtered chunk
        })

        total_chunks = len(chunks_data)
        was_cancelled = False

        # Pre-compute allowed unique_ids for fast O(1) filtering
        restrict_uids = None
        _sid_restriction = None
        if restrict_sys_ids is not None:
            browse_map = self._load_browse_map()
            restrict_uids = set()
            for sid in same_manuscript.both_records(restrict_sys_ids):
                for page in browse_map.get(sid, []):
                    restrict_uids.add(page['uid'])
            # In the query at any size. Above 500 manuscripts this was left out (the
            # OR of phrases was too slow): each chunk's 50 hits came from the whole
            # corpus and were filtered afterwards, so a narrow filter found almost
            # nothing in its own manuscripts (main search had the same).
            _sid_restriction = self._restriction_query(restrict_sys_ids, pages_only=True)

        # COMPOSITION_PHRASE_CANDIDATES_ENABLED: each chunk's candidates, reading, frequency
        # and filter come from shared/composition_phrase.py (None: the switch is off).
        from shared import composition_phrase as _phrase_mod  # noqa: PLC0415 -- lazy
        _phrase_run = (_phrase_mod.Run(self, mode, max_freq, restrict_uids, _sid_restriction,
                                       progress_callback, total_chunks, chunk_size)
                       if _phrase_mod.applies(mode) else None)

        # Build per-chunk plans ONCE for both index loops.
        # Each _ChunkPlan carries both flavor query strings (Genizah raw +
        # LOCAL diacritic-folded) and both compiled regexes.  Both loops then
        # consume the same plans rather than re-deriving them independently.
        # A plan is built when its chunk is first reached, after that chunk's
        # progress checkpoint: an Extended or Maximum chunk regex takes seconds to
        # compile, and building them all first ran past the worker's time limit
        # with no checkpoint (0-1 results, or the worker killed).
        # build_tantivy_query / build_regex_pattern are called once per
        # (chunk x flavor) — for corpus_scope='all' that is the same 2*N as base
        # (the two flavors genuinely differ: LOCAL folds diacritics).
        # Each flavor's build is GATED on the same
        # predicate as its consuming loop, so a scoped run (incl. the default
        # corpus_scope='genizah') no longer builds the unused opposite flavor —
        # restoring base behavior, where each build lived inside its own loop.
        _cs_field = 'content_search' if getattr(self, '_has_content_search', False) else None
        _local_has_cs_prepass = getattr(self, "_local_has_content_search", False)
        # Predicates mirror the Genizah loop gate (corpus_scope != 'local') and the
        # LOCAL block gate (corpus_scope != 'genizah' + local index present +
        # is_searchable) below.  (`not was_cancelled` is intentionally omitted: it
        # can only flip mid-Genizah-loop; in that rare cancel case the LOCAL loop
        # is skipped anyway, so the LOCAL flavors built are simply unused.)
        _do_genizah_pp = (corpus_scope != 'local')
        _scl_tab_pp = self._my_library_tab_ref() if getattr(self, "_my_library_tab_ref", None) is not None else None
        _scl_is_searchable_pp = getattr(_scl_tab_pp, "is_searchable", True) if _scl_tab_pp is not None else True
        _do_local_pp = (corpus_scope != 'genizah'
                        and getattr(self, 'local_searcher', None) is not None
                        and getattr(self, 'local_index', None) is not None
                        and _scl_is_searchable_pp)
        chunk_plans = [None] * len(chunks_data)

        def _chunk_plan(index):
            if chunk_plans[index] is not None:
                return chunk_plans[index]
            token_idx_pp, chunk_pp, chunk_crossed_pp = chunks_data[index]
            # Genizah flavor: raw chunk, with content_search_field if available
            if _do_genizah_pp:
                _genizah_q_str = (None if _phrase_run is not None else
                                  self.build_tantivy_query(chunk_pp, mode, content_search_field=_cs_field))
                _genizah_regex = self.build_regex_pattern(chunk_pp, mode, 0)
            else:
                _genizah_q_str = None
                _genizah_regex = None
            # LOCAL flavor: diacritic-folded chunk for compat
            if _do_local_pp:
                if _local_has_cs_prepass and mode != 'Regex':
                    _local_chunk_q = [strip_search_diacritics(_w) for _w in chunk_pp]
                else:
                    _local_chunk_q = chunk_pp
                _local_q_str = (None if _phrase_run is not None else
                                self.build_tantivy_query(_local_chunk_q, mode))
                _local_regex = self.build_regex_pattern(_local_chunk_q, mode, 0)
            else:
                _local_chunk_q = chunk_pp
                _local_q_str = None
                _local_regex = None
            chunk_plans[index] = _ChunkPlan(
                token_idx=token_idx_pp,
                chunk=chunk_pp,
                chunk_crossed_bounds=chunk_crossed_pp,
                genizah_query_str=_genizah_q_str,
                compiled_regex_genizah=_genizah_regex,
                local_query_str=_local_q_str,
                compiled_regex_local=_local_regex,
                local_chunk_q=_local_chunk_q,
            )
            return chunk_plans[index]

        # 2. Scan chunks (wrapped in try/except to support partial results on cancel)
        try:
          # Gate the Genizah Tantivy loop — skipped on a LOCAL-only run.
          # doc_hits/was_cancelled/total_chunks are initialized ABOVE this branch,
          # so a corpus_scope='local' run never NameErrors on a loop-local variable.
          if corpus_scope != 'local':
            last_tick = time.monotonic()
            for i in range(total_chunks):
                if progress_callback:
                    progress_callback(i, total_chunks)
                    last_tick = time.monotonic()
                plan = _chunk_plan(i)
                token_idx = plan.token_idx
                chunk = plan.chunk
                chunk_crossed_bounds = plan.chunk_crossed_bounds

                # Consume the Genizah-flavor query + regex
                t_query = plan.genizah_query_str
                regex = plan.compiled_regex_genizah
                if not regex: continue

                # Check: Is phrase in "Filter Text"?
                is_text_filtered = False
                if filter_text:
                    if regex.search(filter_text):
                        is_text_filtered = True

                try:
                    if _phrase_run is not None:
                        _phrase_mod.collect_chunk(self, doc_hits, _phrase_run, i, plan, regex,
                                                  is_text_filtered)
                        continue
                    # Search index
                    query = self.index.parse_query(t_query, ["content"])
                    if _sid_restriction is not None:
                        query = tantivy.Query.boolean_query([(tantivy.Occur.Must, query),
                                                             (tantivy.Occur.Must, _sid_restriction)])
                    hits = self.searcher.search(query, 50).hits

                    is_freq_filtered = len(hits) > max_freq

                    for score, doc_addr in hits:
                        # Within a chunk too, while its documents are slow to check:
                        # one Extended chunk's 50 hits took 198 s (2026-10-11).
                        if progress_callback and time.monotonic() - last_tick >= _PROGRESS_TICK_SECONDS:
                            progress_callback(i, total_chunks)
                            last_tick = time.monotonic()
                        doc = self.searcher.doc(doc_addr)
                        if misbound_document(doc):
                            continue

                        # Pre-search filter: skip manuscripts outside the restrict set
                        if restrict_uids is not None:
                            if doc['unique_id'][0] not in restrict_uids:
                                continue

                        content = doc['content'][0]

                        # Bracket handling: strip brackets for bracket-free
                        # queries; preserve for bracket-containing queries
                        # (user pasted text with literal brackets).
                        match_content = content if _query_has_brackets(' '.join(chunk)) else _strip_brackets(content)

                        # Verify exact Regex match. Both searches complete BEFORE
                        # the row is touched: a Stop landing between them must not
                        # leave a row without spans that build_items would emit
                        #.
                        _sm = regex.search(match_content)
                        if _sm:
                            self._record_composition_match(
                                doc_hits, doc, content, match_content, _sm, regex=regex, chunk_index=i, chunk=chunk,
                                token_idx=token_idx, chunk_size=chunk_size, score=score,
                                crossed_bounds=chunk_crossed_bounds, text_filtered=is_text_filtered,
                                freq_filtered=is_freq_filtered)
                except (SearchBudgetExceeded, InterruptedError):
                    # InterruptedError is an OSError: the handler below would eat a stop.
                    raise
                except MemoryError:
                    raise
                except Exception as e:
                    LAB_LOGGER.warning(f"Failed composition chunk processing at token {token_idx}: {e}")
        except InterruptedError:
            was_cancelled = True

        # LOCAL source of standard composition:
        # Standard (Lab-Mode-OFF) composition queries the REGULAR My-Library
        # index (self.local_searcher / self.local_index) — the SAME index that
        # regular search scope=Local uses — NOT the LOCAL LAB side-index. The LAB
        # side-index is opt-in ("Lab Mode") only; routing the default path through
        # it returned nothing when the user had never built a LAB index. The regular
        # LOCAL schema (shared/local_indexer.build_local_schema) carries
        # content/unique_id/full_header/source/content_head/content_tail — every
        # field this hook reads — so the doc-field reads are unchanged.
        #
        # Lab Mode composition (LabEngine.lab_composition_search) is UNCHANGED and
        # keeps using the LAB side-index + its own freshness/staleness. The default
        # path has NO weights-hash and NO staleness concept: an empty LOCAL result
        # is treated exactly like an empty Genizah result ("no results"), with no
        # staleness banner.
        #
        # Fallback semantics preserved: the outer try/except below guarantees
        # LOCAL never breaks standard Composition Search.
        # The regular index has no staleness — the standard
        # path never reports stale. (Lab-Mode staleness is handled in
        # lab_composition_search only.) Keep the per-run key for the result payload.
        _local_lab_stale = False
        # Enter the LOCAL block IFF the
        # pre-pass actually built the LOCAL-flavor query/regex (`_do_local_pp` —
        # the SAME snapshot of corpus_scope != 'genizah' + local index present +
        # is_searchable used above to decide the build), so build and consume can
        # never disagree.  Re-reading mutable availability HERE (as before) could
        # diverge from the pre-pass: if it flipped absent->present mid-search (a
        # MyLibraryTab rebuild completing on another thread) this loop would enter
        # and consume None plans, silently dropping every LOCAL hit.  (A
        # present->absent flip is still handled by the inner None-guard below.)
        if not was_cancelled and _do_local_pp:
            _plan_error = None
            try:
                _local_index_scl = self.local_index
                _local_searcher_scl = self.local_searcher
                # Parity with the regular LOCAL path (_query_local_index)
                # — when the diacritic-folded content_search field exists, fan
                # field-less chunk terms across it too so צמאן/צ'מאן reach צ̇מאן in
                # LOCAL composition/parallels, not just regular LOCAL search.
                _local_has_cs_scl = getattr(self, "_local_has_content_search", False)
                _local_fields_scl = ["content", "content_head", "content_tail"]
                if _local_has_cs_scl:
                    _local_fields_scl.append("content_search")
                if _local_index_scl is not None and _local_searcher_scl is not None:
                    # Consume the chunk plans (built by the Genizah
                    # loop, or here on a LOCAL-only run) instead of re-deriving
                    # query/regex per chunk.  The diacritic-folded local_query_str /
                    # compiled_regex_local have the fold already applied.
                    _total_scl = len(chunk_plans)
                    for _i_scl in range(_total_scl):
                        # Every chunk, no modulo: one chunk is a parse_query + a
                        # 50-hit search + up to 50 materializations, far too coarse
                        # to skip. Outside the per-chunk try below, whose broad
                        # handler would swallow the cancel.
                        if progress_callback:
                            try:
                                progress_callback(_i_scl, _total_scl)
                            except (InterruptedError, KeyboardInterrupt):
                                raise
                            except MemoryError:
                                raise
                            except Exception:
                                pass  # progress is advisory; cancellation is not
                        try:
                            _plan_scl = _chunk_plan(_i_scl)
                        except (InterruptedError, SearchBudgetExceeded, MemoryError):
                            raise
                        except Exception as _exc:
                            # Raised after this block, which would log it and report
                            # empty results: a chunk that cannot be prepared fails the
                            # search, as it did when all were prepared first.
                            _plan_error = _exc
                            break
                        _token_idx_scl = _plan_scl.token_idx
                        _chunk_scl = _plan_scl.chunk
                        _chunk_crossed_scl = _plan_scl.chunk_crossed_bounds
                        _chunk_q_scl = _plan_scl.local_chunk_q
                        _t_query_scl = _plan_scl.local_query_str
                        _regex_scl = _plan_scl.compiled_regex_local
                        if not _regex_scl:
                            continue
                        _is_freq_filtered_scl = False
                        _is_text_filtered_scl = False
                        if filter_text and _regex_scl.search(filter_text):
                            _is_text_filtered_scl = True
                        try:
                            if _phrase_run is not None:
                                _phrase_mod.collect_chunk(self, doc_hits, _phrase_run, _i_scl, _plan_scl,
                                                          _regex_scl, _is_text_filtered_scl, local=True)
                                continue
                            # Mirror _query_local_index's metacharacter-strip
                            # fallback (v7.16 load-bearing fix): Tantivy's parser
                            # chokes on the geresh in אמ' / gershayim in רמב"ם and
                            # the whole LOCAL search returned 0. Strip the syntax
                            # metacharacters and re-parse; the regex filter below
                            # still enforces the precise match.
                            try:
                                _query_scl = _local_index_scl.parse_query(
                                    _t_query_scl, _local_fields_scl
                                )
                            except (ValueError, Exception):
                                _safe_scl = re.sub(
                                    r"[+\-&|!(){}\[\]^\"~*?:\\/']", " ", _t_query_scl
                                ).strip()
                                if not _safe_scl:
                                    continue
                                _query_scl = _local_index_scl.parse_query(
                                    _safe_scl, _local_fields_scl
                                )
                            _hits_scl = _local_searcher_scl.search(_query_scl, 50).hits
                            _is_freq_filtered_scl = len(_hits_scl) > max_freq
                            for _score_scl, _doc_addr_scl in _hits_scl:
                                _doc_scl = _local_searcher_scl.doc(_doc_addr_scl)
                                _content_scl = _doc_scl['content'][0]
                                _match_content_scl = (
                                    _content_scl
                                    if _query_has_brackets(' '.join(_chunk_scl))
                                    else _strip_brackets(_content_scl)
                                )
                                _sm_scl = _regex_scl.search(_match_content_scl)
                                if _sm_scl:
                                    self._record_composition_match(
                                        doc_hits, _doc_scl, _content_scl, _match_content_scl, _sm_scl, regex=_regex_scl,
                                        chunk_index=_i_scl, chunk=_chunk_scl, token_idx=_token_idx_scl,
                                        chunk_size=chunk_size, score=_score_scl, crossed_bounds=_chunk_crossed_scl,
                                        text_filtered=_is_text_filtered_scl, freq_filtered=_is_freq_filtered_scl,
                                        local=True)
                        except (SearchBudgetExceeded, InterruptedError):
                            # A Stop raised inside a native match call must reach the
                            # outer handler (partial=True), not be dropped here.
                            raise
                        except MemoryError:
                            raise
                        except Exception:
                            pass
            except InterruptedError:
                # MUST precede the broad handler AND must set the flag: otherwise
                # the returned payload's 'partial' key reports False for a run the
                # user cancelled — a lie, not just a missing detail.
                was_cancelled = True
            except SearchBudgetExceeded:
                raise
            except MemoryError:
                raise
            except Exception as _scl_exc:
                LAB_LOGGER.warning(
                    "search_composition_logic: LOCAL (regular-index) scan failed: %r", _scl_exc
                )
            if _plan_error is not None:
                raise _plan_error

        if _phrase_run is not None:
            _phrase_mod.finalize(doc_hits, _phrase_run)

        # 3. Build results with Wide Context
        def build_items(hits_dict):
            final_items = []

            for uid, data in hits_dict.items():
                src_indices = sorted(list(data['src_indices']))
                src_snippets = []

                if src_indices:
                    # A. Group nearby indices
                    clusters = []
                    if src_indices:
                        curr_cluster = [src_indices[0]]
                        for idx in src_indices[1:]:
                            if idx - curr_cluster[-1] < 60:
                                curr_cluster.append(idx)
                            else:
                                clusters.append(curr_cluster)
                                curr_cluster = [idx]
                        clusters.append(curr_cluster)

                    # B. Build text for each cluster - preserve original formatting
                    for cl in clusters:
                        start_ctx = max(0, cl[0] - 200)
                        end_ctx = min(len(tokens), cl[-1] + 201)

                        cl_set = set(cl)

                        # Get character positions from token_positions
                        char_start = token_positions[start_ctx][0]
                        char_end = token_positions[end_ctx - 1][1]

                        # Extract original text with formatting preserved
                        original_snippet = full_text[char_start:char_end]

                        # Insert highlight markers for matched words (work backwards to preserve positions)
                        # Build list of (offset_in_snippet, word_start, word_end) for matched words
                        highlights = []
                        for k in range(start_ctx, end_ctx):
                            if k in cl_set:
                                word_char_start = token_positions[k][0] - char_start
                                word_char_end = token_positions[k][1] - char_start
                                highlights.append((word_char_start, word_char_end))

                        src_snippets.append(
                            mark_word_highlights(original_snippet, highlights))

                spans = sorted(data['matches'], key=lambda x: x[0])
                merged = []
                if spans:
                    curr_s, curr_e = spans[0]
                    for s, e in spans[1:]:
                        if s <= curr_e + 20: curr_e = max(curr_e, e)
                        else: merged.append((curr_s, curr_e)); curr_s, curr_e = s, e
                    merged.append((curr_s, curr_e))

                base_score = sum(e-s for s,e in merged)

                # Calculate boundary match quality and final score
                from genizah_core import calculate_boundary_quality, calculate_final_score_with_boost  # noqa: PLC0415 -- lazy
                boundary_chunk_scores = data.get('boundary_chunk_scores', [])
                has_boundary_matches = len(boundary_chunk_scores) > 0
                boundary_quality = calculate_boundary_quality(boundary_chunk_scores)

                # Apply score boost in combined mode
                if boundary_mode == 'combined' and has_boundary_matches:
                    final_score = calculate_final_score_with_boost(
                        base_score, boundary_quality, has_boundary_matches, boundary_boost
                    )
                else:
                    final_score = base_score

                # Calculate normalized boundary quality
                boundary_quality_normalized = 0.0
                if has_boundary_matches and base_score > 0:
                    boundary_quality_normalized = min(boundary_quality / base_score, 1.0)

                ms_snips = []
                for s, e in merged:
                    ms_snips.append(build_marked_composition_fragment(
                        data['content'], s, e))

                combined_pattern = "|".join(list(data['patterns'])) if data.get('patterns') else ""

                final_items.append(shown_row({
                    'score': base_score,
                    'final_score': final_score,
                    'uid': uid,
                    'raw_header': data['head'],
                    'src_lbl': data['src'],
                    # Per-item shelfmark (filename) for
                    # LOCAL comp hits; empty for Genizah (UI computes Genizah
                    # shelfmark from raw_header via the Genizah meta path).
                    'shelfmark': data.get('shelfmark', ''),
                    'source_ctx': "\n\n".join(src_snippets),
                    'text': "\n...\n".join(ms_snips),
                    'highlight_pattern': combined_pattern,
                    # Boundary metadata
                    'has_boundary_matches': has_boundary_matches,
                    'boundary_match_count': len(data.get('crossed_boundaries', set())),
                    'boundary_quality': boundary_quality_normalized,
                    # chunk_count is derived from unique chunk_hits contents,
                    # not raw Tantivy hits, so repeated source phrases and
                    # cross-segment duplicates don't inflate the user-facing
                    # `min chunks` filter. chunk_hits remains the list of
                    # (chunk_index, chunk_text, score, ms_snip) tuples for
                    # serialize_parallels_payload matches[].
                    'chunk_count': _count_unique_chunks(data.get('chunk_hits', [])),
                    'chunk_hits': data.get('chunk_hits', []),
                    # Filtering flag and reason
                    'is_filtered': data.get('is_filtered', False),
                    'filter_reason': data.get('filter_reason', '')
                }))
                if '_first_match' in data:
                    # A whole-manuscript / part doc: its uid (sys:/part:) and header (its
                    # first page) stay as they were -- the web page and the desktop tell
                    # these rows apart by the uid. The page its first match starts on, or
                    # None when its boundaries do not place it, is what a client is given
                    # (search_serializer: the uid /api/browse takes, and the locator).
                    page = data['_first_match'][1] or {}
                    final_items[-1]['match_page_uid'] = page.get('uid') or None
                    final_items[-1]['match_page_header'] = page.get('full_header') or None

            # Sort by final_score in combined mode, otherwise by base score
            if boundary_mode == 'combined':
                final_items.sort(key=lambda x: x.get('final_score', x['score']), reverse=True)
            else:
                final_items.sort(key=lambda x: x['score'], reverse=True)

            return final_items

        # Build all items from single map, then separate by filter status
        all_items = build_items(doc_hits)

        # Apply boundary mode filtering first
        if boundary_mode == 'boundary':
            all_items = [item for item in all_items if item.get('has_boundary_matches', False)]

        # Apply min_boundary_matches filter
        # In 'full' mode, this acts as min chunk hits (total matching chunks per document)
        # In 'boundary'/'combined' modes, this filters on actual boundary crossings
        if min_boundary_matches > 0:
            if boundary_mode == 'full':
                all_items = [item for item in all_items if item.get('chunk_count', 0) >= min_boundary_matches]
            else:
                all_items = [item for item in all_items if item.get('boundary_match_count', 0) >= min_boundary_matches]

        # Separate into main and filtered lists
        main_list = [item for item in all_items if not item.get('is_filtered', False)]
        filtered_list = [item for item in all_items if item.get('is_filtered', False)]

        if was_cancelled:
            # Stopped (Stop, or the website's time limit): the cut-off signal agrees
            # with 'partial', as execute_search's does.
            _note_search_cutoff(interrupted=True)
        # A word's spellings cut (build_tantivy_query takes a word's first 200, the
        # regex its first 8,000; _variants_noting_cutoff notes the cut): pages only
        # the others reach were not searched, so the run is partial, as the main
        # search says "N+" (D8). Read, not cleared: the caller may read it too.
        capped = bool((getattr(_LAST_SEARCH_CUTOFF, 'value', None) or {}).get('capped'))

        return {'main': main_list, 'filtered': filtered_list,
                'partial': was_cancelled or capped,
                # Which of the two: Stop, or spellings (and so pages) left out.
                'cancelled': was_cancelled, 'capped': capped,
                'boundary_stats': boundary_stats,
                # Per-run scope + staleness verdict.
                'corpus_scope': corpus_scope, 'local_lab_stale': _local_lab_stale,
                'effective_chunk_size': chunk_size,
                'composition_notices': composition_notices}

    def group_pages_by_manuscript(self, pages_list):
        """Aggregate individual page results into manuscript-level items.

        Groups by Codicological Part (Neubauer) when available, otherwise by System ID.
        """
        grouped = defaultdict(list)
        part_info = {}  # Track Part metadata for grouped items

        # 1. Bucket pages by Part ID (if available) or System ID
        for p in pages_list:
            sid, _ = self.meta_mgr.parse_header_smart(p['raw_header'])
            if sid:
                # Check if this folio belongs to a Part
                part_id = self.meta_mgr.get_part_for_folio(sid)
                if part_id:
                    # Group by Part ID
                    grouped[f"PART:{part_id}"].append(p)
                    if part_id not in part_info:
                        part_info[part_id] = {
                            'part_id': part_id,
                            'folios': set()
                        }
                    part_info[part_id]['folios'].add(sid)
                else:
                    grouped[sid].append(p)
            else:
                # Fallback for pages without valid ID (should be rare)
                grouped["UNKNOWN"].append(p)

        manuscripts = []

        for group_key, pages in grouped.items():
            if not pages: continue

            # Filter out continuous document results (sys:/part:) - they use wrong
            # raw_header (first page's header instead of actual match location).
            # Individual page results are more accurate.
            page_results = [p for p in pages if not str(p.get('uid', '')).startswith(('sys:', 'part:'))]
            continuous_results = [p for p in pages if str(p.get('uid', '')).startswith(('sys:', 'part:'))]

            # Use page results if available, otherwise fall back to continuous
            pages = page_results if page_results else continuous_results

            # Deduplicate pages within this group: the same page can arrive
            # from V0.7 and V0.8. The key is the page's full identity, (sys_id,
            # image set, page number) -- both transcription files carry all
            # three. Keying on the page number alone collapsed different images
            # that share it: the same P in two image sets (IEs) of one
            # manuscript, or in two catalogue records grouped into one Part.
            p_num_best = {}
            for p in pages:
                page_sid, p_num = self.meta_mgr.parse_header_smart(p['raw_header'])
                if p_num and p_num != "Unknown":
                    ie_id = self.meta_mgr.parse_full_id_components(p['raw_header'])['ie_id']
                    key = (page_sid, ie_id, p_num)
                    if key not in p_num_best or p['score'] > p_num_best[key]['score']:
                        p_num_best[key] = p
                else:
                    # Pages without valid p_num: use uid as fallback key
                    uid_key = f"_uid_{p.get('uid', id(p))}"
                    if uid_key not in p_num_best or p['score'] > p_num_best[uid_key]['score']:
                        p_num_best[uid_key] = p
            pages = list(p_num_best.values())

            # Aggregate Score
            total_score = sum(p['score'] for p in pages)

            # Use the highest-scoring page as representative
            pages.sort(key=lambda x: x['score'], reverse=True)
            rep_page = pages[0]

            # Check if this is a Part grouping
            is_part = group_key.startswith("PART:")
            if is_part:
                part_id = group_key[5:]  # Remove "PART:" prefix
                part_meta = self.meta_mgr.get_part_metadata(part_id)
                folios = self.meta_mgr.get_folios_for_part(part_id) or []

                # Get Part display name
                part_display = self.meta_mgr.codico_mgr.get_part_display_name(part_id)

                manuscript_item = {
                    'type': 'part',
                    'part_id': part_id,
                    'part_display': part_display,
                    'sys_id': folios[0] if folios else None,  # First folio as representative
                    'folios': folios,
                    'score': total_score,
                    'pages': pages,
                    'raw_header': rep_page['raw_header'],
                    'text': rep_page['text'],
                    'source_ctx': rep_page.get('source_ctx', ''),
                    'highlight_pattern': rep_page.get('highlight_pattern', ''),
                    'source_highlight_pattern': rep_page.get('source_highlight_pattern', ''),
                    'oxford_title': part_meta.get('title', '') if part_meta else '',
                    'oxford_contents': part_meta.get('contents', '') if part_meta else '',
                }
            else:
                manuscript_item = {
                    'type': 'manuscript',
                    'sys_id': group_key,
                    'score': total_score,
                    'pages': pages,
                    'raw_header': rep_page['raw_header'],
                    'text': rep_page['text'],
                    'source_ctx': rep_page.get('source_ctx', ''),
                    'highlight_pattern': rep_page.get('highlight_pattern', ''),
                    'source_highlight_pattern': rep_page.get('source_highlight_pattern', ''),
                    # Carry the representative page's source
                    # label + shelfmark (filename) so the comp UI can render LOCAL
                    # manuscript rows as filename / parent-folder (mirroring regular
                    # search) instead of the Genizah-meta "unknown".
                    'source': rep_page.get('src_lbl', ''),
                    'shelfmark': rep_page.get('shelfmark', ''),
                }
            manuscripts.append(manuscript_item)

        # Sort manuscripts by aggregated score
        manuscripts.sort(key=lambda x: x['score'], reverse=True)
        return manuscripts

    def group_by_parts_again(self, manuscripts):
        """*manuscripts* (``group_pages_by_manuscript``'s items) grouped again when one of them is
        a folio that belongs to an Oxford codicological part now: grouped before the parts were
        loaded (the desktop reads them at start, desktop/startup_work.py), each folio stood alone.
        Its pages, grouped again, give what grouping them with the parts in would have given.
        Otherwise the same list."""
        part_of = self.meta_mgr.get_part_for_folio
        if not any(item.get('type') == 'manuscript' and item.get('sys_id') and part_of(item['sys_id'])
                   for item in manuscripts or ()):
            return manuscripts
        return self.group_pages_by_manuscript(
            [page for item in manuscripts for page in item.get('pages') or ()])

    def group_composition_results(self, items, threshold=5, progress_callback=None, status_callback=None, check_cancel=None):
        # 1. Collect IDs for metadata
        ids = []
        for i in items:
            if check_cancel and check_cancel(): return None, None, None
            if i.get('type') == 'manuscript' and i.get('sys_id'):
                ids.append(i['sys_id'])
            else:
                parsed = self.meta_mgr.parse_header_smart(i['raw_header'])
                if parsed and parsed[0]: ids.append(parsed[0])

        if status_callback:
            status_callback(_tr("Fetching metadata..."))

        # Filter LOCAL `97…` sys_ids OUT of the
        # NLI/FJMS metadata fetch. A private LOCAL id is not in csv_bank, so a
        # grouped LOCAL composition run would otherwise reach the NLI network
        # path. LOCAL display data comes only from the primed filepath cache.
        from shared.local_sys_id import is_local_sys_id
        genizah_ids = [sid for sid in ids if sid and not is_local_sys_id(sid)]

        # Load metadata (fast due to previous fix)
        self.meta_mgr.batch_fetch_shelfmarks(genizah_ids, progress_callback=progress_callback, check_cancel=check_cancel)

        if status_callback:
            status_callback(_tr("Grouping results..."))

        # 2. Prepare data for sorting
        IGNORE_PREFIXES = {'קטע', 'קטעי', 'גניזה', 'לא', 'מזוהה', 'חיבור', 'פילוסופיה', 'הלכה', 'שירה', 'פיוט', 'מסמך', 'מכתב', 'ספרות', 'סיפורת', 'יפה', 'דרשות', 'פרשנות', 'מקרא', 'בפילוסופיה', 'קטעים', 'וספרות', 'מוסר', 'הגות', 'וחכמת', 'הלשון', 'פירוש', 'תפסיר', 'שרח', 'על', 'ספר', 'כתאב', 'משנה', 'תלמוד'}

        def _get_clean_words(t):
            if not t: return []
            clean = re.sub(r'[^\w]', ' ', t)
            return [w for w in clean.split() if len(w) > 1]

        def _get_signature(title_str):
            words = _get_clean_words(title_str)
            while words and words[0] in IGNORE_PREFIXES: words.pop(0)
            if not words: return None
            # Signature: First two significant words
            return f"{words[0]} {words[1]}" if len(words) >= 2 else words[0]

        # 3. New Grouping Algorithm (Dictionary Based - O(N))
        # Instead of double loop, map all items by signature

        groups_map = defaultdict(list)
        wrapped_items = []
        total_items = len(items)

        for idx, item in enumerate(items):
            # Update GUI infrequently to prevent freezing
            if progress_callback and idx % 100 == 0:
                progress_callback(idx, total_items)

            if check_cancel and check_cancel(): return None, None, None

            # Extract title
            if item.get('type') == 'manuscript' and item.get('sys_id'):
                sid = item['sys_id']
            else:
                sid, _ = self.meta_mgr.parse_header_smart(item['raw_header'])

            # The catalogue's title, not whichever one reached the NLI cache first (catalogue_first_title).
            t = self.meta_mgr.catalogue_first_title(sid).strip()
            shelfmark = (self.meta_mgr.get_shelfmark_from_header(item['raw_header'])
                         or self.meta_mgr.nli_cache.get(sid, {}).get('shelfmark', 'Unknown'))

            sig = _get_signature(t)

            w_item = {
                'item': item,
                'title': t,
                'signature': sig,
                'shelfmark': shelfmark,
                'grouped': False
            }
            wrapped_items.append(w_item)

            if sig:
                groups_map[sig].append(w_item)

        # 4. Filter groups by Threshold
        appendix = defaultdict(list)
        summary = defaultdict(list)

        for sig, group_items in groups_map.items():
            if len(group_items) > threshold:
                # Group large enough - move to appendix
                for w in group_items:
                    w['grouped'] = True
                    appendix[sig].append(w['item'])
                    summary[sig].append(w['shelfmark'])

        # 5. Create Main List (ungrouped)
        main_list = [w['item'] for w in wrapped_items if not w['grouped']]

        # Sort by score descending
        main_list.sort(key=lambda x: x['score'], reverse=True)

        # Final GUI update
        if progress_callback:
            progress_callback(total_items, total_items)

        return main_list, appendix, summary

    def get_full_text_by_id(self, uid):
        """A page's text as it is shown: corrected where a correction is in force (shared/text_corrections.py;
        ``published_text`` there gives the published one)."""
        from shared.editions_search import is_edition_uid
        if is_edition_uid(uid):
            # An edition's indexed text: from the editions index.
            if not self._edition_leaf:
                child = getattr(self, '_editions', None)
                return child.get_full_text_by_id(uid) if child is not None else None
            try:
                res = self.searcher.search(self.index.parse_query(f'unique_id:"{uid}"', ["unique_id"]), 5)
                for _score, addr in res.hits:
                    doc = self.searcher.doc(addr)
                    if doc['unique_id'][0] == uid:
                        return doc['content'][0]
            except MemoryError:
                raise
            except Exception as e:
                LOGGER.warning("Failed to retrieve edition text for uid %s: %s", uid, e)
            return None
        try:
            # An index can hold the page twice, in either order: the older V0.7 text only stands in for V0.8.
            older = None
            for _score, address in self.searcher.search(self.index.parse_query(f'unique_id:"{uid}"', ["unique_id"]), 4).hits:
                doc = self.searcher.doc(address)
                if misbound_document(doc) or self._get_field(doc, 'unique_id', [uid])[0] != uid:
                    continue
                if self._get_field(doc, 'source', [''])[0] != 'V0.7':
                    return shown(doc['content'][0])
                older = doc['content'][0] if older is None else older
            return shown(older)
        except MemoryError:
            raise
        except Exception as e:
            LOGGER.warning("Failed to retrieve full text for uid %s: %s", uid, e)
        return None

    def get_page_readings(self, uid) -> list:
        """The text of every machine reading of a page: two readings of it can stand in the
        index under one *uid*; ``get_full_text_by_id`` gives the newer."""
        try:
            hits = self.searcher.search(self.index.parse_query(f'unique_id:"{uid}"', ["unique_id"]), 8).hits
            docs = [self.searcher.doc(address) for _score, address in hits]
            return [shown(doc['content'][0]) for doc in docs if doc['unique_id'][0] == uid and not misbound_document(doc)]
        except MemoryError:
            raise
        except Exception as e:
            LOGGER.warning("Failed to retrieve the readings of uid %s: %s", uid, e)
        return []

    def get_full_text_by_header(self, full_header):
        """Fetch a page's stored `content` by its exact `full_header` value.

        The passage index
        identifies a record by the same corpus-record id the Tantivy
        `full_header` field stores verbatim (`shared/passage_corpus.py`'s
        ``==> {sys_id}_{IE..}_{P######}_{FL..} <==`` header, stripped of its
        arrows -- byte-identical to `full_header` since both are produced
        from the same source line by the same strip). This mirrors
        `get_full_text_by_id` exactly, just keyed on `full_header` instead of
        `unique_id` (a phrase query on the header field, verified elsewhere
        in this module at lines querying `full_header:"{sid}"`); a defensive
        exact-match check guards against a same-prefix collision within the
        phrase-query hit set.

        `full_header` is validated against a closed character set BEFORE it
        is interpolated into the Tantivy query string (adversarial review
        finding #6): every real header is `[A-Za-z0-9_]+` by construction
        (sys_id/IE/P/FL digits and letters joined by underscores -- see
        shared/passage_corpus.py's HEADER_RE), so a value outside that set
        cannot be a real header, and rejecting it before it reaches
        `parse_query` closes the query-injection surface a directly-crafted
        `record_id` (e.g. from a malformed or adversarial artifact) would
        otherwise open. The rejected value itself is never logged --
        untrusted input in a log line is its own hazard.
        """
        if not full_header or not re.match(r'^[A-Za-z0-9_]+$', full_header):
            LOGGER.warning(
                "get_full_text_by_header: rejecting a header outside the "
                "[A-Za-z0-9_]+ character set (value withheld)"
            )
            return None
        from shared.editions_search import parse_edition_header
        from shared.editions_indexer import edition_uid
        edition = parse_edition_header(full_header)
        if edition is not None:
            # An edition member's header names the page it is shown on, which no stored
            # header need hold: read the edition by its uid.
            sys_id, kind, eid, _page = edition
            return self.get_full_text_by_id(edition_uid(kind, eid, sys_id))
        if misbound_header(full_header):
            return None
        try:
            q = self.index.parse_query(f'full_header:"{full_header}"', ["full_header"])
            res = self.searcher.search(q, 5)
            for _score, doc_addr in res.hits:
                doc = self.searcher.doc(doc_addr)
                if doc['full_header'][0] == full_header:
                    return shown(doc['content'][0])
        except MemoryError:
            raise
        except Exception as e:
            LOGGER.warning("Failed to retrieve full text for header %s: %s", full_header, e)
        return None

    def page_count(self, sys_id) -> int:
        """How many pages the index holds of a manuscript (0 when none, or no browse map), from the
        browse map alone: no text is read. The Reading Desk's page limit counts with it
        (``shared/shelfmark_tree_limits.py::desk_pages_function``)."""
        browse_map = self._load_browse_map()
        if not browse_map or not sys_id:
            return 0
        return len(browse_map.get(sys_id) or ())

    def volume_page_counts(self, sys_id) -> dict:
        """``{ie_id: pages}``: how many pages of each volume Browse goes through, from the page map
        alone. The volume lists say it; the volume map's ``transcription_pages`` are those that had a
        transcription when it was made, and MiDRASH-v0.8 ends at a volume's 253rd image."""
        counts = {}
        for page in (self._load_browse_map() or {}).get(sys_id) or ():
            counts[page.get('ie_id')] = counts.get(page.get('ie_id'), 0) + 1
        return counts

    def page_texts(self, sys_id, limit: Optional[int] = None):
        """The texts of a manuscript's pages in the index (the first ``limit``; None: all), in the
        browse map's order (Browse's: volume by volume, each in page order, ``dedupe_browse_map``; a
        second volume's numbering starts again, so its pages are never sorted in among the first's),
        read one at a time as they are asked for. The shelf picker's details read them all, to count
        the pages with text (``shared/shelfmark_tree_details.py::read_pages``; half a millisecond a
        page, a tenth of a second for the longest manuscript). Nothing when the index has none."""
        browse_map = self._load_browse_map()
        if not browse_map or not sys_id:
            return
        pages = list(browse_map.get(sys_id) or ())
        for p in (pages if limit is None else pages[:max(0, limit)]):
            yield _page_text(self, p['uid'])['text'] or ''

    def page_at(self, sys_id, at: int) -> Optional[dict]:
        """The page at a place in a manuscript (0 the first, ``page_texts``'s order): its ``uid``,
        ``p_num`` and the manuscript's ``total_pages``, as ``get_browse_page`` gives them, with no
        text read. None when the index has no such page."""
        pages = (self._load_browse_map() or {}).get(sys_id) or ()
        if not 0 <= at < len(pages):
            return None
        return {'uid': pages[at]['uid'], 'p_num': pages[at]['p_num'], 'total_pages': len(pages)}

    def get_full_manuscript(self, sys_id):
        """Fetch ALL pages for a system ID, sorted by page number. ``reading``: the text is a
        reading's, of a page that has none of the index's own (shared/new_pages.py)."""
        browse_map = self._load_browse_map()
        if not browse_map: return []

        pages_meta = browse_map.get(sys_id, [])
        if not pages_meta: return []

        full_content = []
        for p in pages_meta:
            text = _page_text(self, p['uid'])
            if text['text']:
                parsed = self.meta_mgr.parse_full_id_components(p.get('full_header', ''))
                full_content.append({
                    'p_num': p['p_num'],
                    **text,
                    'uid': p['uid'],
                    'full_header': p.get('full_header', ''),
                    'fl_id': parsed.get('fl_id'),
                })
        return full_content

    def _get_metadata_only_browse_page(self, sys_id, p_num=None, absolute_index=None, next_prev=0):
        """Build a minimal browse result from csv_bank for records with no Tantivy text.

        Synthetic (and other metadata-only) records have no Tantivy
        pages, but enriched images can drive pagination at the UI layer. Thread
        the caller's p_num / absolute_index / direction through so Next/Prev
        and combo selection produce a moving target page that the renderer can
        clamp against the image count.
        """
        if not hasattr(self, 'meta_mgr') or not self.meta_mgr:
            return None
        shelfmark, title = self.meta_mgr.get_meta_for_id(sys_id)
        if shelfmark == 'Unknown':
            return None

        if p_num is not None:
            try:
                base_p = max(1, int(p_num))
            except (ValueError, TypeError):
                base_p = 1
        elif absolute_index is not None:
            try:
                base_p = max(1, int(absolute_index) + 1)
            except (ValueError, TypeError):
                base_p = 1
        else:
            base_p = 1

        try:
            bump = int(next_prev or 0)
        except (ValueError, TypeError):
            bump = 0

        target_p = max(1, base_p + bump)

        return {
            'uid': '',
            'p_num': target_p,
            'full_header': '',
            'text': '',
            'total_pages': 0,
            'current_idx': target_p,
            'internal_index': target_p - 1,
            'sys_id': sys_id,
            'metadata_only': True,
        }

    def get_browse_page(self, sys_id, p_num=None, next_prev=0, absolute_index=None, allow_cross=False, volume_ie=None):
        browse_map = self._load_browse_map()
        if not browse_map:
            return self._get_metadata_only_browse_page(sys_id, p_num=p_num, absolute_index=absolute_index, next_prev=next_prev)

        # Prepare ordered list for cross-manuscript navigation
        if allow_cross and (not hasattr(self, '_ordered_sys_ids') or not self._ordered_sys_ids):
            self._ordered_sys_ids = [s for s in browse_map if not same_manuscript.is_second_record(s)]

        if sys_id not in browse_map:
            return self._get_metadata_only_browse_page(sys_id, p_num=p_num, absolute_index=absolute_index, next_prev=next_prev)
        all_pages = browse_map[sys_id]
        if not all_pages:
            return self._get_metadata_only_browse_page(sys_id, p_num=p_num, absolute_index=absolute_index, next_prev=next_prev)

        # Filter to specific IE for multi-IE manuscripts
        active_ie = volume_ie
        if volume_ie:
            from genizah_core import get_volume_pages  # noqa: PLC0415 -- lazy
            pages = get_volume_pages(all_pages, volume_ie)
            if not pages:
                # Requested IE not found — fall back to all pages
                LOGGER.warning("get_browse_page: volume_ie=%s not found in %d pages for sys_id=%s. ie_ids in pages: %s",
                               volume_ie, len(all_pages), sys_id,
                               list(set(p.get('ie_id') for p in all_pages[:20])))
                pages = all_pages
                active_ie = None
            else:
                LOGGER.info("get_browse_page: volume_ie=%s filtered to %d/%d pages for sys_id=%s",
                            volume_ie, len(pages), len(all_pages), sys_id)
        else:
            pages = all_pages

        target_idx = -1
        missing_at = None  # where a p_num the map lacks would stand

        # An unreadable p_num starts at the first page (PRIORITY 3)
        try: p_val = int(p_num) if p_num is not None else None
        except (ValueError, TypeError): p_val = None

        # PRIORITY 1: Use Absolute Index if provided (Fixes duplicate page loop). Pages can come and go under
        # an index a caller kept (shared/new_pages.py): where the page there has another number, and a page has the
        # number given, that is the page.
        same = [i for i, p in enumerate(pages) if p['p_num'] == p_val] if p_val is not None else []
        if absolute_index is not None and 0 <= absolute_index < len(pages) and (not same or absolute_index in same):
            target_idx = absolute_index

        # PRIORITY 2: Search by p_num (Fallback / Initial Load)
        if target_idx == -1 and p_num is not None:
            if same and absolute_index is not None:
                target_idx = min(same, key=lambda i: (abs(i - absolute_index), -i))    # pages mostly come
            elif same:
                # A number of several volumes, the volume not said: the page it named before pages were added.
                added = new_pages.added() if len(same) > 1 else ()
                target_idx = next((i for i in same if pages[i]['uid'] not in added), same[0])

            # A missing page sits between its neighbours: shown itself, the page below
            # (the first page before the first); stepped from, see below.
            if target_idx == -1 and p_val is not None:
                missing_at = next((i for i, p in enumerate(pages) if p['p_num'] > p_val), len(pages))
                target_idx = max(0, missing_at - 1)

        # PRIORITY 3: Default to start
        if target_idx == -1: target_idx = 0

        # Calculate New Index
        if missing_at is None or not next_prev:
            new_idx = target_idx + next_prev
        else:
            # One step from a missing page lands on the nearest page that way: Previous
            # on pages[missing_at - 1], Next on pages[missing_at] (no page is skipped).
            new_idx = missing_at + next_prev - (1 if next_prev > 0 else 0)

        # Handle crossing to adjacent manuscripts when requested
        if (new_idx < 0 or new_idx >= len(pages)) and allow_cross and next_prev != 0:
            direction = 1 if next_prev > 0 else -1
            adjacent_id = self.get_adjacent_sys_id_by_file_order(sys_id, direction)
            while adjacent_id:
                if adjacent_id in browse_map and browse_map[adjacent_id]:
                    pages = browse_map[adjacent_id]
                    sys_id = adjacent_id
                    new_idx = 0 if direction > 0 else len(pages) - 1
                    break
                adjacent_id = self.get_adjacent_sys_id_by_file_order(adjacent_id, direction)
            else:
                return None

        if new_idx < 0 or new_idx >= len(pages): return None

        target_page = pages[new_idx]

        return {
            'uid': target_page['uid'],
            'p_num': target_page['p_num'],
            'full_header': target_page['full_header'],
            **_page_text(self, target_page['uid']),
            'total_pages': len(pages),
            'current_idx': new_idx + 1, # Display is 1-based
            'internal_index': new_idx,  # 0-based for logic (NEW)
            'places': page_places(pages),
            'sys_id': sys_id,
            'volume_ie': active_ie or target_page.get('ie_id'),
        }

    def get_local_browse_page(self, sys_id, p_num=None, next_prev=0,
                              absolute_index=None, allow_cross=False, volume_ie=None):
        """LOCAL analog to `get_browse_page` (folio nav for LOCAL files).

        Page identity contract:
          p_num       — physical page number in the source file.  For PDFs this is
                        the real PDF page number; blank/empty pages are skipped by
                        the indexer so the set of p_nums is SPARSE (not contiguous).
                        Example: a 1,600-page PDF with 71 blank pages has indexed
                        p_nums like {1, 2, …, 1529, 1552, …} — NOT 1..1529.
          current_idx — 0-based ordinal in the SORTED indexed page list (dense).
                        Used for prev/next boundary detection only.  The UI spinbox
                        must display p_num, not current_idx.

        Returns `{uid, p_num, full_header, text, total_pages, current_idx,
        internal_index, max_p_num, sys_id}` — same shape as `get_browse_page`
        plus `max_p_num` so the caller can set a meaningful spinbox upper bound
        for sparse files.

        Canonical img read order (tech-debt D): prefer hit['display']['img']
        over hit['img'] for Genizah hits; for LOCAL hits use p_num directly
        (see _build_local_result_dict which writes p_num into display['img']).

        Parameters mirror get_browse_page for drop-in dispatch, but LOCAL
        semantics differ:
          - allow_cross is IGNORED (no wrap, no cross-file nav)
          - volume_ie is IGNORED (LOCAL files have no volume concept)
          - absolute_index is IGNORED (p_num + current position in sorted page
            list is the authoritative navigation state for LOCAL files)

        Returns None when:
          - sys_id has no LOCAL pages in the index
          - target p_num is not found in the sorted page list (Item 5: no
            silent fallback to page 1 — let the caller preserve its current state)
          - next_prev would land outside [0, total_pages) (no wrap)

        Note: this method does NOT use the filter-out semantics.
        Browse navigation must return ALL pages of the file (user navigated
        into a specific file and wants to see ALL its pages, regardless of
        whether the search regex matches each page). Filter-out is search-only.
        """
        if self.local_searcher is None or self.local_index is None:
            return None

        # Cache the sorted page list per sys_id to avoid repeat Tantivy queries
        # on every nav click. Invalidated by reload_local_indexes().
        cache = getattr(self, "_local_pages_cache", None)
        if cache is None:
            cache = {}
            self._local_pages_cache = cache

        pages = cache.get(sys_id)
        if pages is None:
            try:
                q = self.local_index.parse_query(sys_id, ["full_header"])
                res = self.local_searcher.search(q, 5000)
            except MemoryError:
                raise
            except Exception as e:
                LOGGER.warning(
                    "get_local_browse_page: parse_query failed for %s: %s", sys_id, e
                )
                return None
            collected = []
            hits = res.hits if hasattr(res, "hits") else res
            for _score, doc_addr in hits:
                try:
                    doc = self.local_searcher.doc(doc_addr)
                    full_header = doc.get_first("full_header") or ""
                    if not full_header.startswith(f"{sys_id}_LOCAL_P"):
                        continue
                    content = doc.get_first("content") or ""
                    uid = doc.get_first("unique_id") or ""
                    try:
                        p_str = full_header.split("_LOCAL_P")[1].split("_F")[0]
                        pn = int(p_str)
                    except (ValueError, IndexError):
                        continue
                    collected.append({
                        "p_num": pn,
                        "full_header": full_header,
                        "text": content,
                        "uid": uid,
                    })
                except (KeyError, IndexError, TypeError):
                    continue
            collected.sort(key=lambda x: x["p_num"])
            pages = collected
            cache[sys_id] = pages

        if not pages:
            return None

        # max_p_num: the highest physical page number in the sorted list.
        # For sparse PDFs this is the real last-page number (e.g. 1600), NOT
        # len(pages) (e.g. 1529). Used by the caller to set spinbox maximum.
        max_p_num = pages[-1]["p_num"]

        # Determine target index.
        if p_num is None and next_prev == 0:
            target_idx = 0
        elif p_num is not None:
            # Find the current p_num in the sorted page list, then apply offset.
            # Item 5: if p_num is not in the list, return None — do NOT silently
            # fall back to page 1.  The UI caller keeps its existing spinner value.
            found_idx = next(
                (i for i, pg in enumerate(pages) if pg["p_num"] == p_num), None
            )
            if found_idx is None:
                LOGGER.debug(
                    "get_local_browse_page: p_num=%s not in index for %s — returning None",
                    p_num, sys_id,
                )
                return None
            target_idx = found_idx + next_prev
        else:
            target_idx = 0 + next_prev

        if target_idx < 0 or target_idx >= len(pages):
            return None  # No wrap at boundaries

        target = pages[target_idx]
        return {
            "uid": target["uid"],
            "p_num": target["p_num"],
            "full_header": target["full_header"],
            "text": target["text"],
            "total_pages": len(pages),
            "current_idx": target_idx + 1,    # 1-based ordinal (UI display)
            "internal_index": target_idx,      # 0-based ordinal (boundary logic)
            "max_p_num": max_p_num,            # highest physical page number
            "sys_id": sys_id,
        }

    def get_browse_page_by_fl(self, fl_id, sys_id=None):
        browse_map = self._load_browse_map()
        if not browse_map: return None

        if not fl_id:
            return None

        fl_digits = re.sub(r"\D", "", str(fl_id))
        if not fl_digits:
            return None

        def _build_fl_result(sid, all_pages, page, idx):
            """Build result dict with volume-aware page count and IE info."""
            text = _page_text(self, page['uid'])
            ie_id = page.get('ie_id') or _extract_ie_from_header(page.get('full_header', ''))
            # For multi-IE manuscripts, filter to the page's IE for correct page count
            from genizah_core import get_volume_pages  # noqa: PLC0415 -- lazy
            if ie_id:
                volume_pages = get_volume_pages(all_pages, ie_id)
                if volume_pages:
                    # Recompute index within the volume's pages
                    vol_idx = next((i for i, p in enumerate(volume_pages) if p['uid'] == page['uid']), 0)
                    return {
                        'uid': page['uid'],
                        'p_num': page['p_num'],
                        'full_header': page['full_header'],
                        **text,
                        'total_pages': len(volume_pages),
                        'current_idx': vol_idx + 1,
                        'places': page_places(volume_pages),
                        'sys_id': sid,
                        'fl_id': fl_digits,
                        'volume_ie': ie_id,
                    }
            return {
                'uid': page['uid'],
                'p_num': page['p_num'],
                'full_header': page['full_header'],
                **text,
                'total_pages': len(all_pages),
                'current_idx': idx + 1,
                'places': page_places(all_pages),
                'sys_id': sid,
                'fl_id': fl_digits,
                'volume_ie': ie_id,
            }

        # Try O(1) index lookup first
        if self._fl_id_index is not None:
            candidates = self._fl_id_index.get(fl_digits, [])
            # If sys_id is known, filter to that sys_id
            if sys_id and candidates:
                candidates = [(sid, idx) for sid, idx in candidates if sid == sys_id]
            if candidates:
                sid, idx = candidates[0]
                if sid in browse_map and idx < len(browse_map[sid]):
                    page = browse_map[sid][idx]
                    match = _FL_ID_RE.search(page.get('full_header', ''))
                    if match and match.group(1) == fl_digits:       # else the pages changed since
                        return _build_fl_result(sid, browse_map[sid], page, idx)
                    sys_id = sid

        # Fallback: linear scan (index not yet ready or FL ID not found in index)
        sys_candidates = [sys_id] if sys_id else list(browse_map.keys())

        # The index build's one compiled search (parse_full_id_components' fl_id exactly),
        # a quarter of the CPU: before the lookup is built this scans the whole map.
        search = _FL_ID_RE.search
        for sid in sys_candidates:
            if sid not in browse_map:
                continue
            pages = browse_map[sid]
            for idx, page in enumerate(pages):
                match = search(page.get('full_header', ''))
                if match and match.group(1) == fl_digits:
                    return _build_fl_result(sid, pages, page, idx)
        return None

    def get_adjacent_sys_id_by_file_order(self, current_sys_id, offset):
        """
        Returns the next/prev system ID based on the order in Transcriptions.txt.
        This relies on browse_map preserving insertion order.
        """
        # Load map if not already cached in memory for navigation
        if not hasattr(self, '_ordered_sys_ids') or not self._ordered_sys_ids:
            if not os.path.exists(Config.BROWSE_MAP):
                return None
            with open(Config.BROWSE_MAP, 'rb') as f:
                b_map = pickle.load(f)
                # list(dict.keys()) returns items in insertion order (File Order)
                self._ordered_sys_ids = list(b_map.keys())

        if not current_sys_id:
            return self._ordered_sys_ids[0] if self._ordered_sys_ids else None

        try:
            # Find current index
            # (a second record of a manuscript stands where the record with its pages does)
            curr_idx = self._ordered_sys_ids.index(same_manuscript.with_pages(current_sys_id))
            new_idx = curr_idx + offset

            # Check bounds
            if 0 <= new_idx < len(self._ordered_sys_ids):
                return self._ordered_sys_ids[new_idx]
        except ValueError:
            pass # Current ID not found in list

        return None
