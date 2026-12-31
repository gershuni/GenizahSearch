# -*- coding: utf-8 -*-
"""NLI metadata fetch, IIIF/MARC enrichment, and persistent caching.

Extracted from genizah_core.py.
genizah_core.py retains a permanent same-object re-export shim so all
existing ``from genizah_core import MetadataManager`` callers continue working.
"""

import copy
import logging
import os
import re
import threading
import time as _time
from array import array
import pickle
import requests
import xml.etree.ElementTree as ET
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor, as_completed

from shared.config import Config
from shared import same_manuscript
from shared.misbound_volumes import CORRECTIONS, corrected_manifest
from shared.upstream_fetch import MANIFEST_TIMEOUT, guarded_get
from shared.nli_circuit_breaker import (

    is_open as _nli_circuit_is_open,
    record_failure as _nli_record_failure,
    record_success as _nli_record_success,
    NLI_CONNECT_TIMEOUT,
    NLI_IIIF_READ_TIMEOUT,
    NLI_MARC_READ_TIMEOUT,
)
# The parsed MARC / manifest answers kept on disk, read by fetch_marc_data and
# fetch_iiif_manifest: a fresh copy answers in NLI's place, an old one is served
# marked stale when NLI cannot answer (the module, not its names, so a test can
# intercept it).
from shared import nli_metadata_store as _nli_store
from shared.codicological import CodicologicalManager, bodleian_cache_needs_refresh
from shared.browse_map_utils import normalize_shelfmark, natural_sort_key, _load_ie_volume_map, _strip_library_prefix
from shared.heading_shelfmark import headings as _headings
from shared.current_shelfmarks import current_shelfmark
from shared.shown_shelfmark import set_renamed, shortest as shortest_number, shown_names, shown_shelfmark
from shared.sys_id_patterns import ANY_SYS_ID_RE, CORPUS_SYS_ID_RE
from shared.text_normalize import strip_search_diacritics
from shared.url_hosts import CAMBRIDGE_HOSTS, CUDL_HOSTS, is_on_host
from shared import background_work

# One spelling for the quote marks of a Hebrew abbreviation: gershayim and the curly
# double quotes read as the ASCII double quote, geresh and the curly single quotes as
# the apostrophe.
_QUOTE_MARKS = str.maketrans({
    chr(0x05F4): '"', chr(0x201C): '"', chr(0x201D): '"',
    chr(0x05F3): "'", chr(0x2018): "'", chr(0x2019): "'",
})
# Every mark above and what strip_search_diacritics folds, to read a title without them.
_TITLE_MARKS_RE = re.compile(
    '["\'' + ''.join(chr(c) for c in (0x05F3, 0x05F4, 0x2018, 0x2019, 0x201C, 0x201D))
    + chr(0x0300) + '-' + chr(0x036F) + ']')


def _title_matcher(query, near_spellings=False, latin_near=None):
    """The test a Title search applies to a catalogue title, or None for a query
    with nothing to look for.

    A substring match, case-insensitive. A query typed WITH a quote mark is an
    abbreviation and must be found with its mark, in any spelling of the mark; a
    query typed without one also finds the abbreviation, the marks being folded out
    of the title. (The marks used to be folded out of the query alone, so a title
    holding the abbreviation was never found, and a query for it returned every
    title holding its letters in a longer word instead.) A pair of double quotes
    around the whole query is not a mark.

    *near_spellings*: each word of the query is looked for on
    its own, as typed or as one of its near spellings, every word somewhere in the
    title and in any order (``_title_near_matcher``). *latin_near*: a callable that
    returns a Latin query word's near spellings the titles hold as words
    (``MetadataManager._title_latin_near``), asked only for a Latin word that has some.
    """
    q = (query or '').lower().strip().translate(_QUOTE_MARKS)
    # Only a closed pair is a pair around the query, and it goes even when the text
    # inside holds a mark of its own. A double quote at the start alone is the title's
    # (some titles open with one) and is looked for as typed. `"word"` is read as the
    # pair, not as an open quote before an abbreviation ending in its mark: the pair
    # is what people type, and the reading still finds that abbreviation.
    if len(q) > 2 and q[0] == '"' and q[-1] == '"':
        q = q[1:-1].strip()
    if near_spellings:
        return _title_near_matcher(q, latin_near)
    folded = strip_search_diacritics(q).strip()
    if not folded:
        return None
    if '"' in q or "'" in q:
        # translate() is the slow step over ~190K titles: only for a title that holds
        # the query's longest run of letters between marks.
        piece = max(re.split('["\']', q), key=len)
        return lambda title: piece in (low := title.lower()) and q in low.translate(_QUOTE_MARKS)
    return lambda title: folded in _TITLE_MARKS_RE.sub('', title.lower())


_LATIN_WORD_RE = re.compile('[a-z]+')
# The titles' Latin words and the near spellings kept among them (MetadataManager._title_latin_near):
# one lock, a bounded cache.
_TITLE_WORDS_LOCK = threading.Lock()
_TITLE_NEAR_CACHE_SIZE = 256


def _title_word_spellings(word, latin_near=None):
    """The spellings a Title search with near spellings looks for in place of one query
    word (no quote mark in it): the word as typed first, then its near spellings
    (shared/near_spellings.py: one ו or י added or dropped inside a Hebrew word; one
    letter different in a Latin word of five letters or more, two from nine).

    A Latin word keeps only the near spellings that the titles hold as words
    (*latin_near*, a callable returning them for the word): two edits make tens of
    thousands of strings, too many to look for in every title. It is asked only for a word
    that has near spellings (``latin_distance``). A Hebrew word has a handful, looked for
    as they are; one that no title holds finds nothing.

    No final letters are folded on either side: a near spelling changes only the inside
    of the word, so each one ends with the word's own last letter, final or not, and is
    looked for as the titles write it.
    """
    from shared.near_spellings import latin_distance, near_spellings
    if _LATIN_WORD_RE.fullmatch(word):
        held = latin_near(word) if latin_near is not None and latin_distance(word) else ()
        return [word] + sorted(s for s in held if s != word)
    return [word] + sorted(s for s in near_spellings(word) if s != word)


def _title_near_matcher(q, latin_near=None):
    """``_title_matcher`` with near spellings, for *q* read as that function reads a query:
    one test per word, all of which a title must pass, in any order; None when no word has
    anything to look for.

    A word with a quote mark is an abbreviation, found with its mark in any spelling of
    the mark, as without near spellings (it has none: an abbreviation is not spelled
    plene or defective). Every other word is found with the marks folded out of the
    title, as typed or as one of its near spellings (``_title_word_spellings``).
    """
    marked, plain = [], []
    for word in q.split():
        if not strip_search_diacritics(word).strip():
            continue                      # quote marks alone: nothing to look for
        if '"' in word or "'" in word:
            # The longest run of letters first: translate() only for a title holding it.
            marked.append((max(re.split('["\']', word), key=len), word))
            continue
        spellings = _title_word_spellings(strip_search_diacritics(word), latin_near)
        if len(spellings) == 1:
            plain.append((True, spellings[0]))
        else:
            plain.append((False, re.compile('|'.join(map(re.escape, spellings)))))
    if not marked and not plain:
        return None

    def matches(title):
        low = title.lower()
        if marked:
            if not all(piece in low for piece, _ in marked):
                return False
            with_marks = low.translate(_QUOTE_MARKS)
            if not all(word in with_marks for _, word in marked):
                return False
        if plain:
            bare = _TITLE_MARKS_RE.sub('', low)
            return all((test in bare) if literal else test.search(bare) is not None
                       for literal, test in plain)
        return True
    return matches
# Credit line for images served from the Bodleian's Genizah Fragments site, in the
# form its licence requires ("Image provided by [owner]"). Both apps and the web
# attribution table import this so the wording cannot drift; it is NOT a Creative
# Commons licence, so never append a CC label to it.
OXFORD_IMAGE_CREDIT_EN = "Image provided by the Bodleian Libraries, University of Oxford"
OXFORD_GENIZAH_FRAGMENTS_URL = "https://hebrew.bodleian.ox.ac.uk/"

# An image's credit follows the server it came from in both apps:
# * a library's image from its own server (Cambridge's CUDL; JTS's, through Princeton's) names the
#   library alone -- Ktiv had no part in it;
# * NLI's image of the same leaf is Ktiv's photograph: the catalogue's credit, which names the library
#   and Ktiv ("Cambridge University Library, "Ktiv" Project, The National Library of Israel."), else
#   NLI's manifest's own.
# The cache's `attribution` is the catalogue's credit whenever there is one, so it named Ktiv under
# Cambridge's and JTS's own images.
_OWN_SERVER_LIBRARY = {'cambridge': 'CUL', 'jts': 'JTS'}


def own_server_image_credit(entry, *, provider: str = '', library_code: str = '', lang: str = 'en') -> str:
    """The credit under a library's own image of ``entry``'s manuscript (a cache entry), or '' where the
    rule above has none (Oxford, Manchester and Katz have credits of their own)."""
    entry = entry or {}
    if not entry.get('images_ext'):
        return ''
    provider = (provider or entry.get('external_provider') or '').lower()
    library = _OWN_SERVER_LIBRARY.get(provider)
    if library is None and not provider:
        from shared.cudl_identity import CAMBRIDGE_LIBRARY_CODES
        if library_code in CAMBRIDGE_LIBRARY_CODES:
            library = 'CUL'  # Cambridge's images (a CUL or Mosseri record's), the provider unwritten
    if library is None:
        return ''
    from shared.browse_map_utils import get_library_display
    return get_library_display(library, short=False, lang=lang)


# NLI's catalogue (MARC 597) names NLI twice in most of its credits ("<library>, The National Library of
# Israel. "Ktiv" Project, The National Library of Israel."): once, as Cambridge's reads.
_DOUBLED_NLI = re.compile(r',\s*The National Library of Israel\.\s*(?="Ktiv" Project, The National Library of Israel)')


def nli_image_credit(entry) -> str:
    """The credit under NLI's image of ``entry``'s manuscript: the catalogue's (the library and Ktiv, NLI
    named once), else NLI's manifest's; '' when neither is known."""
    entry = entry or {}
    credit = ((entry.get('marc') or {}).get('attribution') or '') or (entry.get('attribution_nli') or '')
    return _DOUBLED_NLI.sub(', ', credit)

# NLI's Rosetta "thumbnail" endpoint answers HTTP 200 image/png with a generic
# 94x73 "no image" placeholder (~1,615 bytes) for FL ids it will not deliver --
# since 2026-09 that includes every Bodleian-held Ktiv copy (IIIF answers 500,
# the Rosetta stream 401). A real thumbnail is always larger. Ceiling shared by
# the desktop loader; web/api.py keeps its own literal (pinned by
# tests/test_codex_review_333_round8.py) at the same value.
ROSETTA_PLACEHOLDER_MAX_BYTES = 2000


LOGGER = logging.getLogger("genizah." + __name__)

# WARNING-once flag for shelfmark_bridge import failures.
_BRIDGE_IMPORT_WARNED = False


def _warn_bridge_import_failed(exc):
    """Log shelfmark_bridge import failure at WARNING once per process (Gemini LOW)."""
    global _BRIDGE_IMPORT_WARNED
    if not _BRIDGE_IMPORT_WARNED:
        LOGGER.warning("shelfmark_bridge unavailable (degrading to v7.10 behavior): %s", exc)
        _BRIDGE_IMPORT_WARNED = True


# ---------------- Shelfmark search (search_by_meta, field 'shelfmark') ----------------
#
# A Shelfmark search used to test every catalogue record against the query, one
# normalization per record per search: 3-5 s over the 255,723 records, for a lookup
# that returns one manuscript, and in the web app that cost was paid inside a research
# worker, behind its queue. The rules are unchanged (_shelfmark_matches is the loop's
# old `matches` closure, verbatim); what changed is that the catalogue is normalized
# once into _ShelfmarkSearchIndex, which narrows a query to the records that can match
# it, and _shelfmark_matches then decides over those. Every rule's matches are among the
# candidates by construction (see _ShelfmarkSearchIndex.candidates), so the answer is
# the loop's; tests/test_shelfmark_search_path.py checks that against the loop itself.

_SHELFMARK_TOKEN_SPLIT = re.compile(r'[\s\.\-]+')
# One build at a time; a caller waiting for it makes the startup queue's build go on at its
# checkpoints instead of giving way (shared/background_work.py).
_SHELFMARK_SEARCH_BUILD = background_work.OnDemandBuild()
# Browse's resolver index (_get_shelfmark_index): one build at a time, so a Go to on the UI
# thread waits for the startup queue's build instead of making a second one.
_SHELFMARK_INDEX_BUILD = background_work.OnDemandBuild()


def _shelfmark_tokens(text):
    return [t for t in _SHELFMARK_TOKEN_SPLIT.split(text) if t]


def _shelfmark_forms(value, normalize):
    """The forms of a stored shelfmark the search rules compare:
    (lower-cased, normalized, normalized without dots, tokens of the lower-cased)."""
    val_norm = value.lower().strip()
    val_normalized = normalize(value)
    return (val_norm, val_normalized, val_normalized.replace('.', ''), _shelfmark_tokens(val_norm))


def _shelfmark_query(query, normalize):
    """The same four forms of the query (``_shelfmark_forms``; the tokens come from the
    lower-cased query, as the loop split them)."""
    q_norm = query.lower().strip()
    q_normalized = normalize(query)
    return (q_norm, q_normalized, q_normalized.replace('.', ''), _shelfmark_tokens(q_norm))


def _shelfmark_matches(forms, query):
    """Whether a stored shelfmark (its ``_shelfmark_forms``) matches a Shelfmark search
    (its ``_shelfmark_query``).

    Precise matching, to avoid false positives like 120.2 matching 120.25, with the
    normalization that lets "ts12.123" or "T-S 12 123" find "T-S 12.123": missing or
    extra spaces, dashes and dots, any case.
    """
    val_norm, val_normalized, val_nodots, val_tokens = forms
    query_norm, q_normalized, q_nodots, query_tokens = query

    # 1. Exact match (case-insensitive)
    if val_norm == query_norm:
        return True

    # 2. Exact normalized match: "ts12.123" matches "T-S 12.123"
    if val_normalized == q_normalized:
        return True

    # Dot-agnostic match: "ts12123" matches "ts12.123"
    # This allows users to type without dots and still find results
    if val_nodots == q_nodots:
        return True

    # Normalized prefix match: "ts12" matches "T-S 12.123"
    # But be careful with numeric boundaries
    if q_normalized and val_normalized.startswith(q_normalized):
        next_pos = len(q_normalized)
        if next_pos < len(val_normalized):
            next_char = val_normalized[next_pos]
            # Allow if next char is a dot (e.g., "ts12" -> "ts12.123")
            # or if it's not a digit (e.g., "ts12" -> "ts12a")
            if next_char == '.' or not next_char.isdigit():
                return True
            # If query ends with digit and value continues with digit,
            # don't immediately return - fall through to token matching
            # This allows "T-S NS 12" to match "T-S NS 120.2" via tokens
        else:
            return True

    # Also try token-based matching for partial searches
    if not query_tokens:
        return False

    # Match tokens sequentially: "t-s ns 12.4" must match tokens in order
    query_idx = 0
    val_idx = 0

    while query_idx < len(query_tokens) and val_idx < len(val_tokens):
        qt = query_tokens[query_idx]
        vt = val_tokens[val_idx]

        # Check if tokens match
        if qt == vt:
            # Exact match - advance both
            query_idx += 1
            val_idx += 1
        elif vt.startswith(qt):
            # Prefix match
            # For the LAST query token, allow numeric prefix (e.g., "12" matches "120")
            # For earlier tokens, be strict to avoid false positives
            if query_idx == len(query_tokens) - 1:
                # Last token - allow prefix match even for digits
                query_idx += 1
                val_idx += 1
            elif qt.isdigit() and vt.isdigit():
                # Not last token and both numeric - be strict
                if len(vt) > len(qt) and vt[len(qt)].isdigit():
                    val_idx += 1
                    continue
                query_idx += 1
                val_idx += 1
            else:
                query_idx += 1
                val_idx += 1
        else:
            val_idx += 1

    return query_idx == len(query_tokens)


def _shelfmark_query_is_degenerate(query):
    """A query with nothing to narrow by (empty, or only separators): the rules are
    then decided over every record, as the loop did."""
    q_norm, q_normalized, _q_nodots, query_tokens = query
    return not q_norm or not q_normalized or not query_tokens


def _prefix_range(keys, prefix):
    """[lo, hi) of the entries of the sorted list *keys* that start with *prefix*."""
    from bisect import bisect_left
    lo = bisect_left(keys, prefix)
    hi = lo
    count = len(keys)
    while hi < count and keys[hi].startswith(prefix):
        hi += 1
    return lo, hi


class _ShelfmarkSearchIndex:
    """The catalogue's shelfmarks (``shown_names``: the one shown and the one shown before
    it, where it changed) normalized once, so a Shelfmark search tests only the records
    that can match it.

    Three sorted views, one per family of rules in ``_shelfmark_matches``:

    * ``norm_keys``: the normalized shelfmarks. A record matching by normalized
      equality or by normalized prefix starts with the normalized query.
    * ``nodot_keys``: the normalized shelfmarks without dots. A record matching
      dot-agnostically equals the dotless query.
    * ``token_keys`` / ``token_ids``: every token of the lower-cased shelfmarks. A
      record matching by tokens, or by exact lower-cased equality (identical tokens),
      has, for EACH query token, a token starting with it; the query token with the
      fewest such records narrows the most.

    ``candidates`` is the union of the three, a superset of the records any rule
    matches; the rules themselves decide over it. Built from one snapshot of the
    catalogue and tied to it (``bank_id``, ``size``): a reloaded or replaced
    csv_bank gets a new index.
    """

    __slots__ = ('bank_id', 'size', 'norm_keys', 'norm_ids', 'nodot_keys', 'nodot_ids',
                 'token_keys', 'token_ids', 'alternate_hashes')

    def __init__(self, csv_bank, normalize, wanted=None):
        self.bank_id = id(csv_bank)
        self.size = len(csv_bank)
        by_norm = []
        by_nodot = []
        by_token = {}
        alternates = set()
        for n, (sys_id, data) in enumerate(list(csv_bank.items())):
            if not n & 4095:
                background_work.checkpoint(wanted)
            named, names = {}, tuple(shown_names(data))
            for value in names:
                forms = _shelfmark_forms(value, normalize)
                named.setdefault(forms[1], forms)
            if not named:
                continue
            # The record's other call numbers, as the Browse resolver reads them
            # (``_iter_shelfmark_sources``), for ``MetadataManager.has_shelfmark``
            # only: hashed, ~300,000 of them in 2.4 MB rather than their strings.
            for other in data.get('call_numbers_raw') or ():
                if isinstance(other, str) and other not in names:
                    other_norm = normalize(other)
                    if other_norm and other_norm not in named:
                        alternates.add(hash(other_norm))
            for val_normalized, forms in named.items():
                by_norm.append((val_normalized, sys_id))
                by_nodot.append((forms[2], sys_id))
            for token in {t for forms in named.values() for t in forms[3]}:
                by_token.setdefault(token, []).append(sys_id)
        by_norm.sort()
        by_nodot.sort()
        self.norm_keys = [key for key, _sid in by_norm]
        self.norm_ids = [sid for _key, sid in by_norm]
        self.nodot_keys = [key for key, _sid in by_nodot]
        self.nodot_ids = [sid for _key, sid in by_nodot]
        self.token_keys = sorted(by_token)
        self.token_ids = {token: tuple(ids) for token, ids in by_token.items()}
        self.alternate_hashes = array('q', sorted(alternates))

    def is_for(self, csv_bank):
        return self.bank_id == id(csv_bank) and self.size == len(csv_bank)

    def candidates(self, query):
        """The sys_ids a ``_shelfmark_query`` can match (a superset; see the class)."""
        from bisect import bisect_left, bisect_right
        _q_norm, q_normalized, q_nodots, query_tokens = query
        found = set()
        lo, hi = _prefix_range(self.norm_keys, q_normalized)
        found.update(self.norm_ids[lo:hi])
        lo, hi = bisect_left(self.nodot_keys, q_nodots), bisect_right(self.nodot_keys, q_nodots)
        found.update(self.nodot_ids[lo:hi])
        best = None
        for token in query_tokens:
            lo, hi = _prefix_range(self.token_keys, token)
            count = sum(len(self.token_ids[key]) for key in self.token_keys[lo:hi])
            if best is None or count < best[0]:
                best = (count, lo, hi)
        if best is not None:
            for key in self.token_keys[best[1]:best[2]]:
                found.update(self.token_ids[key])
        return found


_CUDL_LABEL_RE = re.compile(r'^\s*(?:f\.?\s*)?(\d+)\s*([rv])?\b', re.IGNORECASE)


def _parse_cudl_label(lbl):
    """Parse a CUDL canvas label → (folio_num:int|None, folio_side:'r'|'v'|None).

    Convention: a bare numeric label (no 'r'/'v' suffix) is treated as recto
    ('r'); non-numeric labels ('Binding', 'Cover', etc.) return (None, None).
    Uppercase side letters ('1R', '1V') are normalized to lowercase.

    Examples:
        '1'        → (1, 'r')   # bare numeric = recto by convention
        '1r'       → (1, 'r')
        '1v'       → (1, 'v')
        '6R'       → (6, 'r')   # uppercase normalized
        'f.2v'     → (2, 'v')
        'f. 2v'    → (2, 'v')
        'Binding'  → (None, None)
        ''         → (None, None)
        None       → (None, None)
    """
    if not lbl:
        return (None, None)
    m = _CUDL_LABEL_RE.match(str(lbl).strip())
    if not m:
        return (None, None)
    try:
        folio_num = int(m.group(1))
    except (TypeError, ValueError):
        return (None, None)
    side_raw = m.group(2)
    side = side_raw.lower() if side_raw else 'r'  # bare numeric → recto
    return (folio_num, side)


# ==============================================================================
#  NLI CROSSREF SIDECAR (lazy accessor for local image resolution)
# ==============================================================================
_nli_crossref_svc = None

def _get_crossref_service():
    """Lazy accessor for the NLI crossref sidecar service (desktop use)."""
    global _nli_crossref_svc
    if _nli_crossref_svc is None:
        try:
            from shared.nli_crossref_service import NliCrossrefService
            _nli_crossref_svc = NliCrossrefService(thread_safe=True)
        except Exception as e:
            LOGGER.warning('Failed to initialize NLI crossref service: %s', e)
    return _nli_crossref_svc


# ==============================================================================
#  FJMS SIDECAR (lazy accessor for bibliography/catalog enrichment)
# ==============================================================================
_fjms_svc = None

def _get_fjms_service():
    """Lazy accessor for the FJMS enrichment sidecar service."""
    global _fjms_svc
    if _fjms_svc is None:
        try:
            from shared.fjms_service import FjmsService
            _fjms_svc = FjmsService(thread_safe=True)
        except Exception as e:
            LOGGER.warning('Failed to initialize FJMS service: %s', e)
    return _fjms_svc


def reset_sidecar_services():
    """Close this module's own NLI crossref and FJMS connections; reopened on next use.

    The desktop data update (desktop/data_update.py) calls it before replacing those
    files -- Windows refuses to replace an open database -- and again after, so
    enrichment reads the new files (GS-89)."""
    global _nli_crossref_svc, _fjms_svc
    for svc in (_nli_crossref_svc, _fjms_svc):
        if svc is not None:
            try:
                svc.close()
            except Exception as e:
                LOGGER.warning('Closing a sidecar service failed: %s', e)
    _nli_crossref_svc = None
    _fjms_svc = None


# ------------------------------------------------------------------------------
#  Bounded, thread-safe LRU for MetadataManager.nli_cache
# ------------------------------------------------------------------------------
# Origin: a production heap re-attribution. ``self.nli_cache`` was a
# plain ``dict`` with NO eviction; on the long-running web service it accrued
# one metadata entry per unique manuscript ever browsed/enriched and never
# released them (50K+ entries and still climbing on a 3-day-old process). This
# bounds it to ``NLI_CACHE_MAX_ENTRIES`` with LRU eviction.
#
# Why a *locked* wrapper rather than the lock-free ``_bounded_cache_*`` helpers
# used for the manifest caches: nli_cache is read/written from MULTIPLE threads
# (the 2-worker ``nli_executor`` pool AND Starlette's sync-route threadpool) and
# is iterated at genizah_core.py:~5062/~5097. A plain dict's get/set are
# GIL-atomic, but an OrderedDict's ``move_to_end``/``popitem`` are not, so
# eviction under concurrency could corrupt ordering or raise. The RLock makes
# each operation atomic and ``items()``/``keys()``/``values()``/iteration return
# snapshots so concurrent writes can't raise "mutated during iteration".
#
# Pickles as a plain ``dict`` (``__reduce__``) so ``nli_cache.pkl`` keeps its
# existing on-disk format and stays loadable by the desktop app / older builds.
_NLI_CACHE_MAX_ENTRIES = max(0, int(os.environ.get('NLI_CACHE_MAX_ENTRIES', '75000')))


class _BoundedLRUCache:
    """Thread-safe, bounded, dict-like LRU.

    Implements only the ``nli_cache`` API surface actually used across both
    apps: ``in``, ``[]`` (get/set), ``.get()``, ``.items()``, ``.keys()``,
    ``.values()``, ``len()`` and iteration. ``maxsize <= 0`` disables eviction
    (unbounded — restores legacy behavior for an escape hatch).
    """

    __slots__ = ('_data', '_maxsize', '_lock', '_revision')

    def __init__(self, maxsize=_NLI_CACHE_MAX_ENTRIES, data=None):
        self._data = OrderedDict()
        self._maxsize = int(maxsize)
        self._lock = threading.RLock()
        # Counts the writes (``revision``): what is derived from the entries, such as the
        # Title search's Latin words, knows when to read them again.
        self._revision = 0
        if data:
            with self._lock:
                for key, value in data.items():
                    self._data[key] = value
                self._evict_locked()

    def _evict_locked(self):
        # Caller must hold self._lock.
        if self._maxsize > 0:
            while len(self._data) > self._maxsize:
                self._data.popitem(last=False)

    def __contains__(self, key):
        with self._lock:
            return key in self._data

    def __getitem__(self, key):
        with self._lock:
            value = self._data[key]  # raises KeyError like dict
            self._data.move_to_end(key)
            return value

    def __setitem__(self, key, value):
        with self._lock:
            self._data[key] = value
            self._data.move_to_end(key)
            self._evict_locked()
            self._revision += 1

    def get(self, key, default=None):
        with self._lock:
            if key not in self._data:
                return default
            self._data.move_to_end(key)
            return self._data[key]

    def merge_fields(self, key, fields, default=None):
        """Set ``fields`` on the entry stored under ``key`` NOW, as one locked step.

        A copy of the current entry (or of ``default`` when there is none) gets the
        fields and replaces it. A caller that read an entry, waited on the network and
        then wrote its copy back could put an older entry over one published meanwhile
        (enrich_metadata publishes whole entries); here the read and the write cannot be
        separated by another thread's write.
        """
        with self._lock:
            current = self._data.get(key)
            entry = dict(current if current is not None else (default or {}))
            entry.update(fields)
            self._data[key] = entry
            self._data.move_to_end(key)
            self._evict_locked()
            self._revision += 1
            return entry

    def items(self):
        with self._lock:
            return list(self._data.items())

    def keys(self):
        with self._lock:
            return list(self._data.keys())

    def values(self):
        with self._lock:
            return list(self._data.values())

    def __len__(self):
        with self._lock:
            return len(self._data)

    def __iter__(self):
        with self._lock:
            return iter(list(self._data.keys()))

    def __reduce__(self):
        # Serialize as a plain dict: keeps nli_cache.pkl format unchanged and
        # loadable by older builds / the desktop app.
        with self._lock:
            return (dict, (dict(self._data),))

    @property
    def maxsize(self):
        return self._maxsize

    @property
    def revision(self):
        """How many writes the cache has taken: it changes whenever an entry does."""
        return self._revision


# ==============================================================================
#  METADATA MANAGER
# ==============================================================================
# Per-operation network timeouts (seconds). Named so each remote dependency can
# be tuned independently rather than sharing one opaque literal.
MARC_FUTURE_TIMEOUT = 15          # await fetch_marc_data() future result
NLI_IIIF_FUTURE_TIMEOUT = 15      # await fetch_iiif_manifest() future result
# external IIIF manifest GET (Figgy/CUDL etc.): (connect, read), counted by the
# manifest host's breaker (shared/upstream_fetch.py, GS-111)
EXTERNAL_IIIF_HTTP_TIMEOUT = MANIFEST_TIMEOUT
# A library's image list (CUDL, Figgy) kept in memory. enrich_metadata
# downloaded it on every visit -- 0.5-1.7 s of the desktop's 0.8 s return to a manuscript
# seen a minute before (measured). The lists change rarely; a failed fetch is not kept.
EXTERNAL_IIIF_CACHE_TTL = 6 * 3600
EXTERNAL_IIIF_CACHE_MAX = 256
# How long a manuscript enriched in this process counts as fresh for Browse, which then
# shows it from memory instead of enriching again (enriched_recently).
ENRICHED_FRESH_SECONDS = 6 * 3600


class _RefusedHopResponse:
    """What ``MetadataManager._library_get`` returns for a redirect it did not follow.

    A non-success response with no body: every caller treats it as it treats a
    404 -- no circuit-breaker failure, only the per-sys_id negative cache a 404
    would set.
    """
    status_code = 0
    ok = False
    content = b''
    text = ''
    headers: dict = {}

    def json(self):
        raise ValueError('no body: the redirect was not followed')

    def close(self):
        pass


class _ShelfmarkIndex(list):
    """MetadataManager's shelfmark index, carrying the NLI-cache strings it was built from and the
    catalogue it was built from (``catalogue``: the csv_bank's id and size, and whether it had been
    read to the end, when the build began)."""

    __slots__ = ('cached_variants', 'catalogue')


# corpus_sys_ids: one thread reads the set, the others wait for it.
_CORPUS_IDS_LOCK = threading.Lock()


def _nli_images(manifest) -> list:
    """A manifest's images in the manifest's own order: page n of the texts is on its nth image. Not by
    their numbers: where the two orders differ, the page got another page's image."""
    return [{'label': label, 'url': f"{Config.NLI_IIIF_BASE}/FL{fl_id}", 'fl_id': fl_id}
            for fl_id, label in ((manifest or {}).get('canvas_map') or {}).items()]


def _in_manifest_order(entry):
    """A metadata entry from the cache file with its images as ``_nli_images`` has them: an earlier version
    kept NLI's by number, and Penn's, which are matched to them. ``canvas_map`` has the manifest's order."""
    if not isinstance(entry, dict):
        return entry
    places = {fl_id: at for at, fl_id in enumerate(entry.get('canvas_map') or ())}
    for key in ('images_nli', 'images_ext', 'images'):
        images = entry.get(key) or []
        if images and {image.get('fl_id') for image in images} == set(places):
            entry[key] = sorted(images, key=lambda image: places[image['fl_id']])
    return entry


def images_volume(system_id, entry):
    """Which volume's NLI images a metadata entry holds (the manifest's number, 1 the first); None when
    an entry of an earlier version does not say and the manuscript has several."""
    volume = entry.get('images_nli_volume')
    if volume is None and len((_load_ie_volume_map().get(same_manuscript.with_pages(system_id)) or {}).get('volumes') or ()) < 2:
        return 1
    return volume


class MetadataManager:
    def _make_session(self):
        return requests.Session()

    """Handle metadata parsing, remote retrieval, and persistent caching."""
    # The web app (web/main.py) and its research worker set this: every library
    # fetch below then follows redirects one checked hop at a time, only to the
    # library hosts (shared/puzzle_image_service.py::get_with_checked_redirects).
    # The desktop and the scripts leave it False and fetch as before.
    checked_library_fetches = False
    _csv_bank_loaded = False
    # Set by expect_catalogue: an Event, set once the expected loads of libraries.csv and the
    # Oxford parts have ended (catalogue_loads_ended). None: no load is expected.
    _catalogue_settled = None
    # The titles' Latin-letter words, the catalogue's and the NLI cache's, each with what it was
    # read from, and {query word: its near spellings among them} -- _title_latin_words.
    _title_latin_words_cache = None
    # Entries carry a Cambridge decision (shared/cudl_identity.py::entry_decision_stale).
    supports_cambridge_decision = True

    def __init__(self, *, checked_library_fetches: bool = False):
        self.checked_library_fetches = bool(checked_library_fetches)
        self.meta_map = {}
        # Bounded LRU (was an unbounded dict — see _BoundedLRUCache above).
        self.nli_cache = _BoundedLRUCache()
        self.csv_bank = {}
        # True once libraries.csv has been read to the end: until then a sys_id missing
        # from csv_bank may simply not have been reached yet.
        self._csv_bank_loaded = False
        # Set when the load of libraries.csv has ended, read or not.
        self._csv_bank_done = threading.Event()
        self._shelfmark_index = None
        # The catalogue normalized for Shelfmark searches (_ShelfmarkSearchIndex), built
        # on the first search after the load; and the NLI cache's shelfmarks normalized
        # as they are met ({sys_id: (shelfmark, forms)}), since that cache changes.
        self._shelfmark_search_index = None
        self._nli_shelfmark_forms = {}
        self.nli_executor = ThreadPoolExecutor(max_workers=2)
        self.ns = {'marc': 'http://www.loc.gov/MARC21/slim'}

        # Codicological Parts manager (Oxford Neubauer)
        self.codico_mgr = CodicologicalManager()

        # Ensure index dir exists for caches
        if not os.path.exists(Config.INDEX_DIR):
            try:
                os.makedirs(Config.INDEX_DIR)
            except Exception as e:
                LOGGER.error("Failed to create index directory for metadata at %s: %s", Config.INDEX_DIR, e)

        # Load small caches immediately
        self._load_small_caches()

    def start_background_loading(self):
        """Start loading heavy metadata resources (CSV, Maps) in background.

        The thread handles are kept so ``background_loading_finished()`` can
        say when both are done (the web's one-time gc.freeze waits for it).
        """
        self.expect_catalogue()
        self._bg_threads = [
            threading.Thread(target=self._load_heavy_caches_bg, daemon=True),
            threading.Thread(target=self._build_file_map_background, daemon=True),
        ]
        for thread in self._bg_threads:
            thread.start()

    def background_loading_finished(self):
        """True once every thread of start_background_loading() has exited.

        True when the loading was never started: there is nothing to wait for.
        A handle created but not yet started counts as pending (``is_alive()``
        is False before ``start()`` too).
        """
        return all(t.ident is not None and not t.is_alive()
                   for t in getattr(self, '_bg_threads', ()))

    def _load_small_caches(self):
        if os.path.exists(Config.CACHE_NLI):
            try:
                with open(Config.CACHE_NLI, 'rb') as f:
                    _loaded = pickle.load(f)
                # On-disk format is a plain dict; wrap into the bounded LRU.
                # (Defensive: tolerate a legacy pickled _BoundedLRUCache too.)
                # A corrected record is fetched afresh: an earlier version kept it with the printed
                # book's images, which the thumbnail and the Reading Desk take as they are.
                self.nli_cache = _BoundedLRUCache(
                    data={sid: _in_manifest_order(meta) for sid, meta in _loaded.items() if sid not in CORRECTIONS})
            except MemoryError:
                raise
            except Exception as e:
                LOGGER.warning("Failed to load NLI cache from %s: %s", Config.CACHE_NLI, e)
        if os.path.exists(Config.CACHE_META):
            try:
                with open(Config.CACHE_META, 'rb') as f: self.meta_map = pickle.load(f)
            except MemoryError:
                raise
            except Exception as e:
                LOGGER.warning("Failed to load metadata cache from %s: %s", Config.CACHE_META, e)

    def load_catalogue_now(self):
        """libraries.csv read in the calling thread (the desktop's startup queue,
        desktop/startup_work.py; the web reads it in start_background_loading). Without
        the CUDL alias index: that is built later by the queue, or by the first lookup
        that needs it (shelfmark_bridge.defer_alias_index)."""
        try:
            self._load_csv_bank(build_alias=False)
        finally:
            done = getattr(self, "_csv_bank_done", None)
            if done is not None:
                done.set()

    def load_oxford_parts_now(self):
        """The Oxford codicological parts, in the calling thread, once libraries.csv is read
        (the desktop's startup queue; ``_load_heavy_caches_bg`` on the web)."""
        try:
            self.codico_mgr.load(csv_bank=self.csv_bank)
        finally:
            event = getattr(self, '_oxford_parts_event', None)
            if event is not None:
                event.set()

    def expect_oxford_parts(self):
        """A load of the Oxford parts is coming (``load_oxford_parts_now``, the desktop's
        startup queue): ``wait_for_oxford_parts`` waits for it until it ends."""
        self._oxford_parts_event = threading.Event()

    def wait_for_oxford_parts(self, timeout=20.0):
        """True when the Oxford parts are loaded. While an expected load is under way
        (``expect_oxford_parts``), waits for it up to *timeout* seconds; otherwise at once."""
        codico = getattr(self, 'codico_mgr', None)
        event = getattr(self, '_oxford_parts_event', None)
        if event is not None and not getattr(codico, '_loaded', False):
            event.wait(timeout)
        return bool(getattr(codico, '_loaded', False))

    def _load_heavy_caches_bg(self):
        try:
            try:
                self._load_csv_bank()
            finally:
                done = getattr(self, "_csv_bank_done", None)
                if done is not None:
                    done.set()
            # Load codicological parts after CSV is ready
            self.codico_mgr.load(csv_bank=self.csv_bank)
        finally:
            self.catalogue_loads_ended()

    def expect_catalogue(self):
        """Loads of libraries.csv and of the Oxford parts are coming (the desktop's startup queue,
        desktop/startup_work.py; ``start_background_loading``). Until their caller says they have
        ended (``catalogue_loads_ended``), ``catalogue_pending`` is True and ``wait_for_catalogue``
        waits: a manuscript's title and part are then read from them, never from what the NLI
        cache held or the network answered before they were in."""
        settled = self._catalogue_settled
        if settled is None or settled.is_set():
            self._catalogue_settled = threading.Event()

    def catalogue_loads_ended(self):
        """The loads ``expect_catalogue`` announced have ended, read or not (or will not run)."""
        settled = self._catalogue_settled
        if settled is not None:
            settled.set()

    def catalogue_pending(self) -> bool:
        """True while an expected load of libraries.csv or of the Oxford parts has not ended."""
        settled = self._catalogue_settled
        return settled is not None and not settled.is_set()

    def wait_for_catalogue(self, check_cancel=None, timeout=None, poll=0.05) -> bool:
        """Wait, in steps of *poll* seconds, while ``catalogue_pending``. True once nothing is
        pending (at once when no load was expected); False when *check_cancel* says stop or
        *timeout* seconds have passed first. For a worker thread, never the UI thread."""
        deadline = None if timeout is None else _time.monotonic() + timeout
        while True:
            settled = self._catalogue_settled
            if settled is None or settled.is_set():
                return True
            if check_cancel is not None and check_cancel():
                return False
            step = poll
            if deadline is not None:
                left = deadline - _time.monotonic()
                if left <= 0:
                    return False
                step = min(poll, left)
            settled.wait(step)

    def catalogue_first_title(self, sys_id) -> str:
        """The title a manuscript is grouped by: libraries.csv's for an id the catalogue covers,
        empty or not, whatever the NLI cache holds; the cached title (fetched from the NLI
        catalogue) only for an id it does not cover. A title cached before libraries.csv was
        loaded, or set by a later enrichment, does not change a Composition search's groups."""
        row = self.csv_bank.get(sys_id)
        if row is not None:
            return row.get('title') or ''
        return (self.nli_cache.get(sys_id) or {}).get('title') or ''

    def catalogue_loaded(self) -> bool:
        """True once libraries.csv has been read to the end. Until then a sys_id or a
        shelfmark missing from csv_bank may simply not have been reached yet."""
        return bool(self._csv_bank_loaded)

    def corpus_sys_ids(self, timeout: float = 30.0) -> frozenset:
        """Every corpus sys_id of libraries.csv: the universe of the catalogue
        criteria and of Catalog Browse.
        Waits up to ``timeout`` seconds for the background load to
        read the whole file and never returns a partial list (rule 9): raises
        FilterUnavailable('corpus_unavailable') when it has not."""
        if not self._csv_bank_loaded:
            done = getattr(self, "_csv_bank_done", None)
            if done is not None:
                done.wait(timeout)
        if not self._csv_bank_loaded:
            from shared.fjms_service import FilterUnavailable
            raise FilterUnavailable('corpus_unavailable',
                                    'the list of all manuscripts is not loaded yet')
        with _CORPUS_IDS_LOCK:
            cached = getattr(self, "_corpus_ids", None)
            if cached is None or cached[0] != len(self.csv_bank):
                ids = frozenset(s for s in list(self.csv_bank) if CORPUS_SYS_ID_RE.fullmatch(s))
                cached = self._corpus_ids = (len(self.csv_bank), ids)
        return cached[1]

    def _load_csv_bank(self, build_alias=True):
        """Load the massive CSV file into memory for instant lookup. *build_alias* False
        (the desktop, load_catalogue_now) leaves the CUDL alias index to be built later."""
        if not os.path.exists(Config.LIBRARIES_CSV):
            LOGGER.warning("libraries.csv not found at %s; csv_bank will remain empty", Config.LIBRARIES_CSV)
            return

        LOGGER.info("Loading libraries.csv from %s", Config.LIBRARIES_CSV)

        import csv
        renamed = {}
        try:
            with open(Config.LIBRARIES_CSV, 'r', encoding='utf-8', errors='replace') as f:
                reader = csv.reader(f, delimiter=',')
                next(reader, None) # Skip header

                for row in reader:

                    if not row or len(row) < 3:
                        continue
                    # Format: system_number, oxford_part_id, call_numbers, library_code, ..., titles_non_placeholder
                    raw_sys_id = row[0]
                    # Tolerate marker-block lines from scripts/generate_synthetic_rows.py
                    # (e.g. '# BEGIN SYNTHETIC', '# END SYNTHETIC'). Without this guard, the loader's
                    # digit-normalization would produce sys_id='' and overwrite previous '' entries.
                    if raw_sys_id.startswith('#'):
                        continue
                    sys_id = "".join(ch for ch in str(raw_sys_id) if ch.isdigit())

                    # Oxford Part ID (column 1) - for Neubauer catalog
                    oxford_part_id = row[1].strip() if len(row) > 1 else ""

                    # Library code (column 3) - backward compatible with old CSV
                    library_code = row[3].strip() if len(row) > 3 else ""

                    # Call numbers (column 2) can be multiple separated by '|'. Shown: the shortest,
                    # or the holding library's own where that is a former owner's, or an old one of its own
                    raw_shelves = [s.strip() for s in row[2].split('|')] if len(row) > 2 else []
                    shelf = shown_shelfmark(library_code, raw_shelves, current_shelfmark(sys_id))

                    # Title is column index 7 (0-based) - titles_non_placeholder
                    # (shifted by 1 due to library_code column insertion)
                    title = ""
                    if len(row) > 7:
                        title = row[7].strip()

                    # Keep all call_number variants for shelfmark resolution and special-library fallbacks.
                    call_numbers_raw = [s for s in raw_shelves if s] or None

                    self.csv_bank[sys_id] = {
                        'shelfmark': shelf,
                        'title': title,
                        'oxford_part_id': oxford_part_id,
                        'library_code': library_code,
                        'call_numbers_raw': call_numbers_raw,
                    }
                    former = shortest_number(raw_shelves)
                    if former and former != shelf:
                        self.csv_bank[sys_id]['former_shelfmark'] = former
                        renamed[sys_id] = (former, shelf)
            set_renamed(renamed, (row['shelfmark'] for row in self.csv_bank.values()))
            # A record whose shelfmark still has no number gets a heading for its website pages: its
            # one numbered call number of its own (shared/heading_shelfmark.py).
            try:
                for sys_id, heading in _headings(self.csv_bank).items():
                    self.csv_bank[sys_id]['heading_shelfmark'] = heading
            except MemoryError:
                raise
            except Exception as e:  # the pages keep the shelfmark, as before
                LOGGER.warning("Choosing headings for numberless shelfmarks failed: %s", e)
            self._csv_bank_loaded = True
            # CSV data is authoritative for shelfmark browsing; force the normalized index
            # to rebuild after background loading completes.
            self._shelfmark_index = None
            self._shelfmark_search_index = None
            LOGGER.info("Loaded %d records into csv_bank from libraries.csv", len(self.csv_bank))

            # Build CUDL alias index for cross-system shelfmark lookups.
            try:
                if build_alias:
                    from shared.shelfmark_bridge import build_alias_index as _build_cudl_alias_index
                    _build_cudl_alias_index(self.csv_bank)
                else:
                    from shared.shelfmark_bridge import defer_alias_index
                    defer_alias_index(lambda: self.csv_bank if self._csv_bank_loaded else None)
            except ImportError as e:
                _warn_bridge_import_failed(e)
            except MemoryError:
                raise
            except Exception as e:
                LOGGER.warning("CUDL alias index build failed (continuing without bridge): %s", e)

            # Stamp has_vs from vs_manifest.txt (lightweight, ~2.5MB, 129K sys_ids)
            vs_manifest_path = os.path.join(os.path.dirname(Config.LIBRARIES_CSV), 'fist_data', 'vs_manifest.txt')
            if not os.path.exists(vs_manifest_path):
                # Try PyInstaller _internal path
                vs_manifest_path = os.path.join(os.path.dirname(os.path.abspath(Config.LIBRARIES_CSV)), 'fist_data', 'vs_manifest.txt')
            if os.path.exists(vs_manifest_path):
                try:
                    with open(vs_manifest_path, 'r') as vf:
                        vs_ids = set(line.strip() for line in vf if line.strip())
                    stamped = 0
                    for vid in vs_ids:
                        if vid in self.csv_bank:
                            self.csv_bank[vid]['has_vs'] = True
                            stamped += 1
                    LOGGER.info("Stamped has_vs on %d/%d manuscripts from vs_manifest.txt", stamped, len(vs_ids))
                except MemoryError:
                    raise
                except Exception as e:
                    LOGGER.warning("Failed to load vs_manifest.txt: %s", e)
        except MemoryError:
            raise
        except Exception as e:
            LOGGER.error("Failed to load CSV library bank from %s: %s", Config.LIBRARIES_CSV, e)

    def get_meta_for_id(self, sys_id):
        # Normalize sys_id to digits only (handles BOM/RTL marks/stray chars)
        if sys_id is None:
            return "Unknown", ""
        raw_input = str(sys_id) if sys_id is not None else ""
        sys_id = "".join(ch for ch in raw_input if ch.isdigit())

        if raw_input != sys_id and raw_input:
             LOGGER.debug("Normalized sys_id: raw=%r -> %r", raw_input, sys_id)

        """Get shelfmark and title from ANY source (CSV > Cache > Bank)."""
        shelf = "Unknown"
        title = ""

        # 1. Check CSV (Fastest & Most reliable for basic info)
        if sys_id in self.csv_bank:
            shelf = self.csv_bank[sys_id]['shelfmark']
            title = self.csv_bank[sys_id]['title']

        # 2. Check NLI Cache (Fallback/Enrichment)
        if sys_id in self.nli_cache:
            m = self.nli_cache[sys_id]
            cached_shelf = m.get('shelfmark')
            cached_title = m.get('title')

            # If CSV missed shelfmark, try cache
            if shelf == "Unknown" or not shelf:
                if cached_shelf and cached_shelf != "Unknown":
                    shelf = cached_shelf

            # If CSV missed title, try cache (crucial fix for missing titles)
            if not title and cached_title:
                title = cached_title

        return shelf, title

    def get_library_for_id(self, sys_id: str) -> str:
        """Get library code for a system ID.

        Args:
            sys_id: The system ID to look up

        Returns:
            Library code string (e.g., 'CUL', 'JTS') or empty string if not found
        """
        if sys_id is None:
            return ''
        # Normalize sys_id
        sys_id = "".join(ch for ch in str(sys_id) if ch.isdigit())
        entry = self.csv_bank.get(sys_id, {})
        return entry.get('library_code', '')

    def get_shelfmark_from_header(self, full_header):
        parsed = self.parse_full_id_components(full_header)

        sys_id = parsed.get('sys_id')
        if sys_id:
            shelf, _ = self.get_meta_for_id(sys_id)
            if shelf and shelf != "Unknown":
                return shelf

        if sys_id and sys_id in self.nli_cache:
            return self.nli_cache[sys_id].get('shelfmark', '')
        return ''

    def cambridge_record_names(self, system_id):
        """``(names, library_code)`` from libraries.csv, main name first.

        None while libraries.csv is still loading and has not reached the record: a
        record the catalogue has not read yet is not a record without names.
        """
        row = self.csv_bank.get(system_id)
        if row is None:
            return ([], '') if self._csv_bank_loaded else None
        primary = row.get('shelfmark') or ''
        names = [primary] if primary else []
        names += [n for n in (row.get('call_numbers_raw') or []) if n and n != primary]
        return names, row.get('library_code', '') or ''

    def resolve_cambridge(self, system_id, marc_url=None, crossref_svc=None):
        """The CUDL item this record links to (``shared/cudl_identity.py``).

        Status ``unavailable`` -- no revision, so never cached as final -- while
        libraries.csv has not reached the record or the crossref sidecar cannot be read.
        Without the sidecar, a Cambridge record's NLI-catalogue link still stands,
        unconfirmed: also without a revision, so the next run decides again.
        """
        from shared.cudl_identity import CAMBRIDGE_LIBRARY_CODES, resolve_record, unavailable
        record = self.cambridge_record_names(system_id)
        if record is None:
            return unavailable()
        names, library_code = record
        if library_code not in CAMBRIDGE_LIBRARY_CODES:
            # Final without the sidecar: another library's record is never Cambridge's.
            return resolve_record(names, library_code, lambda _key, _guess: ())
        if crossref_svc is None:
            crossref_svc = _get_crossref_service()
        if crossref_svc is not None and crossref_svc.is_available():
            return crossref_svc.resolve_cambridge_record(names, library_code, marc_url=marc_url)
        if not marc_url:
            return unavailable()
        res = resolve_record(names, library_code, lambda _key, _guess: (), marc_url=marc_url)
        res['revision'] = None
        return res

    def save_caches(self):
        try:
            # Persist as a plain dict (snapshot) so the on-disk format is
            # unchanged and remains loadable by older builds / the desktop app.
            with open(Config.CACHE_NLI, 'wb') as f: pickle.dump(dict(self.nli_cache.items()), f)
        except Exception as e:
            LOGGER.error("Failed to persist NLI cache to %s: %s", Config.CACHE_NLI, e)

    # --- Codicological Parts API (delegates to codico_mgr) ---

    def get_part_for_folio(self, sys_id):
        """Get the Part ID for a given system ID."""
        return self.codico_mgr.get_part_for_folio(sys_id)

    def get_folios_for_part(self, part_id):
        """Get all system IDs (folios) belonging to a Part."""
        return self.codico_mgr.get_folios_for_part(part_id)

    def get_part_metadata(self, part_id):
        """Get full metadata for a Part (Oxford Neubauer)."""
        return self.codico_mgr.get_part_metadata(part_id)

    def get_part_images(self, part_id):
        """Get all images for a Part."""
        return self.codico_mgr.get_part_images(part_id)

    def is_part_id(self, identifier):
        """Check if an identifier is a Part ID."""
        return self.codico_mgr.is_part_id(identifier)

    def parse_part_identifier(self, identifier):
        """Parse an identifier that might be a Part. Returns (part_id, is_part)."""
        return self.codico_mgr.parse_part_identifier(identifier)

    def get_part_autocomplete_list(self):
        """Get list of Parts for autocomplete."""
        return self.codico_mgr.part_autocomplete

    def get_meta_with_part(self, sys_id):
        """
        Get shelfmark, title, and Part info for a system ID.
        Returns dict with: shelfmark, title, oxford_part_id, part_metadata
        """
        shelf, title = self.get_meta_for_id(sys_id)

        result = {
            'shelfmark': shelf,
            'title': title,
            'oxford_part_id': None,
            'part_metadata': None,
        }

        # Get Part info if available
        part_id = self.get_part_for_folio(sys_id)
        if part_id:
            result['oxford_part_id'] = part_id
            result['part_metadata'] = self.get_part_metadata(part_id)

            # If our title is empty but Part has a title, use it
            if not title and result['part_metadata']:
                result['title'] = result['part_metadata'].get('title', '')

        return result

    def _build_file_map_background(self):
        if self.meta_map: return
        if not os.path.exists(Config.FILE_V7): return
        temp_map = {}
        try:
            with open(Config.FILE_V7, 'r', encoding='utf-8') as f:
                for n, line in enumerate(f):
                    if not n & 65535:
                        # The legacy corpus (~1.6 GB) when the cache is missing: the desktop's
                        # startup queue gives way to a search here (shared/background_work.py).
                        background_work.checkpoint()
                    if line.startswith("###"):
                        uid = self.extract_unique_id(line)
                        if "xml -" in line:
                            parts = line.split("xml -")
                            if len(parts) > 1: temp_map[uid] = parts[1].strip()
            self.meta_map = temp_map
            with open(Config.CACHE_META, 'wb') as f: pickle.dump(self.meta_map, f)
        except Exception as e:
            LOGGER.warning("Failed to build or save file map cache from %s: %s", Config.FILE_V7, e)

    def extract_unique_id(self, text):
        """
        Robust extraction of Unique ID.
        Instead of expecting a fixed string 'IE_P_FL', we scan for components anywhere.
        This fixes issues with file paths containing backslashes (e.g. Russia Library).
        """
        # First attempt: classic continuous structure
        match = re.search(r'(IE\d+_P\d+_FL\d+)', text)
        if match:
            return match.group(1)

        # Second attempt: components assembly (robust to path breaks)
        ie = re.search(r'(IE\d+)', text)
        p = re.search(r'(P\d+)', text)
        fl = re.search(r'(FL\d+)', text)

        if ie and p and fl:
            return f"{ie.group(1)}_{p.group(1)}_{fl.group(1)}"

        # Default: System ID (only if all else fails).
        # CORPUS namespace only -- every caller of this method ingests corpus
        # transcription files (shared/indexer.py, shared/lab_engine.py); LOCAL
        # has its own indexer. See shared/sys_id_patterns.py.
        sys = CORPUS_SYS_ID_RE.search(text)
        return sys.group(1) if sys else "UNKNOWN"

    def parse_header_smart(self, full_header):
        # Namespace-AGNOSTIC on purpose: this parser
        # is reached with LOCAL ("My Library", 97-prefix) headers on desktop.
        # Do NOT narrow to the corpus pattern. See shared/sys_id_patterns.py.
        sys_match = ANY_SYS_ID_RE.search(full_header)
        sys_id = sys_match.group(1) if sys_match else None
        p_num = "Unknown"
        p_match = re.search(r'_P(\d+)_', full_header)
        if p_match:
            p_num = str(int(p_match.group(1)))
        else:
            tif_match = re.search(r'[ -_](\d{3,4})\.tif', full_header, re.IGNORECASE)
            if tif_match: p_num = str(int(tif_match.group(1)))
        return sys_id, p_num

    def parse_full_id_components(self, full_header):
        """
        Parse header into components regardless of order or separators.
        Fixes display issues for V0.7 paths.
        """
        result = {'sys_id': None, 'ie_id': None, 'p_num': None, 'fl_id': None}

        # 1. System ID (99... or 97... for LOCAL).
        # Namespace-AGNOSTIC on purpose; do NOT narrow to the corpus pattern.
        # See shared/sys_id_patterns.py.
        sys_match = ANY_SYS_ID_RE.search(full_header)
        if sys_match:
            result['sys_id'] = sys_match.group(1)

        # 2. IE ID
        ie_match = re.search(r'(IE\d+)', full_header)
        if ie_match:
            result['ie_id'] = ie_match.group(1)
        # LOCAL full_header has no IE\d+ component; instead uses F\d{4}.
        if not result.get('ie_id'):
            f_match = re.search(r'_F(\d{3,5})', full_header)
            if f_match:
                result['ie_id'] = f"F{f_match.group(1)}"

        # 3. Page Number (P...)
        p_match = re.search(r'_?(P\d+)', full_header)
        if p_match:
            # Remove P to get clean number
            raw_p = p_match.group(1) # P0001
            result['p_num'] = str(int(raw_p[1:]))

        # 4. FL ID
        fl_match = re.search(r'(FL\d+)', full_header)
        if fl_match:
            result['fl_id'] = fl_match.group(1).replace("FL", "")

        return result

    def _library_get(self, session, url, **kwargs):
        """``session.get(url, **kwargs)``, or its checked-hop form on the web.

        With ``checked_library_fetches`` the first URL and each redirect target
        must be on a library host; a redirect that is not followed comes back as
        a ``_RefusedHopResponse`` (a non-success response, handled as a 404).
        """
        if not self.checked_library_fetches:
            return session.get(url, **kwargs)
        from shared.puzzle_image_service import RedirectNotFollowed, get_with_checked_redirects
        try:
            return get_with_checked_redirects(url, session=session, **kwargs)
        except RedirectNotFollowed as e:
            LOGGER.warning("Library fetch redirect not followed for %s: %s", str(url)[:80], e)
            return _RefusedHopResponse()

    def fetch_nli_data(self, system_id):
        # 1. Check existing cache
        if system_id in self.nli_cache:
            return self.nli_cache[system_id]

        # 2. Check CSV Bank (local fetch)
        if system_id in self.csv_bank:
            row = self.csv_bank[system_id]
            meta = {
                'shelfmark': row['shelfmark'],
                'title': row['title'],
                'desc': '',
                'fl_ids': [],
                'thumb_url': None,
                'thumb_checked': True # Mark as checked to prevent repeated image download attempts
            }
            self.nli_cache[system_id] = meta
            return meta

        # 3. Only if necessary (not in cache/CSV) - Network request
        _, meta = self._fetch_single_worker(system_id)
        self.nli_cache[system_id] = meta
        return meta

    # Separate manifest cache keyed by (sys_id, suffix) — does NOT touch nli_cache.
    # Bounded LRU: crawl traffic can otherwise leave one manifest dict per
    # requested manuscript in process memory for the lifetime of the service.
    _iiif_manifest_cache = OrderedDict()
    _IIIF_MANIFEST_CACHE_MAX = max(0, int(os.environ.get('IIIF_MANIFEST_CACHE_MAX_ENTRIES', '5000')))
    # Per-sys_id negative
    # cache lives HERE (per-(sys_id, suffix) for IIIF, per-sys_id for MARC),
    # but the global "NLI is down" circuit breaker has MOVED to
    # shared/nli_circuit_breaker.py (a module-level singleton — single source
    # of truth across web/api.py, shared/puzzle_image_service.py, and
    # genizah_core.py). The 404 / parse-error paths populate the per-sys_id
    # caches here; the timeout / 5xx / 429 / connection-error paths call
    # _nli_record_failure from the shared module.
    _iiif_manifest_fail_cache: dict = OrderedDict()  # {(sys_id, suffix): timestamp}
    _marc_fail_cache: dict = OrderedDict()  # {sys_id: timestamp}
    # The image lists NLI did not answer for (a time out, a 5xx), as _iiif_manifest_fail_cache:
    # that one also holds the manuscripts NLI answered it has no list for.
    _iiif_manifest_silent: dict = OrderedDict()  # {(sys_id, suffix): timestamp}
    _NLI_FAIL_TTL = 60  # seconds
    _NLI_FAIL_CACHE_MAX = max(0, int(os.environ.get('NLI_FAIL_CACHE_MAX_ENTRIES', '20000')))

    @staticmethod
    def _bounded_cache_get(cache: dict, key):
        if key not in cache:
            return None
        if isinstance(cache, OrderedDict):
            cache.move_to_end(key)
        return cache[key]

    @staticmethod
    def _bounded_cache_set(cache: dict, key, value, max_entries: int) -> None:
        if max_entries == 0:
            return
        cache[key] = value
        if isinstance(cache, OrderedDict):
            cache.move_to_end(key)
        while max_entries and len(cache) > max_entries:
            if isinstance(cache, OrderedDict):
                cache.popitem(last=False)
            else:
                cache.pop(next(iter(cache)), None)

    def _timestamp_cache_recent(self, cache: dict, key, ttl: float, now: float):
        ts = cache.get(key)
        if ts is None:
            return None
        if now - ts < ttl:
            if isinstance(cache, OrderedDict):
                cache.move_to_end(key)
            return ts
        cache.pop(key, None)
        return None

    def _timestamp_cache_set(self, cache: dict, key, now: float) -> None:
        self._bounded_cache_set(cache, key, now, self._NLI_FAIL_CACHE_MAX)
        stale = [
            cache_key for cache_key, ts in list(cache.items())
            if now - ts >= self._NLI_FAIL_TTL
        ]
        for cache_key in stale:
            cache.pop(cache_key, None)

    # The manifest memory cache holds (result, fetched_at) and ages with the disk
    # store's TTL (NLI_METADATA_STORE_TTL): a server that runs past it asks NLI again
    # instead of serving one manifest for the life of the process, and a TTL of 0
    # means every call asks.
    def _manifest_memory_get(self, cache_key, now: float):
        entry = self._bounded_cache_get(self._iiif_manifest_cache, cache_key)
        if entry is None:
            return None
        result, fetched_at = entry
        if now - fetched_at < _nli_store.NLI_METADATA_STORE_TTL:
            return result
        self._iiif_manifest_cache.pop(cache_key, None)
        return None

    def _manifest_memory_set(self, cache_key, result: dict, fetched_at: float) -> None:
        self._bounded_cache_set(
            self._iiif_manifest_cache, cache_key, (result, fetched_at), self._IIIF_MANIFEST_CACHE_MAX,
        )

    def get_runtime_cache_stats(self) -> dict:
        """Return lightweight cache sizes for the memstat diagnostic endpoint."""
        return {
            'nli_cache_entries': len(self.nli_cache),
            'iiif_manifest_cache_entries': len(self._iiif_manifest_cache),
            'iiif_manifest_cache_max_entries': self._IIIF_MANIFEST_CACHE_MAX,
            'iiif_manifest_fail_cache_entries': len(self._iiif_manifest_fail_cache),
            'marc_fail_cache_entries': len(self._marc_fail_cache),
            'nli_fail_cache_max_entries': self._NLI_FAIL_CACHE_MAX,
        }

    def fetch_iiif_manifest(self, system_id, suffix=1):
        """Fetch and parse IIIF manifest for physical description, attribution, and image labels.

        Args:
            system_id: NLI system ID
            suffix: IE suffix for multi-volume manuscripts (1=primary, 2=second IE, etc.)
        """
        import time
        system_id = same_manuscript.with_pages(system_id)
        # Synthetic sys_ids have no NLI Alma record — skip the
        # network call BEFORE issuing it. Saves ~93-2K external requests per
        # cold cache cycle and prevents NLI 404 access-log pollution.
        from shared.synthetic_sys_id import is_synthetic_sys_id
        if is_synthetic_sys_id(system_id):
            return {'physical_desc': '', 'canvas_map': {}, 'attribution': ''}
        fix = CORRECTIONS.get(system_id)
        if fix and (not fix.image_fls or suffix != 1):
            return {'physical_desc': '', 'canvas_map': {}, 'attribution': ''}

        # Check manifest-only cache first (aged with the disk store's TTL)
        cache_key = (system_id, suffix)
        now = time.time()
        cached_manifest = self._manifest_memory_get(cache_key, now)
        if cached_manifest is not None:
            return corrected_manifest(system_id, suffix, cached_manifest)

        # (The URL is built here, within reach of the is_synthetic_sys_id guard above;
        # tests/test_browse_synthetic.py pins the two together.)
        url = f"{Config.NLI_IIIF_BASE}/DOCID/PNX_MANUSCRIPTS{system_id}-{suffix}/manifest"
        headers = Config.HTTP_HEADERS

        # The on-disk copy of the last good parse (shared/nli_metadata_store.py). A
        # fresh one (NLI_METADATA_STORE_TTL) answers in NLI's place; an older one is
        # refreshed below and, when NLI cannot answer now, served marked stale -- so a
        # breaker window or a 5xx streak no longer empties the page's image list.
        stored = _nli_store.metadata_store_get('manifest', system_id, suffix, now=now)
        if stored is not None and stored.fresh:
            # Into memory with the row's own fetch time, so both expire together.
            self._manifest_memory_set(cache_key, stored.payload, stored.fetched_at)
            return corrected_manifest(system_id, suffix, stored.payload)

        def _unavailable(silent=None):
            # NLI's silence, answered with the old copy when there is one. It is NOT put
            # in the memory cache (which has no TTL): the next call asks NLI again.
            # 'unanswered' goes with the answer, by what this request met (*silent*; None: it was not made): another
            # request for the same list, at the same time, may meet something else.
            old = (_nli_store.served_stale(stored) if stored is not None
                   else {'physical_desc': '', 'canvas_map': {}, 'attribution': ''})
            unanswered = self._image_list_unanswered(system_id, suffix) if silent is None else silent and system_id not in CORRECTIONS
            return dict(corrected_manifest(system_id, suffix, old), unanswered=unanswered)

        # Shared NLI circuit breaker. If NLI has been
        # failing consistently across ANY call site, skip entirely without
        # burning another timeout on this sys_id.
        fail_ts = self._timestamp_cache_recent(
            self._iiif_manifest_fail_cache, cache_key, self._NLI_FAIL_TTL, now
        )
        if _nli_circuit_is_open():
            if fail_ts is None:         # not asked, so not known to have none
                self._timestamp_cache_set(self._iiif_manifest_silent, cache_key, now)
            return _unavailable()

        # Negative cache: if this sys_id recently timed out, return empty
        # without re-trying. TTL lets the cache age out so recovery works.
        if fail_ts is not None:
            return _unavailable()
        self._iiif_manifest_silent.pop(cache_key, None)         # what NLI says now decides

        result = {'physical_desc': '', 'canvas_map': {}, 'attribution': ''}
        try:
            session = self._make_session()
            resp = self._library_get(
                session,
                url,
                headers=headers,
                timeout=(NLI_CONNECT_TIMEOUT, NLI_IIIF_READ_TIMEOUT),
                verify=True,
            )
            if resp.status_code == 200:
                data = resp.json()

                # 1. Physical Description
                result['physical_desc'] = data.get('attribution', '')
                attr_val = data.get('attribution')
                if isinstance(attr_val, str):
                    result['attribution'] = attr_val
                elif isinstance(attr_val, list) and attr_val:
                    result['attribution'] = str(attr_val[0])
                elif data.get('label'):
                    result['attribution'] = str(data.get('label'))

                # 2. Canvas Map (FL -> Label)
                if 'sequences' in data and data['sequences']:
                    for canvas in data['sequences'][0].get('canvases', []):
                        label = canvas.get('label', '')
                        # Extract FL ID from image service ID
                        images = canvas.get('images', [])
                        if images:
                            resource = images[0].get('resource', {})
                            service = resource.get('service', {})
                            service_id = service.get('@id', '')
                            # Extract FL number (e.g. .../FL7734473/...)
                            fl_match = re.search(r'FL(\d+)', service_id)
                            if fl_match:
                                fl_digits = fl_match.group(1)
                                result['canvas_map'][fl_digits] = label

                if not _nli_store.has_content(result):
                    # A well-formed body with nothing in it (NLI's JSON error object
                    # with status 200, a manifest without canvases) is not an answer:
                    # neither a breaker success nor a failure, the per-sys_id
                    # negative cache as for a 404, never the memory cache, and the
                    # stored copy when there is one.
                    LOGGER.warning(f"IIIF manifest for {system_id} (suffix={suffix}) parsed empty")
                    self._timestamp_cache_set(self._iiif_manifest_fail_cache, cache_key, time.time())
                    return _unavailable(False)
                result = corrected_manifest(system_id, suffix, result)
                self._manifest_memory_set(cache_key, result, time.time())
                self._iiif_manifest_fail_cache.pop(cache_key, None)
                _nli_record_success(path='fetch_iiif_manifest')
                # Kept on disk only now, after a parse with content: an error page or
                # an empty manifest never replaces the last good copy.
                _nli_store.metadata_store_put('manifest', system_id, suffix, result)
                return result
            elif resp.status_code == 429:
                _nli_record_failure(failure_type='429', path='fetch_iiif_manifest')
                LOGGER.warning(f"IIIF 429 for {system_id} (suffix={suffix})")
            elif 500 <= resp.status_code < 600:
                _nli_record_failure(failure_type='5xx', path='fetch_iiif_manifest')
                LOGGER.warning(f"IIIF {resp.status_code} for {system_id} (suffix={suffix})")
            silent = resp.status_code == 429 or resp.status_code >= 500
            if silent:
                self._timestamp_cache_set(self._iiif_manifest_silent, cache_key, time.time())
            # 404 / other 4xx -> per-sys_id negative cache only;
            # do NOT increment the breaker.
            self._timestamp_cache_set(self._iiif_manifest_fail_cache, cache_key, time.time())
            return _unavailable(silent)
        except requests.exceptions.Timeout as e:
            LOGGER.warning(f"IIIF fetch timeout for {system_id} (suffix={suffix}): {e}")
            self._timestamp_cache_set(self._iiif_manifest_silent, cache_key, time.time())
            self._timestamp_cache_set(self._iiif_manifest_fail_cache, cache_key, time.time())
            _nli_record_failure(failure_type='timeout', path='fetch_iiif_manifest')
            return _unavailable(True)
        except requests.exceptions.ConnectionError as e:
            LOGGER.warning(f"IIIF fetch connection error for {system_id} (suffix={suffix}): {e}")
            self._timestamp_cache_set(self._iiif_manifest_silent, cache_key, time.time())
            self._timestamp_cache_set(self._iiif_manifest_fail_cache, cache_key, time.time())
            _nli_record_failure(failure_type='connection_error', path='fetch_iiif_manifest')
            return _unavailable(True)
        except Exception as e:
            # Parse errors / data structure issues — code-level, not upstream.
            # Per-sys_id negative cache only; do NOT trip the breaker.
            LOGGER.warning(f"IIIF parse failed for {system_id} (suffix={suffix}): {e}")
            self._timestamp_cache_set(self._iiif_manifest_fail_cache, cache_key, time.time())
            return _unavailable(False)

    def _image_list_unanswered(self, system_id, suffix) -> bool:
        """Whether NLI is not answering for volume *suffix*'s image list, as last known (``fetch_iiif_manifest``
        says it with a list that is missing); not so where it has none."""
        from shared.synthetic_sys_id import is_synthetic_sys_id
        system_id = same_manuscript.with_pages(system_id)
        if is_synthetic_sys_id(system_id) or system_id in CORRECTIONS:
            return False
        return self._timestamp_cache_recent(
            self._iiif_manifest_silent, (system_id, suffix), self._NLI_FAIL_TTL, _time.time()) is not None

    def nli_images_of(self, system_id, suffix=1) -> list:
        """NLI's images of volume *suffix*, in its order, as known now: nothing is fetched, [] when they
        are not known. The metadata entry holds one volume's list, the last one asked for."""
        entry = self.nli_cache.get(system_id) or {}
        if entry.get('images_nli') and images_volume(system_id, entry) == suffix:
            return entry['images_nli']
        return _nli_images(self._manifest_memory_get((same_manuscript.with_pages(system_id), suffix), _time.time()))

    def fetch_marc_data(self, system_id, contents=False):
        """Fetch and parse MARC XML for bibliography, notes, and extended metadata.

        *contents*: the table of contents is what is wanted, so that a copy kept from before it was read
        (no key ``contents``) is not enough."""
        import time
        # Synthetic sys_ids have no NLI MARC record — skip the
        # network call BEFORE issuing it (parallel to fetch_iiif_manifest guard).
        from shared.synthetic_sys_id import is_synthetic_sys_id

        result = {
            'bibliography': [],
            'notes': [],
            'contents': [],
            'english_title': '',
            'dimensions': '',
            'people': [],
            'current_owner': '',
            'shelfmark_alt': '',
            'date': '',
            'subjects': [],
            'physical_medium': '',
            'attribution': '',
            'online_link': None,
            'external_iiif_link': None
        }
        if is_synthetic_sys_id(system_id):
            return result

        # The on-disk copy of the last good parse (shared/nli_metadata_store.py), as in
        # fetch_iiif_manifest: fresh -> answered here; old -> refreshed, and served
        # marked stale when NLI cannot answer now. One row per manuscript (suffix 1).
        # A copy from before the table of contents was read answers too, but for the one
        # caller that wants the table (shared/codex_contents.py::ask, from an open Info pane):
        # NLI is not asked again for every manuscript that is opened after an upgrade.
        stored = _nli_store.metadata_store_get('marc', system_id, 1)
        if stored is not None and stored.fresh and ('contents' in stored.payload or not contents):
            return stored.payload

        def _unavailable():
            return _nli_store.served_stale(stored) if stored is not None else result

        # Use the specific IIIF/MARC endpoint which is more reliable
        url = f"{Config.NLI_IIIF_BASE}/marc/bib/{system_id}"
        headers = Config.HTTP_HEADERS

        # Shared NLI circuit breaker + per-sys_id
        # negative cache (complementary layers). Breaker trips across ALL
        # sys_ids after THRESHOLD consecutive failures so a dead NLI host
        # doesn't gate navigation; per-sys_id cache prevents re-trying the
        # SAME failed sys_id within TTL even when the breaker is closed.
        if _nli_circuit_is_open():
            return _unavailable()
        fail_ts = self._timestamp_cache_recent(
            self._marc_fail_cache, system_id, self._NLI_FAIL_TTL, time.time()
        )
        if fail_ts is not None:
            return _unavailable()

        try:
            session = self._make_session()
            resp = self._library_get(
                session,
                url,
                headers=headers,
                timeout=(NLI_CONNECT_TIMEOUT, NLI_MARC_READ_TIMEOUT),
            )
            if resp.status_code == 200:
                # Remove namespaces to simplify parsing
                xml_content = re.sub(r'\sxmlns="[^"]+"', '', resp.text, count=1)
                xml_content = re.sub(r'\sxmlns:marc="[^"]+"', '', xml_content, count=1)
                xml_content = xml_content.replace('marc:', '') # Bruteforce namespace removal

                root = ET.fromstring(xml_content)

                for df in root.findall(".//datafield"):
                    tag = df.get('tag')

                    def get_sub(code):
                        sf = df.find(f"subfield[@code='{code}']")
                        return sf.text.strip() if sf is not None and sf.text else ""

                    if tag == '581': # Bibliography
                        val = get_sub('a')
                        if val: result['bibliography'].append(val)

                    elif tag == '500': # Notes
                        val = get_sub('a')
                        if val: result['notes'].append(val)

                    elif tag == '505': # The works of a codex (shared/codex_contents.py)
                        val = ' '.join(sf.text.strip() for sf in df.findall('subfield')
                                       if sf.get('code') in ('a', 'g', 'r', 't') and sf.text and sf.text.strip())
                        if val: result['contents'].append(val)

                    elif tag == '246': # English Title
                        val_a = get_sub('a')
                        val_i = get_sub('i')
                        if "English" in val_i:
                            result['english_title'] = val_a

                    elif tag == '260' or tag == '264': # Date
                        val = get_sub('c')
                        if val: result['date'] = val

                    elif tag == '300': # Dimensions
                        val_a = get_sub('a') # Extent (pages)
                        val_c = get_sub('c') # Dimensions
                        parts = [p for p in [val_a, val_c] if p]
                        result['dimensions'] = " | ".join(parts)

                    elif tag == '340': # Physical Medium / Condition
                        val = get_sub('a')
                        if val: result['physical_medium'] = val

                    elif tag == '650': # Subjects
                        val = get_sub('a')
                        if val: result['subjects'].append(val)

                    elif tag == '700': # People / Owners
                        name = get_sub('a')
                        role = get_sub('e')
                        if name:
                            full = f"{name} ({role})" if role else name
                            result['people'].append(full)

                    elif tag == '710': # Current Owner (Library Name)
                        val = get_sub('a')
                        if val: result['current_owner'] = val

                    elif tag == '856': # Online Link
                        url = get_sub('u')
                        label = get_sub('z') or "Online Version"
                        if url:
                            result['online_link'] = {'url': url, 'label': label}
                            # Detect CUDL for External Viewer: a CUDL address, never an image
                            # on Cambridge's image server, which names no item
                            if is_on_host(url, CUDL_HOSTS):
                                result['external_iiif_link'] = url

                    elif tag == '942': # Alt Shelfmark
                        val = get_sub('z')
                        # NLI MARC has multiple 942 datafields: one for the
                        # owning library (holds the real shelfmark, e.g.
                        # "Ms. ENA 1052.1") and one for FGP (holds a
                        # numeric photo ID like "4677401"). Prefer the
                        # first non-numeric $z so we do not clobber the
                        # shelfmark with the FGP ID.
                        if val and not result.get('shelfmark_alt'):
                            result['shelfmark_alt'] = val
                        elif val and val.isdigit():
                            # Numeric $z is an FGP/ARK id, not a shelfmark.
                            # Skip when we already have a non-numeric one.
                            prior = result.get('shelfmark_alt', '')
                            if prior and not prior.isdigit():
                                pass  # keep the real shelfmark
                            else:
                                result['shelfmark_alt'] = val
                        elif val:
                            # Non-numeric $z and we already had something.
                            # Prefer the most-recent non-numeric (unlikely
                            # to have two real shelfmarks, but if we do,
                            # the later one usually wins for consistency
                            # with older behavior).
                            result['shelfmark_alt'] = val

                    elif tag == '597': # Image credit / attribution
                        val = get_sub('a')
                        if val: result['attribution'] = val

                if not _nli_store.has_content(result):
                    # Well-formed XML with none of the fields read above (an error
                    # document with status 200): not an answer -- as in
                    # fetch_iiif_manifest, the negative cache and the stored copy.
                    LOGGER.warning(f"MARC record for {system_id} parsed empty")
                    self._timestamp_cache_set(self._marc_fail_cache, system_id, time.time())
                    return _unavailable()
                self._marc_fail_cache.pop(system_id, None)
                _nli_record_success(path='fetch_marc_data')
                # Kept on disk only now, after a parse with content: an error page or
                # a record with nothing in it never replaces the last good copy.
                _nli_store.metadata_store_put('marc', system_id, 1, result)
                return result
            elif resp.status_code == 429:
                _nli_record_failure(failure_type='429', path='fetch_marc_data')
                LOGGER.warning(f"MARC 429 for {system_id}")
            elif 500 <= resp.status_code < 600:
                _nli_record_failure(failure_type='5xx', path='fetch_marc_data')
                LOGGER.warning(f"MARC {resp.status_code} for {system_id}")
            # 404 / other 4xx -> per-sys_id negative cache only;
            # do NOT increment the breaker.
            self._timestamp_cache_set(self._marc_fail_cache, system_id, time.time())
            return _unavailable()
        except requests.exceptions.Timeout as e:
            LOGGER.warning(f"MARC fetch timeout for {system_id}: {e}")
            self._timestamp_cache_set(self._marc_fail_cache, system_id, time.time())
            _nli_record_failure(failure_type='timeout', path='fetch_marc_data')
            return _unavailable()
        except requests.exceptions.ConnectionError as e:
            LOGGER.warning(f"MARC fetch connection error for {system_id}: {e}")
            self._timestamp_cache_set(self._marc_fail_cache, system_id, time.time())
            _nli_record_failure(failure_type='connection_error', path='fetch_marc_data')
            return _unavailable()
        except Exception as e:
            # XML parse errors / data structure issues — code-level, not upstream.
            # Per-sys_id negative cache only; do NOT trip the breaker.
            LOGGER.warning(f"MARC parse failed for {system_id}: {e}")
            self._timestamp_cache_set(self._marc_fail_cache, system_id, time.time())
            return _unavailable()

    def enrich_metadata(self, system_id, suffix=1):
        """Fetch extended metadata (IIIF/MARC), build Image List, and merge into cache.

        Args:
            system_id: NLI system ID
            suffix: IIIF manifest suffix (1=primary IE, 2+=secondary). When suffix != 1,
                    only the NLI images change; MARC, external images, and metadata stay
                    the same. The nli_cache is only updated for suffix=1 (primary).
        """
        if not system_id: return {}

        # Ensure basic meta exists
        if system_id not in self.nli_cache:
            self.fetch_nli_data(system_id)

        # Work on a copy and publish it whole at the end (self.nli_cache[system_id] = ...).
        # Other threads read this entry while the network calls below run; mutating it in
        # place showed them a new Cambridge decision beside the old item's images, and the
        # Puzzle's disk cache saved those pixels under the new item's name.
        current_meta = dict(self.nli_cache.get(system_id) or {})
        if current_meta.pop('katz_checked', None):
            # Recompute the holding and images from the bundled references. A
            # withdrawn link must not survive in the persisted metadata cache.
            current_meta.pop('katz_component_links', None)
            if (current_meta.get('library_viewer_url') or {}).get('library_abbrev') == 'Penn CAJS':
                current_meta.pop('library_viewer_url')
            if (current_meta.get('external_url') or '').startswith('https://digitalcollections.library.upenn.edu/'):
                current_meta.pop('external_url')
            if current_meta.get('external_provider') == 'katz':
                current_meta.pop('external_provider')
                current_meta.pop('attribution', None)
        current_meta['sys_id'] = system_id  # Store for downstream consumers
        # The catalogue's name is the record's name (get_meta_for_id reads it first too).
        # An entry first fetched from NLI keeps NLI's 942 shelfmark, which for a renamed
        # fragment is the OLD name ("Ms. T-S Loan Collection 180" for T-S Misc.36.180).
        csv_shelfmark = (self.csv_bank.get(system_id) or {}).get('shelfmark')
        if csv_shelfmark:
            current_meta['shelfmark'] = csv_shelfmark
        if bodleian_cache_needs_refresh(self, system_id, current_meta):
            old_part = current_meta.pop('oxford_part_metadata', None) or {}
            current_meta.pop('oxford_part_id', None)
            current_meta.pop('oxford_volume_suffix', None)
            if old_part.get('title') and current_meta.get('title') == old_part['title']:
                current_meta['title'] = (self.csv_bank.get(system_id) or {}).get('title') or ''
            if current_meta.get('external_provider') == 'oxford':
                current_meta.pop('external_provider')
            if current_meta.get('attribution') == OXFORD_IMAGE_CREDIT_EN:
                current_meta.pop('attribution')
            for field in ('external_url', 'thumb_url'):
                if (current_meta.get(field) or '').startswith(OXFORD_GENIZAH_FRAGMENTS_URL):
                    current_meta.pop(field)

        # 1. Submit both NLI network calls concurrently (fetch_marc_data + fetch_iiif_manifest)
        # These are independent calls; running in parallel halves metadata fetch time.
        # We avoid 'with' context manager here because its __exit__ calls shutdown(wait=True),
        # which would block until both futures complete before we can process MARC results.
        # Instead, we submit both, process MARC first (for external IIIF dependency), then
        # await IIIF results later — allowing IIIF fetch to overlap with external IIIF logic.
        _executor = ThreadPoolExecutor(max_workers=2)
        marc_future = _executor.submit(self.fetch_marc_data, system_id)
        iiif_future = _executor.submit(self.fetch_iiif_manifest, system_id, suffix)
        _executor.shutdown(wait=False)  # Don't block; futures continue in background threads

        # Await MARC result first (needed for external IIIF logic below)
        try:
            marc_data = marc_future.result(timeout=MARC_FUTURE_TIMEOUT)
        except Exception:
            marc_data = {}  # Network/parse failure; proceed with empty metadata
        current_meta['marc'] = marc_data
        marc_attribution = marc_data.get('attribution')

        # 2. Determine Image Source (External CUDL vs Fallback NLI)
        image_list = []
        external_meta = {}

        # Lists for multiple sources
        images_nli = []
        images_ext = []

        # Initialize crossref service once (used for the Cambridge decision and NLI FL IDs)
        crossref_svc = _get_crossref_service()

        # 2a-cambridge: ONE decision for the record -- its catalogue names, structurally
        # matched, plus the NLI catalogue's own link (shared/cudl_identity.py). Nothing
        # else may link a record to CUDL. What an earlier run derived from Cambridge is
        # dropped first: a corrected or withdrawn link must not survive in the cache.
        prev_cambridge_label = (current_meta.get('cambridge_resolution') or {}).get('label')
        was_cambridge = (current_meta.get('external_provider') == 'cambridge'
                         or is_on_host(current_meta.get('external_url'), CAMBRIDGE_HOSTS))
        if was_cambridge:
            for key in ('external_url', 'external_provider', 'cambridge_alignment',
                        'external_count_mismatch'):
                current_meta.pop(key, None)
        cambridge = self.resolve_cambridge(
            system_id, marc_url=marc_data.get('external_iiif_link'), crossref_svc=crossref_svc,
        )
        current_meta['cambridge_resolution'] = cambridge
        if was_cambridge and (cambridge['status'] != 'match'
                              or cambridge.get('label') != prev_cambridge_label):
            current_meta.pop('attribution', None)  # the old item's credit; recomputed below
        ext_link = None
        if cambridge['status'] == 'match':
            ext_link = cambridge['viewer_url']
            current_meta['external_url'] = ext_link
            current_meta['external_provider'] = 'cambridge'

        # 2a-manchester: build canvas entries directly from ALL crossref images (each has its own luna_id)
        if not ext_link and crossref_svc and crossref_svc.is_available():
            manchester_canvases = crossref_svc.get_manchester_canvases(system_id)
            if manchester_canvases:
                images_ext = manchester_canvases
                current_meta['external_provider'] = 'manchester'
                current_meta['attribution'] = 'The University of Manchester Library · CC BY-NC-SA 4.0'
                # Set a synthetic ext_link to prevent JTS/other fallback from running,
                # but skip fetch_external_iiif_data since we already have canvas entries
                ext_link = '__manchester_direct__'
                LOGGER.info(f"Using {len(manchester_canvases)} Manchester LUNA canvases for {system_id}")

        # 2a-jts: if no external link yet, try JTS Figgy manifest via crossref sidecar.
        # 260421 follow-up (L81): look up by sys_id (single JOIN on
        # nli_images ↔ jts_dpul) rather than iterating user-facing
        # call_number variants. The nli_images.Shelfmark column already
        # stores the canonical bare form ("ENA 1052.1") that jts_dpul
        # is keyed on, so one query replaces up to 16 variant lookups.
        if not ext_link and crossref_svc and crossref_svc.is_available():
            jts_urls = crossref_svc.get_jts_urls_for_sys_id(system_id)
            if jts_urls and jts_urls.get('manifest_url'):
                ext_link = jts_urls['manifest_url']
                current_meta['external_url'] = jts_urls.get('dpul_url') or ext_link
                current_meta['external_provider'] = 'jts'
                LOGGER.info(
                    f"Using JTS Figgy manifest for {system_id} "
                    f"(nli_images.Shelfmark={jts_urls.get('shelfmark')!r})"
                )

        # 2a. Fetch External IIIF (Cambridge / JTS — Manchester already resolved above)
        if ext_link and ext_link != '__manchester_direct__':
            ext_data = self.fetch_external_iiif_data(ext_link)
            if ext_data.get('canvases'):
                images_ext = ext_data['canvases'] # Format: [{'label': '...', 'url': '...'}]
                external_meta = ext_data.get('metadata', {})
                if not marc_attribution:
                    current_meta['attribution'] = ext_data.get('attribution')

        # 2a2. Check for Oxford Part images (if no Cambridge images)
        if not images_ext:
            # The desktop reads the Oxford parts at start, maybe after this lookup began
            # (desktop/startup_work.py): wait for them rather than miss the part's images.
            self.wait_for_oxford_parts()
            part_id = self.get_part_for_folio(system_id)
            if part_id:
                current_meta['oxford_part_id'] = part_id
                current_meta['oxford_volume_suffix'] = suffix
                part_meta = self.get_part_metadata(part_id)
                if part_meta:
                    current_meta['oxford_part_metadata'] = part_meta
                    if not current_meta.get('title') and part_meta.get('title'):
                        current_meta['title'] = part_meta['title']
                    if part_meta.get('direct_link'):
                        current_meta['external_url'] = part_meta['direct_link']

                part_images = self.get_part_images(part_id)
                if part_images:
                    # Convert Oxford Part images to the expected format (include thumb_url)
                    images_ext = [{
                        'label': img.get('label', ''),
                        'url': img.get('full_url', ''),
                        'thumb_url': img.get('thumb_url', ''),
                        'folio_num': img.get('folio_num')
                    } for img in part_images]
                    current_meta['attribution'] = OXFORD_IMAGE_CREDIT_EN
                    current_meta['thumb_url'] = part_images[0].get('thumb_url') or current_meta.get('thumb_url')
            elif (self.csv_bank.get(system_id) or {}).get('library_code') == 'Oxford':
                # A volume can be catalogued even when this leaf has no assigned part.
                volume_url = self.codico_mgr.get_bodleian_volume_url(csv_shelfmark)
                if volume_url:
                    current_meta['oxford_part_metadata'] = {'volume_url': volume_url}

        # 2b. Fetch NLI IIIF manifest for image FL IDs (crossref FGPImageNumberId != IIIF FL number)
        # Crossref is used for metadata (folio labels, image count) but NOT for image URLs.
        crossref_labels = {}
        if crossref_svc and crossref_svc.is_available():
            crossref_images = crossref_svc.get_images(system_id)
            if crossref_images:
                for img in crossref_images:
                    name = img.get('image_name', '')
                    if name:
                        crossref_labels[name] = name

        # Await NLI IIIF manifest (submitted concurrently with MARC above)
        try:
            nli_iiif_data = iiif_future.result(timeout=NLI_IIIF_FUTURE_TIMEOUT)
            unanswered = not nli_iiif_data.get('canvas_map') and bool(nli_iiif_data.get('unanswered'))
        except Exception:
            nli_iiif_data = {}  # Network/parse failure; proceed with empty metadata
            unanswered = True

        # What the page is showing when NLI could not answer: the fetch time of the
        # oldest stored copy served stale above (the web's browse note reads it), and
        # nothing once both answers are fresh again -- the entry is reused and saved.
        stale_since = _nli_store.stale_from(marc_data, nli_iiif_data)
        served_stale = any(isinstance(a, dict) and a.get(_nli_store.STALE_KEY)
                           for a in (marc_data, nli_iiif_data))
        if stale_since is not None:
            current_meta['nli_stale_from'] = stale_since
        else:
            current_meta.pop('nli_stale_from', None)

        # Also where the manifest did not come at all (the except above).
        nli_iiif_data = corrected_manifest(system_id, suffix, nli_iiif_data)
        images_nli = _nli_images(nli_iiif_data)

        # Penn item links survive an NLI outage. Publishing Penn images requires
        # a fresh match to the NLI folio labels for this record.
        from shared.nli_crossref_service import (
            katz_canvases, katz_component_links, katz_reference_revision, katz_viewer_url,
        )
        katz = katz_viewer_url(system_id)
        components = katz_component_links(system_id)
        if katz or components:
            current_meta['katz_checked'] = katz_reference_revision(system_id)
        if components:
            current_meta['katz_component_links'] = components
        if katz:
            current_meta['library_viewer_url'] = katz
            if not ext_link and not images_ext:
                current_meta['external_url'] = katz['url']
                images_ext = katz_canvases(system_id, images_nli) if suffix == 1 else []
                if images_ext:
                    current_meta['external_provider'] = 'katz'

        # NLI is not answering: the list this entry had stays, where it is this volume's. Katz's images,
        # above, are matched to a list that came.
        if unanswered and not images_nli and images_volume(system_id, current_meta) == suffix:
            images_nli = current_meta.get('images_nli') or []
        # Whose list it is, and whether there is none only because NLI is not answering: then no image
        # may stand in for a page's, and the list is asked for again (desktop/viewers.py).
        current_meta['images_nli_volume'] = suffix
        current_meta['nli_images_unanswered'] = unanswered and not images_nli

        if not current_meta.get('physical_desc'):
            current_meta['physical_desc'] = nli_iiif_data.get('physical_desc', '')

        # `attribution` is the credit for the manuscript's PRIMARY image source
        # (an external provider when it has one). `attribution_nli` keeps NLI's own
        # manifest credit no matter which won, so a viewer that falls back to the
        # NLI image can credit NLI instead of the provider.
        # A refresh whose manifest timed out or came back empty must not erase a
        # credit an earlier run already cached: enrich_metadata mutates the cached
        # dict in place and is re-run for cached manuscripts.
        _nli_attr = nli_iiif_data.get('attribution', '') or ''
        if _nli_attr or 'attribution_nli' not in current_meta:
            current_meta['attribution_nli'] = _nli_attr
        if images_ext and current_meta.get('external_provider') == 'katz':
            current_meta['attribution'] = 'Provided by the University of Pennsylvania Libraries.'
        elif marc_attribution:
            current_meta['attribution'] = marc_attribution
        elif not current_meta.get('attribution'):
            current_meta['attribution'] = current_meta['attribution_nli']

        if nli_iiif_data.get('canvas_map'):
            current_meta['canvas_map'] = nli_iiif_data['canvas_map']

        # Prioritize External if available, but keep both sets.
        # 260419-cfx / 260421-aln: when both lists are populated, classify CUDL
        # alignment per (folio_num, side) rather than just length. Misaligned
        # CUL/Cambridge manuscripts (count or position mismatch) default to
        # NLI; CUDL stays in images_ext so UI can still offer it as a manual
        # switch. Non-CUL Cambridge (Mosseri, Gaster, private collections) is
        # intentionally exempt — those have NLI stubs that 503, so images_ext
        # must remain primary there (see gui_threads.py / web/pages/puzzle.py).
        ext_provider = current_meta.get('external_provider', '')
        lib_code = self.csv_bank.get(system_id, {}).get('library_code', '')
        cambridge_alignment = None
        if (
            images_ext and images_nli
            and ext_provider == 'cambridge' and lib_code == 'CUL'
        ):
            from shared.nli_crossref_service import classify_cambridge_alignment
            cambridge_alignment = classify_cambridge_alignment(
                system_id, images_ext, svc=crossref_svc,
            )
            current_meta['cambridge_alignment'] = cambridge_alignment

        misaligned = bool(
            cambridge_alignment and cambridge_alignment.get('verdict') == 'misaligned'
        )
        if misaligned:
            current_meta['images'] = images_nli
            current_meta['external_count_mismatch'] = True
        else:
            current_meta['images'] = images_ext if images_ext else images_nli
        current_meta['images_nli'] = images_nli
        current_meta['images_ext'] = images_ext
        current_meta['external_meta'] = external_meta

        # 3. Enrich with image source info and folio labels
        if crossref_svc and crossref_svc.is_available():
            try:
                shelfmark = current_meta.get('shelfmark', '')
                norm_sm = normalize_shelfmark(shelfmark) if shelfmark else ''
                current_meta['image_source_info'] = crossref_svc.get_image_sources(
                    system_id, normalized_shelfmark=norm_sm,
                    cambridge=cambridge['status'] == 'match',
                )
                current_meta['folio_images'] = crossref_svc.get_folio_images(system_id)

                # Physical metadata
                phys_meta = crossref_svc.get_physical_metadata(system_id)
                if phys_meta:
                    current_meta['physical_metadata'] = phys_meta

                # Library viewer URL -- the CUDL item itself
                # when the Cambridge decision named one, not a CUDL search.
                lib_url = crossref_svc.get_library_viewer_url(
                    system_id,
                    cambridge_viewer_url=cambridge['viewer_url'] if cambridge['status'] == 'match' else None,
                )
                if lib_url:
                    current_meta['library_viewer_url'] = lib_url

                # Metadata enrichment from NLI crossref
                # Neubauer-Cowley catalog entry (Oxford manuscripts)
                catalog_entry = crossref_svc.get_catalog_entry(system_id)
                if catalog_entry:
                    current_meta['catalog_entry'] = catalog_entry

                # Collection and storage references
                coll_storage = crossref_svc.get_collection_storage(system_id)
                if coll_storage:
                    current_meta['collection_storage'] = coll_storage
            except Exception as e:
                LOGGER.debug(f"Folio enrichment error for {system_id}: {e}")

        # FJMS bibliography and catalog references
        fjms_svc = _get_fjms_service()
        if fjms_svc and fjms_svc.is_available():
            try:
                bib_entries = fjms_svc.get_bibliography(system_id)
                if bib_entries:
                    current_meta['bibliography'] = bib_entries

                cat_refs = fjms_svc.get_catalog_refs(system_id)
                if cat_refs:
                    current_meta['catalog_refs'] = cat_refs

                source_names = fjms_svc.get_source_names(system_id)
                if source_names:
                    current_meta['source_names'] = source_names
            except Exception as e:
                LOGGER.debug(f"FJMS metadata enrichment error for {system_id}: {e}")

        # Update cache precedence (Enrichment overrides basic placeholders)
        if marc_data.get('english_title') and not current_meta.get('title'):
            current_meta['title'] = marc_data['english_title']

        if marc_data.get('shelfmark_alt') and (not current_meta.get('shelfmark') or current_meta.get('shelfmark') == 'Unknown'):
            current_meta['shelfmark'] = marc_data['shelfmark_alt']

        self.nli_cache[system_id] = current_meta
        has_images = bool(current_meta.get('images_nli') or current_meta.get('images_ext')
                          or current_meta.get('images'))
        if suffix == 1 and marc_data and has_images and not served_stale and not unanswered:
            # Only a whole, current answer counts as fresh: a failed catalogue or image-list
            # fetch (NLI's manifest can fail while its MARC record comes), or an old copy served
            # while NLI was down, is tried again on the next visit, not kept for hours.
            self._enriched_times()[system_id] = _time.monotonic()
        else:
            self._enriched_times().pop(system_id, None)
        return current_meta

    def _enriched_times(self) -> dict:
        times = getattr(self, '_enriched_at', None)
        if times is None:
            times = self._enriched_at = {}
        return times

    def enriched_recently(self, system_id, max_age=ENRICHED_FRESH_SECONDS) -> bool:
        """True when ``enrich_metadata`` gave ``system_id`` a whole answer in this process
        within ``max_age`` seconds. Browse then shows the cached entry at once instead of
        enriching it again (2026-11-22: the desktop's return to a manuscript took 0.8 s,
        most of it this refresh)."""
        at = self._enriched_times().get(system_id)
        return at is not None and (_time.monotonic() - at) <= max_age

    def fetch_volume_manifest(self, system_id, suffix):
        """Lightweight manifest-only fetch for volume switches (no MARC, no FJMS, no crossref).

        Returns a dict with 'images_nli' list for the requested suffix, suitable for
        updating ManuscriptViewerWidget without re-running full enrichment; 'unanswered': the list
        is empty because NLI is not answering.
        """
        listed = self.fetch_iiif_manifest(system_id, suffix=suffix)
        images_nli = _nli_images(listed)
        unanswered = not images_nli and bool(listed.get('unanswered'))
        if unanswered:
            images_nli = self.nli_images_of(system_id, suffix)
        return {'images_nli': images_nli, 'suffix': suffix, 'unanswered': unanswered and not images_nli}

    def fetch_external_iiif_data(self, view_url):
        """
        Generic handler to fetch external IIIF data.
        Currently supports CUDL logic: /view/ -> /iiif/ manifest.
        Returns: {'attribution': str, 'metadata': dict, 'canvases': [{'label': str, 'url': str}]}
        """
        if not view_url: return {}
        cached = self._external_iiif_cached(view_url)
        if cached is not None:
            return cached
        result = self._fetch_external_iiif_data(view_url)
        if result.get('canvases'):
            self._external_iiif_store(view_url, result)
        return copy.deepcopy(result)

    def _external_iiif_state(self):
        state = getattr(self, '_ext_iiif', None)
        if state is None:
            state = self._ext_iiif = (OrderedDict(), threading.Lock())
        return state

    def _external_iiif_cached(self, view_url):
        entries, lock = self._external_iiif_state()
        with lock:
            hit = entries.get(view_url)
            if hit is None:
                return None
            stored_at, result = hit
            if _time.monotonic() - stored_at > EXTERNAL_IIIF_CACHE_TTL:
                del entries[view_url]
                return None
            entries.move_to_end(view_url)
            return copy.deepcopy(result)

    def _external_iiif_store(self, view_url, result):
        entries, lock = self._external_iiif_state()
        with lock:
            entries[view_url] = (_time.monotonic(), copy.deepcopy(result))
            entries.move_to_end(view_url)
            while len(entries) > EXTERNAL_IIIF_CACHE_MAX:
                entries.popitem(last=False)

    def _fetch_external_iiif_data(self, view_url):
        """The network half of ``fetch_external_iiif_data`` (which keeps its answers)."""
        # CUDL Conversion Logic
        manifest_url = view_url
        if "cudl.lib.cam.ac.uk/view/" in view_url:
            base = view_url.replace("/view/", "/iiif/")
            manifest_url = re.sub(r'/\d+$', '', base)

        if manifest_url.startswith("http://"):
            manifest_url = manifest_url.replace("http://", "https://")

        result = {
            'attribution': 'External Library',
            'metadata': {},
            'canvases': []
        }

        try:
            session = self._make_session()
            # 260421 follow-up (L81 lag): 10s was overkill — Figgy/CUDL
            # normally respond in <2s. Shorten so a slow external host
            # does not gate the whole browse navigation.
            # An open breaker raises HostUnavailable: the failure answer below, not kept.
            resp = guarded_get(manifest_url, path='external_iiif_manifest',
                               getter=lambda u, **kw: self._library_get(session, u, **kw),
                               timeout=EXTERNAL_IIIF_HTTP_TIMEOUT)
            if resp.status_code == 200:
                data = resp.json()

                # Attribution
                attr = data.get('attribution')
                if isinstance(attr, str):
                    result['attribution'] = attr
                elif isinstance(attr, list) and attr:
                    result['attribution'] = str(attr[0])
                elif data.get('label'):
                    result['attribution'] = str(data.get('label'))

                # Metadata
                if 'metadata' in data:
                    import re as _re_meta
                    for item in data['metadata']:
                        label = str(item.get('label', '')).lower()
                        val = str(item.get('value', ''))
                        if label in ['abstract', 'condition', 'provenance', 'physical description']:
                            # Strip HTML tags from IIIF manifest values (e.g. <p style='...'> wrappers)
                            val = _re_meta.sub(r'<[^>]+>', '', val).strip()
                            result['metadata'][label.title()] = val

                # Canvases (Images with Labels)
                if 'sequences' in data and data['sequences']:
                    for idx, canvas in enumerate(data['sequences'][0].get('canvases', [])):
                        lbl = canvas.get('label', f"Img {idx + 1}")
                        images = canvas.get('images', [])
                        if images:
                            resource = images[0].get('resource', {})
                            service = resource.get('service', {})
                            # Try to get the service ID (base URL) for flexible resizing
                            img_id = service.get('@id') if service else resource.get('@id')

                            if img_id:
                                # Extract folio_num + folio_side from label for
                                # proper page indexing. Labels like "1", "1r",
                                # "1v", "f.2v" → (1,'r'|'v'); "Binding"/"Cover"
                                # → (None, None). See _parse_cudl_label below.
                                folio_num, folio_side = _parse_cudl_label(lbl)
                                result['canvases'].append({
                                    'label': lbl, 'url': img_id,
                                    'folio_num': folio_num,
                                    'folio_side': folio_side,
                                })

            return result
        except Exception as e:
            LOGGER.warning(f"External IIIF fetch failed for {view_url}: {e}")
            return result

    def _fetch_single_worker(self, system_id):
        # Synthetic sys_ids skip the NLI MARC network call
        # (no Alma record exists). Returns the default empty meta structure.
        from shared.synthetic_sys_id import is_synthetic_sys_id
        meta = {'shelfmark': 'Unknown', 'title': '', 'desc': '', 'fl_ids': [], 'thumb_url': None, 'thumb_checked': False}
        if is_synthetic_sys_id(system_id):
            # Must return the (system_id, meta) 2-tuple like every other path —
            # callers unpack it (`_, meta = ...` at fetch_nli_data; `sid, meta =
            # future.result()` in batch_fetch_shelfmarks). Returning a bare dict
            # raised "ValueError: too many values to unpack" for any synthetic
            # sys_id absent from both nli_cache and csv_bank.
            return system_id, meta

        # Shared NLI circuit breaker guard. Without this, the
        # retry loop below (2 attempts * (10s + 1s sleep) = up to 22s of
        # blocking) re-burns on every navigation when NLI is degraded.
        # `is_synthetic_sys_id` check is intentionally BEFORE this so synthetic
        # sys_ids do not consume breaker logic.
        if _nli_circuit_is_open():
            return system_id, meta

        url = f"{Config.NLI_IIIF_BASE}/marc/bib/{system_id}"

        headers = Config.HTTP_HEADERS

        import time

        for attempt in range(2):
            # Per-iteration breaker recheck.
            # If the first attempt tripped the breaker, the second retry
            # must short-circuit immediately rather than burn another timeout.
            if _nli_circuit_is_open():
                break
            try:
                time.sleep(0.3)
                session = self._make_session()
                resp = self._library_get(
                    session,
                    url,
                    headers=headers,
                    timeout=(NLI_CONNECT_TIMEOUT, NLI_MARC_READ_TIMEOUT),
                )

                if resp.status_code == 200:
                    try:
                        root = ET.fromstring(resp.content)

                        # --- 1. Extract Representative FL (907 $d) ---
                        # This is the "Cover Image" or main representative FL
                        rep_fl = None
                        for df in root.findall("marc:datafield[@tag='907']", self.ns):
                            fix = CORRECTIONS.get(system_id)
                            if fix and df.findtext("marc:subfield[@code='c']", "", self.ns) == fix.foreign_ie:
                                continue
                            sf = df.find("marc:subfield[@code='d']", self.ns)
                            if sf is not None and sf.text:
                                clean_fl = sf.text.strip()
                                if clean_fl.startswith("FL"):
                                    rep_fl = clean_fl
                                    break

                        # --- 2. Extract Standard Metadata ---
                        c_942 = None; c_907 = None; c_090 = None; c_avd = None
                        fl_ids = self._extract_fl_ids(root) # Backup list

                        for df in root.findall('marc:datafield', self.ns):
                            tag = df.get('tag')
                            def get_val(code):
                                sf = df.find(f"marc:subfield[@code='{code}']", self.ns)
                                return sf.text if sf is not None else None

                            if tag == '942':
                                val = get_val('z')
                                if val:
                                    if not c_942: c_942 = val
                                    elif val.isdigit(): pass
                                    else: c_942 = val
                            elif tag == '907':
                                val = get_val('e')
                                if val: c_907 = val
                            elif tag == '090':
                                val = get_val('a')
                                if val and "MSS" not in val: c_090 = val
                            elif tag == 'AVD':
                                val = get_val('e')
                                if val: c_avd = val
                            elif tag == '245':
                                val = get_val('a')
                                if val: meta['title'] = val.rstrip('./,:;')

                        final = c_942 or c_907 or c_090 or c_avd
                        if final: meta['shelfmark'] = final

                        meta['fl_ids'] = fl_ids

                        # --- 3. Set Thumbnail URL ---
                        # PRIORITIZE the Representative FL found in 907 $d
                        if rep_fl:
                             meta['thumb_url'] = self._resolve_thumbnail([rep_fl])
                        else:
                             # Only if missing, fallback to the list
                             meta['thumb_url'] = self._resolve_thumbnail(fl_ids)

                        meta['thumb_checked'] = True
                        _nli_record_success(path='_fetch_single_worker')
                        return system_id, meta

                    except ET.ParseError:
                        # Parse error — code-level, not upstream. Bail out of
                        # the retry loop without incrementing the breaker.
                        break
                elif resp.status_code == 429:
                    _nli_record_failure(failure_type='429', path='_fetch_single_worker')
                    time.sleep(1)
                elif 500 <= resp.status_code < 600:
                    _nli_record_failure(failure_type='5xx', path='_fetch_single_worker')
                    time.sleep(1)
                else:
                    # 404 / other 4xx — break out, do not touch the breaker.
                    break
            except requests.exceptions.Timeout:
                _nli_record_failure(failure_type='timeout', path='_fetch_single_worker')
                time.sleep(1)
            except requests.exceptions.ConnectionError:
                _nli_record_failure(failure_type='connection_error', path='_fetch_single_worker')
                time.sleep(1)
            except Exception:
                # Non-network error (DNS lookup quirks, etc.) — preserve
                # existing retry-with-sleep behavior but do NOT touch the
                # breaker.
                time.sleep(1)

        return system_id, meta

    def _extract_fl_ids(self, root):
        fl_ids = []
        sid = root.findtext("marc:controlfield[@tag='001']", "", self.ns)
        fix = CORRECTIONS.get(sid)
        for df in root.findall("marc:datafield[@tag='907']", self.ns):
            if fix and df.findtext("marc:subfield[@code='c']", "", self.ns) == fix.foreign_ie:
                continue
            for sf in df.findall("marc:subfield[@code='d']", self.ns):
                val = (sf.text or "").strip()
                if val.startswith("FL"):
                    fl_ids.append(val)
        return fl_ids

    def _resolve_thumbnail(self, fl_ids, size=320, session=None):
        if not fl_ids: return None

        # Ensure it's iterable but treat string as single item list
        if isinstance(fl_ids, str): fl_ids = [fl_ids]

        for fl_id in fl_ids:
            if not fl_id: continue

            # Robust extraction of digits
            raw_str = str(fl_id)
            digits = re.sub(r"\D", "", raw_str)

            # Basic validation: FL IDs are usually long (e.g. 7+ digits)
            if not digits or len(digits) < 4: continue

            # Return the URL that worked in debug
            return f"{Config.NLI_IIIF_BASE}/FL{digits}/full/400,/0/default.jpg"

        return None

    @staticmethod
    def get_rosetta_fallback_url(fl_id):
        """Construct a fallback URL for Rosetta stream if IIIF fails.
        Returns full-resolution image (TIFF) from Rosetta delivery."""
        if not fl_id: return None
        raw_str = str(fl_id)
        digits = re.sub(r"\D", "", raw_str)
        if not digits: return None
        return f"https://rosetta.nli.org.il/delivery/DeliveryManagerServlet?dps_func=stream&dps_pid=FL{digits}"

    def _fetch_fl_ids(self, system_id):
        # Synthetic sys_ids have no NLI manifest — skip the network call.
        from shared.synthetic_sys_id import is_synthetic_sys_id
        if is_synthetic_sys_id(system_id):
            return []

        # Shared NLI circuit breaker guard. `is_synthetic_sys_id`
        # check is intentionally BEFORE this so synthetic sys_ids do not consume
        # breaker logic.
        if _nli_circuit_is_open():
            return []

        url = f"{Config.NLI_IIIF_BASE}/marc/bib/{system_id}"
        headers = Config.HTTP_HEADERS
        try:
            session = self._make_session()
            resp = self._library_get(
                session,
                url,
                headers=headers,
                timeout=(NLI_CONNECT_TIMEOUT, NLI_MARC_READ_TIMEOUT),
                allow_redirects=True,
            )
            if resp.status_code == 200:
                root = ET.fromstring(resp.content)
                _nli_record_success(path='_fetch_fl_ids')
                return self._extract_fl_ids(root)
            elif resp.status_code == 429:
                _nli_record_failure(failure_type='429', path='_fetch_fl_ids')
            elif 500 <= resp.status_code < 600:
                _nli_record_failure(failure_type='5xx', path='_fetch_fl_ids')
            # 404 / other 4xx -> just return [] without touching the breaker.
        except requests.exceptions.Timeout as e:
            LOGGER.debug('Metadata batch fetch timeout: %s', e)
            _nli_record_failure(failure_type='timeout', path='_fetch_fl_ids')
            return []
        except requests.exceptions.ConnectionError as e:
            LOGGER.debug('Metadata batch fetch connection error: %s', e)
            _nli_record_failure(failure_type='connection_error', path='_fetch_fl_ids')
            return []
        except Exception as e:
            LOGGER.debug('Metadata batch fetch failed (non-network): %s', e)
            return []
        return []

    def get_thumbnail(self, system_id, size=320):
        meta = self.nli_cache.get(system_id)
        if meta and meta.get('thumb_checked') and meta.get('thumb_url'):
            return meta.get('thumb_url')

        fl_ids = []
        if meta:
            fl_ids = meta.get('fl_ids', [])
        if not fl_ids:
            fl_ids = self._fetch_fl_ids(system_id)

        thumb_url = self._resolve_thumbnail(fl_ids, size=size)

        # Only the thumbnail fields are written, onto the entry as it is at the moment of
        # writing, in one locked step (_BoundedLRUCache.merge_fields). enrich_metadata
        # publishes whole entries: putting back the entry read above -- or a copy taken
        # one step before the write -- could undo an enrichment published meanwhile, and
        # with it the record's Cambridge decision and images.
        fields = {'fl_ids': fl_ids, 'thumb_url': thumb_url, 'thumb_checked': True}
        base = meta if meta is not None else {'shelfmark': 'Unknown', 'title': '', 'desc': ''}
        merge = getattr(self.nli_cache, 'merge_fields', None)
        if callable(merge):
            merge(system_id, fields, default=base)
        else:  # a plain dict (tests): one thread
            entry = dict(self.nli_cache.get(system_id) or base)
            entry.update(fields)
            self.nli_cache[system_id] = entry
        return thumb_url

    def batch_fetch_shelfmarks(self, system_ids, progress_callback=None, use_network=True, check_cancel=None):
        """
        Populate metadata cache.
        use_network=False -> Only loads from local CSV/Cache (Instant).
        use_network=True  -> Fetches missing items from NLI.

        The catalogue's title wins: an id libraries.csv covers is never fetched from the
        network, and a title cached for it earlier (fetched before libraries.csv was loaded, by
        any version sharing nli_cache.pkl) is replaced by the catalogue's. While an expected
        load of the catalogue is under way (``catalogue_pending``), the network step waits for it.
        """
        if use_network and self.catalogue_pending():
            if not self.wait_for_catalogue(check_cancel=check_cancel):
                return

        # Step A: Fast fetch from CSV (no network)
        corrected = False
        for sid in system_ids:
            if check_cancel and check_cancel(): return
            row = self.csv_bank.get(sid)
            if row is None:
                continue
            if sid not in self.nli_cache:
                self.fetch_nli_data(sid) # This fetches from CSV automatically now
            elif self._take_catalogue_title(sid, row):
                corrected = True

        # If only local work requested, stop here
        if not use_network:
            if corrected:
                self.save_caches()
            return

        # Step B: Identify what is *really* missing: never an id the catalogue covers
        to_fetch = [sid for sid in system_ids if sid not in self.nli_cache and sid not in self.csv_bank]

        if not to_fetch:
            if corrected:
                self.save_caches()
            if progress_callback:
                for i, sid in enumerate(system_ids):
                     progress_callback(i + 1, len(system_ids), sid)
            return

        # Step C: Network download (only if use_network=True)
        futures = {self.nli_executor.submit(self._fetch_single_worker, sid): sid for sid in to_fetch}
        current_progress = len(system_ids) - len(to_fetch)

        for future in as_completed(futures):
            if check_cancel and check_cancel():
                # The requests still queued are dropped, not left to run unread on
                # the shared executor: the request that replaced this one asks for
                # the ids it did not reach again. The
                # ones already running finish unread.
                for pending in futures:
                    pending.cancel()
                break
            sid, meta = future.result()
            self.nli_cache[sid] = meta
            current_progress += 1
            if progress_callback:
                progress_callback(current_progress, len(system_ids), sid)

        self.save_caches()

    def _take_catalogue_title(self, sid, row) -> bool:
        """Put libraries.csv's title (*row*'s) on *sid*'s cached entry when the cache holds
        another one; True when it did. An untitled catalogue record keeps the cached title,
        which ``get_meta_for_id`` shows in its place (grouping reads ``catalogue_first_title``)."""
        title = row.get('title') or ''
        entry = self.nli_cache.get(sid)
        if not title or entry is None or entry.get('title') == title:
            return False
        merge = getattr(self.nli_cache, 'merge_fields', None)
        if callable(merge):
            merge(sid, {'title': title})
        else:  # a plain dict (tests): one thread
            self.nli_cache[sid] = dict(entry, title=title)
        return True

    def _title_latin_words(self):
        """``(words, near cache)``: the Latin-letter words of the catalogue titles and the
        NLI cache titles (lower case), which the near spellings of a Latin Title query word
        are kept against, and the cache of what was kept (``_title_latin_near``).

        The catalogue's words are read on first use (~0.4 s for ~11,000 words) and again once
        it has grown (it loads in the background); the NLI cache's whenever it has changed
        since (its ``revision``), so a spelling a newly fetched NLI title holds is found, as
        ``search_by_meta`` scans that title. A cache that counts no writes (a plain dict) is
        read every time: its size would miss a title replaced in place. Either change clears
        the near cache. Title searches run in parallel threads: built under the lock."""
        def latin_words(titles):
            words = set()
            for title in titles:
                if title:
                    words.update(_LATIN_WORD_RE.findall(title.lower()))
            return frozenset(words)

        nli = self.nli_cache
        with _TITLE_WORDS_LOCK:
            csv_key = len(self.csv_bank)
            revision = getattr(nli, 'revision', None)
            # object(): never equal to the last key, so a cache without a revision is read again.
            # The cache itself, not its id: a cache loaded in its place may reuse the id.
            nli_key = (nli, revision) if revision is not None else object()
            cached = self._title_latin_words_cache
            if cached is not None and cached[0] == csv_key and cached[2] == nli_key:
                return cached[4], cached[5]
            if cached is not None and cached[0] == csv_key:
                csv_words = cached[1]
            else:
                csv_words = latin_words(data.get('title') for data in list(self.csv_bank.values()))
            if cached is not None and cached[2] == nli_key:
                nli_words = cached[3]
            else:
                nli_words = latin_words(data.get('title') for _sid, data in list(nli.items())
                                        if isinstance(data, dict))
            cached = (csv_key, csv_words, nli_key, nli_words, csv_words | nli_words, {})
            self._title_latin_words_cache = cached
            return cached[4], cached[5]

    def _title_latin_near(self, word):
        """The near spellings of the Latin query word *word* that the titles hold as words,
        remembered for the last ``_TITLE_NEAR_CACHE_SIZE`` words: ``near_spellings`` keeps
        nothing, and two edits are ~100,000 strings (0.14 s at nine letters)."""
        words, kept = self._title_latin_words()
        with _TITLE_WORDS_LOCK:
            hit = kept.get(word)
        if hit is not None:
            return hit
        from shared.near_spellings import near_spellings
        hit = frozenset(near_spellings(word) & words)
        with _TITLE_WORDS_LOCK:
            while len(kept) >= _TITLE_NEAR_CACHE_SIZE:
                kept.pop(next(iter(kept)))
            kept[word] = hit
        return hit

    def search_by_meta(self, query, field, near_spellings=False):
        """Search for system IDs where the specified field matches the query.

        Uses precise matching to avoid false positives like 120.2 matching 120.25.
        For shelfmarks, uses normalization to handle format variations like:
        - "ts12.123" or "T-S 12 123" matching "T-S 12.123"
        - Missing/extra spaces, dashes, dots
        - Case insensitivity

        *near_spellings* (title only): each query word is found as
        typed or as a near spelling, in any order (``_title_matcher``).
        """
        results = set()
        q_norm = query.lower().strip()

        if field == 'shelfmark':
            shelfmark_query = _shelfmark_query(query, self._normalize_shelfmark)
            # 1. The catalogue, through its index (or every record while it loads)
            results.update(self._shelfmark_search_catalogue(shelfmark_query))
            # 2. The NLI cache (for items not in CSV or updated)
            for sys_id, data in self.nli_cache.items():
                val = data.get(field, '')
                if val and _shelfmark_matches(self._nli_shelfmark_forms_for(sys_id, val), shelfmark_query):
                    results.add(sys_id)
        else:
            # Other fields (title): substring match; quote marks per _title_matcher
            matches = _title_matcher(query, near_spellings, self._title_latin_near)
            if matches is None:
                return []
            # 1. Search in CSV Bank (Fastest) — snapshot to avoid concurrent modification
            for sys_id, data in list(self.csv_bank.items()):
                val = data.get(field, '')
                if val and matches(val):
                    results.add(sys_id)

            # 2. Search in NLI Cache (for items not in CSV or updated)
            for sys_id, data in self.nli_cache.items():
                val = data.get(field, '')
                if val and matches(val):
                    results.add(sys_id)

        # CUDL classmark fallback. Zero-regression by construction:
        # only runs when canonical matching returned no hits.
        if field == 'shelfmark' and not results:
            try:
                from shared.shelfmark_bridge import lookup_cudl
                hit = lookup_cudl(query)
                if hit and hit.get('sys_id'):
                    results.add(hit['sys_id'])
            except ImportError as e:
                _warn_bridge_import_failed(e)
            except Exception as e:
                LOGGER.debug("Bridge fallback failed for query %r: %s", query, e)

        # Catalogue-form fallback: only
        # for a catalogue-shaped query that found nothing, so an ordinary empty search never
        # builds the shelfmark index (a research worker would pay seconds and ~160 MiB for it).
        # Exact or catalogue-form records only, never substring options.
        if field == 'shelfmark' and not results:
            from shared.catalog_shelfmark import looks_like_catalogue_form
            if looks_like_catalogue_form(query):
                try:
                    answer = self.resolve_catalog_form(query, limit=500)
                    if answer['sys_id']:
                        results.add(answer['sys_id'])
                    results.update(o['sys_id'] for o in answer['options'])
                except Exception:
                    LOGGER.warning("Catalogue-form search fallback failed for %r", query, exc_info=True)

        return list(results)

    def _shelfmark_search_catalogue(self, shelfmark_query):
        """The csv_bank sys_ids whose shelfmark matches a ``_shelfmark_query``.

        Through ``_ShelfmarkSearchIndex`` once libraries.csv is loaded to the end;
        over every record before that (the web app loads it in the background, and an
        index of a partial load would be reused), and for a query with nothing to
        narrow by. Both give the rules' answer; the index only chooses who is tested.
        """
        normalize = self._normalize_shelfmark
        index = None
        if (self._csv_bank_loaded and self.csv_bank
                and not _shelfmark_query_is_degenerate(shelfmark_query)):
            index = self._shelfmark_search_index_for(self.csv_bank)
        if index is None:
            return self._shelfmark_scan_catalogue(shelfmark_query)
        found = set()
        bank = self.csv_bank
        for sys_id in index.candidates(shelfmark_query):
            if any(_shelfmark_matches(_shelfmark_forms(value, normalize), shelfmark_query)
                   for value in shown_names(bank.get(sys_id))):
                found.add(sys_id)
        return found

    def _shelfmark_scan_catalogue(self, shelfmark_query):
        """The rules over every record of csv_bank: the reference the index must agree
        with, and the path while the catalogue loads."""
        normalize = self._normalize_shelfmark
        found = set()
        for sys_id, data in list(self.csv_bank.items()):
            if any(_shelfmark_matches(_shelfmark_forms(value, normalize), shelfmark_query)
                   for value in shown_names(data)):
                found.add(sys_id)
        return found

    def _shelfmark_search_index_for(self, csv_bank):
        """The ``_ShelfmarkSearchIndex`` of this csv_bank, built once (a few seconds
        over the corpus) and replaced when the bank is reloaded or replaced."""
        index = getattr(self, '_shelfmark_search_index', None)
        if index is not None and index.is_for(csv_bank):
            return index
        with _SHELFMARK_SEARCH_BUILD.held():
            index = getattr(self, '_shelfmark_search_index', None)
            if index is not None and index.is_for(csv_bank):
                return index
            index = _ShelfmarkSearchIndex(csv_bank, self._normalize_shelfmark,
                                          wanted=_SHELFMARK_SEARCH_BUILD.wanted)
            self._shelfmark_search_index = index
        return index

    def _nli_shelfmark_forms_for(self, sys_id, value):
        """``_shelfmark_forms`` of an NLI-cache shelfmark, kept from one search to the
        next while the entry's shelfmark is that string (the cache changes under
        fetches, so it is not indexed as a whole)."""
        cache = getattr(self, '_nli_shelfmark_forms', None)
        if cache is None:
            cache = self._nli_shelfmark_forms = {}
        known = cache.get(sys_id)
        if known is not None and known[0] == value:
            return known[1]
        if len(cache) > 2 * len(self.nli_cache) + 1000:
            # Entries evicted from the NLI cache: drop their forms.
            live = set(self.nli_cache.keys())
            for stale in [key for key in cache if key not in live]:
                del cache[stale]
        forms = _shelfmark_forms(value, self._normalize_shelfmark)
        cache[sys_id] = (value, forms)
        return forms

    def prewarm_shelfmark_search(self, timeout: float = 300.0) -> bool:
        """Build the Shelfmark search index now (web/main.py, in a background thread
        at server start), so the first lookup after a restart does not: ~2 s over the
        corpus. Waits up to *timeout* seconds for libraries.csv to be read to the end;
        False when it was not."""
        if not self._csv_bank_loaded:
            done = getattr(self, "_csv_bank_done", None)
            if done is not None:
                done.wait(timeout)
        if not self._csv_bank_loaded or not self.csv_bank:
            return False
        self._shelfmark_search_index_for(self.csv_bank)
        return True

    # ---------------- Shelfmark Resolution Helpers ----------------
    def _normalize_shelfmark(self, shelfmark: str) -> str:
        """Normalize shelfmarks using the canonical module-level function."""
        return normalize_shelfmark(shelfmark)

    def _cached_shelfmarks(self):
        """A frozen copy of the NLI cache's shelfmark strings: {sys_id: ((shelfmark, alt...), title)}.

        Only strings: a bad cached value never reaches the index or provenance."""
        frozen = {}
        for sys_id, data in list(self.nli_cache.items()):
            found = tuple(v for v in (data.get('shelfmark'), data.get('shelfmark_alt')) if isinstance(v, str) and v)
            if found:
                frozen[sys_id] = (found, data.get('title', ''))
        return frozen

    def _iter_shelfmark_sources(self, cached=None):
        """Yield shelfmark candidates from CSV bank and cached metadata (``cached``: a
        ``_cached_shelfmarks()`` copy; the live cache when None)."""
        # CSV bank: as it is now, for the load may still be adding to it on another thread
        for sys_id, data in list(self.csv_bank.items()):
            title = data.get('title', '')
            variants = data.get('call_numbers_raw') or [data.get('shelfmark', '')]
            for shelf in variants:
                if shelf:
                    yield sys_id, shelf, title
        # NLI cache (may contain enriched shelfmarks)
        for sys_id, (candidates, title) in (cached if cached is not None else self._cached_shelfmarks()).items():
            for candidate in candidates:
                yield sys_id, candidate, title

    def _get_shelfmark_index(self):
        """Build or return cached pre-normalized shelfmark index.

        Returns a list (``_ShelfmarkIndex``) of (sys_id, shelfmark, title, norm_shelf,
        norm_shelf_no_dots) tuples, already deduplicated by (sys_id, norm_shelf). Its
        ``cached_variants`` are the NLI-cache strings it was built from: the index entries and the
        collection provenance (``catalog_shelfmark.in_libraries``) come from one frozen copy and are
        published by one assignment, so a cache eviction or a concurrent rebuild can never pair
        these entries with other provenance.
        """
        if hasattr(self, '_shelfmark_index') and self._shelfmark_index is not None:
            # The web app loads libraries.csv in a background thread. If shelfmark search runs
            # before that finishes, we can cache an empty index and then keep reusing it forever.
            # Rebuild once csv_bank has data.
            if self._shelfmark_index or not self.csv_bank:
                return self._shelfmark_index
            self._shelfmark_index = None

        if not self.csv_bank:
            # Fall back to a synchronous load when browse shelfmark search beats the background loader.
            self._load_csv_bank()

        if self._shelfmark_index is not None:
            return self._shelfmark_index

        with _SHELFMARK_INDEX_BUILD.held():
            if self._shelfmark_index is not None:     # built by another thread meanwhile
                return self._shelfmark_index
            cached = self._cached_shelfmarks()
            index = _ShelfmarkIndex()
            index.cached_variants = {sys_id: candidates for sys_id, (candidates, _title) in cached.items()}
            index.catalogue = (id(self.csv_bank), len(self.csv_bank), bool(self._csv_bank_loaded))
            seen = set()
            wanted = _SHELFMARK_INDEX_BUILD.wanted
            for n, (sys_id, shelf, title) in enumerate(self._iter_shelfmark_sources(cached)):
                if not n & 4095:
                    # The startup queue's build gives way to a search, unless a Go to waits
                    # for it (shared/background_work.py).
                    background_work.checkpoint(wanted)
                norm_shelf = normalize_shelfmark(shelf)
                if not norm_shelf or (sys_id, norm_shelf) in seen:
                    continue
                seen.add((sys_id, norm_shelf))
                index.append((sys_id, shelf, title, norm_shelf, norm_shelf.replace('.', '')))

            # One begun while the catalogue was being read is not kept past the load's end, which
            # drops the index for the next lookup to build whole.
            if index.catalogue[2] or not self._csv_bank_loaded:
                self._shelfmark_index = index
        return index

    def prewarm_browse_resolver(self):
        """Build Browse's shelfmark resolver index (``_get_shelfmark_index``; 5.6 s over the corpus,
        measured 2026-11-23) in the calling thread: the desktop's startup queue, so neither a
        restored Browse state nor the first Go to by shelfmark builds it on the UI thread. Only
        once libraries.csv is read to the end; False before."""
        if not self._csv_bank_loaded or not self.csv_bank:
            return False
        self._get_shelfmark_index()
        return True

    def has_shelfmark(self, query) -> bool:
        """True when ``query`` is a catalogue shelfmark exactly, as ``resolve_system_by_shelfmark``
        compares them (normalised; with a library name off its front, or whole).

        For the website's go-to boxes (``web/home_query.py``): a rule-based recogniser
        cannot know every catalogue form (``Mingana 9``, ``P. Mich. Inv. 531``), so what it
        calls text is looked up here before it is searched. Binary searches of the Shelfmark
        search index, which the server builds at start (``prewarm_shelfmark_search``): each
        record's shelfmark (``norm_keys``) and the hashes of its other call numbers
        (``alternate_hashes``: ``Gaster, Moses Collection Printed series 61``; a hash
        collision could only send a non-shelfmark to Browse, which then says
        "Shelfmark not found"), then the NLI cache's ``shelfmark`` / ``shelfmark_alt`` (as
        ``resolve_system_by_shelfmark`` reads them; the Shelfmark search's own pass over
        the cache, with its kept forms). Until the index is built the answer is False --
        a key press never builds it (seconds of CPU)."""
        from bisect import bisect_left
        q = (query or '').strip()
        if not q:
            return False
        bank = self.csv_bank
        index = getattr(self, '_shelfmark_search_index', None)
        if index is None or not bank or not index.is_for(bank):
            return False
        keys = {self._normalize_shelfmark(q), self._normalize_shelfmark(_strip_library_prefix(q))}
        keys.discard('')
        norm_keys = index.norm_keys
        hashes = index.alternate_hashes
        for key in keys:
            i = bisect_left(norm_keys, key)
            if i < len(norm_keys) and norm_keys[i] == key:
                return True
            h = hash(key)
            j = bisect_left(hashes, h)
            if j < len(hashes) and hashes[j] == h:
                return True
        for sys_id, data in list(self.nli_cache.items()):
            value = data.get('shelfmark')
            if isinstance(value, str) and value and self._nli_shelfmark_forms_for(sys_id, value)[1] in keys:
                return True
            alt = data.get('shelfmark_alt')
            if isinstance(alt, str) and alt and self._normalize_shelfmark(alt) in keys:
                return True
        return False

    def unique_shelfmark_sys_id(self, query):
        """The one record Browse opens for ``query``, when that is certain without its resolver's
        pass over every catalogue entry; None whenever it is not.

        For the head of ``/browse?shelfmark=`` (its canonical address, web/main.py), written on
        the server's event loop. Binary searches of the Shelfmark search index, as
        ``has_shelfmark``. A system number only when ``resolve_system_by_shelfmark`` would give
        the same one: the catalogue read to the end and the index built for it; no library name
        on the front of ``query``; exactly one record whose own shelfmark is ``query``
        normalised; a query with a dot in it (without one, the resolver also matches records ignoring
        their dots, which these searches cannot see); no other record's call number, NLI-cache
        shelfmark (in the live cache, or in the copy Browse's resolver index was built from) or
        CUDL bridge entry that could be the same; a built resolver index made from this catalogue
        read to the end; and nothing else.

        Not the resolver itself: it passes over every entry (about 95 ms over the corpus,
        measured 2026-12-05, and 2.6 s more to build its index the first time), on the event
        loop for every such request."""
        from bisect import bisect_left, bisect_right
        q = (query or '').strip()
        bank = self.csv_bank
        index = getattr(self, '_shelfmark_search_index', None)
        if (not q or not self._csv_bank_loaded or index is None or not bank or not index.is_for(bank)
                or _strip_library_prefix(q) != q):
            return None
        key = self._normalize_shelfmark(q)
        if '.' not in key:
            return None
        lo, hi = bisect_left(index.norm_keys, key), bisect_right(index.norm_keys, key)
        if hi - lo != 1:
            return None
        found = index.norm_ids[lo]
        hashes = index.alternate_hashes
        j = bisect_left(hashes, hash(key))
        if j < len(hashes) and hashes[j] == hash(key):
            return None
        # Browse's resolver index, which it reuses while it is not empty (``_get_shelfmark_index``).
        # None or empty, the resolver builds it from the catalogue as it is now. Built, it must
        # have been built from this catalogue read to the end: a build begun on a partly read
        # catalogue and stored after the load's reset is kept, and can lack the record named here.
        # Its NLI shelfmarks (``cached_variants``) still hold an entry the bounded live cache has
        # since dropped; both are checked. Anything not established: no answer.
        resolver_index = getattr(self, '_shelfmark_index', None)
        if resolver_index:
            if getattr(resolver_index, 'catalogue', None) != (id(bank), len(bank), True):
                return None
            frozen = getattr(resolver_index, 'cached_variants', None)
            if frozen is None:
                return None
        else:
            frozen = {}
        for sys_id, candidates in list(frozen.items()):
            if sys_id != found and any(isinstance(c, str) and self._normalize_shelfmark(c) == key
                                       for c in candidates):
                return None
        for sys_id, data in list(self.nli_cache.items()):
            if sys_id == found:
                continue
            value = data.get('shelfmark')
            if isinstance(value, str) and value and key in (
                    self._nli_shelfmark_forms_for(sys_id, value)[1], self._normalize_shelfmark(value)):
                return None
            alt = data.get('shelfmark_alt')
            if isinstance(alt, str) and alt and self._normalize_shelfmark(alt) == key:
                return None
        try:
            from shared.shelfmark_bridge import lookup_cudl
            bridge = lookup_cudl(q)
        except Exception:
            return None
        if bridge and bridge.get('sys_id') not in (None, found):
            return None
        return found

    def resolve_system_by_shelfmark(self, query, limit=100):
        """
        Resolve a system ID by shelfmark, ignoring dots/slashes/spaces.
        Returns a dict: {'sys_id': ..., 'options': [...], 'selected_shelfmark': ...}
        """
        result = {'sys_id': None, 'options': [], 'selected_shelfmark': None}
        original_query = query  # the catalogue-form fallback below needs the unstripped text
        named_codes, whole_key, whole_query = frozenset(), None, None

        # Strip known library prefix (code, full name, or common abbreviation)
        if query:
            q = query.strip()
            stripped = _strip_library_prefix(q)
            if stripped != q:
                # A prefix that names a library keeps it.
                from shared.catalog_shelfmark import named_prefix
                named_codes, whole_key, whole_query = named_prefix(q, stripped)
            query = stripped

        norm_query = self._normalize_shelfmark(query)
        if not norm_query:
            return result

        exact_matches = []
        partial_matches = []

        def shelf_sort_key(entry):
            shelf = entry.get('shelfmark', '')
            title = entry.get('title', '')
            sid_val = entry.get('sys_id', '')
            return (natural_sort_key(shelf), natural_sort_key(title), natural_sort_key(sid_val))

        # Dot-agnostic matching only when query has NO dots (e.g. "19234" → "19.234").
        # When query has dots (e.g. "31.1"), dots are semantically significant — don't strip.
        query_has_dots = '.' in norm_query
        norm_query_no_dots = norm_query.replace('.', '') if not query_has_dots else None

        whole_matches = []   # entries storing the whole prefixed input, when the prefix names a library
        index = self._get_shelfmark_index()
        for sys_id, shelf, title, norm_shelf, norm_shelf_no_dots in index:
            entry = {'sys_id': sys_id, 'shelfmark': shelf, 'title': title}

            # Standard matching (preserves dots — "tsas31.1" != "tsas3.11")
            if norm_shelf == norm_query:
                exact_matches.append(entry)
            elif norm_query in norm_shelf:
                partial_matches.append(entry)
            elif norm_query_no_dots and norm_shelf_no_dots == norm_query_no_dots:
                # Dot-agnostic match only for dotless queries (e.g. "19234" == "19.234")
                exact_matches.append(entry)
            if whole_key and norm_shelf == whole_key:
                whole_matches.append(entry)
        key_matches = list(exact_matches)

        # Bridge resolution as exact match. The legacy
        # normalize_shelfmark() does NOT collapse CUDL leading zeros or merge
        # slash/comma/dot variants, so user queries in the canonical/NLI form
        # (e.g. 'T-S F 8.2') never match libraries.csv rows stored only in CUDL
        # classmark form (e.g. 'Ms. T-S F 8/002' → norm 'tsf8.002'). When the
        # bridge resolves the query to a sys_id that's absent from exact_matches,
        # promote it to exact-match status — that row is the user's intended
        # target, and ranking it ahead of substring prefix-noise (8.20/8.21/8.22)
        # gives a single-exact-match path back to the picker-free direct browse.
        # 'T-S F 8.2' resolves to row 990026242400205171.
        try:
            from shared.shelfmark_bridge import alias_index_pending, lookup_cudl
            # A shelfmark that has its record does not wait seconds for the alias index to be built.
            bridge_hit = None if exact_matches and alias_index_pending() else lookup_cudl(query)
        except ImportError as _e:
            _warn_bridge_import_failed(_e)
            bridge_hit = None
        except Exception:
            bridge_hit = None

        bridge_entry = None
        if bridge_hit and bridge_hit.get('sys_id'):
            _bsid = bridge_hit['sys_id']
            _bdata = self.csv_bank.get(_bsid, {})
            bridge_entry = {
                'sys_id': _bsid,
                'shelfmark': _bdata.get('shelfmark') or bridge_hit.get('shelfmark', '') or '',
                'title': _bdata.get('title', ''),
            }
            if not any(e.get('sys_id') == _bsid for e in exact_matches):
                # Insert at front so the dedup-then-single-exact path returns
                # this row as the resolved sys_id when no canonical exact match
                # exists.
                exact_matches.insert(0, bridge_entry)

        # A prefix that names a library, on an input answered exactly: that library's exact
        # matches plus the records storing the whole input; none of either -> today's answer
        # (catalog_shelfmark.named_library_exact). Inputs with no exact match go to T2 as before.
        if named_codes and exact_matches:
            from shared.catalog_shelfmark import named_library_exact
            exact_matches = named_library_exact(
                query, key_matches, bridge_entry, whole_matches, whole_query, named_codes, self.csv_bank,
                getattr(index, 'cached_variants', None)) or exact_matches

        # Deduplicate exact matches by sys_id (e.g. "T-S AS 31.1" and "Ms. T-S AS 31.1"
        # are the same manuscript). Keep the shortest shelfmark as most user-friendly.
        if exact_matches:
            by_sid = {}
            for e in exact_matches:
                sid = e['sys_id']
                if sid not in by_sid or len(e['shelfmark']) < len(by_sid[sid]['shelfmark']):
                    by_sid[sid] = e
            exact_matches = list(by_sid.values())

        if len(exact_matches) == 1:
            result['sys_id'] = exact_matches[0]['sys_id']
            result['selected_shelfmark'] = exact_matches[0]['shelfmark']
            return result

        # If we have exact matches, prefer them over partials
        if exact_matches:
            exact_matches.sort(key=shelf_sort_key)
            result['options'] = exact_matches[:limit]
            return result

        # Catalogue-form fallback. Reached only
        # when nothing above matched exactly, so it never changes an exact answer; it may
        # replace substring options with the records a catalogue form names.
        catalog = self._resolve_catalog_t2(index, original_query, limit)
        if catalog is not None:
            return catalog

        if not partial_matches:
            from shared.catalog_shelfmark import with_the_words
            partial_matches = with_the_words(index, query)
        partial_matches.sort(key=shelf_sort_key)
        result['options'] = partial_matches[:limit]
        return result

    def _get_catalog_tables(self, index):
        """Catalogue-form tables for THIS index list, rebuilt whenever the list object changes
        (`is`, never `id()`: Python reuses the ids of freed lists). One assignment publishes
        them; two threads building at once produce the same tables."""
        tables = getattr(self, '_catalog_tables', None)
        if tables is None or tables.index is not index:
            from shared.catalog_shelfmark import CatalogTables
            tables = CatalogTables(index, self.csv_bank)
            self._catalog_tables = tables
        return tables

    def _resolve_catalog_t2(self, index, query, limit):
        """The T2 answer for `query` as a resolve_system_by_shelfmark result, or None."""
        if not query or not index:
            return None
        try:
            from shared.catalog_shelfmark import resolve_many
            tables = self._get_catalog_tables(index)
            answer = resolve_many([query], tables, self.csv_bank, limit=limit, with_exact=False,
                                  cached_variants=getattr(index, 'cached_variants', None))[query]
        except Exception:
            # A defect here must not take today's substring answer away.
            LOGGER.warning("Catalogue-form shelfmark fallback failed for %r", query, exc_info=True)
            return None
        if not answer['total']:
            return None
        return {'sys_id': answer['sys_id'], 'options': answer['options'],
                'selected_shelfmark': answer['selected_shelfmark']}

    def resolve_catalog_form(self, query, limit=100):
        """Exact-or-catalogue answer for one input, never substring options.

        What resolve_system_by_shelfmark answers exactly, else the catalogue-form fallback.
        Returns {'sys_id', 'options', 'selected_shelfmark', 'total', 'tier'}; `total` is the
        count before the `limit` cut, so a caller can tell one record from one of several.
        """
        return self.resolve_catalog_forms([query], limit=limit)[query]

    def resolve_catalog_forms(self, queries, limit=100):
        """resolve_catalog_form for many inputs with one pass over the index."""
        from shared.catalog_shelfmark import resolve_many
        index = self._get_shelfmark_index()
        if not index:
            return {q: {'sys_id': None, 'options': [], 'selected_shelfmark': None, 'total': 0, 'tier': None}
                    for q in queries}
        return resolve_many(list(queries), self._get_catalog_tables(index), self.csv_bank, limit=limit,
                            cached_variants=getattr(index, 'cached_variants', None))

    def get_display_data(self, full_header, src_label):
        sys_id, p_num = self.parse_header_smart(full_header)

        # Use get_meta_for_id which has proper fallback logic (CSV > NLI Cache)
        shelfmark, title = self.get_meta_for_id(sys_id)

        # Get library code
        library_code = self.get_library_for_id(sys_id)

        return {
            'shelfmark': shelfmark or f"ID: {sys_id}",
            'title': title,
            'img': p_num,
            'source': src_label,
            'id': sys_id,
            'library_code': library_code,
        }
