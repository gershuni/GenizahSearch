# -*- coding: utf-8 -*-
"""How much the word search modes find, measured against scholarly transcriptions.

The words, the gold and the searches of ``scripts/measure_search_recall.py``, kept importable
so the tests drive every step on a tiny index; the estimators, the placement audit and the
holdout registration are ``scripts/search_recall_stats.py``. Method and output:
``docs/guides/SEARCH_RECALL_HARNESS.md``.

The gold. A page of the index on which the editions builder places a scholarly edition
(``shared/editions_indexer.py``: an FGP row by its C-number and the NLI image list, a PGP
text by its fragment's canvas or side, a text on a manuscript's only page). The placement
uses identifiers only, never the text. Unplaced texts, translations, the parts of a joined
text that lie on another fragment, and pages where two different texts of one source land,
are counted and left out.

What the editor wrote. The editions cleaner (``shared/edition_search_text.py``) keeps the
letters of a restoration, an expansion, an interlinear addition or a deleted word and drops
their signs, so the cleaned text cannot tell them from the scribe's own words. Each cleaned
word is therefore tagged from the ORIGINAL text under the row's own sign convention
(``provenance_mask``), attached through the cleaner's own character map: only words tagged
``as_written`` are ever sampled.

The queries. A page gives, for each frequency band it has, one occurrence drawn by seeded
hash, and one two-word phrase; each query carries how many occurrences it stands for.

What the HTR holds of each word (``classify_word``) is the denominator: exactly the word, the
word split or merged at a space, one or two edits away, or none of these.

Nothing here changes a product module: the engine is driven through ``execute_search`` as the
website's research worker drives it.
"""
from __future__ import annotations

import csv
import difflib
import hashlib
import json
import os
import re
import sqlite3
import time
import types
import unicodedata
from collections import Counter, defaultdict
from dataclasses import asdict, dataclass, field
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Sequence, Tuple

from rapidfuzz.distance import Levenshtein, OSA

HARNESS_VERSION = 3
#: The dev/holdout split's salt: its own, so this instrument's holdout manuscripts are not
#: the passage-matching instrument's ('v1').
SPLIT_SALT = "search-recall-v1"
DEFAULT_SEED = 20261205
SPLIT_TUNE = "tune"
SPLIT_HOLDOUT = "holdout"

#: The website's modes, by the names its search page and API use.
MODES = ("exact", "variants", "variants_extended", "variants_maximum", "fuzzy")
#: Candidate modes (shared/fuzzy_profiles.py), by harness name -> configuration id: measured only
#: when --modes names them, and only with GENIZAH_RECALL_HARNESS_CANDIDATES=1. Each runs the
#: engine's Fuzzy with the candidate's near spellings; fuzzy_maxshort's VariantManager is at
#: Variants Maximum's settings, as it was measured. fuzzy_maxshort's rule is now Fuzzy's own.
CANDIDATES = {"fuzzy_maxshort": "fuzzy-maxshort-v1", "fuzzy_weighted": "fuzzy-weighted-v1"}
_CANDIDATE_BASE = {"fuzzy_maxshort": "variants_maximum", "fuzzy_weighted": "fuzzy"}

#: Occurrences per million gold words: below RARE_BELOW is rare, from COMMON_FROM common.
RARE_BELOW = 10
COMMON_FROM = 500
FREQ_BANDS = ("rare", "mid", "common")

#: The page classes of a word, best first: what the page's machine transcription holds of it.
CLASSES = ("exact", "split", "merged", "edit1", "edit2", "absent")
#: A phrase's classes, kept apart from a word's in every table.
PHRASE_CLASSES = ("phrase_exact", "phrase_merged", "phrase_words_apart", "phrase_other")

#: A page's Judaeo-Arabic guess: at least this share of its words are in JA_FUNCTION_WORDS.
JA_SHARE = 0.04
JA_MIN_WORDS = 20
#: Common Judaeo-Arabic function words in Hebrew letters that are not also common Hebrew words
#: (מן, לך and the like are left out). A guess, labelled as one wherever it is reported.
JA_FUNCTION_WORDS = frozenset((
    "פי", "אלי", "עלי", "אן", "ואן", "לאן", "לם", "מא", "הדא", "הדה", "דלך", "תלך", "אלדי",
    "אלתי", "כאן", "כאנת", "ען", "מע", "ענד", "בעד", "קבל", "איצא", "כמא", "אנה", "קד", "תם",
    "חתי", "ופי", "מנה", "מנהא", "אליך", "עליך", "ואלדי", "אלא", "ולא", "יכון", "גיר",
))

#: A gold page whose edition holds fewer of the HTR page's letters than this is not used to
#: judge a returned row (a partial edition would make every other word look wrong).
JUDGE_MIN_COVERAGE = 0.6

#: How the page's text agrees with its edition: the share of the edition's words that the HTR
#: page holds exactly.
OVERLAP_LOW = 0.2
OVERLAP_HIGH = 0.5

#: The alignment's gaps beyond this many cells (human words x HTR words) are not aligned.
ALIGN_MAX_CELLS = 4000
#: Letter confusions are counted only inside gaps this small, between two anchors.
CONFUSION_MAX_GAP = 5

#: A page flagged as possibly misplaced: every word sampled from it is absent from its HTR.
FLAG_MISPLACED = "possible_misplacement"


class HarnessError(RuntimeError):
    """A condition under which the numbers would be wrong or empty: the run stops and says
    why, rather than reporting something."""


class TextRefused(HarnessError):
    """One edition text whose mask and cleaned tokens cannot be lined up: its pages are refused
    and counted under *reason*, never repaired."""

    def __init__(self, reason: str, detail: str = ""):
        super().__init__(f"{reason}: {detail}" if detail else reason)
        self.reason = reason


# --- what the editor wrote: the provenance of each word ------------------------------------

AS_WRITTEN = "as_written"
#: The tags a word can carry, strongest first. Only AS_WRITTEN is ever sampled.
TAG_STRENGTH = ("supplied", "deleted", "corrected", "interlinear", "doubtful", "lacuna", "line_broken",
                "other")
TAGS = (AS_WRITTEN,) + TAG_STRENGTH
CONVENTION_GENUZOT = "genuzot"
CONVENTION_STANDARD = "standard"

#: Paired signs, opening -> (closing, tag), under each convention: the Genuzot team's FGP rows
#: (shared/fgp_marks_legend.py, both its lists), and every other FGP row and PGP, where round
#: brackets restore or expand (the cleaner's own rule: shared/edition_search_text.py). Square
#: brackets restore everywhere (in the Genuzot Talmud list they mark an addition: excluded either
#: way); ⟦…⟧ is a deletion and \…/ an interlinear addition everywhere.
_SPANS = {
    CONVENTION_STANDARD: {"[": ("]", "supplied"), "(": (")", "supplied"), "<": (">", "supplied"),
                          "{": ("}", "other"), "⟦": ("⟧", "deleted"), "\\": ("/", "interlinear"),
                          "«": ("»", "other")},
    CONVENTION_GENUZOT: {"[": ("]", "supplied"), "(": (")", "deleted"), "{": ("}", "corrected"),
                         "⟦": ("⟧", "deleted"), "\\": ("/", "interlinear"), "<": (">", "other"),
                         "«": ("»", "other")},
}
#: Signs that open and close their own span (the same sign at both ends).
_TOGGLES = {
    CONVENTION_STANDARD: {"^": "interlinear"},
    CONVENTION_GENUZOT: {"^": "interlinear", "|": "interlinear", "¦": "interlinear", "=": "interlinear",
                         "?": "doubtful"},
}
#: Signs that tag the whole word they stand in.
_WORD_FLAGS = {
    CONVENTION_STANDARD: {"?": "doubtful", "|": "line_broken", "+": "supplied", "ᵔ": "corrected",
                          "ᵕ": "corrected", "֯": "doubtful"},
    CONVENTION_GENUZOT: {"+": "supplied", "ᵔ": "corrected", "ᵕ": "corrected", "֯": "doubtful"},
}
_QUERY_MARK = "(?)"


def strongest(tags: Iterable[str]) -> str:
    """The strongest of *tags* (TAG_STRENGTH), AS_WRITTEN when there is none."""
    best = None
    for t in tags:
        if t != AS_WRITTEN and (best is None or TAG_STRENGTH.index(t) < TAG_STRENGTH.index(best)):
            best = t
    return best or AS_WRITTEN


def _original_words(text: str) -> Iterator[Tuple[int, int]]:
    for m in re.finditer("[^\\s־]+", text):
        yield m.start(), m.end()


def provenance_mask(original: str, convention: str, counts: Optional[Counter] = None) -> List[str]:
    """A tag for every character of an edition's original text: what the editor says of it.

    Spans run from their opening to their closing sign across line breaks; a span still open at
    the end of the text covers the rest of it and is counted (``open_span:<tag>``). Then every
    word of the original (whitespace and the maqaf end one) takes one tag for all its characters:
    the strongest its letters and signs carry, ``corrected`` when some of its letters are deleted
    and the rest are as written (the word as finally written is not what the page shows), and
    ``supplied`` for a word restored or expanded even in part (``של[ו]ם``)."""
    if convention not in _SPANS:
        raise ValueError(f"unknown convention {convention!r}")
    counts = counts if counts is not None else Counter()
    spans, toggles, flags = _SPANS[convention], _TOGGLES[convention], _WORD_FLAGS[convention]
    closers = {close for close, _t in spans.values()}
    n = len(original)
    tags = [AS_WRITTEN] * n
    stack: List[Tuple[str, str]] = []
    toggled: Dict[str, str] = {}
    flagged: Dict[int, str] = {}

    def active() -> str:
        return strongest([t for _c, t in stack] + list(toggled.values()))

    i = 0
    while i < n:
        ch = original[i]
        if original.startswith(_QUERY_MARK, i):         # an editor's query mark: the word is doubtful
            for j in range(i, i + len(_QUERY_MARK)):
                tags[j] = active()
                flagged[j] = "doubtful"
            i += len(_QUERY_MARK)
            continue
        if stack and ch == stack[-1][0]:
            tags[i] = active()
            stack.pop()
        elif ch in closers and any(c == ch for c, _t in stack):
            while stack[-1][0] != ch:
                stack.pop()
                counts["spans_misnested"] += 1
            tags[i] = active()
            stack.pop()
        elif ch in spans:
            stack.append(spans[ch])
            tags[i] = active()
        elif ch in toggles:
            if ch in toggled:
                tags[i] = active()
                del toggled[ch]
            else:
                toggled[ch] = toggles[ch]
                tags[i] = active()
        else:
            if ch == "/":
                flagged[i] = "doubtful"                 # alternative readings, not closing \…/
            elif ch in closers:
                counts[f"sign_unopened:{ch}"] += 1
            elif ch in flags:
                flagged[i] = flags[ch]
            tags[i] = active()
        i += 1
    for _c, t in stack:
        counts[f"open_span:{t}"] += 1
    for t in toggled.values():
        counts[f"open_span:{t}"] += 1
    for start, end in _original_words(original):
        word = original[start:end]
        letters = [tags[j] for j in range(start, end) if "א" <= original[j] <= "ת"]
        marks = [flagged[j] for j in range(start, end) if j in flagged]
        if ".." in word:
            marks.append("lacuna")
        others = {t for t in letters if t != AS_WRITTEN}
        if "deleted" in others and (AS_WRITTEN in letters or others - {"deleted"}):
            # Some letters struck and others kept (as written, or a correction's new reading):
            # the word as finally written is not what the page shows.
            others = (others - {"deleted"}) | {"corrected"}
        tag = strongest(list(others) + marks)
        for j in range(start, end):
            tags[j] = tag
    return tags


# --- the words of a cleaned edition, and of a machine transcription ---------------------------

_HEB_ONLY_RE = re.compile("[א-ת]+")
#: Between the words of a cleaned edition: whitespace, the maqaf and plain punctuation. A dot is
#: not one: a word ending in one dot keeps the word, one with a dot inside it is a lacuna.
_CLEAN_SEP_RE = re.compile("[\\s־,:;!׀׃–—\\-·]+")
_QUOTES = frozenset("'\"׳״‘’“”")
#: Characters Exact's whole-word test looks past (search_engine._IN_WORD_QUOTES): quotes and
#: the brackets the HTR writes for a lacuna.
_LOOKED_PAST = frozenset("'\"׳״‘’[]")


def strip_marks(text: str) -> str:
    """*text* without combining marks (points, accents, the dots of Judaeo-Arabic letters),
    presentation forms decomposed first (U+FB2A is shin and its dot)."""
    return "".join(ch for ch in unicodedata.normalize("NFD", text or "")
                   if not unicodedata.category(ch).startswith("M"))


def token_reason(raw: str) -> Tuple[str, Optional[str]]:
    """(the word, marks stripped and one closing dot dropped; why it is no query word, or
    None): a query word is two or more Hebrew letters and nothing else."""
    word = strip_marks(raw)
    if word.endswith(".") and not word.endswith(".."):
        word = word[:-1]
    if "." in word:
        return word, "lacuna"
    if "[" in word or "]" in word:
        return word, "restored"
    if any(c in _QUOTES for c in word):
        return word, "abbreviation_or_quote"
    if "?" in word:
        return word, "doubtful"
    if any(c in "<>{}()" for c in word):
        return word, "editorial_sign"
    if any(c.isdigit() for c in word):
        return word, "digit"
    if any("؀" <= c <= "ۿ" for c in word):
        return word, "arabic_script"
    if any(c.isalpha() and not "א" <= c <= "ת" for c in word):
        return word, "other_letters"
    if not _HEB_ONLY_RE.fullmatch(word):
        return word, "other_sign"
    if len(word) < 2:
        return word, "one_letter"
    return word, None


def clean_spans(text: str) -> List[Tuple[int, int]]:
    """(start, end) of every token of a cleaned edition text."""
    out, pos = [], 0
    for m in _CLEAN_SEP_RE.finditer(text):
        if m.start() > pos:
            out.append((pos, m.start()))
        pos = m.end()
    if pos < len(text):
        out.append((pos, len(text)))
    return out


@dataclass(frozen=True)
class HumanToken:
    raw: str
    word: Optional[str]          # the query word, when the token is one (eligible)
    reason: Optional[str]        # why its form is no query word
    tag: str = AS_WRITTEN        # what the editor says of it (provenance_mask)

    @property
    def eligible(self) -> bool:
        return self.reason is None and self.tag == AS_WRITTEN


def make_token(raw: str, tag: str = AS_WRITTEN) -> HumanToken:
    word, reason = token_reason(raw)
    return HumanToken(raw, word if reason is None and tag == AS_WRITTEN else None, reason, tag)


def human_tokens(text: str) -> List[HumanToken]:
    """The tokens of a cleaned text with no provenance known (every one as written)."""
    return [make_token(text[a:b]) for a, b in clean_spans(text)]


def edition_tokens(st, convention: str, counts: Optional[Counter] = None
                   ) -> List[Tuple[int, int, HumanToken]]:
    """Every token of an edition's search text (a SearchText), with its span there and its tag:
    the mask of the original text, read through the cleaner's own character map.

    The mask's words and the cleaner's tokens must line up, or the text is refused
    (TextRefused, its pages left out and counted by the caller): every kept character must be
    the original's (or a space for a replaced sign: ``map_mismatch``), and every cleaned token
    must come from exactly one word of the original, in order (``token_mismatch``: the cleaner
    joined two of the mask's words, whose tags could then disagree). A word of the original may
    give two cleaned tokens (``ב/כאש``): both take its tag."""
    counts = counts if counts is not None else Counter()
    origs = st.originals()
    original = st.original
    for i, ch in enumerate(st.text):
        if ch != " " and original[origs[i]] != ch:
            raise TextRefused("map_mismatch", f"character {i}")
    word_of = [-1] * len(original)
    for k, (a, b) in enumerate(_original_words(original)):
        for j in range(a, b):
            word_of[j] = k
    char_tags = provenance_mask(original, convention, counts)
    out = []
    last = -1
    for a, b in clean_spans(st.text):
        words = {word_of[origs[k]] for k in range(a, b)}
        if len(words) != 1 or -1 in words or min(words) < last:
            raise TextRefused("token_mismatch", f"token {st.text[a:b]!r}")
        last = min(words)
        tag = strongest(char_tags[origs[k]] for k in range(a, b))
        out.append((a, b, make_token(st.text[a:b], tag)))
    return out


def htr_tokens(text: str) -> List[str]:
    """The words of a machine transcription as Exact's whole-word test reads them
    (search_engine._continues_word / _looked_past): a word goes on through letters of any
    script, decimal digits and '_', and past marks, quotes and lacuna brackets; anything
    else (a space, punctuation, the maqaf) ends it."""
    tokens: List[str] = []
    cur: List[str] = []
    for ch in text or "":
        cat = unicodedata.category(ch)
        if ch in _LOOKED_PAST or cat[0] == "M":
            continue
        if cat[0] == "L" or cat in ("Nd", "Pc"):
            cur.append(ch)
        elif cur:
            tokens.append("".join(cur))
            cur = []
    if cur:
        tokens.append("".join(cur))
    return tokens


def hebrew_letters(text: str) -> int:
    return sum(len(m) for m in _HEB_ONLY_RE.findall(strip_marks(text)))


def length_band(word: str) -> str:
    """Fuzzy's own thresholds (search_engine._fuzzy_distance): under 3 letters exact, 3-4 one
    edit, 5 or more two; 7+ split off as the long words."""
    n = len(word.replace(" ", ""))
    if n <= 2:
        return "2"
    if n <= 4:
        return "3-4"
    if n <= 6:
        return "5-6"
    return "7+"


def freq_band(per_million: float) -> str:
    if per_million < RARE_BELOW:
        return "rare"
    if per_million < COMMON_FROM:
        return "mid"
    return "common"


def ja_guess(words: Sequence[str]) -> str:
    """'ja' / 'heb' by the share of JA_FUNCTION_WORDS, 'short' under JA_MIN_WORDS words."""
    if len(words) < JA_MIN_WORDS:
        return "short"
    share = sum(1 for w in words if w in JA_FUNCTION_WORDS) / len(words)
    return "ja" if share >= JA_SHARE else "heb"


def overlap_band(share: float) -> str:
    if share < OVERLAP_LOW:
        return "low"
    if share < OVERLAP_HIGH:
        return "mid"
    return "high"


# --- what the HTR holds of a word --------------------------------------------------------

def contains_query(text_tokens: Sequence[str], words: Sequence[str]) -> bool:
    n = len(words)
    return any(list(text_tokens[i:i + n]) == list(words) for i in range(len(text_tokens) - n + 1))


def classify_word(word: str, versions: Sequence[Sequence[str]], prev_word: Optional[str] = None,
                  next_word: Optional[str] = None) -> Dict[str, Any]:
    """The page class of *word* against the page's machine transcriptions (*versions*: one
    token list per index document of the page, V0.8 and V0.7), best class first (CLASSES):
    'exact' a token is the word; 'split' two adjacent tokens join to it; 'merged' a token is
    the word joined to its neighbour in the edition (*prev_word* / *next_word*); 'edit1' /
    'edit2' the closest token is one or two edits away (OSA); 'absent' none of these.
    Also the closest token and its distance (3 meaning more than two), whatever the class."""
    tokens = sorted({t for v in versions for t in v})
    closest, distance = None, 3
    for t in tokens:
        if abs(len(t) - len(word)) > 2:
            continue
        d = OSA.distance(word, t, score_cutoff=2)
        if d < distance:
            closest, distance = t, d
            if d == 0:
                break
    present = set(tokens)
    split = any(a + b == word for v in versions for a, b in zip(v, v[1:]))
    merged = bool((next_word and word + next_word in present) or (prev_word and prev_word + word in present))
    if distance == 0:
        cls = "exact"
    elif split:
        cls = "split"
    elif merged:
        cls = "merged"
    elif distance == 1:
        cls = "edit1"
    elif distance == 2:
        cls = "edit2"
    else:
        cls = "absent"
    return {"class": cls, "closest": closest, "distance": distance, "split": split, "merged": merged}


def classify_phrase(words: Sequence[str], versions: Sequence[Sequence[str]]) -> Dict[str, Any]:
    """'phrase_exact' the words stand together in a transcription; 'phrase_merged' they are
    one token there; 'phrase_words_apart' each is on the page but not together;
    'phrase_other' otherwise."""
    for v in versions:
        if contains_query(v, words):
            return {"class": "phrase_exact"}
    present = {t for v in versions for t in v}
    if "".join(words) in present:
        return {"class": "phrase_merged"}
    if all(w in present for w in words):
        return {"class": "phrase_words_apart"}
    return {"class": "phrase_other"}


# --- the reading of each occurrence: alignment and letter confusions ----------------------

def _anchors(human: Sequence[str], htr: Sequence[str]) -> List[Tuple[int, int, int]]:
    """Matching runs of words (difflib), kept when two words or more, or one word of four
    letters or more: a lone short word matches too easily to anchor anything."""
    sm = difflib.SequenceMatcher(None, list(human), list(htr), autojunk=False)
    out = []
    for a, b, size in sm.get_matching_blocks():
        if size >= 2 or (size == 1 and len(human[a]) >= 4):
            out.append((a, b, size))
    return out


def _cost(a: str, b: str) -> float:
    return OSA.distance(a, b) / max(len(a), len(b), 1)


def _align_gap(hs: Sequence[str], ts: Sequence[str]) -> List[Dict[str, Any]]:
    """The cheapest alignment of a gap's human words to its HTR words: a word read as one
    token (cost: normalised distance), as two (split), two words read as one token (merge),
    or a word with no reading here (missing). One result per human word."""
    n, m = len(hs), len(ts)
    inf = float("inf")
    best = [[inf] * (m + 1) for _ in range(n + 1)]
    back: List[List[Optional[Tuple[str, int, int]]]] = [[None] * (m + 1) for _ in range(n + 1)]
    best[0][0] = 0.0
    gap = 0.6
    for i in range(n + 1):
        for j in range(m + 1):
            here = best[i][j]
            if here == inf:
                continue
            moves = []
            if i < n:
                moves.append(("missing", i + 1, j, gap))
            if j < m:
                moves.append(("extra", i, j + 1, gap))
            if i < n and j < m:
                moves.append(("pair", i + 1, j + 1, _cost(hs[i], ts[j])))
            if i < n and j + 1 < m:
                moves.append(("split", i + 1, j + 2, _cost(hs[i], ts[j] + ts[j + 1]) + 0.2))
            if i + 1 < n and j < m:
                moves.append(("merge", i + 2, j + 1, _cost(hs[i] + hs[i + 1], ts[j]) + 0.2))
            for op, ni, nj, c in moves:
                if here + c < best[ni][nj]:
                    best[ni][nj] = here + c
                    back[ni][nj] = (op, i, j)
    out: List[Optional[Dict[str, Any]]] = [None] * n
    i, j = n, m
    while i or j:
        op, pi, pj = back[i][j]
        if op == "missing":
            out[pi] = {"op": "missing", "reading": None}
        elif op == "pair":
            d = OSA.distance(hs[pi], ts[pj])
            kind = "same" if d == 0 else ("sub" if d <= 2 and d <= len(hs[pi]) / 2 else "misread")
            out[pi] = {"op": kind, "reading": ts[pj], "distance": d}
        elif op == "split":
            out[pi] = {"op": "split", "reading": f"{ts[pj]} {ts[pj + 1]}"}
        elif op == "merge":
            out[pi] = {"op": "merge", "reading": ts[pj]}
            out[pi + 1] = {"op": "merge", "reading": ts[pj]}
        i, j = pi, pj
    return out


def align_readings(human: Sequence[str], htr: Sequence[str]) -> List[Dict[str, Any]]:
    """What the HTR reads at each human word's place: 'same', 'sub' (one or two edits, at most
    half the word), 'misread' (paired, farther), 'split', 'merge', 'missing' (no word there),
    or 'unaligned' (a gap too large to align, or outside the anchored stretch). Each result
    says whether it lies between two anchors in a small gap ('confident'): only those feed the
    letter confusions."""
    out: List[Dict[str, Any]] = [{"op": "unaligned", "reading": None, "confident": False}
                                 for _ in human]
    anchors = _anchors(human, htr)
    prev_a, prev_b = 0, 0
    for k, (a, b, size) in enumerate(anchors + [(len(human), len(htr), 0)]):
        hs, ts = human[prev_a:a], htr[prev_b:b]
        interior = k > 0 and size > 0
        if hs and len(hs) * max(len(ts), 1) <= ALIGN_MAX_CELLS and (interior or len(ts) <= 3 * len(hs) + 3):
            small = interior and len(hs) <= CONFUSION_MAX_GAP and len(ts) <= CONFUSION_MAX_GAP
            for off, res in enumerate(_align_gap(hs, ts)):
                out[prev_a + off] = dict(res, confident=small)
        for off in range(size):
            out[a + off] = {"op": "same", "reading": human[a + off], "distance": 0, "confident": True}
        prev_a, prev_b = a + size, b + size
    return out


def letter_events(human: str, htr: str) -> List[Tuple[str, str, str]]:
    """The letter edits from a human word to its HTR reading (Levenshtein's editops):
    ('sub', human letter, HTR letter), ('del', human letter, ''), ('ins', '', HTR letter)."""
    out = []
    for op, i, j in Levenshtein.editops(human, htr):
        if op == "replace":
            out.append(("sub", human[i], htr[j]))
        elif op == "delete":
            out.append(("del", human[i], ""))
        else:
            out.append(("ins", "", htr[j]))
    return out


def count_confusions(human: Sequence[str], readings: Sequence[Dict[str, Any]], into: Counter) -> None:
    """Add a page's confident readings to *into*: letter events of each 'sub', and one
    ('split', '', '') or ('merge', '', '') per spacing error."""
    seen_merge = set()
    for word, res in zip(human, readings):
        if not res.get("confident"):
            continue
        if res["op"] == "sub":
            for ev in letter_events(word, res["reading"]):
                into[ev] += 1
        elif res["op"] == "split":
            into[("split", "", "")] += 1
        elif res["op"] == "merge" and res["reading"] not in seen_merge:
            seen_merge.add(res["reading"])
            into[("merge", "", "")] += 1
        elif res["op"] == "same":
            into[("same_words", "", "")] += 1


# --- the gold --------------------------------------------------------------------------------

#: Stands between the parts of one edition on one page, so no phrase is drawn across them.
PART_BREAK = ["", "part_break", "other"]


@dataclass
class GoldUnit:
    page_uid: str
    sys_id: str
    kind: str            # 'fgp' / 'pgp'
    edition_id: str
    text: str            # the cleaned text placed on the page
    tokens: List[List[Any]] = field(default_factory=list)   # [raw, reason, tag] per token
    p_num: Any = None
    shelfmark: str = ""
    convention: str = CONVENTION_STANDARD

    def human_tokens(self) -> List[HumanToken]:
        out = []
        for raw, reason, tag in self.tokens:
            word, _ = token_reason(raw) if raw else ("", reason)
            out.append(HumanToken(raw, word if reason is None and tag == AS_WRITTEN else None, reason, tag))
        return out

    def word_sequence(self) -> List[Optional[str]]:
        """The edition's words in order for matching a query against: every eligible word, and
        None in place of each excluded token and each part break, so that no query matches across
        one (``שלום [רב] עליכם`` does not hold ``שלום עליכם``)."""
        return [t.word if t.eligible else None for t in self.human_tokens()]


def genuzot_rows(fgp_db: Optional[str]) -> set:
    """The FGP row ids whose text uses the Genuzot team's marks, decided exactly as the editions
    builder decides it (fgp_marks_legend.uses_genuzot_marks on the row's own credits)."""
    if not fgp_db:
        return set()
    from shared.fgp_marks_legend import uses_genuzot_marks
    con = sqlite3.connect(f"file:{fgp_db}?mode=ro", uri=True)
    try:
        cols = {r[1] for r in con.execute("PRAGMA table_info(fgp_transcriptions)")}
        wanted = [c for c in ("source_credit_en", "source_credit_he", "source_credit", "doc_relation")
                  if c in cols]
        rows = con.execute(f"SELECT id, {', '.join(wanted) or 'NULL'} FROM fgp_transcriptions").fetchall()
    finally:
        con.close()
    out = set()
    for row in rows:
        src = dict(zip(wanted, row[1:]), source="fgp", is_fgp=True)
        if uses_genuzot_marks(src):
            out.add(str(row[0]))
    return out


def gold_units_from_documents(docs: Iterable[Any], counts: Counter, genuzot_ids: Optional[set] = None,
                              refused: Optional[set] = None) -> Iterator[GoldUnit]:
    """The located parts of the editions builder's documents (EditionDoc), editions only: one
    unit per edition and page (its parts on that page joined), every token tagged with what the
    editor says of it. The convention a text is read under is checked by cleaning its original
    again under it, and its mask must line up with the cleaned tokens (edition_tokens): a text
    failing either is never repaired, and every page it is placed on goes into *refused* (left
    out of the gold whatever else lands there) and is counted. Counts what is left out and why."""
    from shared.edition_search_text import search_text
    from shared.editions_indexer import RELATION_EDITION

    genuzot_ids = genuzot_ids or set()
    for doc in docs:
        counts[f"documents_{doc.kind}"] += 1
        if doc.relation != RELATION_EDITION:
            counts["documents_translation"] += 1
            continue
        located = [p for p in doc.boundaries if p.get("uid") and not p.get("elsewhere")]
        counts["parts_on_another_fragment"] += sum(1 for p in doc.boundaries if p.get("elsewhere"))
        counts["parts_unlocated"] += sum(1 for p in doc.boundaries if not p.get("uid") and not p.get("elsewhere"))
        if not located:
            counts["documents_unlocated"] += 1
            continue
        genuzot = doc.kind == "fgp" and str(doc.edition_id) in genuzot_ids
        convention = CONVENTION_GENUZOT if genuzot else CONVENTION_STANDARD
        st = doc.search
        mask_counts: Counter = Counter()
        try:
            if search_text(st.original, doc.kind, genuzot_marks=genuzot).text != st.text:
                raise TextRefused("convention_not_reproduced")
            toks = edition_tokens(st, convention, mask_counts)
        except TextRefused as e:
            counts[f"texts_refused_{e.reason}"] += 1
            if refused is not None:
                refused.update(str(p["uid"]) for p in located)
            continue
        for k, v in mask_counts.items():
            counts[f"signs_{k}"] += v
        by_page: Dict[str, Dict[str, Any]] = {}
        for part in sorted(located, key=lambda p: p["start"]):
            inside = [t for a, b, t in toks if a >= part["start"] and b <= part["end"]]
            counts["tokens_across_parts"] += sum(1 for a, b, _t in toks if a < part["start"] < b or a < part["end"] < b)
            text = st.text[part["start"]:part["end"]]
            if not text.strip():
                counts["parts_empty"] += 1
                continue
            unit = by_page.setdefault(part["uid"], {"texts": [], "tokens": [], "p_num": part.get("p_num")})
            if unit["tokens"]:
                unit["tokens"].append(list(PART_BREAK))
            unit["texts"].append(text)
            unit["tokens"].extend([t.raw, t.reason, t.tag] for t in inside)
        if not by_page:
            counts["documents_unlocated"] += 1
            continue
        counts["documents_located"] += 1
        for uid, u in by_page.items():
            counts[f"units_{doc.kind}"] += 1
            yield GoldUnit(page_uid=str(uid), sys_id=str(doc.sys_id), kind=doc.kind, edition_id=str(doc.edition_id),
                           text="\n".join(u["texts"]), tokens=u["tokens"], p_num=u["p_num"],
                           shelfmark=str(getattr(doc, "shelfmark", "") or ""), convention=convention)


def edition_documents(*, fgp_db: Optional[str], pgp_db: Optional[str], browse_map: Dict[str, Any],
                      folio_images_for: Callable[[str], List[Dict[str, Any]]]) -> Iterator[Any]:
    """The editions builder's documents from the sidecars, placed on the index's pages (the
    same PageLocator, browse map and NLI images an editions build uses)."""
    from shared.editions_indexer import PageLocator, fgp_documents, pgp_documents

    locator = PageLocator(browse_map, folio_images_for)
    if fgp_db:
        yield from fgp_documents(fgp_db, locator)
    if pgp_db:
        yield from pgp_documents(pgp_db, locator)


def collect_gold(docs: Iterable[Any], path: str, *, genuzot_ids: Optional[set] = None,
                 progress: Optional[Callable[[str], None]] = None) -> Dict[str, Any]:
    """Write the gold units to *path* (JSON lines) and return the counts, the word frequencies
    of every eligible edition word (for the frequency bands) and the file's hash (a holdout
    registration names it), and the pages refused for a text that failed its checks. Raises
    HarnessError when no unit is located."""
    counts: Counter = Counter()
    freq: Counter = Counter()
    pages = set()
    refused: set = set()
    tmp = path + ".part"
    with open(tmp, "w", encoding="utf-8") as fh:
        for n, unit in enumerate(gold_units_from_documents(docs, counts, genuzot_ids, refused), start=1):
            fh.write(json.dumps(asdict(unit), ensure_ascii=False, sort_keys=True) + "\n")
            pages.add(unit.page_uid)
            for tok in unit.human_tokens():
                if not tok.raw:
                    continue
                if tok.eligible:
                    freq[tok.word] += 1
                counts[f"tokens_tag_{tok.tag}"] += 1
                if tok.reason:
                    counts[f"tokens_form_{tok.reason}"] += 1
            if progress and n % 2000 == 0:
                progress(f"gold: {n:,} placed texts, {len(pages):,} pages")
    if not pages:
        os.remove(tmp)
        raise HarnessError(
            "No edition text could be placed on a page of this index: the gold set is empty. "
            f"Counts: {dict(counts)}. Check the browse map is the index's, the NLI crossref is "
            "the right file, and the sidecars are the ones the editions index is built from.")
    os.replace(tmp, path)
    counts["pages"] = len(pages)
    counts["pages_refused"] = len(refused)
    counts["eligible_tokens"] = sum(freq.values())
    return {"counts": dict(counts), "freq": freq, "hash": file_hash(path), "refused_pages": sorted(refused)}


def file_hash(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read_gold(path: str) -> Iterator[GoldUnit]:
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                yield GoldUnit(**json.loads(line))


# --- the split, the page order and the sample ---------------------------------------------------

def split_of(sys_id: str, salt: str = SPLIT_SALT) -> str:
    """tune / holdout, by manuscript: shared.retrieval_eval's rule (a hash of the group, the
    query id up to '#'), so every query of a manuscript is on one side."""
    from shared.retrieval_eval import EvalQuery
    return EvalQuery(query_id=f"{sys_id}#", text="", positives=frozenset()).split(salt)


def seeded_hash(*parts: Any) -> int:
    return int(hashlib.sha256("|".join(str(p) for p in parts).encode("utf-8")).hexdigest()[:16], 16)


def query_id(sys_id: str, page_uid: str, slot: str) -> str:
    """``<sys_id>#<page uid>#<slot>``: grouped by manuscript (the text before the first '#'),
    as shared/retrieval_eval.py and scripts/analyze_paired_outcomes.py group."""
    return f"{sys_id}#{page_uid}#{slot}"


def page_of(qid: str) -> str:
    """The page key of a query id: ``<sys_id>#<page uid>``."""
    return qid.rsplit("#", 1)[0]


def group_of(qid: str) -> str:
    return qid.split("#", 1)[0]


def page_order(gold_path: str, split: str, seed: int, counts: Optional[Counter] = None,
               refused: Iterable[str] = ()) -> List[Tuple[int, str, str]]:
    """The split's usable gold pages in seeded order: (hash, page uid, sys_id). Drawing the first
    n is a uniform sample, and a page's place depends on its own hash only. Not usable, and
    counted: a page where two different texts of one source land (placement is no proof of
    identity; the builder already made identical texts one document, so two documents are two
    texts and no hash picks between them), and a page *refused* for a text that failed its
    checks."""
    refused = set(refused)
    pages: Dict[str, Tuple[str, Dict[str, set]]] = {}
    for unit in read_gold(gold_path):
        sid, kinds = pages.setdefault(unit.page_uid, (unit.sys_id, defaultdict(set)))
        kinds[unit.kind].add(unit.edition_id)
    split_cache: Dict[str, str] = {}
    out = []
    for uid, (sid, kinds) in pages.items():
        side = split_cache.get(sid)
        if side is None:
            side = split_cache[sid] = split_of(sid)
        if side != split:
            continue
        if uid in refused:
            if counts is not None:
                counts["pages_refused_text_checks"] += 1
            continue
        if any(len(ids) > 1 for ids in kinds.values()):
            if counts is not None:
                counts["pages_two_texts_one_source"] += 1
            continue
        out.append((seeded_hash(seed, "page", uid), uid, sid))
    out.sort()
    return out


def units_for_pages(gold_path: str, uids: set) -> Dict[str, List[GoldUnit]]:
    out: Dict[str, List[GoldUnit]] = defaultdict(list)
    for unit in read_gold(gold_path):
        if unit.page_uid in uids:
            out[unit.page_uid].append(unit)
    return out


def choose_unit(units: Sequence[GoldUnit], seed: int) -> GoldUnit:
    """One edition of a page that has one of each source (FGP and PGP): by seeded hash."""
    return min(units, key=lambda u: seeded_hash(seed, "unit", u.page_uid, u.kind, u.edition_id))


@dataclass
class Query:
    query_id: str
    text: str
    unit: str            # 'word' / 'phrase2'
    slot: str            # the frequency band drawn for, or 'p2'
    page_uid: str
    sys_id: str
    source: str
    edition_id: str
    strata: Dict[str, str] = field(default_factory=dict)
    info: Dict[str, Any] = field(default_factory=dict)
    weight: int = 1      # the occurrences this query stands for on its page (n_page_band)


def page_queries(unit: GoldUnit, versions: Sequence[Sequence[str]], freq: Counter, total: int,
                 seed: int, *, phrases: bool = True, library: str = "unknown") -> Tuple[List[Query], Dict[str, Any]]:
    """The queries one gold page gives, and the page's facts. For each frequency band the page
    has, ONE occurrence drawn uniformly by seeded hash from its eligible occurrences in that band,
    carrying their number (``weight``); one phrase of two adjacent eligible words, likewise."""
    toks = unit.human_tokens()
    eligible = [i for i, t in enumerate(toks) if t.eligible]
    if not eligible:
        return [], {"eligible": 0, "tags": dict(Counter(t.tag for t in toks if t.raw))}
    words = [toks[i].word for i in eligible]
    present = {t for v in versions for t in v}
    overlap = sum(1 for w in words if w in present) / len(words)
    lang = ja_guess(words)
    per_million = {w: freq.get(w, 0) * 1e6 / max(total, 1) for w in set(words)}
    facts = {"eligible": len(words), "tokens": sum(1 for t in toks if t.raw), "overlap": round(overlap, 4),
             "lang": lang, "overlap_band": overlap_band(overlap),
             "tags": dict(Counter(t.tag for t in toks if t.raw))}
    base = {"source": unit.kind, "library": library, "lang": lang, "overlap": overlap_band(overlap)}
    by_band: Dict[str, List[int]] = defaultdict(list)
    for pos in eligible:
        by_band[freq_band(per_million[toks[pos].word])].append(pos)

    def neighbour(pos, step):
        k = pos + step
        return toks[k].word if 0 <= k < len(toks) else None

    queries = []
    for band in FREQ_BANDS:
        cands = by_band.get(band)
        if not cands:
            continue
        pos = min(cands, key=lambda p: seeded_hash(seed, unit.page_uid, band, p))
        w = toks[pos].word
        cls = classify_word(w, versions, neighbour(pos, -1), neighbour(pos, 1))
        strata = dict(base, unit="word", length=length_band(w), freq=band, htr_class=cls["class"])
        queries.append(Query(query_id(unit.sys_id, unit.page_uid, band), w, "word", band, unit.page_uid,
                             unit.sys_id, unit.kind, unit.edition_id, strata,
                             {"per_million": round(per_million[w], 2), "closest": cls["closest"],
                              "distance": cls["distance"], "split": cls["split"], "merged": cls["merged"]},
                             weight=len(cands)))
    if phrases:
        pairs = [i for i in range(len(toks) - 1) if toks[i].eligible and toks[i + 1].eligible]
        if pairs:
            i = min(pairs, key=lambda p: seeded_hash(seed, unit.page_uid, "p2", p))
            ws = [toks[i].word, toks[i + 1].word]
            cls = classify_phrase(ws, versions)
            strata = dict(base, unit="phrase2", length="phrase", freq="phrase", htr_class=cls["class"])
            queries.append(Query(query_id(unit.sys_id, unit.page_uid, "p2"), " ".join(ws), "phrase2", "p2",
                                 unit.page_uid, unit.sys_id, unit.kind, unit.edition_id, strata, {},
                                 weight=len(pairs)))
    words_q = [q for q in queries if q.unit == "word"]
    if words_q and all(q.strata["htr_class"] == "absent" for q in words_q):
        for q in queries:
            q.info["page_flag"] = FLAG_MISPLACED
        facts["flag"] = FLAG_MISPLACED
    return queries, facts


def page_readings(unit: GoldUnit, versions: Sequence[Sequence[str]]) -> Tuple[List[str], List[Dict[str, Any]]]:
    """Every eligible word of the page with its aligned reading in the page's first version
    (V0.8 when the index has it)."""
    words = [t.word for t in unit.human_tokens() if t.eligible]
    if not versions:
        return words, [{"op": "unaligned", "reading": None, "confident": False} for _ in words]
    return words, align_readings(words, versions[0])


# --- the engine ------------------------------------------------------------------------------

@dataclass(frozen=True)
class ModeConfig:
    name: str              # the website's mode name (MODES)
    config_id: str         # the name with its settings: a changed default is a new config
    engine_mode: str       # what execute_search is given
    settings: Dict[str, Any]


def mode_configs(names: Sequence[str]) -> List[ModeConfig]:
    """Each mode as a visitor who has chosen nothing runs it: Exact is the engine's
    'literal' (web/pages/search_state.py::engine_mode), the variant levels and Fuzzy take
    web/variant_preferences.py::default_search's pairs and x1-x3. Fuzzy's id also names its rule
    (shared/search_engine.py::FUZZY_RULE_VERSION): ``fuzzy-v2-p30x2``, where rule 1 was
    ``fuzzy-p30x2``, so a run never pools two rules under one id. A candidate (CANDIDATES) is
    the engine's 'fuzzy' with its profile named in its settings (``fuzzy_profile``), refused
    while the candidates' switch is off."""
    from web.variant_preferences import default_search, website_defaults

    out = []
    for name in names:
        if name in CANDIDATES:
            from shared.fuzzy_profiles import SWITCH_ENV, switch_on
            if not switch_on():
                raise HarnessError(f"{name} is a candidate mode: it is measured only with {SWITCH_ENV}=1 "
                                   "(docs/guides/ENV_VARS.md)")
            _engine_mode, settings = default_search(_CANDIDATE_BASE[name])
            out.append(ModeConfig(name, CANDIDATES[name], "fuzzy",
                                  dict(settings, fuzzy_profile=CANDIDATES[name])))
            continue
        if name not in MODES:
            raise HarnessError(f"unknown mode {name!r}; the modes are {', '.join(MODES)} "
                               f"(and the candidates {', '.join(CANDIDATES)})")
        if name == "exact":
            engine_mode, settings = "literal", website_defaults()
            cid = "exact"
        else:
            engine_mode, settings = default_search(name)
            cid = f"{name}-p{settings['variant_pairs_count']}x{settings['variant_max_changes']}"
            if name == "fuzzy":
                from shared.search_engine import FUZZY_RULE_VERSION
                cid = f"fuzzy-v{FUZZY_RULE_VERSION}-" + cid.split("-", 1)[1]
        out.append(ModeConfig(name, cid, engine_mode, dict(settings)))
    return out


def fresh_variants(cfg: ModeConfig):
    """A new VariantManager on the mode's settings alone: a research worker starts each search
    with one (no cached spellings), and no Lab settings file on the machine is read."""
    from shared.variants import VariantManager
    return VariantManager(settings=types.SimpleNamespace(**cfg.settings))


def page_versions(engine, uid: str) -> List[Tuple[str, str]]:
    """(source, text) of every page document of the index with this unique_id, V0.8 first."""
    try:
        query = engine.index.parse_query(f'unique_id:"{uid}"', ["unique_id"])
        hits = engine.searcher.search(query, 10).hits
    except Exception as e:  # a uid the query parser refuses is no page of this index
        raise HarnessError(f"cannot look up page {uid!r} in the index: {e}") from e
    out = []
    for _score, addr in hits:
        doc = engine.searcher.doc(addr).to_dict()
        if (doc.get("unique_id") or [None])[0] != uid:
            continue
        if ((doc.get("scope") or ["page"])[0] or "page") != "page":
            continue
        out.append(((doc.get("source") or [""])[0], (doc.get("content") or [""])[0]))
    out.sort(key=lambda sv: (sv[0] != "V0.8", sv[0]))
    return out


def row_uids(row: Dict[str, Any]) -> List[str]:
    uids = [row.get("uid")] + [p.get("uid") for p in row.get("page_highlights") or ()]
    return [u for u in uids if u]


def _check_no_editions(rows: Sequence[Dict[str, Any]]) -> None:
    from shared.editions_search import is_edition_uid
    for row in rows:
        if any(is_edition_uid(u) for u in row_uids(row)):
            raise HarnessError(
                "a scholarly edition came back from the search: the editions must stay out of the "
                "searched corpus (they are the gold). The run passes sources='automatic'; check "
                "the engine was not opened with the editions attached.")


def _deadline_callback(seconds: Optional[float]):
    if not seconds:
        return None
    deadline = time.monotonic() + seconds

    def progress(*_args, **_kwargs):
        if time.monotonic() >= deadline:
            raise InterruptedError("query time limit reached")
    return progress


def run_search(engine, cfg: ModeConfig, text: str, *, sys_id: Optional[str] = None,
               max_rows: Optional[int] = None, timeout: Optional[float] = None,
               native: bool = False) -> Dict[str, Any]:
    """One search as the website runs it, with the mode's settings and cold variant lists.
    *sys_id*: restricted to that manuscript and complete (ids_only); else unrestricted with
    *max_rows*. Returns the rows, the seconds and the cut-off signal: 'capped' (the engine
    gives one signal for the candidate cap and for a word with more spellings than the
    8,000-form budget: _note_search_cutoff(capped=True) from both _top_hits and
    _variants_noting_cutoff) and 'interrupted' (stopped by *timeout*, with the rows found).

    *timeout* bounds the search twice: the progress callback stops it between operations, and a
    budget opened inside the worker's ``isolated_matching`` (whose own budget has no deadline)
    reaches each regex match (shared/search_regex.py::_match_timeout), so one expensive match is
    stopped too. Either stop is recorded as interrupted, never as an error, with the rows found
    if the search had returned them.

    *native*: stdlib matching of the engine's own patterns, as the Linux server runs it; such a
    match cannot be stopped mid-match, so the time limit bounds it only between matches. Off, as
    a Windows worker runs it, every match can be stopped by the time limit."""
    from contextlib import nullcontext

    from shared.search_engine import consume_last_search_cutoff
    from shared.search_regex import SearchBudgetExceeded, isolated_matching, search_budget

    engine.var_mgr = fresh_variants(cfg)
    profile = cfg.settings.get("fuzzy_profile")
    candidate = nullcontext()
    if profile:
        from shared.fuzzy_profiles import SWITCH_ENV, harness_profile, switch_on
        if not switch_on():
            raise HarnessError(f"{cfg.config_id} is a candidate mode: {SWITCH_ENV}=1 is needed")
        candidate = harness_profile(profile, var_mgr=engine.var_mgr)
    consume_last_search_cutoff()
    started = time.perf_counter()
    error = None
    rows: List[Dict[str, Any]] = []
    try:
        with isolated_matching(native=native), (search_budget(timeout) if timeout else nullcontext()), candidate:
            if sys_id is not None:
                rows = engine.execute_search(text, cfg.engine_mode, 0, progress_callback=_deadline_callback(timeout),
                                             restrict_sys_ids={str(sys_id)}, corpus_scope="genizah",
                                             sources="automatic", ids_only=True) or []
            else:
                rows = engine.execute_search(text, cfg.engine_mode, 0, progress_callback=_deadline_callback(timeout),
                                             corpus_scope="genizah", sources="automatic",
                                             max_rows=max_rows) or []
    except (MemoryError, KeyboardInterrupt):
        raise
    except (InterruptedError, SearchBudgetExceeded):
        # The time limit: between operations outside the hit loop that turns a stop into partial
        # rows, inside one regex match, or as the search returned (its rows are kept). A miss
        # unless the rows hold the page, counted as interrupted.
        stopped = True
    except Exception as e:  # recorded, never counted as a miss
        error = f"{type(e).__name__}: {e}"
        stopped = False
    else:
        stopped = False
    seconds = time.perf_counter() - started
    cut = consume_last_search_cutoff()
    _check_no_editions(rows)
    return {"rows": rows, "seconds": seconds, "capped": bool(cut.get("capped")),
            "interrupted": stopped or bool(cut.get("interrupted")), "error": error}


def restricted_outcome(engine, cfg: ModeConfig, q: Query, *, timeout=None, native=False) -> Dict[str, Any]:
    """Can the mode match the query's page: its manuscript searched completely, as production
    configures the mode (budgets included). In a search restricted to one manuscript the
    candidate cap cannot be reached, so 'capped' there is the variant budget (``budget_cut``)."""
    res = run_search(engine, cfg, q.text, sys_id=q.sys_id, timeout=timeout, native=native)
    uids = {u for row in res["rows"] for u in row_uids(row)}
    found = q.page_uid in uids
    return {"config_id": cfg.config_id, "query_id": q.query_id,
            "rank": 0 if found and not res["error"] else None,
            "found": found, "n_returned": len(res["rows"]), "pages_matched": len(uids),
            "seconds": round(res["seconds"], 4), "budget_cut": res["capped"],
            "interrupted": res["interrupted"], "error": res["error"], "strata": dict(q.strata),
            "weight": q.weight}


def ranked_outcome(engine, cfg: ModeConfig, q: Query, *, k: int = 50, timeout=None, native=False) -> Dict[str, Any]:
    """The search as the website shows it: unrestricted, the first *k* rows. The target's
    rank, the total, and for each row shown its page, whether the page holds the query exactly
    (what the mode added over Exact) and its HTR letter count (for judging), and what the results
    page shows of it: the engine's snippet with the match between '*', the manuscript's sys_id
    and shelfmark (the blind review's sheet reads them: scripts/search_recall_review.py)."""
    res = run_search(engine, cfg, q.text, max_rows=k, timeout=timeout, native=native)
    rows = res["rows"][:k]
    rank = None
    for i, row in enumerate(rows):
        if q.page_uid in row_uids(row):
            rank = i
            break
    total = rows[0].get("result_total", len(res["rows"])) if rows else 0
    words = q.text.split()
    top, letters, exact_rows = [], [], 0
    snippets, sys_ids, shelfmarks = [], [], []
    for row in rows:
        uid = row.get("uid")
        top.append(uid)
        display = row.get("display") or {}
        snippets.append(row.get("raw_file_hl") or row.get("snippet") or "")
        sys_ids.append(str(display.get("id") or ""))
        shelfmarks.append(display.get("shelfmark") or "")
        texts = [t for _s, t in page_versions(engine, uid)] if uid else []
        letters.append(max((hebrew_letters(t) for t in texts), default=0))
        if any(contains_query(htr_tokens(t), words) for t in texts):
            exact_rows += 1
    return {"config_id": cfg.config_id, "query_id": q.query_id,
            "rank": rank if not res["error"] else None, "n_returned": len(rows), "result_total": total,
            "seconds": round(res["seconds"], 4), "capped": res["capped"], "interrupted": res["interrupted"],
            "error": res["error"], "top_uids": top, "top_htr_letters": letters, "exact_rows": exact_rows,
            "top_snippets": snippets, "top_sys_ids": sys_ids, "top_shelfmarks": shelfmarks,
            "strata": dict(q.strata), "weight": q.weight}


# --- files -----------------------------------------------------------------------------------

# --- searches that overrun the time limit ------------------------------------------------------

#: A search that takes longer than the time limit and this many seconds has overrun it (the time
#: limit stops a search between operations and inside a match, so this is a search the limit did
#: not stop in time, or a machine that stalled). Its first overrun is not stored: the next
#: invocation runs it again. Overrunning again, it is stored, flagged ``overrun``, and counted.
OVERRUN_GRACE_S = 5.0
#: What an overrun is and what the harness does with one, as run.json and the guide state it.
OVERRUN_RULE = ("a search longer than the time limit and 5 s is not stored on its first overrun but recorded in "
                "overruns.jsonl, and the next invocation runs it again; overrunning again, it is stored, "
                "flagged 'overrun', and counted")


def overrun_limit(timeout) -> float:
    return float(timeout) + OVERRUN_GRACE_S


def overran(outcome: Dict[str, Any], timeout) -> bool:
    return float(outcome.get("seconds") or 0) > overrun_limit(timeout)


def overrun_counts(dropped: Sequence[Dict[str, Any]], restricted_done: Dict, ranked_done: Dict,
                   timeout) -> Dict[str, Any]:
    """The run's searches over the limit, from overruns.jsonl (*dropped*, one record per search
    dropped on its first overrun) and the stored outcomes: ``dropped_and_rerun`` the dropped
    searches since run again (whatever their second time), ``kept_after_second_overrun`` those
    of them that overran again and were stored flagged, ``awaiting_rerun`` those not yet run
    again (only in an incomplete run)."""
    done = {"restricted": restricted_done, "ranked": ranked_done}
    once = {(r["kind"], r["config_id"], r["query_id"]) for r in dropped}
    rerun = {key for key in once if (key[1], key[2]) in done[key[0]]}
    kept = {(kind, cid, qid) for kind, d in done.items() for (cid, qid), o in d.items() if o.get("overrun")}
    by_config: Dict[str, Counter] = defaultdict(Counter)
    for kind, cid, _qid in rerun:
        by_config[cid][f"{kind}_dropped_and_rerun"] += 1
    for kind, cid, _qid in kept:
        by_config[cid][f"{kind}_kept_after_second_overrun"] += 1
    return {"limit_s": overrun_limit(timeout), "dropped_and_rerun": len(rerun),
            "kept_after_second_overrun": len(kept), "awaiting_rerun": len(once - rerun),
            "by_config": {cid: dict(sorted(c.items())) for cid, c in sorted(by_config.items())}}


def overrun_line(counts: Dict[str, Any]) -> str:
    return (f"searches over the time limit ({counts['limit_s']:g} s): {counts['dropped_and_rerun']} dropped and "
            f"rerun, {counts['kept_after_second_overrun']} kept after a second overrun"
            + (f", {counts['awaiting_rerun']} dropped and awaiting a rerun" if counts["awaiting_rerun"] else ""))


def read_jsonl(path: str) -> List[Dict[str, Any]]:
    if not os.path.exists(path):
        return []
    out = []
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if line:
                out.append(json.loads(line))
    return out


def write_queries_csv(path: str, queries: Sequence[Query], configs: Sequence[ModeConfig],
                      restricted: Dict[Tuple[str, str], Dict[str, Any]],
                      ranked: Dict[Tuple[str, str], Dict[str, Any]]) -> None:
    """One row per query, a column triple per mode, for reading in a spreadsheet."""
    head = ["query_id", "unit", "text", "weight", "page_uid", "sys_id", "source", "edition_id", "library",
            "lang", "length", "freq", "per_million", "htr_class", "closest_htr_word", "distance", "overlap",
            "page_flag"]
    for cfg in configs:
        head += [f"found:{cfg.config_id}", f"seconds:{cfg.config_id}", f"rank:{cfg.config_id}"]
    with open(path, "w", encoding="utf-8-sig", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(head)
        for q in queries:
            st = q.strata
            row = [q.query_id, q.unit, q.text, q.weight, q.page_uid, q.sys_id, q.source, q.edition_id,
                   st.get("library"), st.get("lang"), st.get("length"), st.get("freq"),
                   q.info.get("per_million", ""), st.get("htr_class"), q.info.get("closest") or "",
                   q.info.get("distance", ""), st.get("overlap"), q.info.get("page_flag", "")]
            for cfg in configs:
                r = restricted.get((cfg.config_id, q.query_id))
                rk = ranked.get((cfg.config_id, q.query_id))
                row += ["" if r is None else ("error" if r.get("error") else int(bool(r["found"]))),
                        "" if r is None else r["seconds"],
                        "" if rk is None else ("" if rk["rank"] is None else rk["rank"])]
            w.writerow(row)


def write_confusions_csv(path: str, confusions: Counter) -> None:
    with open(path, "w", encoding="utf-8-sig", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["event", "human", "htr", "count"])
        for (kind, a, b), n in sorted(confusions.items(), key=lambda kv: (-kv[1], kv[0])):
            w.writerow([kind, a, b, n])
