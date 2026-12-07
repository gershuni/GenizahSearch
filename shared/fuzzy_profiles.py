# -*- coding: utf-8 -*-
"""Two candidate variations of Fuzzy, reachable by the search recall harness alone.

Each is a *profile*: it changes which near spellings Fuzzy (engine mode ``'fuzzy'``) accepts for
each query word and how retrieval ranks them, and nothing else. The engine asks for the active
profile (``active``) where it would take Fuzzy's own near spellings; with none active it does
exactly what Fuzzy does. A profile is activated only inside ``harness_profile``, which refuses
unless the switch ``GENIZAH_RECALL_HARNESS_CANDIDATES=1`` is set (off by default; it is not a
setting of the website, the desktop, the API or MCP, none of which import this module).

The candidates (docs/guides/SEARCH_RECALL_HARNESS.md, "Candidate modes"):

- ``fuzzy-maxshort-v1`` (the simple rule): a word under 3 letters takes Variants Maximum's
  spellings (the VariantManager it is given, at Maximum's settings; budget of 8,000 forms as
  Maximum's own); a longer word takes Fuzzy's near spellings. Per word, so a phrase that mixes
  short and long words gives each word its own set: ``על הדבר`` matches Maximum's spellings of
  על followed by a near spelling of הדבר. Ranking: Fuzzy's (the word itself, then one edit, then
  two; a Maximum spelling ranks by its OSA distance from the word, two or more as two).
- ``fuzzy-weighted-v1`` (weighted Fuzzy): Fuzzy's edits -- a letter added, dropped or replaced,
  or two neighbours swapped -- each costing one, except the measured confusions of the cost
  table below, which cost half. A near spelling is a string of Hebrew letters whose cheapest
  sequence of edits from the word costs at most the word's budget: 1 letter 0, 2 letters 0.5
  (one measured confusion), 3-4 letters 1, 5 or more 2 -- Fuzzy's budgets, and half an edit
  for a two-letter word. Ranking: by that cost, the word itself first, then each half step
  (0.5 between the word and one edit, 1.5 between one and two edits).

The cost table, from the recall harness's letter confusions on its ``tune`` sample (edition
letter -> what the transcription reads at that place; every row counted 60 or more times there):
substitutions י→ו ו→י ר→ד ד→ר כ→ב ב→כ ח→ה ת→ה; a י or ו the transcription adds; a י, ו or א it
loses. The direction is the query's: a letter of the word as typed, read as the other letter.
"""
from __future__ import annotations

import functools
import os
import re
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Dict, FrozenSet, Iterator, Optional, Tuple

#: The switch. Off unless exactly "1"; read at each use, never cached.
SWITCH_ENV = "GENIZAH_RECALL_HARNESS_CANDIDATES"

MAXSHORT = "fuzzy-maxshort-v1"
WEIGHTED = "fuzzy-weighted-v1"
PROFILE_IDS = (MAXSHORT, WEIGHTED)

#: Words shorter than this take Variants Maximum's spellings under fuzzy-maxshort-v1.
MAXSHORT_BELOW = 3
#: The Variants level whose spellings fuzzy-maxshort-v1 gives a short word.
MAXSHORT_MODE = "variants_maximum"

_HEB_LETTERS = "אבגדהוזחטיכלמנסעפצקרשתךםןףץ"
_HEB_WORD_RE = re.compile(f"[{_HEB_LETTERS}]+")
#: Marks, quotes and lacuna brackets a Maximum spelling may carry: Fuzzy compares letters only.
_NOT_A_LETTER_RE = re.compile(f"[^{_HEB_LETTERS}]")

# --- the cost table (half an edit) ---------------------------------------------------------------
#: (letter of the word, letter the transcription reads) replaced for half an edit.
HALF_SUBSTITUTIONS: FrozenSet[Tuple[str, str]] = frozenset({
    ("י", "ו"), ("ו", "י"), ("ר", "ד"), ("ד", "ר"), ("כ", "ב"), ("ב", "כ"), ("ח", "ה"), ("ת", "ה"),
})
#: Letters the transcription adds, for half an edit.
HALF_INSERTIONS: FrozenSet[str] = frozenset({"י", "ו"})
#: Letters of the word the transcription loses, for half an edit.
HALF_DELETIONS: FrozenSet[str] = frozenset({"י", "ו", "א"})

#: Costs are counted in half edits: a measured confusion 1, any other edit 2.
_CHEAP, _FULL = 1, 2
#: Score of a near spelling by its cost in half edits (0, 0.5, 1, 1.5, 2 edits): each three times
#: the next, so each beats the next even matched in two fields (81 > 27 + 27). Whole edits keep
#: Fuzzy's order: the word, then one edit, then two.
WEIGHTED_TIER_SCORES = (81.0, 27.0, 9.0, 3.0, 1.0)


class CandidateSwitchOff(RuntimeError):
    """A candidate was asked for while the switch is off."""


def switch_on() -> bool:
    """Is the harness's candidate switch on (``GENIZAH_RECALL_HARNESS_CANDIDATES=1``)?"""
    return os.environ.get(SWITCH_ENV, "").strip() == "1"


def weighted_budget(term: str) -> int:
    """The cost a near spelling of *term* may have under fuzzy-weighted-v1, in half edits:
    1 letter 0, 2 letters 1 (half an edit), 3-4 letters 2 (one edit), 5 or more 4 (two)."""
    n = len(term)
    if n < 2:
        return 0
    if n < 3:
        return 1
    return 2 if n < 5 else 4


def _neighbours(w: str) -> Iterator[Tuple[str, int]]:
    """Every string one edit from *w*, with the edit's cost in half edits."""
    n = len(w)
    for i in range(n + 1):
        for ch in _HEB_LETTERS:
            yield w[:i] + ch + w[i:], (_CHEAP if ch in HALF_INSERTIONS else _FULL)
        if i < n:
            a = w[i]
            yield w[:i] + w[i + 1:], (_CHEAP if a in HALF_DELETIONS else _FULL)
            for ch in _HEB_LETTERS:
                if ch != a:
                    yield w[:i] + ch + w[i + 1:], (_CHEAP if (a, ch) in HALF_SUBSTITUTIONS else _FULL)
            if i + 1 < n and w[i] != w[i + 1]:
                yield w[:i] + w[i + 1] + w[i] + w[i + 2:], _FULL


def _cheap_neighbours(w: str) -> Iterator[str]:
    """Every string one measured confusion from *w*."""
    n = len(w)
    for i in range(n + 1):
        for ch in HALF_INSERTIONS:
            yield w[:i] + ch + w[i:]
        if i < n:
            a = w[i]
            if a in HALF_DELETIONS:
                yield w[:i] + w[i + 1:]
            for x, y in HALF_SUBSTITUTIONS:
                if x == a:
                    yield w[:i] + y + w[i + 1:]


@functools.lru_cache(maxsize=256)
def weighted_costs(term: str) -> Optional[Dict[str, int]]:
    """{near spelling: its cost in half edits} for *term* under fuzzy-weighted-v1, *term*
    included at 0; None when *term* is not plain Hebrew letters (matched as typed, as Fuzzy
    does). The cost is the cheapest sequence of edits, each applied to the string the last one
    left (so a swap followed by a letter between the two swapped is two edits, where Fuzzy's
    OSA filter counts three: such strings are in)."""
    if not _HEB_WORD_RE.fullmatch(term or ""):
        return None
    budget = weighted_budget(term)
    cost: Dict[str, int] = {term: 0}
    levels = [set() for _ in range(budget + 1)]
    levels[0].add(term)
    for c in range(budget + 1):
        for w in levels[c]:
            if c + _CHEAP > budget:
                break
            if c + _FULL <= budget:
                for v, k in _neighbours(w):
                    nc = c + k
                    if v and nc < cost.get(v, budget + 1):
                        if v in cost:
                            levels[cost[v]].discard(v)
                        cost[v] = nc
                        levels[nc].add(v)
            else:
                for v in _cheap_neighbours(w):
                    nc = c + _CHEAP
                    if v and nc < cost.get(v, budget + 1):
                        cost[v] = nc
                        levels[nc].add(v)
    return cost


def _weighted_tiers(term: str) -> Tuple[Tuple[float, FrozenSet[str]], ...]:
    costs = weighted_costs(term)
    if costs is None:
        return ((WEIGHTED_TIER_SCORES[0], frozenset({term})),)
    tiers = [set() for _ in range(weighted_budget(term) + 1)]
    for w, c in costs.items():
        tiers[c].add(w)
    return tuple((WEIGHTED_TIER_SCORES[c], frozenset(t)) for c, t in enumerate(tiers))


class _Profile:
    """What the engine asks of a candidate: a word's near spellings (None: match it as typed)
    and its retrieval tiers, ``((score, spellings), ...)`` best first."""

    profile_id = ""

    def spellings(self, term: str) -> Optional[FrozenSet[str]]:
        raise NotImplementedError

    def tiers(self, term: str) -> Tuple[Tuple[float, FrozenSet[str]], ...]:
        raise NotImplementedError


class _WeightedProfile(_Profile):
    profile_id = WEIGHTED

    def spellings(self, term):
        costs = weighted_costs(term)
        return None if costs is None else frozenset(costs)

    def tiers(self, term):
        return _weighted_tiers(term)


class _MaxShortProfile(_Profile):
    """Variants Maximum's spellings for a short word (from *var_mgr*), Fuzzy's for the rest."""

    profile_id = MAXSHORT

    def __init__(self, var_mgr, fuzzy_spellings, fuzzy_tiers, fuzzy_scores, note_cutoff, limit):
        self._var_mgr = var_mgr
        self._fuzzy_spellings = fuzzy_spellings
        self._fuzzy_tiers = fuzzy_tiers
        self._scores = fuzzy_scores
        self._note_cutoff = note_cutoff
        self._limit = limit
        self._short: Dict[str, FrozenSet[str]] = {}

    def _short_spellings(self, term):
        got = self._short.get(term)
        if got is None:
            forms = self._note_cutoff(self._var_mgr, term, MAXSHORT_MODE, self._limit)
            folded = {_NOT_A_LETTER_RE.sub("", f) for f in forms}
            got = frozenset({term} | {f for f in folded if f})
            self._short[term] = got
        return got

    def spellings(self, term):
        if self._fuzzy_spellings(term) is None:
            return None
        if len(term) < MAXSHORT_BELOW:
            return self._short_spellings(term)
        return self._fuzzy_spellings(term)

    def tiers(self, term):
        if self._fuzzy_spellings(term) is None or len(term) >= MAXSHORT_BELOW:
            return tuple(zip(self._scores, self._fuzzy_tiers(term)))
        from rapidfuzz.distance import OSA
        tiers = [set(), set(), set()]
        for w in self._short_spellings(term):
            tiers[min(OSA.distance(term, w), 2)].add(w)
        return tuple((self._scores[d], frozenset(t)) for d, t in enumerate(tiers))


_ACTIVE: ContextVar[Optional[_Profile]] = ContextVar("fuzzy_candidate_profile", default=None)


def active() -> Optional[_Profile]:
    """The candidate this search runs, or None (Fuzzy as it is): always None while the switch
    is off, whatever was set."""
    if not switch_on():
        return None
    return _ACTIVE.get()


@contextmanager
def harness_profile(profile_id: str, var_mgr=None):
    """Run the searches inside as the candidate *profile_id* (PROFILE_IDS). Refused
    (CandidateSwitchOff) unless the switch is on; fuzzy-maxshort-v1 needs the search's
    VariantManager at Variants Maximum's settings."""
    if not switch_on():
        raise CandidateSwitchOff(
            f"{profile_id}: the recall harness's candidate modes need {SWITCH_ENV}=1 "
            "(docs/guides/ENV_VARS.md); they are offered nowhere else")
    if profile_id == WEIGHTED:
        profile: _Profile = _WeightedProfile()
    elif profile_id == MAXSHORT:
        if var_mgr is None:
            raise ValueError(f"{MAXSHORT} needs the search's VariantManager")
        from shared.config import Config
        from shared import search_engine as se
        profile = _MaxShortProfile(var_mgr, se._near_spellings, se._near_spelling_tiers,
                                   se.SearchEngine._FUZZY_TIER_SCORES, se._variants_noting_cutoff,
                                   Config.REGEX_VARIANTS_LIMIT)
    else:
        raise ValueError(f"unknown candidate {profile_id!r}; the candidates are {', '.join(PROFILE_IDS)}")
    token = _ACTIVE.set(profile)
    try:
        yield profile
    finally:
        _ACTIVE.reset(token)
