"""Quoted texts in letter-level search: is a match only the text the researcher cited?

The researcher pastes a passage and may name the texts it quotes ("Quoted
texts", e.g. the book of Exodus). A manuscript whose match with the passage is
only that known text -- a Bible copy, or a commentary that quotes the same
verse -- leaves the main list for the Filtered group. A manuscript that also
matched the passage's OWN words stays.

The rule has two halves, both on normalized letter streams
(shared/passage_normalize.py):

1. **The cited stretches of the query** (`quoted_mask`). Every query 12-gram
   (QUOTED_SEED_RUN) that occurs in the cited text masks its letters: a seed.
   A query 8-gram (QUOTED_MIN_RUN) masks its letters only when it lies beside
   a seed in BOTH texts: at most QUOTED_NEAR letters from it (or overlapping
   it) in the query, and on the same side within QUOTED_NEAR letters of an
   occurrence of that seed in the cited text. That is what is left of an
   abbreviated quotation ("אשר ירשיע' אלה'" leaves 8 verbatim letters, and
   Exodus 22:8 has them right after the verse's longer stretch). Eight letters
   the cited text has only somewhere else are a coincidence, not a quotation:
   measured on real data, "מיכן אמרו" (in Sanhedrin, far from the Mishnah it
   introduces) and "ועל ישראל עמך ועל ירושלים" (in Psalms, far from the verse
   beside it) hid genuine parallels. Each gram is judged on its own: joining
   overlapping 8-grams into one interval first would let unrelated short
   coincidences chain far past a seed. No seed anywhere masks nothing.

2. **The record's own match** (`has_own_text`). Inside each accepted window's
   matched core (`PassageHit.cores`), list every exact 5-gram match (p, r)
   between query and record and keep the matches that lie on SOME longest
   chain strictly increasing in both p and r -- the matches in order with the
   rest of the alignment. A record has own text when one of them lies wholly
   outside the mask. A merged span, one window's rectangle, or a window's
   diagonal range can each hold the same five letters at an unrelated place
   in the record; a chain admits only an occurrence in order with the match,
   and it follows insertions and deletions where a fixed diagonal allowance
   does not. ANY longest chain, not one: two equally long chains can differ
   in whether they pass through a genuine match or through a masked
   repetition of it.

Neither error loses a manuscript: one wrongly kept stays in the main list, as
every quotation did before this rule, and one wrongly filtered is shown in the
Filtered group. Known limit: a witness whose only own words are a phrase
transposed against a longer matching stretch is on no longest chain, and is
filtered.

The cited text can be 10M letters (a whole Talmud). It is scanned in chunks
against the query's own grams, never turned into a set of its grams, and the
normalized stream and each query's mask are cached by content: the desktop
searches every witness, and a staged run every text twice, in one process. On
the web each search runs in its own process and pays one scan.
"""
from __future__ import annotations

import bisect
import hashlib
import threading
from collections import OrderedDict

import numpy as np

from shared.passage_normalize import GRAM_BASE, K, gram_codes, norm_stream_fast

QUOTED_SEED_RUN = 12    # a query stretch this long found verbatim is quoted
QUOTED_MIN_RUN = 8      # a shorter one counts only near a seed
QUOTED_NEAR = 30        # "near": at most this many query letters between them
SCAN_CHUNK = 1_000_000  # cited-text letters per scan step

_STREAM_CACHE_SIZE = 2      # normalized cited texts kept (~20 MB each at 10M letters)
_MASK_CACHE_SIZE = 32       # masks kept, one per (cited text, query)
_lock = threading.Lock()
_streams: OrderedDict = OrderedDict()
_masks: OrderedDict = OrderedDict()


class CitedText:
    """A normalized cited text, keyed by its content."""

    __slots__ = ('key', 'stream')

    def __init__(self, key: tuple, stream: str):
        self.key = key
        self.stream = stream

    def mask(self, q_stream: str) -> np.ndarray:
        """`quoted_mask(q_stream, self.stream)`, cached by content."""
        mkey = (self.key, q_stream)
        with _lock:
            hit = _masks.get(mkey)
            if hit is not None:
                _masks.move_to_end(mkey)
                return hit
        m = quoted_mask(q_stream, self.stream)
        with _lock:
            _masks[mkey] = m
            _masks.move_to_end(mkey)
            while len(_masks) > _MASK_CACHE_SIZE:
                _masks.popitem(last=False)
        return m


def cited_text(filter_text: str) -> CitedText:
    """The cited text normalized once per content: length plus a digest of
    the raw text is the key, never the object's identity."""
    raw = filter_text or ''
    key = (len(raw), hashlib.blake2b(raw.encode('utf-8'), digest_size=16).hexdigest())
    with _lock:
        stream = _streams.get(key)
        if stream is not None:
            _streams.move_to_end(key)
            return CitedText(key, stream)
    stream = norm_stream_fast(raw)
    with _lock:
        _streams[key] = stream
        _streams.move_to_end(key)
        while len(_streams) > _STREAM_CACHE_SIZE:
            _streams.popitem(last=False)
    return CitedText(key, stream)


class _Found:
    """Where the query's QUOTED_MIN_RUN- and QUOTED_SEED_RUN-grams occur in
    the cited text.

    `low` / `seed`: bool per query start, True where that gram occurs at all.
    `at_low(i)` / `at_seed(j)`: the sorted cited positions of the gram that
    starts at query position i (j).
    """

    __slots__ = ('low', 'seed', '_q_lo', '_q_hi', '_lo_pos', '_lo_off', '_hi_pos', '_hi_off')

    def at_low(self, i: int) -> np.ndarray:
        u = self._q_lo[i]
        return self._lo_pos[self._lo_off[u]:self._lo_off[u + 1]]

    def at_seed(self, j: int) -> np.ndarray:
        u = self._q_hi[j]
        return self._hi_pos[self._hi_off[u]:self._hi_off[u + 1]]


def _positions(units: list, places: list, n_units: int) -> tuple:
    """Cited positions grouped by the query's unique gram: (positions sorted
    within each gram, offsets into them per gram)."""
    if units:
        u, p = np.concatenate(units), np.concatenate(places)
    else:
        u, p = np.empty(0, dtype=np.int64), np.empty(0, dtype=np.int64)
    order = np.lexsort((p, u))
    u, p = u[order], p[order]
    return p, np.searchsorted(u, np.arange(n_units + 1))


def _scan(q_stream: str, cited: str, chunk: int) -> _Found:
    """One pass over `cited` in chunks overlapping by QUOTED_SEED_RUN - 1
    letters (every gram starting inside a chunk is complete in its segment;
    each start is recorded by the chunk it lies in, once). A seed is looked up
    only where its first QUOTED_MIN_RUN letters matched: its code is the low
    gram's code shifted left plus the last letters, read off the low gram
    four positions on.
    """
    lo, hi = QUOTED_MIN_RUN, QUOTED_SEED_RUN
    q_lo, q_hi = gram_codes(q_stream, lo), gram_codes(q_stream, hi)
    u_lo, u_hi = np.unique(q_lo), np.unique(q_hi)
    lo_units, lo_places, hi_units, hi_places = [], [], [], []
    step = hi - lo
    shift = np.uint64(GRAM_BASE ** step)
    if u_lo.size and len(cited) >= lo:
        for s in range(0, len(cited) - lo + 1, chunk):
            seg = cited[s:s + chunk + hi - 1]
            c = gram_codes(seg, lo)
            i = np.searchsorted(u_lo, c)
            i[i == u_lo.size] = 0
            pos = np.flatnonzero(u_lo[i] == c)
            pos = pos[pos < chunk]                # starts in this chunk only
            lo_units.append(i[pos])
            lo_places.append(pos + s)
            if not u_hi.size:
                continue
            pos = pos[pos + step < c.size]       # the whole seed lies in the segment
            if not pos.size:
                continue
            c_hi = c[pos] * shift + c[pos + step] % shift
            j = np.searchsorted(u_hi, c_hi)
            j[j == u_hi.size] = 0
            ok = u_hi[j] == c_hi
            hi_units.append(j[ok])
            hi_places.append(pos[ok] + s)
    found = _Found()
    found._q_lo = np.searchsorted(u_lo, q_lo)
    found._q_hi = np.searchsorted(u_hi, q_hi)
    found._lo_pos, found._lo_off = _positions(lo_units, lo_places, u_lo.size)
    found._hi_pos, found._hi_off = _positions(hi_units, hi_places, u_hi.size)
    found.low = (found._lo_off[found._q_lo + 1] > found._lo_off[found._q_lo]
                 if q_lo.size else np.zeros(0, dtype=bool))
    found.seed = (found._hi_off[found._q_hi + 1] > found._hi_off[found._q_hi]
                  if q_hi.size else np.zeros(0, dtype=bool))
    return found


def _beside(c8: np.ndarray, c12: np.ndarray, after: bool) -> bool:
    """Some occurrence of the 8-gram (cited positions `c8`) lies beside some
    occurrence of the seed (`c12`) in the cited text: at most QUOTED_NEAR
    letters after its end when `after`, else at most QUOTED_NEAR before its
    start -- overlapping it counts."""
    if after:
        a, b = c12, c12 + QUOTED_SEED_RUN + QUOTED_NEAR
    else:
        a, b = c12 - QUOTED_MIN_RUN - QUOTED_NEAR, c12
    return bool((np.searchsorted(c8, b, 'right') > np.searchsorted(c8, a, 'left')).any())


def quoted_mask(q_stream: str, cited: str, chunk: int = SCAN_CHUNK) -> np.ndarray:
    """Read-only bool array over `q_stream`: True on letters inside a stretch
    the cited text quotes (module docstring, half 1)."""
    lo, hi, near = QUOTED_MIN_RUN, QUOTED_SEED_RUN, QUOTED_NEAR
    m = np.zeros(len(q_stream), dtype=bool)
    if q_stream and cited:
        found = _scan(q_stream, cited, chunk)
        seeds = np.flatnonzero(found.seed)
        for j in seeds:
            m[j:j + hi] = True
        for i in (np.flatnonzero(found.low) if seeds.size else ()):
            if m[i:i + lo].all():
                continue
            # Near in the query: at most `near` letters between them, or overlapping.
            near_seeds = seeds[np.searchsorted(seeds, i - hi - near):
                               np.searchsorted(seeds, i + lo + near, 'right')]
            c8 = found.at_low(i)
            if any(_beside(c8, found.at_seed(j), i >= j) for j in near_seeds):
                m[i:i + lo] = True
    m.flags.writeable = False
    return m


def exact_matches(q_stream: str, r_stream: str, core: tuple) -> list:
    """Every exact K-gram match (p, r) inside one core (q0, q1, r0, r1),
    sorted by p ascending and, at equal p, by r descending -- the order
    `on_longest_chain` needs so that one query position is used once."""
    q0, q1, r0, r1 = core
    at: dict = {}
    for r in range(r0, r1 - K + 1):
        at.setdefault(r_stream[r:r + K], []).append(r)
    out = []
    for p in range(q0, q1 - K + 1):
        rs = at.get(q_stream[p:p + K])
        if rs:
            out.extend((p, r) for r in reversed(rs))
    return out


def on_longest_chain(matches: list) -> list:
    """The matches that lie on SOME longest chain strictly increasing in both
    p and r. `matches` in `exact_matches` order.

    f = the longest chain ending at a match (patience sorting on r), g = the
    longest starting at it (the same, run backwards on -r); a match is on a
    longest chain exactly when f + g - 1 equals the longest of all.
    """
    f, tails = [], []
    for _p, r in matches:
        k = bisect.bisect_left(tails, r)
        tails[k:k + 1] = [r]
        f.append(k + 1)
    g, tails = [0] * len(matches), []
    for n in range(len(matches) - 1, -1, -1):
        k = bisect.bisect_left(tails, -matches[n][1])
        tails[k:k + 1] = [-matches[n][1]]
        g[n] = k + 1
    longest = max(f, default=0)
    return [m for m, a, b in zip(matches, f, g) if a + b - 1 == longest]


def has_own_text(cores, q_stream: str, r_stream: str, mask) -> bool:
    """True when the record matched some K letters of the query outside the
    cited stretches, in order with its match (module docstring, half 2)."""
    if not mask.any():
        return True
    # free[p]: none of the letters p..p+K-1 is masked.
    masked_before = np.concatenate(([0], np.cumsum(mask, dtype=np.int64)))
    free = (masked_before[K:] - masked_before[:-K]) == 0
    for q0, q1, r0, r1 in cores:
        starts = (np.flatnonzero(free[q0:max(q0, q1 - K + 1)]) + q0).tolist()
        if not starts:
            continue
        # Cheap first: an unmasked query gram that the core's record side
        # holds at all.
        r_grams = {r_stream[r:r + K] for r in range(r0, r1 - K + 1)}
        if not any(q_stream[p:p + K] in r_grams for p in starts):
            continue
        for p, _r in on_longest_chain(exact_matches(q_stream, r_stream, (q0, q1, r0, r1))):
            if free[p]:
                return True
    return False


def clear_caches() -> None:
    """Forget every cached cited text and mask (tests)."""
    with _lock:
        _streams.clear()
        _masks.clear()
