# -*- coding: utf-8 -*-
"""Quoted texts in letter-level search (shared/passage_quoted.py).

The mask of the query's cited stretches, the record's own match on a longest
order-preserving chain, and the caches. The engine-level cases (a real
search over a synthetic index) are in tests/test_passage_parallels.py,
section "Quoted texts".
"""
from __future__ import annotations

import itertools
import os
import random
import sys

import numpy as np
import pytest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from shared import passage_quoted as pq  # noqa: E402
from shared.passage_normalize import K, gram_codes, norm_stream_fast  # noqa: E402

# Twenty-one letters; TAV never occurs in the random texts below, so a run of
# it is filler that cannot extend a match by accident.
LETTERS = 'אבגדהוזחטיכלמנסעפצקרש'
TAV = 'ת'


def rnd(n: int, seed: int) -> str:
    rng = random.Random(seed)
    return ''.join(rng.choice(LETTERS) for _ in range(n))


@pytest.fixture(autouse=True)
def _fresh_caches():
    pq.clear_caches()
    yield
    pq.clear_caches()


def occurrences(f: str, s: str) -> list:
    out, i = [], f.find(s)
    while i >= 0:
        out.append(i)
        i = f.find(s, i + 1)
    return out


def reference_mask(q: str, f: str) -> list:
    """The rule written out letter by letter, for comparison."""
    lo, hi, near = pq.QUOTED_MIN_RUN, pq.QUOTED_SEED_RUN, pq.QUOTED_NEAR
    seeds = [j for j in range(len(q) - hi + 1) if q[j:j + hi] in f]
    m = [False] * len(q)
    for j in seeds:
        for p in range(j, j + hi):
            m[p] = True

    def beside(i, j):
        for cj in occurrences(f, q[j:j + hi]):
            for c8 in occurrences(f, q[i:i + lo]):
                if (cj <= c8 <= cj + hi + near) if i >= j else (cj - lo - near <= c8 <= cj):
                    return True
        return False

    for i in range(len(q) - lo + 1):
        if any(i <= j + hi + near and i + lo >= j - near and beside(i, j) for j in seeds):
            for p in range(i, i + lo):
                m[p] = True
    return m


def masked(m) -> str:
    """'x' for a masked letter, '.' for a free one."""
    return ''.join('x' if v else '.' for v in m)


# ---------------------------------------------------------------------------
# gram_codes with k
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('k', [5, 8, 12, 13])
def test_gram_codes_k_matches_a_pure_python_reference(k):
    s = rnd(40, seed=k)
    got = gram_codes(s, k)
    exp = []
    for i in range(len(s) - k + 1):
        c = 0
        for ch in s[i:i + k]:
            c = c * 27 + (ord(ch) - 0x05D0)
        exp.append(c)
    assert got.tolist() == exp


def test_gram_codes_default_is_k_and_refuses_lengths_past_13():
    s = rnd(30, seed=1)
    assert gram_codes(s).tolist() == gram_codes(s, K).tolist()
    with pytest.raises(ValueError):
        gram_codes(s, 14)
    with pytest.raises(ValueError):
        gram_codes(s, 0)


# ---------------------------------------------------------------------------
# The mask
# ---------------------------------------------------------------------------

def test_seed_is_masked_and_a_shorter_stretch_counts_only_beside_it():
    """An 8-letter stretch is masked only beside a seed in both texts: near
    it in the query, and near the seed's occurrence in the cited text."""
    f = rnd(500, seed=2)
    seed, beside8, elsewhere8, short7 = f[100:112], f[120:128], f[300:308], f[400:407]
    q = seed + TAV * 10 + beside8 + TAV * 5 + elsewhere8 + TAV * 10 + short7 + TAV * 3
    m = pq.quoted_mask(q, f)
    assert masked(m) == ('x' * 12 + '.' * 10 + 'x' * 8 + '.' * 5 + '.' * 8 + '.' * 10
                         + '.' * 7 + '...')
    assert m.tolist() == reference_mask(q, f)


@pytest.mark.parametrize('gap,expect', [(29, True), (30, True), (31, False)])
def test_an_8_letter_stretch_after_a_seed_counts_up_to_30_query_letters_away(gap, expect):
    f = rnd(500, seed=3)
    q = f[100:112] + TAV * gap + f[112:120] + TAV * 3     # beside in the cited text
    m = pq.quoted_mask(q, f)
    assert bool(m[12 + gap:12 + gap + 8].all()) is expect
    assert not m[12 + gap:12 + gap + 8].any() or expect


@pytest.mark.parametrize('gap,expect', [(29, True), (30, True), (31, False)])
def test_an_8_letter_stretch_before_a_seed_counts_up_to_30_query_letters_away(gap, expect):
    f = rnd(500, seed=4)
    q = TAV * 3 + f[92:100] + TAV * gap + f[100:112]
    m = pq.quoted_mask(q, f)
    assert bool(m[3:11].all()) is expect
    assert not m[3:11].any() or expect


@pytest.mark.parametrize('gap,expect', [(29, True), (30, True), (31, False)])
def test_in_the_cited_text_too_it_counts_up_to_30_letters_after_the_seed(gap, expect):
    f = rnd(500, seed=15)
    q = f[100:112] + TAV * 5 + f[112 + gap:120 + gap] + TAV * 3
    m = pq.quoted_mask(q, f)
    assert bool(m[17:25].all()) is expect
    assert not m[17:25].any() or expect


@pytest.mark.parametrize('gap,expect', [(29, True), (30, True), (31, False)])
def test_in_the_cited_text_too_it_counts_up_to_30_letters_before_the_seed(gap, expect):
    f = rnd(500, seed=16)
    q = TAV * 3 + f[92 - gap:100 - gap] + TAV * 5 + f[100:112]
    m = pq.quoted_mask(q, f)
    assert bool(m[3:11].all()) is expect
    assert not m[3:11].any() or expect


def test_the_side_must_agree_in_both_texts():
    """After the seed in the query but before it in the cited text: not
    beside it, so not masked."""
    f = rnd(500, seed=17)
    q = f[100:112] + TAV * 5 + f[85:93] + TAV * 3
    m = pq.quoted_mask(q, f)
    assert m[:12].all() and not m[12:].any()


def test_a_stretch_far_from_any_seed_is_not_masked():
    f = rnd(800, seed=5)
    q = f[0:12] + TAV * 60 + f[400:411] + TAV * 5     # 11 letters, 60 away
    m = pq.quoted_mask(q, f)
    assert m[:12].all() and not m[12:].any()


def test_chained_8_grams_from_unrelated_places_do_not_carry_the_mask():
    """Every 8-gram of the query occurs in the cited text, but
    each at an unrelated place, and only the first 12 letters occur whole.
    Judged per gram, none is beside the seed in the cited text past the
    seed's own letters, so the mask is the seed alone."""
    q = rnd(128, seed=6)
    f = q[0:12] + TAV + TAV.join(q[i:i + 8] for i in range(len(q) - 7))
    m = pq.quoted_mask(q, f)
    assert masked(m) == 'x' * 12 + '.' * 116
    assert m.tolist() == reference_mask(q, f)


def test_a_seed_that_occurs_twice_counts_beside_either_occurrence():
    f = rnd(800, seed=18)
    f = f[:600] + f[100:112] + f[612:]          # the seed again at 600
    q = f[100:112] + TAV * 4 + f[616:624] + TAV * 3
    m = pq.quoted_mask(q, f)
    assert m[:12].all() and m[16:24].all()


def test_no_seed_anywhere_masks_nothing():
    q = rnd(128, seed=7)
    f = TAV.join(q[i:i + 8] for i in range(len(q) - 7))   # 8-grams, never 12
    assert not pq.quoted_mask(q, f).any()


def test_an_empty_cited_text_or_query_masks_nothing():
    assert not pq.quoted_mask(rnd(50, seed=8), '').any()
    assert pq.quoted_mask('', rnd(50, seed=8)).size == 0


def test_an_abbreviated_quotation_beside_the_verse_is_masked():
    """A midrash quoting Exodus 22:7-8: "אשר ירשיע' אלה'" leaves 8 verbatim
    letters, 20 letters after the 19-letter stretch of the verse. Niqqud in
    the cited text and final letters are normalized away."""
    verse = ('אִם־לֹא יִמָּצֵא הַגַּנָּב וְנִקְרַב בַּעַל־הַבַּיִת אֶל־הָאֱלֹהִים '
             'אִם־לֹא שָׁלַח יָדוֹ בִּמְלֶאכֶת רֵעֵהוּ׃ עַל־כָּל־דְּבַר־פֶּשַׁע '
             'עַד הָאֱלֹהִים יָבֹא דְּבַר־שְׁנֵיהֶם אֲשֶׁר יַרְשִׁיעֻן אֱלֹהִים '
             'יְשַׁלֵּם שְׁנַיִם לְרֵעֵהוּ׃')
    query = ('ונקרב בעל הבית אל האלהים - ריבה לו הכתוב דיין אחד, '
             'עד האלהים יבא דבר שניהם - ריבה לו הכתוב שני דיינין, אשר ירשיע\' אלה\'')
    q, f = norm_stream_fast(query), norm_stream_fast(verse)
    m = pq.quoted_mask(q, f)
    kept = ''.join(c if v else '.' for c, v in zip(q, m))
    assert kept.replace('.', ' ').split() == [
        'ונקרבבעלהביתאלהאלהימ', 'עדהאלהימיבאדברשניהמ', 'אשרירשיע']


@pytest.mark.parametrize('chunk', [1, 5, 11, 12, 13, 50, 997])
def test_chunk_edges_change_nothing(chunk):
    """A match straddling a chunk edge -- an 8-gram or a 12-gram seed -- is
    found at every chunk size, as the letter-by-letter reference finds it."""
    rng = random.Random(chunk)
    f = rnd(1200, seed=9)
    f = f[:700] + f[100:400] + f[1000:]        # stretches that occur twice
    beside = 0
    for trial in range(30):
        parts, a = [], rng.randrange(0, len(f) - 80)
        for _ in range(rng.randint(2, 6)):
            n = rng.choice([7, 8, 11, 12, 15, 20])
            parts.append(f[a:a + n])
            parts.append(TAV * rng.randint(0, 35))
            # Half the time the next stretch follows in the cited text too.
            a = (a + n + rng.randint(0, 35) if rng.random() < 0.5
                 else rng.randrange(0, len(f) - 80))
            a = min(a, len(f) - 20)
        q = ''.join(parts)
        m = pq.quoted_mask(q, f, chunk=chunk)
        ref = reference_mask(q, f)
        assert m.tolist() == ref, (chunk, trial)
        seeds_only = [False] * len(q)
        for j in range(len(q) - 11):
            if q[j:j + 12] in f:
                seeds_only[j:j + 12] = [True] * 12
        beside += ref != seeds_only
    assert beside >= 5, 'the trials exercise 8-letter stretches beside a seed'


def test_the_mask_is_read_only():
    m = pq.quoted_mask(rnd(40, seed=10), rnd(400, seed=10))
    with pytest.raises(ValueError):
        m[0] = True


# ---------------------------------------------------------------------------
# The caches
# ---------------------------------------------------------------------------

def test_the_cache_returns_what_a_cold_call_computes():
    raw = 'וְנִקְרַב בַּעַל־הַבַּיִת אֶל־הָאֱלֹהִים ' + rnd(300, seed=11)
    q = norm_stream_fast('ונקרב בעל הבית אל האלהים') + rnd(40, seed=12)
    cited = pq.cited_text(raw)
    assert cited.stream == norm_stream_fast(raw)
    first = cited.mask(q)
    again = pq.cited_text(raw).mask(q)
    assert again is first                                    # served from the cache
    assert first.tolist() == pq.quoted_mask(q, norm_stream_fast(raw)).tolist()


def test_a_different_cited_text_never_hits_another_entry():
    a, b = rnd(300, seed=13), rnd(300, seed=14)
    q = a[0:20] + b[0:20]
    ma, mb = pq.cited_text(a).mask(q), pq.cited_text(b).mask(q)
    assert pq.cited_text(a).key != pq.cited_text(b).key
    assert ma[:20].all() and not ma[20:].any()
    assert mb[20:].all() and not mb[:20].any()


def test_the_caches_stay_bounded():
    for n in range(pq._STREAM_CACHE_SIZE + 3):
        pq.cited_text(rnd(50, seed=100 + n)).mask(rnd(30, seed=n))
    assert len(pq._streams) <= pq._STREAM_CACHE_SIZE
    assert len(pq._masks) <= pq._MASK_CACHE_SIZE


# ---------------------------------------------------------------------------
# The longest chains
# ---------------------------------------------------------------------------

def brute_on_longest(matches):
    best, on = 0, set()
    for n in range(1, len(matches) + 1):
        for c in itertools.combinations(sorted(set(matches)), n):
            if all(a[0] < b[0] and a[1] < b[1] for a, b in zip(c, c[1:])):
                if n > best:
                    best, on = n, set(c)
                elif n == best:
                    on |= set(c)
    return on


def test_on_longest_chain_marks_exactly_the_matches_on_some_longest_chain():
    rng = random.Random(15)
    for _ in range(1500):
        ms = sorted({(rng.randint(0, 6), rng.randint(0, 6))
                     for _ in range(rng.randint(1, 9))},
                    key=lambda m: (m[0], -m[1]))
        assert set(pq.on_longest_chain(ms)) == brute_on_longest(ms), ms


def test_one_query_position_is_used_once():
    ms = [(0, 9), (0, 5), (0, 1), (1, 2)]          # p ascending, r descending
    on = pq.on_longest_chain(ms)
    assert set(on) == {(0, 1), (1, 2)}


def test_exact_matches_lists_every_match_in_chain_order():
    q = 'אבגדהו' + 'זחטיכ'
    r = 'זחטיכ' + 'אבגדהו' + 'אבגדה'
    ms = pq.exact_matches(q, r, (0, len(q), 0, len(r)))
    assert ms[:3] == [(0, 11), (0, 5), (1, 6)]
    assert ms == sorted(ms, key=lambda m: (m[0], -m[1]))


# ---------------------------------------------------------------------------
# has_own_text
# ---------------------------------------------------------------------------

def own(q, r, f, cores=None):
    mask = pq.quoted_mask(q, f)
    return pq.has_own_text(cores or [(0, len(q), 0, len(r))], q, r, mask)


def free_anywhere(q, r, f, core):
    """The position-free check the chain replaced: an unmasked query 5-gram
    found anywhere in the core's record range."""
    mask = pq.quoted_mask(q, f)
    q0, q1, r0, r1 = core
    seg = r[r0:r1]
    return any(not mask[p:p + K].any() and q[p:p + K] in seg
               for p in range(q0, q1 - K + 1))


def test_no_mask_means_own_text():
    q = rnd(60, seed=16)
    assert pq.has_own_text([(0, 60, 0, 60)], q, q, np.zeros(60, dtype=bool))


def test_a_verbatim_quotation_has_no_own_text():
    f = rnd(300, seed=17)
    q = f[50:150]
    assert not own(q, f[40:160], f)


def test_a_witness_with_its_own_words_has_own_text():
    f = rnd(300, seed=18)
    commentary = rnd(60, seed=19)
    q = f[0:24] + commentary
    assert own(q, f[0:24] + commentary, f)
    assert not own(q, f[0:200], f)                  # the copy: only the quotation


def test_a_5_gram_between_two_windows_is_outside_every_core():
    """Copy C: the record's gap between two matched windows happens to hold
    five of the query's own letters. They are in the merged span's range, not
    in either window's core."""
    f = rnd(400, seed=20)
    x = rnd(5, seed=21)
    q = f[0:40] + x + f[40:80]
    r = f[0:40] + f[300:310] + x + f[310:320] + f[40:80]
    cores = [(0, 40, 0, 40), (45, 85, 65, 105)]
    assert free_anywhere(q, r, f, (0, 85, 0, 105))
    assert not own(q, r, f, cores)


def _codex_round2_copy(repeat: bool):
    # Seed 24: no letter beside the substitution happens to repeat the one it
    # replaced, so exactly the five substituted letters are free.
    rec = list(rnd(200, seed=24))
    if repeat:                                      # chains the diagonals
        g = rnd(5, seed=23)
        for at in (10, 30, 50, 70, 90):
            rec[at:at + 5] = g
    rec = ''.join(rec)
    q = rec[:70] + rec[150:155] + rec[75:]
    return q, rec


@pytest.mark.parametrize('repeat', [False, True])
def test_an_occurrence_out_of_order_with_the_match_is_not_own_text(repeat):
    """A record that is wholly the cited text; the
    query replaces five letters with five found elsewhere in the record. With
    a 5-gram repeated across the record, the candidate's diagonals chain
    together -- order still rejects it."""
    q, rec = _codex_round2_copy(repeat)
    core = (0, len(q), 0, len(rec))
    assert masked(pq.quoted_mask(q, rec))[60:85] == 'x' * 10 + '.' * 5 + 'x' * 10
    assert free_anywhere(q, rec, rec, core)
    assert not own(q, rec, rec, [core])


def test_a_genuine_5_gram_shifted_by_an_insertion_and_a_deletion_is_kept():
    """25 letters inserted before the witness's only
    distinctive 5-gram and 25 deleted after it."""
    a, g, b = rnd(130, seed=24), rnd(5, seed=25), rnd(170, seed=26)
    q = a + g + b
    rec = a + rnd(25, seed=27) + g + b[25:]
    assert own(q, rec, a + TAV + b)


def test_a_genuine_match_tied_with_a_masked_repetition_is_kept():
    """Two equally long chains, one through the witness's own
    5-gram and one through a masked repetition of it."""
    a, g = rnd(100, seed=28), rnd(5, seed=29)
    b = list(rnd(100, seed=30))
    b[50:55] = g
    b = ''.join(b)
    q = a + g + b
    rec = a + g + rnd(60, seed=31) + b[60:]
    assert own(q, rec, a + TAV + b)


def test_transposed_own_phrases_of_equal_length_are_both_kept():
    a, x, y, b = rnd(80, 32), rnd(12, 33), rnd(12, 34), rnd(80, 35)
    q = a + x + y + b
    rec = a + y + x + b
    mask = pq.quoted_mask(q, a + TAV + b)
    chained = pq.on_longest_chain(pq.exact_matches(q, rec, (0, len(q), 0, len(rec))))
    free = {p for p, _r in chained if not mask[p:p + K].any()}
    assert any(80 <= p < 92 for p in free) and any(92 <= p < 104 for p in free)


def test_known_limit_a_phrase_transposed_against_a_longer_stretch_is_filtered():
    """Documented: a witness whose only own words are a phrase moved past a
    longer matching stretch is on no longest chain."""
    a, x, b = rnd(80, 36), rnd(12, 37), rnd(80, 38)
    q = a + x + b
    rec = a + b + x
    assert free_anywhere(q, rec, a + TAV + b, (0, len(q), 0, len(rec)))
    assert not own(q, rec, a + TAV + b)


def test_a_single_plene_letter_leaves_too_little_to_keep_a_copy():
    """Documented direction: one inserted letter between long exact
    stretches is unmasked alone, fewer than K letters."""
    f = rnd(300, seed=39)
    q = f[0:60] + 'ו' + f[60:120]
    m = pq.quoted_mask(q, f)
    assert masked(m) == 'x' * 60 + '.' + 'x' * 60
    assert not own(q, f, f)


def test_a_longer_variant_leaves_own_letters_and_keeps_the_copy():
    """Documented direction: a variant of at least K letters, matched by a
    copy that shares it, is own text."""
    f = rnd(300, seed=40)
    variant = rnd(6, seed=41)
    q = f[0:60] + variant + f[60:120]
    assert own(q, f[0:60] + variant + f[60:120], f)


def test_an_ocr_damaged_witness_that_matches_only_the_verse_is_filtered():
    f = rnd(300, seed=42)
    commentary = rnd(60, seed=43)
    q = f[0:30] + commentary
    assert not own(q, f[0:30] + rnd(60, seed=44), f)


def test_a_witness_phrase_found_elsewhere_in_a_large_cited_text_far_from_a_seed_is_kept():
    """The witness's only own letters are 9 that also occur elsewhere in a
    large cited text, 40 letters after the quotation: not masked."""
    f = rnd(5000, seed=45)
    q = f[0:20] + TAV * 40 + f[3000:3009] + TAV * 10
    m = pq.quoted_mask(q, f)
    assert m[:20].all() and not m[20:].any()
    assert own(q, f[0:20] + rnd(40, seed=46) + f[3000:3009], f)


def test_an_own_phrase_near_a_real_seed_found_elsewhere_in_the_cited_text_is_kept():
    """The adverse case of an earlier form of the rule, seen on real data ("מיכן אמרו" in
    Sanhedrin, beside a quotation of the Mishnah): a witness whose only
    distinctive letters are 8 that the cited text has elsewhere, within 30
    letters of a real quotation in the query, keeps them."""
    f = rnd(5000, seed=48)
    q = f[0:20] + TAV * 5 + f[3000:3008] + TAV * 5
    rec = f[0:20] + rnd(5, seed=49) + f[3000:3008]
    m = pq.quoted_mask(q, f)
    assert m[:20].all() and not m[20:].any()
    assert own(q, rec, f)


def test_the_adverse_case_own_words_the_cited_text_has_beside_the_quotation_are_filtered():
    """What remains of the tradeoff: the witness's only distinctive letters
    are 8 that the cited text itself has within 30 letters of the quoted
    stretch -- indistinguishable from a quotation cut short -- and it is
    filtered."""
    f = rnd(5000, seed=51)
    q = f[0:20] + TAV * 5 + f[30:38] + TAV * 5
    rec = f[0:20] + rnd(5, seed=52) + f[30:38]
    m = pq.quoted_mask(q, f)
    assert m[25:33].all()
    assert not own(q, rec, f)
