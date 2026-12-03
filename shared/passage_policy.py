# -*- coding: utf-8 -*-
"""Query policy for the passage matcher: one frozen object, one stable id.

Contract: docs/specs/passage-matching-algorithm.md sections 7.2, 8 and 10.2.

Why this exists as its own module. Every knob here changes retrieval behaviour
without changing the artifact, so recall/precision can be measured PER POLICY
against one index. That is only honest if results carry the exact policy that
produced them -- a number without its settings is unfalsifiable -- and if a
sweep cannot quietly fit itself on the deciding data. Hence:

  * PassagePolicy is FROZEN. A variation is a new object with a new id.
  * policy_id is a content hash of every field. Two policies with the same id
    ARE the same policy; a changed default changes the id.
  * Named presets are the only things a UI should offer. `standard-40` is the
    single default-comparable policy; everything else is exploratory until it
    has its own held-out measurement.

MIN_SPAN and the boundary regime are query policy, not artifact inputs (spec
section 8): changing them must never trigger an index rebuild, and this module
deliberately imports nothing from the builder.
"""
from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, replace

POLICY_SCHEMA_VERSION = 1

# The two acceptance-boundary regimes (spec section 7.1). The regime is
# USER-DECLARED, never detected: only the researcher knows whether the pasted
# text is a clean edition or a noisy transcription.
REGIME_ONE_SIDED = 'one_sided'      # clean query vs noisy corpus
REGIME_TWO_SIDED = 'two_sided'      # noisy query vs noisy corpus
_REGIMES = (REGIME_ONE_SIDED, REGIME_TWO_SIDED)

# Budget allocation policies (spec section 10.2). 'band' is the specified
# default shape; 'rarest_first' and 'no_cap' exist so the three can be
# compared under identical budgets, as the spec requires -- not because they
# are recommended.
BUDGET_BAND = 'band'
BUDGET_RAREST_FIRST = 'rarest_first'
BUDGET_NO_CAP = 'no_cap'
_BUDGET_POLICIES = (BUDGET_BAND, BUDGET_RAREST_FIRST, BUDGET_NO_CAP)


def _boundary_one_sided(aligned_len: int) -> float:
    # Implementation constants from the asymmetric matcher. NOT a calibrated
    # fit -- the spec records this asymmetry explicitly (section 7.1).
    return 0.28 if aligned_len < 100 else 0.35


def _boundary_two_sided(aligned_len: int) -> float:
    # q95 fit of true-pair densities per length band (liturgy_q95 profile).
    if aligned_len < 100:
        return 0.30
    if aligned_len < 200:
        return 0.386
    return 0.418


# The ordinary (min_span, verify_margin) pair: every width preset's own, and
# the rule a candidate past `PassagePolicy.short_rule_cap` is judged by.
ORDINARY_PAIR = (40, 30)


@dataclass(frozen=True)
class PassagePolicy:
    """Everything about a query that can change its results.

    Fields deliberately exclude anything baked into the artifact (stride,
    DF cap, normalizer version): those live in the index manifest, and a
    measurement is identified by (index manifest, policy_id) together.
    """
    name: str
    min_span: int = 40                 # normalized letters (spec section 8)
    regime: str = REGIME_ONE_SIDED
    density_scale: float = 1.0         # multiplies the boundary; 1.0 = spec
    budget_policy: str = BUDGET_BAND
    # Defaults MEASURED on the full 702,466-record index (2026-08-20), warm,
    # with strength-ordered verification. Sweeping verify_cap 50K->1K and
    # posting_budget 2M->500K changed self-retrieval NOT AT ALL -- verbatim
    # (7/10, 8/10, 9/10 per length band) and 20%-corrupted two-sided
    # (7/10, 5/10, 10/10) identical in every row -- while p50 fell from
    # 1.0-4.8 s to 0.09-0.7 s. True matches carry tens of distinct anchors,
    # so strength ordering keeps them inside even a small cap; the old
    # generous caps bought nothing but Levenshtein calls on junk. 3K keeps
    # 3x headroom over the smallest cap tested.
    posting_budget: int = 500_000      # postings admitted per query
    candidate_cap: int = 200_000       # diagonal clusters kept at most
    verify_cap: int = 3_000            # Levenshtein calls at most
    min_anchors: int = 2               # distinct gram codes per cluster
    # Verification half-window, letters (spec section 7). 30 comes from the
    # research scripts, where every span was long: at MIN_SPAN 40 it is a 75%
    # overhead and harmless. Below that it DECIDES the result. Measured
    # 2026-08-24: a true 9-letter shared name (a transliterated proper noun,
    # which is identical Hebrew letters in an Aramaic original and a
    # Judeo-Arabic translation) is scored over ~70 letters of unrelated
    # flanking text and rejected at ~0.85 density. Lowering min_span alone
    # therefore changes NOTHING -- rejected_short falls to zero and
    # rejected_density absorbs every one. The pair (min_span, verify_margin)
    # has to move together, which is why this is policy and not a constant.
    verify_margin: int = 30
    # Least matched letters a RECORD must reach to be returned (its score,
    # `PassageHit.matched_letters`), capped at half the query's letters so a
    # short query is never emptied by a floor longer than any match it can
    # make (see `record_floor`). 0 = no floor, every historical policy. Unlike
    # min_span, which each verified WINDOW must clear and which the margin
    # makes nearly inert at 40, this is applied to the merged result, after
    # verification. The 'long' passage-length profile sets it.
    min_record_letters: int = 0
    # How many candidates, in verify order, this policy judges by its OWN
    # (min_span, verify_margin) pair; every later one is judged by
    # ORDINARY_PAIR. 0 = its own pair throughout (every policy before
    # 2026-12-02). Set by `compose` at normal depth for a shorter pair, so a
    # short passage is looked for among the best-evidenced candidates and an
    # ordinary one among all of them (see SHORT_RULE_CAPS).
    short_rule_cap: int = 0
    # When True, a candidate this policy's own pair rejects is judged again
    # by ORDINARY_PAIR and kept if that accepts it (`fallback_pair`). The two
    # pairs judge one candidate over different windows, and acceptance is not
    # monotone in the window: measured 2026-12-03, a shorter pair's narrower
    # window put ~50-letter matches under the 100-letter step of the density
    # boundary, so "Also short" missed 0-37 manuscripts per text that Normal
    # returned. Set by `compose` for every pair other than ORDINARY_PAIR, so
    # a shorter length always contains the ordinary one.
    ordinary_fallback: bool = False
    schema_version: int = POLICY_SCHEMA_VERSION

    def __post_init__(self):
        if self.regime not in _REGIMES:
            raise ValueError(f'unknown regime {self.regime!r}')
        if self.budget_policy not in _BUDGET_POLICIES:
            raise ValueError(f'unknown budget policy {self.budget_policy!r}')
        if self.min_span < 5:
            raise ValueError('min_span below gram width K=5 can never match')
        if self.min_anchors < 1:
            raise ValueError('min_anchors must be >= 1')
        if not (0.1 <= self.density_scale <= 2.0):
            raise ValueError('density_scale outside [0.1, 2.0]')
        if self.verify_margin < 0:
            raise ValueError('verify_margin must be >= 0')
        if self.min_record_letters < 0:
            raise ValueError('min_record_letters must be >= 0')
        if self.short_rule_cap < 0:
            raise ValueError('short_rule_cap must be >= 0')
        for f_name in ('posting_budget', 'candidate_cap', 'verify_cap'):
            if getattr(self, f_name) <= 0:
                raise ValueError(f'{f_name} must be positive')

    # -- identity ----------------------------------------------------------

    @property
    def policy_id(self) -> str:
        """Content hash over every field. Stable across processes and runs.

        Identity extension rule: a field added AFTER measurements were
        recorded (shared/retrieval_eval.py's ledger keys on policy_id) enters
        the hash only once it is moved off the value that reproduces the
        historical behaviour. That way a preset measured before the field
        existed keeps the id its results were filed under, and any policy
        that actually behaves differently necessarily gets a new id.
        """
        d = asdict(self)
        # verify_margin: at its historical
        # value (30)
        # the query behaves exactly as before, so it enters the
        # hash only when moved off that value.
        if self.verify_margin == 30:
            del d['verify_margin']
        # min_record_letters, same rule: at 0 the
        # query behaves exactly as before.
        if self.min_record_letters == 0:
            del d['min_record_letters']
        # short_rule_cap, same rule: at 0 the query behaves exactly as before.
        if self.short_rule_cap == 0:
            del d['short_rule_cap']
        # ordinary_fallback, same rule: off, the query behaves exactly as before.
        if not self.ordinary_fallback:
            del d['ordinary_fallback']
        blob = json.dumps(d, sort_keys=True, ensure_ascii=True,
                          separators=(',', ':'))
        return 'pp1-' + hashlib.sha256(blob.encode('ascii')).hexdigest()[:16]

    def as_dict(self) -> dict:
        d = asdict(self)
        d['policy_id'] = self.policy_id
        return d

    # -- the acceptance rule -----------------------------------------------

    def max_density(self, aligned_len: int) -> float:
        base = (_boundary_one_sided(aligned_len)
                if self.regime == REGIME_ONE_SIDED
                else _boundary_two_sided(aligned_len))
        return base * self.density_scale

    def pair_for(self, n_verified: int) -> tuple:
        """The (min_span, verify_margin) the n-th verified candidate (from 1)
        is judged by."""
        if self.short_rule_cap and n_verified > self.short_rule_cap:
            return ORDINARY_PAIR
        return self.min_span, self.verify_margin

    def fallback_pair(self):
        """The pair a candidate its own pair rejects is judged by again
        (ORDINARY_PAIR), or None. None also when the second judgement could
        not differ: at the ordinary margin the window, and so the density, is
        the same, and a span floor no higher than 40 already admits whatever
        40 would."""
        if not self.ordinary_fallback:
            return None
        if (self.verify_margin == ORDINARY_PAIR[1]
                and self.min_span <= ORDINARY_PAIR[0]):
            return None
        return ORDINARY_PAIR

    def least_span(self) -> int:
        """The shortest window any pair this policy judges by can accept: a
        query shorter than this cannot match at all. min_span, or 40 when
        the ordinary pair (past short_rule_cap, or as the fallback) has the
        lower floor."""
        if self.short_rule_cap or self.fallback_pair() is not None:
            return min(self.min_span, ORDINARY_PAIR[0])
        return self.min_span

    def accepts(self, shorter_span_len: int, aligned_len: int,
                density: float) -> bool:
        if shorter_span_len < self.min_span:
            return False
        return density <= self.max_density(aligned_len)

    def record_floor(self, query_letters: int) -> float:
        """The least score a record needs for this query: min_record_letters,
        or half the query's letters when that is less. 0 means no floor."""
        if self.min_record_letters <= 0:
            return 0
        return min(self.min_record_letters, query_letters / 2)


# ---------------------------------------------------------------------------
# Named presets. A UI offers THESE, never a raw slider: a free-floating floor
# makes every setting a separate estimand, and the pre-registered comparison
# only licenses the policies it actually measured.
# ---------------------------------------------------------------------------

STANDARD_40 = PassagePolicy(name='standard-40')
STANDARD_40_NOISY = PassagePolicy(name='standard-40-noisy',
                                  regime=REGIME_TWO_SIDED)
# Exploratory: the flat-25 comparator the span-floor question calls for.
# NOT default-comparable until it has its own held-out measurement.
FLAT_25 = PassagePolicy(name='flat-25', min_span=25)
FLAT_25_NOISY = PassagePolicy(name='flat-25-noisy', min_span=25,
                              regime=REGIME_TWO_SIDED)

# wide-40: the recall-leaning operating point from the 2026-08-21 tradeoff
# sweep (full tune sample, n=300 per instrument): density_scale 1.3 buys
# +9.0/+9.3 recall@50 points over standard-40 on the FGP/witness instruments
# with strict precision on the graded labeled pairs unchanged; median result
# size 4 (p90 139) against standard's 2 (p90 47); latency flat. 1.45 climbs
# further on FGP but doubles the burden again and shows the first precision
# dent -- past the knee. What the wide point's NEW returns are (discovery or
# noise) is measured by the delta grading deck, not assumed.
WIDE_40 = PassagePolicy(name='wide-40', density_scale=1.3)

# wider-40: density_scale 1.6, an operating point that accepts
# a longer list (a researcher is glad to receive 50 or even three hundred
# fragments if one of them fits in the end). 1.3 had been
# chosen at a knee defined by BURDEN doubling -- a cost this choice removes.
# Re-measured on 300 FGP tune queries: recall@200 0.820 -> 0.893, median
# manuscripts 3 -> 8, latency still sub-second. Not pushed further because
# recall@50 PEAKS at 1.8 and falls at 2.0 -- past that the target is buried by
# its own noise, so an unbounded display does not make ordering free.
# Its added results are NOT yet graded; that is what deck_delta_wider_v1 asks.
WIDER_40 = PassagePolicy(name='wider-40', density_scale=1.6)

# widest-40: density_scale 1.8, the web GUI's operating point. Chosen on two live
# GUI case studies scored against manual row-by-row grading, both at PRODUCTION
# caps (verify_cap 3,000):
#
#   Yom Shabbaton (28 verified manuscripts, union of two incumbent
#   modes):  1.0 -> 13/28,  1.3 -> 18/28,  1.6 -> 24/28,  1.8 -> 26/28
#   (one behind chunk-4's 27/28, at ~74% worst-case precision vs its 49%,
#   in 0.6s vs minutes), plus 9 same-series candidates the incumbent never
#   surfaced.  2.0 -> 265 manuscripts returned, STILL 26/28: the cliff.
#   Dror Yikra: 2 -> 5 records, including the one noisy witness (density
#   0.405) that only the incumbent had found.
#
# 1.8 is also where the corpus-wide tune sweep put the recall@50 PEAK
# (0.857, falling to 0.853 at 2.0) -- the last point before the target is
# buried by its own noise. Not the library default: DEFAULT_POLICY stays
# standard-40 so eval tooling keeps choosing explicitly; the web surface
# opts in at web/passage_assets.py::get_passage_searcher. A user-facing
# control for this knob is planned.
WIDEST_40 = PassagePolicy(name='widest-40', density_scale=1.8)

# max-40: density_scale 2.0, the validation ceiling -- offered in the GUI as
# "Maximal" on request (the Birkat Hamazon session),
# with the measured caveats attached rather than hidden: 2.0 is PAST the
# recall@50 peak (ordering starts burying the target in its own noise:
# 0.857 -> 0.853 on the corpus sweep, 265 manuscripts returned for 26
# useful on the Yom Shabbaton case), and on the very query that prompted
# the request it changes nothing VISIBLE -- BH at 1.8 already found 497
# manuscripts of which the 200-group display cap showed 198; 2.0 finds 586
# and still shows 200. The real unlock for many-witness texts is paging
# (planned). This step exists for narrow-ish queries where the tail
# fits, and becomes fully useful the day paging lands.
MAX_40 = PassagePolicy(name='max-40', density_scale=2.0)

# ---------------------------------------------------------------------------
# The SECOND axis: how short a shared passage may be and still count.
#
# min_span and verify_margin are ONE decision, not two (section 8.1): the span
# floor is checked against the margin-extended window, so at margin 30 a floor
# of 40 is cleared automatically and moving it alone does nothing. They are
# therefore offered as a joint profile, never as independent controls.
#
# 'short' was measured 2026-08-24 on the Antiochus query against the
# 83-positive adjudicated deck, composed onto widest-40:
#
#   widest-40 (span 40, margin 30):  56 manuscripts, 100% precision, 67% recall
#   + short   (span 28, margin 12): 104 manuscripts,  61% precision, 72% recall
#
# It adds five graded positives (a piyyut versifying the scroll, a colophon
# rubric, a Hanukkah piyyut quoting it, a Hebrew version in a siddur, a
# damaged Aramaic copy) AND one witness no method had returned before,
# including word-chunk matching: MS heb. e.45/36, catalogued מגילת אנטיוכוס.
#
# What it does NOT do is reach cross-language witnesses: 1 of the 20
# Judeo-Arabic/rhymed targets. Those share too little contiguous Hebrew-letter
# material with an Aramaic query for any span threshold, which two failed
# experiments (docs/specs section 10.4) established independently.
#
# Score gives no cutoff inside the added rows: the five positives scored
# 35/35/39/58/255 against noise spanning 31-55. The added tail needs eyes.
#
# 'long' goes the other way: the normal pair, plus a floor on
# each RECORD's matched letters, min(120, half the query) -- for wide searches
# whose list has grown past reading (a user's request: "only long passages",
# for "Very wide" and "Maximal"). It cannot be a raised min_span: min_span is
# checked per verified window, margin included, so a span floor of 120 would
# reject the windows of a long match that verification happened to split.
# Measured on the production index (702,466 records):
#
#   398 FGP queries (the graded decks' queries; each query's own
#   manuscript is a known true match, 152 rows carry a grade):
#     widest-40      rows -45%, own manuscript lost 1/369, graded-good 7/151
#     max-40         rows -49%, own manuscript lost 1/375, graded-good 8/152
#     max-40+deep    rows -45%, own manuscript lost 1/375, graded-good 6/153
#   A flat 150 lost 9% of own manuscripts and ~30% of graded-good rows; a flat
#   120 lost them on queries under 300 letters -- hence the half-query cap.
#   The removed rows are ungraded: "almost no known match lost", not "all
#   noise removed".
#
#   Antiochus (83 positives, the only graded tail):
#     max-40         67 mss / 58 positives  ->  56 / 52
#     max-40+deep   115 mss / 60 positives  ->  73 / 53
#   Maximal's added noise is mostly HIGH-DENSITY (26 of 27 noise rows at
#   >= 0.6 edit density, against 5 of 52 witnesses), not short: widest-40+deep
#   with no floor (58 mss, 55 positives) beats max-40+deep+long there.
LENGTH_PROFILES = {
    'normal': ORDINARY_PAIR,   # the historical pair; every width preset's default
    'short': (28, 12),    # measured 2026-08-24, see above
    'long': (40, 30),     # the normal pair; its floor is in LENGTH_RECORD_FLOORS
}
# Per-record matched-letter floor of a length profile (PassagePolicy.
# min_record_letters); a profile not listed here has none.
LENGTH_RECORD_FLOORS = {
    'long': 120,          # measured 2026-11-11, see above
}
DEFAULT_LENGTH = 'normal'

# A STAGED length is one choice that runs two searches: its reference length
# first, then the shorter pair below, with what only the second search found
# shown apart (shared/passage_stages.py merges the two). It is deliberately
# NOT in LENGTH_PROFILES, so compose() refuses it: run as one search it would
# hand the researcher a flat list 1.6 to 6 times longer than 'short' (in the
# runs below), with nothing to say which manuscripts the shorter pair added.
# compose_stages() is the way in.
#
# 'very_short' was measured 2026-12-02 through PassageSearcher (widest-40,
# uncapped) on the production index, on a Talmud passage (5,744 letters) and
# a piyyut (1,266 letters):
#
#   normal depth: 'short' found 244 / 112 manuscripts; 20/8 added 137 / 128
#   deep:         'short' found 478 / 109 manuscripts; 20/8 added 991 / 564
#
# Its one measured gain is a commentary adapting the Talmud passage, 66th of
# the 137 additions at normal depth and 14th of 991 at deep; it added none of
# the catalogued witnesses of either text, and found a further unfiltered page
# in 12-114 of the manuscripts 'short' had found. For a query (or witness) of
# at least the reference's min_span letters, both stages verify the SAME
# candidates in the same order -- candidate generation and the verify order
# do not read min_span or verify_margin (shared/passage_search.py) -- so
# "found only by the second search" is exact among the candidates checked. A
# shorter one the reference search refuses outright (`below_min_span_query`
# in its report), so everything the second search finds for it is an
# addition.
STAGED_LENGTHS = {
    # length: (reference length, (min_span, verify_margin) of the second search)
    'very_short': ('short', (20, 8)),
}

# ---------------------------------------------------------------------------
# The THIRD axis: how much of the corpus the query is allowed to LOOK AT.
#
# posting_budget, verify_cap and candidate_cap are one decision the way
# (min_span, verify_margin) are: the defaults were tuned on short queries,
# where 500K postings is generous -- but a 6,000-letter composition carries
# ~10.6M postings, so the default budget admits under 5% of them and true
# candidates never even form clusters. The same query put 26,280 candidates
# against verify_cap 3,000, so weak-but-real witnesses were crowded out
# below the cap (the envelope said `verify_truncated`; no surface showed
# it). Starvation, not the density boundary, is the dominant recall loss on
# long queries.
#
# Measured 2026-08-24 on the Antiochus query (5,979 letters) against the
# 83-positive adjudicated deck, composed onto max-40+short:
#
#   normal  (500K /   3K / 200K):   189 mss, recall 76%, 0.6s
#   deep    (2M   /  50K / 500K):   508 mss, recall 81%, ~8s
#   deepest (5M   /  50K / 500K): 1,683 mss, recall 84%, ~19s
#
# deep recovered a running Aramaic copy (T-S AS 67.25) and three catalogued
# Megillat Antiochus witnesses; deepest additionally reached very damaged
# and cross-version copies (a rhymed Hebrew reworking, an Arabic tafsir).
# The caps are non-monotonic in each other -- recovered sets at different
# (budget, verify_cap) points are NOT nested -- which is exactly why these
# are offered as a few named, hashed points and never as sliders.
#
# Latency scales with the budget (the work IS the postings), so depth is a
# per-query researcher decision, not a new default.
#
# 'normal' verified 3,000 candidates (every width preset's own verify_cap)
# until 2026-12-02, when it was measured on the production index against
# 50,000 (engine only, widest-40; ten texts: the Antiochus deck's query,
# the six held-out queries of the 2026-12-02 pilot, three Birkat Hamazon
# sections). Normal depth produced 22K-55K candidates on all ten, so 50,000
# checks every candidate on nearly all of them, for +0.3-0.6 s:
#
#   ordinary pair: Antiochus 55 -> 56 of 83 positives (+1 witness, +1 noise);
#     the six pilot texts +0-8 manuscripts each, no catalogue target lost or
#     gained; the additions read are quotations of the passage's own sources
#     and a probable damaged copy of the Guide chapter itself.
#   short pair: Antiochus +76 manuscripts for 1 positive (precision 57% ->
#     34%); the pilot texts +61-435 each, almost all one shared formula,
#     verse or number.
#
# So at normal depth a shorter pair keeps judging only the strongest 3,000
# (SHORT_RULE_CAPS) and the rest are judged by the ordinary pair: a short
# length gains the ordinary additions too, and its own short matches are what
# they were (measured after the change: Antiochus "Also short" 104 -> 105
# manuscripts, positives unchanged). The bare presets keep verify_cap 3,000 and their
# measured ids; the composed normal-depth policy keeps the preset's name (the
# default depth is never named) under a policy_id of its own.
#
# Every composed policy with a shorter pair, at every depth, also has
# ordinary_fallback: a candidate its own pair rejects is judged again by the
# ordinary pair, so "Also short" returns everything Normal does. Measured
# 2026-12-03 on the same ten texts: without it "Also short" missed 0-37 of
# Normal's manuscripts per text (109 in all; 109 of the 112 accepted windows
# behind them fell under the density boundary's step at 100 aligned letters,
# which the ordinary margin lifts them past). With it the additions are
# exactly those manuscripts, nothing is lost, Antiochus gains one positive
# (59 -> 60 of 83, noise unchanged), at no cost above run-to-run noise.
DEPTH_PROFILES = {
    # (posting_budget, verify_cap, candidate_cap)
    'normal': (500_000, 50_000, 200_000),   # verify_cap 3,000 until 2026-12-02
    'deep': (2_000_000, 50_000, 500_000),    # measured 2026-08-24
    'deepest': (5_000_000, 50_000, 500_000),  # measured 2026-08-24
}
DEFAULT_DEPTH = 'normal'
# Per depth: how many candidates a pair other than ORDINARY_PAIR judges by its
# own rule (PassagePolicy.short_rule_cap). A depth not listed: all of them, as
# deep and deepest always did (measured 2026-12-02: verifying deep's whole
# candidate set adds almost nothing for up to 5 s).
SHORT_RULE_CAPS = {
    'normal': 3_000,
}
# The Search depth tooltip, one sentence per entry; both apps translate each
# and join them. The second states SHORT_RULE_CAPS['normal'] to the user
# (tests/test_passage_search.py checks the figure).
DEPTH_TOOLTIP = (
    'How much of the corpus the search may examine. Deeper searches take '
    'seconds longer and return more manuscripts \u2014 including badly '
    'damaged and reworked copies a fast pass misses. Long texts benefit the '
    'most.',
    'At normal depth, "Also short" looks for short passages among the 3,000 '
    'best-evidenced candidates, and for passages of ordinary length among all '
    'of them. Deeper searches look for short passages among every candidate '
    'they check.',
)


def compose(width: str, length: str = DEFAULT_LENGTH,
            depth: str = DEFAULT_DEPTH) -> PassagePolicy:
    """A width preset plus a passage-length profile plus a search depth,
    as one named policy.

    The surface offers three small selects rather than raw sliders: the
    space is a handful of nameable, hashed points, and the parameters inside
    `length` and `depth` are each coupled in a way a slider would
    misrepresent (a user lowering a span floor alone would see NO change and
    conclude the control was broken; a user raising the posting budget
    without the verify cap would verify the same 3,000 candidates and see
    almost none of what the budget admitted). Composed policies carry a
    derived name and, because policy_id is a content hash, their own id --
    so a result is always traceable to exactly the settings that produced
    it, measured or not.
    """
    policy = get_preset(width)
    if length != DEFAULT_LENGTH:
        try:
            min_span, verify_margin = LENGTH_PROFILES[length]
        except KeyError:
            raise ValueError(f'unknown passage-length profile {length!r}; '
                             f'known: {sorted(LENGTH_PROFILES)}')
        policy = replace(policy, name=f'{policy.name}+{length}',
                         min_span=min_span, verify_margin=verify_margin,
                         min_record_letters=LENGTH_RECORD_FLOORS.get(length, 0))
    return _with_depth(policy, depth)


def _with_depth(policy: PassagePolicy, depth: str) -> PassagePolicy:
    try:
        posting_budget, verify_cap, candidate_cap = DEPTH_PROFILES[depth]
    except KeyError:
        raise ValueError(f'unknown search-depth profile {depth!r}; '
                         f'known: {sorted(DEPTH_PROFILES)}')
    shorter = (policy.min_span, policy.verify_margin) != ORDINARY_PAIR
    short_rule_cap = SHORT_RULE_CAPS.get(depth, 0) if shorter else 0
    name = policy.name if depth == DEFAULT_DEPTH else f'{policy.name}+{depth}'
    return replace(policy, name=name,
                   posting_budget=posting_budget,
                   verify_cap=verify_cap, candidate_cap=candidate_cap,
                   short_rule_cap=short_rule_cap, ordinary_fallback=shorter)


def compose_stages(width: str, length: str = DEFAULT_LENGTH,
                   depth: str = DEFAULT_DEPTH) -> tuple:
    """The policies a search at `length` runs, in order: one for an ordinary
    length (exactly `compose`'s), two for a staged one, its reference first.

    The second differs from the first only in name, min_span and
    verify_margin (and has no record floor), which is what makes its
    candidates the reference's own (see STAGED_LENGTHS).
    """
    staged = STAGED_LENGTHS.get(length)
    if staged is None:
        return (compose(width, length, depth),)
    reference, (min_span, verify_margin) = staged
    policy = get_preset(width)
    extra = replace(policy, name=f'{policy.name}+{length}', min_span=min_span,
                    verify_margin=verify_margin, min_record_letters=0)
    return (compose(width, reference, depth), _with_depth(extra, depth))


# The one measured point on the short axis, registered so evaluation tooling
# can name it directly.
SHORT_28 = PassagePolicy(name='short-28', min_span=28, verify_margin=12,
                         density_scale=1.8)

PRESETS = {p.name: p for p in
           (STANDARD_40, STANDARD_40_NOISY, FLAT_25, FLAT_25_NOISY,
            WIDE_40, WIDER_40, WIDEST_40, MAX_40, SHORT_28)}
DEFAULT_POLICY = STANDARD_40


def get_preset(name: str) -> PassagePolicy:
    try:
        return PRESETS[name]
    except KeyError:
        raise ValueError(
            f'unknown policy preset {name!r}; known: {sorted(PRESETS)}')
