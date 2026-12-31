# -*- coding: utf-8 -*-
"""Arrangement C: stream a query through the corpus-resident passage index.

Contract: docs/specs/passage-matching-algorithm.md sections 5, 6, 7, 10.2.

Pipeline, per query:

  norm_stream(query)                       letters + offsets for display
  gram codes, DEDUPLICATED                 first query position kept per code
  posting budget (policy.budget_policy)    deterministic, reported
  searchsorted into the CSR index          admitted postings only
  diagonal two-hit, DISTINCT gram codes    spec section 6.1: keep positions
                                           AND count distinct codes per
                                           cluster -- neither research
                                           shortcut
  extend +-MARGIN, Levenshtein             against policy's boundary
  merge accepted spans per record          30-letter gap, like track1_match
  -> PassageHit rows + a QueryReport that names every budget that fired

Determinism. Every stage sorts on a total order and every cap cuts on that
order, so the same (index, policy, query) triple always returns the same
result. The budget order is (band, df, gram_code, first_query_position) as the
spec fixes it; candidates order by (record, bucket); verification order is the
candidate order. No randomness, no dict iteration on the hot path.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, replace

import numpy as np
from rapidfuzz.distance import Levenshtein

from shared import text_corrections
from shared.passage_index import PassageIndex
from shared.misbound_volumes import misbound_header
from shared.passage_normalize import K, gram_codes, norm_stream
from shared.passage_policy import (
    BUDGET_NO_CAP, BUDGET_RAREST_FIRST, DEFAULT_POLICY,
    PassagePolicy,
)

BAND = 20          # diagonal bucket width, letters (spec section 6)
MARGIN = 30        # DEFAULT verification extension (spec section 7). The
                   # live value is policy.verify_margin -- below MIN_SPAN 40
                   # this parameter decides the result, see the policy field.
MERGE_GAP = 30     # per-record span merge gap (track1_match convention)


@dataclass
class PassageHit:
    record: int                  # index into the artifact's records table
    record_id: str               # '{sys}_{IE}_{P}_{FL}'
    matched_letters: int         # sum of merged span lengths (query side)
    best_density: float
    n_spans: int
    spans: list                  # [(q0, q1, r0, r1, density), ...] merged
    score: float                 # = matched_letters (comparable to chunk path)
    # Page-side (r0, r1) of every ACCEPTED window's MATCHED CORE, UNMERGED --
    # i.e. before the per-record merge below collapses nearby windows (within
    # MERGE_GAP) into the coarser `spans` above, and WITHOUT the verify-margin
    # extension `spans`' own (r0, r1) carries (up to policy.verify_margin
    # letters past the matched anchors, each side -- see the "MIRRORED
    # extension" comment below). Composition conditions' "own text" rule
    # (shared/compound_query.py::own_text_runs) counts page LETTERS ACTUALLY
    # MATCHED, so a margin-extended window -- which pads both sides with
    # letters nothing in the query necessarily corresponds to -- would inflate
    # every count it feeds and make OWN_TEXT_MIN mean something looser than
    # 40 matched letters. Nothing else reads this field, and it changes no
    # existing behaviour.
    windows: tuple = ()
    # Every accepted window's MATCHED CORE on BOTH sides, unmerged:
    # (q0, q1, r0, r1) = (min_q, max_q+K, min_r, max_r+K) of the candidate's
    # anchors, clipped to each stream -- before the margin extension and the
    # merge that `spans` carries. The Quoted texts rule
    # (shared/passage_quoted.py::has_own_text) looks for the record's own
    # match inside these: a merged span can take in record letters between
    # two windows that nothing in the query corresponds to.
    cores: tuple = ()
    # With an ordinary fallback (PassagePolicy.ordinary_fallback): (span count
    # of the same policy WITHOUT its fallback -- its own pair up to
    # short_rule_cap and the ordinary pair after, as `pair_for` gives, i.e.
    # the shorter length as it was before the fallback -- and span count
    # under the ordinary pair alone, i.e. the ordinary length), each merged
    # as `spans` is; () otherwise. Read by `separate_passages`.
    rule_spans: tuple = ()

    @property
    def separate_passages(self) -> int:
        """How many separate passages the record has, for the "min. chunk
        matches" filter and the row's chunk_count: n_spans, or more when the
        same policy without its fallback, or the ordinary pair alone, kept
        more apart. Merging both rules' windows can join passages either keeps
        apart, and the shorter length must still return every record either
        of those searches returns under the filter."""
        return max((self.n_spans, *self.rule_spans))

@dataclass
class QueryReport:
    """Everything that happened to the query. Ships in the result envelope --
    a truncated search that does not say so is a correctness defect."""
    policy_id: str = ''
    policy_name: str = ''
    query_letters: int = 0
    query_grams_distinct: int = 0
    grams_admitted: int = 0
    grams_excluded: int = 0
    postings_admitted: int = 0
    postings_excluded: int = 0
    candidates: int = 0
    candidates_truncated: bool = False
    candidates_restricted: int = 0
    verified: int = 0
    verify_truncated: bool = False
    # True when some candidate was judged by ORDINARY_PAIR rather than the
    # policy's own shorter pair (PassagePolicy.short_rule_cap): short passages
    # were looked for among the first short_rule_cap candidates only.
    short_rule_capped: bool = False
    accepted_spans: int = 0
    # Candidates the policy's own pair rejected and ORDINARY_PAIR then
    # accepted (PassagePolicy.ordinary_fallback). rejected_short and
    # rejected_density count only candidates both rejected, by the own
    # pair's reason.
    accepted_by_ordinary_pair: int = 0
    rejected_short: int = 0
    rejected_density: int = 0
    # Records verified and merged, then dropped for scoring under the
    # policy's record floor (PassagePolicy.record_floor; the 'long' profile).
    rejected_below_floor: int = 0
    below_min_span_query: bool = False
    # True when the search ran over a record mask (`search_passage(...,
    # record_mask=)`): every query gram present in the index was admitted, no
    # posting budget applied, and `postings_admitted` counts the postings that
    # fell inside the mask.
    exhaustive_mask: bool = False
    seconds: float = 0.0

    def as_dict(self) -> dict:
        from dataclasses import asdict
        return asdict(self)


def _admit_grams(idx: PassageIndex, codes: np.ndarray, first_pos: np.ndarray,
                 policy: PassagePolicy, report: QueryReport) -> np.ndarray:
    """Select which query grams to expand, under the posting budget.

    Returns indices into `codes` in a deterministic order. Budget unit is
    POSTINGS (spec 10.2): a gram is admitted only if its whole posting list
    fits the remaining budget -- partial lists would make results depend on
    posting order within a code in a way no one can reason about.

    BUDGET_BAND is real reservation, not just ordering: the budget is split
    equally across the artifact's frozen log-DF bands, each band spends its
    share on its own grams in (df, code, first_pos) order, and whatever a band
    cannot use is pooled and re-spent across the leftovers in the same global
    order (deterministic borrowing). Without reservation, band-then-df
    ordering degenerates into rarest-first, which the spec rejects: the rarest
    grams of a noisy query are disproportionately the corrupted ones.
    """
    dfs = idx.dfs(codes).astype(np.int64)
    held = dfs > 0
    report.grams_excluded += int((~held).sum())
    codes, first_pos, dfs = codes[held], first_pos[held], dfs[held]
    if not len(codes):
        return np.empty(0, dtype=np.int64)
    base = np.arange(len(codes), dtype=np.int64)

    if policy.budget_policy == BUDGET_NO_CAP:
        report.grams_admitted = len(codes)
        report.postings_admitted = int(dfs.sum())
        order = np.lexsort((first_pos, codes, dfs))
        # Map back through `held`, exactly as the capped branches do below.
        # Returning `base[order]` here was a real defect (PR #324 review):
        # `base` is built AFTER `codes = codes[held]`, so its indices address
        # the FILTERED array, while `_candidates` applies whatever we return
        # to the caller's ORIGINAL `codes`/`qpos`. Whenever any query gram was
        # absent from the index -- routine on noisy HTR text -- no-cap
        # expanded the wrong grams and stamped them with the wrong query
        # positions. Silently: every index was in range, so nothing raised.
        return np.flatnonzero(held)[order]

    edges = np.asarray(idx.manifest.get('query', {}).get('df_band_edges')
                       or [], dtype=np.int64)
    if policy.budget_policy == BUDGET_RAREST_FIRST or edges.size == 0:
        order = np.lexsort((first_pos, codes, dfs))
        take, spent = [], 0
        for i in order:
            if spent + dfs[i] > policy.posting_budget:
                continue
            take.append(i)
            spent += int(dfs[i])
        chosen = np.array(take, dtype=np.int64)
    else:
        band = np.searchsorted(edges, dfs, side='left')
        n_bands = int(edges.size) + 1
        share = policy.posting_budget // n_bands
        order = np.lexsort((first_pos, codes, dfs, band))
        chosen_mask = np.zeros(len(codes), dtype=bool)
        spent_band = np.zeros(n_bands, dtype=np.int64)
        # First pass: each band spends its own reserved share.
        for i in order:
            b = int(band[i])
            if spent_band[b] + dfs[i] <= share:
                chosen_mask[i] = True
                spent_band[b] += int(dfs[i])
        # Second pass: deterministic borrowing -- the pooled leftover is spent
        # across ALL not-yet-admitted grams in the same global order.
        leftover = policy.posting_budget - int(spent_band.sum())
        for i in order:
            if chosen_mask[i]:
                continue
            if dfs[i] <= leftover:
                chosen_mask[i] = True
                leftover -= int(dfs[i])
        chosen = base[order][chosen_mask[order]]

    report.grams_admitted = int(len(chosen))
    report.grams_excluded += int(len(codes) - len(chosen))
    report.postings_admitted = int(dfs[chosen].sum())
    report.postings_excluded = int(dfs.sum()) - report.postings_admitted
    # Map back through the `held` filter to the caller's index space.
    return np.flatnonzero(held)[chosen]


def _candidates(idx: PassageIndex, codes: np.ndarray, qpos: np.ndarray,
                admitted: np.ndarray, policy: PassagePolicy,
                report: QueryReport, record_allowed=None, record_mask=None):
    """Diagonal two-hit with DISTINCT gram codes (spec section 6.1).

    Returns (rec, min_q, max_q, min_r, max_r) arrays for clusters that carry
    >= policy.min_anchors distinct codes, ordered by (record, bucket) --
    which is also the deterministic truncation order for candidate_cap.

    `record_mask` (a bool array over records) drops every posting outside the
    mask as each gram's list is read, before anything is concatenated or
    clustered -- so peak memory is one posting list, and clustering sees only
    the allowed records.
    """
    parts_rec, parts_qp, parts_rp, parts_code = [], [], [], []
    for i in admitted.tolist():
        pages, positions = idx.postings_for(int(codes[i]))
        if record_mask is not None and pages.size:
            inside = record_mask[pages]
            pages, positions = pages[inside], positions[inside]
            report.postings_admitted += int(pages.size)
        if not pages.size:
            continue
        parts_rec.append(pages.astype(np.int64))
        parts_rp.append(positions.astype(np.int64))
        parts_qp.append(np.full(pages.size, int(qpos[i]), dtype=np.int64))
        parts_code.append(np.full(pages.size, int(codes[i]), dtype=np.int64))
    if not parts_rec:
        return (np.empty(0, np.int64),) * 5
    rec = np.concatenate(parts_rec)
    rp = np.concatenate(parts_rp)
    qp = np.concatenate(parts_qp)
    code = np.concatenate(parts_code)

    bucket = (qp - rp) // BAND
    order = np.lexsort((code, bucket, rec))
    rec, rp, qp, code, bucket = (a[order] for a in (rec, rp, qp, code, bucket))

    # Group hits into clusters: same record, adjacent-or-equal bucket chain
    # (gap <= 1 merges bucket +-1 exactly like the research engines).
    new = np.empty(len(rec), dtype=bool)
    new[0] = True
    np.logical_or(rec[1:] != rec[:-1],
                  (bucket[1:] - bucket[:-1]) > 1, out=new[1:])
    grp = np.cumsum(new) - 1
    starts = np.flatnonzero(new)

    # Distinct codes per cluster: a code counts once per cluster. `code` is
    # sorted within one (rec, bucket) run but not across a merged bucket
    # chain, so re-sort within each group by code before the first-occurrence
    # mask -- otherwise a code straddling two buckets counts twice.
    order2 = np.lexsort((code, grp))
    grp2, code2 = grp[order2], code[order2]
    fc = np.empty(len(rec), dtype=bool)
    fc[0] = True
    np.logical_or(grp2[1:] != grp2[:-1], code2[1:] != code2[:-1], out=fc[1:])
    distinct = np.bincount(grp2[fc], minlength=starts.size)

    keep = distinct >= policy.min_anchors

    # Record restriction BEFORE either cap is spent. The
    # searcher used to filter restrict_sys_ids on the HITS, after
    # candidate_cap and verify_cap had already been consumed globally -- so
    # a library/work/date-filtered search on a common text could lose its
    # in-set witnesses to stronger candidates from manuscripts the caller
    # had explicitly excluded: false negatives that look like absence of
    # evidence. Applied here, the caps are spent only on records the caller
    # can actually receive. The predicate sees the record-id STRING; decode
    # once per unique candidate record (tens of thousands at most), never
    # per posting.
    if record_allowed is not None and keep.any():
        g_rec_all = rec[starts]
        cand_recs = np.unique(g_rec_all[keep])
        allowed_set = {int(r) for r in cand_recs.tolist()
                       if record_allowed(idx.record_id(int(r)))}
        allowed_mask = np.fromiter((int(r) in allowed_set
                                    for r in g_rec_all.tolist()),
                                   dtype=bool, count=g_rec_all.size)
        before = int(keep.sum())
        keep &= allowed_mask
        report.candidates_restricted = before - int(keep.sum())

    report.candidates = int(keep.sum())
    kept_groups = np.flatnonzero(keep)

    min_q = np.minimum.reduceat(qp, starts)
    max_q = np.maximum.reduceat(qp, starts)
    min_r = np.minimum.reduceat(rp, starts)
    max_r = np.maximum.reduceat(rp, starts)
    g_rec = rec[starts]

    # Order candidates by EVIDENCE STRENGTH (distinct anchors, descending),
    # tie-broken by (record, bucket) for determinism. The first version
    # ordered by (record, bucket) alone, which under a firing verify cap
    # meant low record indices always won and later records were never
    # verified at all -- measured on the full corpus as self-retrieval
    # collapsing to 5/12 at 1,000-letter queries purely by catalog position.
    # Strength ordering makes the caps keep the best-evidenced candidates,
    # which is what a cap is for.
    strength_order = np.lexsort((kept_groups, -distinct[kept_groups]))
    kept_groups = kept_groups[strength_order]
    if kept_groups.size > policy.candidate_cap:
        report.candidates_truncated = True
        kept_groups = kept_groups[:policy.candidate_cap]

    return (g_rec[kept_groups], min_q[kept_groups], max_q[kept_groups],
            min_r[kept_groups], max_r[kept_groups])


def _judge(qstream: str, rstream: str, mq0: int, mq1: int, mr0: int, mr1: int,
           min_span: int, margin: int, policy: PassagePolicy):
    """One candidate under one (min_span, margin) pair: (span, too_short).

    `span` is (q0, q1, r0, r1, density) when accepted, else None, and
    `too_short` says the window failed the span floor before any alignment.
    (mq0, mq1, mr0, mr1) are the candidate's anchor bounds, gram starts.
    """
    q0 = max(0, mq0 - margin)
    q1 = min(len(qstream), mq1 + K + margin)
    # MIRRORED extension -- an arrangement-C necessity the research code
    # never needed. Its streamed side was always a full page, so +-MARGIN
    # on both sides extended into real flanking text symmetrically. Here
    # the query IS the passage: its window clamps at the query bounds,
    # and if the record window keeps the full margin anyway it comes out
    # up to 2*MARGIN letters longer. Levenshtein must pay one edit per
    # surplus letter, so density inflates by ~2*MARGIN/aligned_len --
    # 0.43 for an 80-letter query, an automatic rejection of a VERBATIM
    # match. The record therefore extends exactly as far as the query
    # actually managed to, per side.
    left = mq0 - q0
    right = q1 - (mq1 + K)
    r0 = max(0, mr0 - left)
    r1 = min(len(rstream), mr1 + K + right)
    shorter = min(q1 - q0, r1 - r0)
    # The floor of the pair being judged, not the policy's own: past
    # short_rule_cap and for the ordinary fallback it is the ordinary 40.
    if shorter < min_span:
        return None, True
    alen = max(q1 - q0, r1 - r0)
    limit = policy.max_density(alen)
    cutoff = int(limit * alen) + 1
    dist = Levenshtein.distance(qstream[q0:q1], rstream[r0:r1],
                                score_cutoff=cutoff)
    density = dist / alen
    # The density half of `PassagePolicy.accepts`; its span half is the check
    # above, with this pair's floor (`accepts` would re-apply the policy's).
    if density > limit:
        return None, False
    return (q0, q1, r0, r1, round(density, 4)), False


def _merge_spans(spans: list) -> list:
    """Accepted windows of one record merged on the query side: sorted, and
    joined when the next starts within MERGE_GAP of the last one's end."""
    out = []
    for q0, q1, r0, r1, d in sorted(spans):
        if out and q0 <= out[-1][1] + MERGE_GAP:
            prev = out[-1]
            out[-1] = (prev[0], max(prev[1], q1), min(prev[2], r0),
                       max(prev[3], r1), min(prev[4], d))
        else:
            out.append((q0, q1, r0, r1, d))
    return out


def corrected_letters(idx: PassageIndex, record: int):
    """The record's letters where its page's text is corrected (shared/text_corrections.py), else None. The
    index holds the letters as published; a hit's places are among the corrected ones."""
    corrections = text_corrections.current()
    return None if corrections is None else corrections.letters(idx.record_id(record), lambda: idx.stream(record))


def record_letters(idx: PassageIndex, record: int) -> str:
    """The record's letters as a hit's places count them."""
    letters = corrected_letters(idx, record)
    return idx.stream(record) if letters is None else letters.text


def _verify_and_merge(idx: PassageIndex, qstream: str, cand, policy:
                      PassagePolicy, report: QueryReport,
                      checkpoint=None) -> tuple[dict, dict, dict, dict]:
    """Extend, align, accept, and merge per record.

    Returns (merged, windows_by_record, rule_spans, cores_by_record):
    record -> [(q0, q1, r0,
    r1, density), ...] MERGED spans (the verify-margin-extended alignment
    window), record -> [(r0, r1), ...] the same accepted windows'
    page-side MATCHED-CORE bounds, UNMERGED -- (min_r, max_r+K) per
    candidate, clipped to the record, BEFORE the margin extension below
    widens it for alignment (see PassageHit.windows), and, when the policy
    has an ordinary fallback, record -> (span count without the fallback,
    span count under the ordinary pair alone) (PassageHit.rule_spans;
    empty otherwise), and record -> [(q0, q1, r0, r1), ...] the accepted
    windows' matched cores on both sides (PassageHit.cores). The
    verification order
    is the candidate order -- anchor strength descending,
    then (record, bucket) -- so verify_cap keeps the best-evidenced
    candidates and cuts deterministically; when it fires the envelope says
    so.

    `checkpoint(done, total)` (see search_passage) is asked before each
    candidate; False ends verification there, keeping what was verified.
    """
    g_rec, min_q, max_q, min_r, max_r = cand
    by_record: dict = {}
    core_windows: dict = {}
    core_pairs: dict = {}
    n_verified = 0
    to_verify = min(len(g_rec), policy.verify_cap)
    own_pair = (policy.min_span, policy.verify_margin)
    fallback = policy.fallback_pair()
    own_spans: dict = {}
    ordinary_spans: dict = {}
    corrected: dict = {}
    for i in range(len(g_rec)):
        if n_verified >= policy.verify_cap:
            report.verify_truncated = True
            break
        if checkpoint is not None and not checkpoint(n_verified, to_verify):
            break
        n_verified += 1
        ri = int(g_rec[i])
        if ri not in corrected:
            corrected[ri] = corrected_letters(idx, ri)
        letters = corrected[ri]
        rstream = idx.stream(ri) if letters is None else letters.stream
        mq0, mq1, mr0, mr1 = int(min_q[i]), int(max_q[i]), int(min_r[i]), int(max_r[i])
        # A shorter pair judges only the first short_rule_cap candidates; the
        # rest are judged by the ordinary pair (PassagePolicy.pair_for).
        min_span, margin = policy.pair_for(n_verified)
        if (min_span, margin) != own_pair:
            report.short_rule_capped = True
        span, too_short = _judge(qstream, rstream, mq0, mq1, mr0, mr1,
                                 min_span, margin, policy)
        if fallback is not None:
            # What the ordinary pair alone accepts, for its span count
            # (rule_spans): a candidate the own pair rejects is judged by it
            # (PassagePolicy.ordinary_fallback: its wider window can accept
            # what the own pair's rejects), and so is one the own pair
            # accepts; past short_rule_cap the pair judged IS the ordinary one.
            # own_spans is the policy without its fallback, tail included:
            # the shorter length as it was, which the filter must not lose.
            if (min_span, margin) != own_pair:
                ordinary = span
            else:
                ordinary, _short = _judge(qstream, rstream, mq0, mq1, mr0, mr1,
                                          fallback[0], fallback[1], policy)
            if span is not None:
                own_spans.setdefault(ri, []).append(span)
            if ordinary is not None:
                ordinary_spans.setdefault(ri, []).append(ordinary)
                if span is None:
                    span = ordinary
                    report.accepted_by_ordinary_pair += 1
        if span is None:
            if too_short:
                report.rejected_short += 1
            else:
                report.rejected_density += 1
            continue
        core = (mr0, min(len(rstream), mr1 + K))
        if letters is not None:
            span = (*span[:2], *map(letters.place, span[2:4]), span[4])
            core = tuple(map(letters.place, core))
        by_record.setdefault(ri, []).append(span)
        # The MATCHED CORE, not the margin-extended (r0, r1) above: exactly
        # the record-side span the candidate's own anchors cover, clipped to
        # the record. `own_text_runs` counts letters actually matched, and
        # r0/r1 pad up to `margin` letters of real-but-unmatched flanking
        # text onto each side -- counting that as "matched" would make
        # OWN_TEXT_MIN mean something looser than 40 matched letters, in
        # both directions (a page with few own letters kept, one with many
        # removed).
        core_windows.setdefault(ri, []).append(core)
        # The same core with its query side. The ordinary fallback judges the
        # same anchor bounds, so this holds whichever pair accepted it.
        core_pairs.setdefault(ri, []).append(
            (mq0, min(len(qstream), mq1 + K), *core))
    report.verified = n_verified

    windows_by_record = {ri: tuple(wins) for ri, wins in core_windows.items()}

    merged: dict = {}
    for ri, spans in by_record.items():
        out = _merge_spans(spans)
        merged[ri] = out
        report.accepted_spans += len(out)
    rule_spans = {}
    if fallback is not None:
        rule_spans = {ri: (len(_merge_spans(own_spans.get(ri, []))),
                           len(_merge_spans(ordinary_spans.get(ri, []))))
                      for ri in merged}
    cores_by_record = {ri: tuple(c) for ri, c in core_pairs.items()}
    return merged, windows_by_record, rule_spans, cores_by_record


def search_passage(idx: PassageIndex, query_text: str,
                   policy: PassagePolicy = DEFAULT_POLICY,
                   record_allowed=None,
                   checkpoint=None,
                   record_mask=None,
                   query_range=None,
                   ) -> tuple[list, QueryReport]:
    """The full arrangement-C query. Returns (hits, report).

    Hits are sorted by (-score, record) -- deterministic, and score is
    matched letters, directly comparable to the chunk path's merged-span
    character score.

    `record_mask`, when given, is a bool array of length `idx.n_records`:
    the search is EXHAUSTIVE over the masked records. Every query gram present
    in the index is admitted -- no posting budget, so no match inside the mask
    can be lost to admission, the one loss no report flag shows -- and each
    gram's postings are filtered to the mask before clustering. The candidate
    and verify caps still apply, and say so when they fire. It cannot be
    combined with `record_allowed`.

    `query_range`, when given, is the (start, end) letters of the query whose
    grams are looked up. Everything else is the whole query's: a candidate is
    extended and judged with the text really around it, and every place in a
    hit is a place in the whole query.

    `checkpoint`, when given, is called as `checkpoint(done, total)` before
    each candidate is verified -- verification is where a long query spends
    its time -- and returning False stops the search there: the hits come from
    the candidates verified so far (the strongest-evidenced ones, in candidate
    order), and `report.verified` counts them. The caller owns the decision
    and knows it stopped; nothing else in the result says so. (The website's
    time limit, through shared/passage_parallels.py.)
    """
    if record_mask is not None:
        if record_allowed is not None:
            raise ValueError('record_mask and record_allowed are exclusive')
        record_mask = np.asarray(record_mask, dtype=bool)
        if record_mask.shape != (idx.n_records,):
            raise ValueError(f'record_mask has shape {record_mask.shape}, '
                             f'the index has {idx.n_records} records')
    t0 = time.time()
    report = QueryReport(policy_id=policy.policy_id, policy_name=policy.name)
    qstream, _offsets = norm_stream(query_text)
    report.query_letters = len(qstream)
    # The least floor any pair of this policy judges by, not min_span alone:
    # an ordinary fallback or tail can have the lower one.
    if len(qstream) < policy.least_span():
        report.below_min_span_query = True
        report.seconds = round(time.time() - t0, 4)
        return [], report

    start, end = query_range or (0, len(qstream))
    all_codes = gram_codes(qstream[start:end])
    # Deduplicate, keeping the FIRST query position per code (spec 10.2).
    codes, first_idx = np.unique(all_codes, return_index=True)
    qpos = first_idx.astype(np.int64) + start
    report.query_grams_distinct = int(codes.size)

    if record_mask is not None:
        report.exhaustive_mask = True
        admitted = _admit_grams(idx, codes, qpos,
                                replace(policy, budget_policy=BUDGET_NO_CAP),
                                report)
        # _admit_grams counted the corpus-wide postings; over a mask only the
        # ones inside it are read into clustering (_candidates counts them).
        report.postings_admitted = 0
        report.postings_excluded = 0
    else:
        admitted = _admit_grams(idx, codes, qpos, policy, report)
    if not admitted.size:
        report.seconds = round(time.time() - t0, 4)
        return [], report

    cand = _candidates(idx, codes, qpos, admitted, policy, report,
                       record_allowed=record_allowed, record_mask=record_mask)
    merged, windows_by_record, rule_spans, cores_by_record = _verify_and_merge(
        idx, qstream, cand, policy, report, checkpoint=checkpoint)

    hits = []
    floor = policy.record_floor(report.query_letters)
    for ri, spans in merged.items():
        matched = sum(q1 - q0 for q0, q1, _r0, _r1, _d in spans)
        if matched < floor:
            report.rejected_below_floor += 1
            continue
        record_id = idx.record_id(ri)
        if misbound_header(record_id):  # also for previously distributed indexes
            continue
        hits.append(PassageHit(
            record=ri, record_id=record_id,
            matched_letters=matched,
            best_density=min(d for *_x, d in spans),
            n_spans=len(spans), spans=spans, score=float(matched),
            windows=windows_by_record.get(ri, ()),
            cores=cores_by_record.get(ri, ()),
            rule_spans=rule_spans.get(ri, ())))
    hits.sort(key=lambda h: (-h.score, h.record))

    report.seconds = round(time.time() - t0, 4)
    return hits, report
