# -*- coding: utf-8 -*-
"""The search recall harness's numbers: estimators, intervals, the placement audit and the
holdout registration (scripts/measure_search_recall.py; the words, gold and searches are
scripts/search_recall.py; method: docs/guides/SEARCH_RECALL_HARNESS.md).

Two estimators, always side by side. PAGE-WEIGHTED (the headline): a page's score is the mean
of its sampled queries' outcomes, the figure the mean of the page scores, so every gold page
counts once whatever its length. OCCURRENCE-WEIGHTED: each query stands for the occurrences of
its band on its page (``weight``), the figure their weighted ratio, so long pages count by
their words. Intervals resample whole manuscripts and recompute the same estimator on each
resample; a paired difference between two modes is resampled the same way on the same
queries and weights.
"""
from __future__ import annotations

import csv
import hashlib
import json
import math
import os
import random
from collections import Counter, defaultdict
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

from scripts.search_recall import (FLAG_MISPLACED, HarnessError, Query, group_of, page_of,
                                   seeded_hash)

STRATA_KEYS = ("length", "freq", "htr_class", "source", "library", "lang", "overlap")
#: What every output says of the gold and the transcription model's training data
#: (``--training-overlap``), so the label follows the answer.
TRAINING_OVERLAP_LABELS = {
    "unknown": "may be optimistic: the gold pages may be in the transcription model's training data",
    "yes": "optimistic: the transcription model was trained in part on FGP/PGP pages, so some gold pages are "
           "in its training data",
    "none": "the gold pages are not in the transcription model's training data (as recorded for this run)",
}
#: How a restricted search's cut-off signal is read (the engine has one signal for both).
BUDGET_SIGNAL_NOTE = ("the engine gives one cut-off signal for the 50,000-candidate cap and the 8,000-form "
                      "variant budget; a search restricted to one manuscript cannot reach the cap, so there it "
                      "is read as the variant budget")
AUDIT_PAGES = 60
SLICE_PAGES = 1000
AUDIT_COLUMNS = ("audit_id", "page_uid", "sys_id", "shelfmark", "page_number", "image", "browse_url",
                 "source", "edition_id", "edition_first_lines", "verdict", "note")
_RIGHT = {"right", "r", "yes", "y", "1", "ok", "correct", "נכון"}
_WRONG = {"wrong", "w", "no", "n", "0", "incorrect", "שגוי"}


# --- intervals and estimators ----------------------------------------------------------------

def wilson(successes: int, n: int, z: float = 1.96) -> Tuple[float, float]:
    """Wilson score interval; (0, 0) for no observations."""
    if n == 0:
        return (0.0, 0.0)
    p = successes / n
    d = 1 + z * z / n
    centre = (p + z * z / (2 * n)) / d
    half = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return (round(max(0.0, centre - half), 4), round(min(1.0, centre + half), 4))


Item = Tuple[str, str, float, float]   # (manuscript, page, weight, outcome)


def point_estimates(items: Sequence[Item]) -> Tuple[Optional[float], Optional[float]]:
    """(page-weighted, occurrence-weighted) of *items*; None for none."""
    if not items:
        return None, None
    pages: Dict[str, List[float]] = defaultdict(list)
    wsum = wy = 0.0
    for _g, p, w, y in items:
        pages[p].append(y)
        wsum += w
        wy += w * y
    pw = sum(sum(v) / len(v) for v in pages.values()) / len(pages)
    ow = wy / wsum if wsum else None
    return pw, ow


def _per_manuscript(items: Sequence[Item]) -> List[Tuple[float, int, float, float]]:
    """Per manuscript: (sum of its page scores, its pages, sum of w*y, sum of w)."""
    by_g: Dict[str, Dict[str, List[Tuple[float, float]]]] = defaultdict(lambda: defaultdict(list))
    for g, p, w, y in items:
        by_g[g][p].append((w, y))
    out = []
    for g in sorted(by_g):
        pages = by_g[g]
        ps = sum(sum(y for _w, y in v) / len(v) for v in pages.values())
        wy = sum(w * y for v in pages.values() for w, y in v)
        ws = sum(w for v in pages.values() for w, _y in v)
        out.append((ps, len(pages), wy, ws))
    return out


def bootstrap(items: Sequence[Item], *, resamples: int, seed: int) -> Dict[str, Any]:
    """Both estimators' 95% percentile intervals, and the one-sided lower 95% bound, from
    resampling manuscripts with replacement. None with fewer than two manuscripts."""
    cells = _per_manuscript(items)
    if len(cells) < 2 or resamples <= 0:
        return {"page_weighted": None, "occurrence_weighted": None}
    rng = random.Random(seed)
    n = len(cells)
    pw, ow = [], []
    for _ in range(resamples):
        a = b = c = d = 0.0
        for _ in range(n):
            ps, np_, wy, ws = cells[rng.randrange(n)]
            a += ps
            b += np_
            c += wy
            d += ws
        pw.append(a / b if b else 0.0)
        ow.append(c / d if d else 0.0)

    def summary(stats):
        stats.sort()

        def q(p):
            return round(stats[min(len(stats) - 1, int(p * len(stats)))], 4)
        return {"ci95": [q(0.025), q(0.975)], "lb95_one_sided": q(0.05)}
    return {"page_weighted": summary(pw), "occurrence_weighted": summary(ow)}


def estimate(items: Sequence[Item], *, resamples: int, seed: int) -> Dict[str, Any]:
    """Both estimators of a proportion (or of a paired difference, outcomes -1/0/1), with their
    cluster-bootstrap intervals."""
    pw, ow = point_estimates(items)
    boot = bootstrap(items, resamples=resamples, seed=seed)
    return {"n_queries": len(items), "n_pages": len({p for _g, p, _w, _y in items}),
            "manuscripts": len({g for g, _p, _w, _y in items}),
            "sum_outcome": round(sum(y for _g, _p, _w, y in items), 4),
            "page_weighted": {"estimate": None if pw is None else round(pw, 4),
                              **(boot["page_weighted"] or {"ci95": None, "lb95_one_sided": None})},
            "occurrence_weighted": {"estimate": None if ow is None else round(ow, 4),
                                    **(boot["occurrence_weighted"] or {"ci95": None, "lb95_one_sided": None})}}


def items_of(outcomes: Iterable[Dict[str, Any]], queries_by_id: Dict[str, Query],
             outcome: Callable[[Dict[str, Any]], float]) -> List[Item]:
    out = []
    for o in outcomes:
        q = queries_by_id.get(o["query_id"])
        w = q.weight if q is not None else o.get("weight", 1)
        out.append((group_of(o["query_id"]), page_of(o["query_id"]), float(w), float(outcome(o))))
    return out


def _percentile(values: Sequence[float], p: float) -> Optional[float]:
    if not values:
        return None
    s = sorted(values)
    return round(s[min(len(s) - 1, int(p * len(s)))], 4)


def _unit(o: Dict[str, Any]) -> str:
    return (o.get("strata") or {}).get("unit", "word")


def _flagged(o: Dict[str, Any], queries_by_id: Dict[str, Query]) -> bool:
    q = queries_by_id.get(o["query_id"])
    return q is not None and q.info.get("page_flag") == FLAG_MISPLACED


# --- the restricted searches -------------------------------------------------------------------

def summarize_restricted(outcomes: Sequence[Dict[str, Any]], queries_by_id: Dict[str, Query], *,
                         resamples: int, seed: int) -> Dict[str, Any]:
    """One mode's restricted outcomes: words (the headline) and phrases apart, both estimators,
    by stratum, and the misses in their groups (a miss whose expansion the variant budget cut is
    never a transcription miss). Beside the headline, the same figure without the pages flagged
    as possibly misplaced: a SENSITIVITY ESTIMATE only, not a bound, and it filters nothing out
    of the gold. A search error is in no denominator (it is counted); a search the time limit
    stopped is a miss, counted as interrupted."""
    ok = [o for o in outcomes if not o.get("error")]
    words = [o for o in ok if _unit(o) == "word"]
    phrases = [o for o in ok if _unit(o) != "word"]

    def found(o):
        return 1.0 if o["found"] else 0.0

    def est(sub):
        return estimate(items_of(sub, queries_by_id, found), resamples=resamples, seed=seed)

    misses = Counter()
    for o in words:
        if o["found"]:
            continue
        if o.get("interrupted"):
            misses["no_match_interrupted"] += 1
        elif o.get("budget_cut"):
            misses["no_match_variant_budget"] += 1
        else:
            misses["no_match_full_expansion"] += 1
    strata = {}
    for key in STRATA_KEYS:
        cells: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
        for o in words:
            cells[str((o.get("strata") or {}).get(key, "unknown"))].append(o)
        strata[key] = {v: est(sub) for v, sub in sorted(cells.items())}
    cross: Dict[str, Dict[str, List[int]]] = {}
    for o in words:
        st = o.get("strata") or {}
        cell = cross.setdefault(st.get("length", "?"), {}).setdefault(st.get("htr_class", "?"), [0, 0])
        cell[0] += 1 if o["found"] else 0
        cell[1] += 1
    phrase_classes: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for o in phrases:
        phrase_classes[str((o.get("strata") or {}).get("htr_class"))].append(o)
    times = [o["seconds"] for o in ok]
    return {
        "errors": len(outcomes) - len(ok),
        "budget_cut": sum(1 for o in ok if o.get("budget_cut")),
        "interrupted": sum(1 for o in ok if o.get("interrupted")),
        "seconds_p50": _percentile(times, 0.5), "seconds_p95": _percentile(times, 0.95),
        "seconds_max": _percentile(times, 1.0),
        "words": {
            "all": est(words),
            "sensitivity_without_flagged_pages": est([o for o in words if not _flagged(o, queries_by_id)]),
            "flagged_queries": sum(1 for o in words if _flagged(o, queries_by_id)),
            "misses": dict(misses),
            "budget_signal": BUDGET_SIGNAL_NOTE,
            "strata": strata,
            "length_by_class": {ln: {c: {"found": v[0], "n": v[1]} for c, v in sorted(cs.items())}
                                for ln, cs in sorted(cross.items())},
        },
        "phrases": {"all": est(phrases),
                    "by_class": {c: est(sub) for c, sub in sorted(phrase_classes.items())}},
    }


def summarize_paired(configs: Sequence[Any], done: Dict[Tuple[str, str], Dict[str, Any]],
                     queries_by_id: Dict[str, Query], *, resamples: int, seed: int) -> Dict[str, Any]:
    """Every pair of modes on the same words (neither search an error): the difference in
    restricted recall, later mode minus earlier, both estimators, overall and by frequency band
    and HTR class, resampling manuscripts. scripts/analyze_paired_outcomes.py takes no weights,
    so the weighted paired comparison is made here."""
    out = {}
    for i, a in enumerate(configs):
        for b in configs[i + 1:]:
            rows = []
            for qid, q in queries_by_id.items():
                if q.unit != "word":
                    continue
                oa, ob = done.get((a.config_id, qid)), done.get((b.config_id, qid))
                if not oa or not ob or oa.get("error") or ob.get("error"):
                    continue
                rows.append((q, (1.0 if ob["found"] else 0.0) - (1.0 if oa["found"] else 0.0)))

            def items(sub):
                return [(group_of(q.query_id), page_of(q.query_id), float(q.weight), d) for q, d in sub]
            entry = {"all": estimate(items(rows), resamples=resamples, seed=seed)}
            for key in ("freq", "htr_class"):
                cells = defaultdict(list)
                for q, d in rows:
                    cells[q.strata.get(key, "unknown")].append((q, d))
                entry[key] = {v: estimate(items(sub), resamples=resamples, seed=seed)
                              for v, sub in sorted(cells.items())}
            out[f"{b.config_id} - {a.config_id}"] = entry
    return out


# --- the unrestricted searches: recall as a user gets it ----------------------------------------

RANKED_CAUSES = ("found", "error", "interrupted", "variant_budget", "not_matched", "candidate_cap", "below_k",
                 "restricted_error")


def ranked_cause(o: Dict[str, Any], r: Optional[Dict[str, Any]], k: int) -> str:
    """Why the target page was or was not among the first *k* rows a user sees. Every cause but
    'found' is a failure; the restricted search of the same query and mode tells the variant
    budget (its 'capped', where the candidate cap cannot be reached) from the candidate cap."""
    if o.get("error"):
        return "error"
    if o.get("rank") is not None and o["rank"] < k:
        return "found"
    if o.get("interrupted"):
        return "interrupted"
    if r is None or r.get("error"):
        return "restricted_error"
    if r.get("budget_cut"):
        return "variant_budget"
    if not r.get("found"):
        return "not_matched"
    if o.get("capped"):
        return "candidate_cap"
    return "below_k"


def summarize_ranked(outcomes: Sequence[Dict[str, Any]], restricted: Dict[str, Dict[str, Any]],
                     queries_by_id: Dict[str, Query], judge: Callable[[str, str], Optional[bool]], *,
                     k: int, resamples: int, seed: int) -> Dict[str, Any]:
    """One mode's unrestricted outcomes. Recall at 1, 10 and *k* as a user gets it: every query
    of the subsample counts, and a target not in the rows is a failure whatever the cause (the
    causes are labels). Beside it, labelled, the conditional figure without the capped queries.
    *judge(query_id, page uid)*: True / False when a returned page is a gold page fit to judge
    (its edition holds the query / not), None otherwise."""
    causes = {o["query_id"]: ranked_cause(o, restricted.get(o["query_id"]), k) for o in outcomes}

    def block(sub):
        res = {}
        for cut in (1, 10, k):
            res[f"user_recall@{cut}"] = estimate(items_of(
                sub, queries_by_id, lambda o, c=cut: 1.0 if (not o.get("error") and o.get("rank") is not None
                                                             and o["rank"] < c) else 0.0),
                resamples=resamples, seed=seed)
        uncapped = [o for o in sub if causes[o["query_id"]] not in ("candidate_cap", "variant_budget")]
        res[f"conditional_recall@{k}_without_capped"] = estimate(items_of(
            uncapped, queries_by_id, lambda o: 1.0 if causes[o["query_id"]] == "found" else 0.0),
            resamples=resamples, seed=seed)
        res["causes"] = dict(Counter(causes[o["query_id"]] for o in sub))
        return res

    words = [o for o in outcomes if _unit(o) == "word"]
    phrases = [o for o in outcomes if _unit(o) != "word"]
    ok = [o for o in outcomes if not o.get("error")]
    shown = sum(o["n_returned"] for o in ok)
    exact_rows = sum(o["exact_rows"] for o in ok)
    judged = true = 0
    pairs = []
    for o in ok:
        for uid in o.get("top_uids") or ():
            verdict = judge(o["query_id"], uid)
            if verdict is None:
                continue
            judged += 1
            true += 1 if verdict else 0
            pairs.append((group_of(o["query_id"]), page_of(o["query_id"]), 1.0, 1.0 if verdict else 0.0))
    # The precision is a ratio over judged rows; with unit weights the occurrence-weighted bootstrap
    # recomputes exactly that ratio on every manuscript resample.
    boot = bootstrap(pairs, resamples=resamples, seed=seed)["occurrence_weighted"] if pairs else None
    return {
        "n": len(outcomes), "k": k, "words": block(words), "phrases": block(phrases),
        "result_total_p50": _percentile([o["result_total"] for o in ok], 0.5),
        "result_total_p95": _percentile([o["result_total"] for o in ok], 0.95),
        "seconds_p50": _percentile([o["seconds"] for o in ok], 0.5),
        "seconds_p95": _percentile([o["seconds"] for o in ok], 0.95),
        "rows_shown": shown,
        "expansion_share": round(1 - exact_rows / shown, 4) if shown else None,
        "gold_judged_rows": judged,
        "gold_judged_precision": round(true / judged, 4) if judged else None,
        "gold_judged_wilson95": list(wilson(true, judged)),
        "gold_judged_bootstrap95": boot["ci95"] if boot else None,
    }


# --- the placement audit -----------------------------------------------------------------------

def audit_pages(pages: Sequence[Dict[str, Any]], seed: int, n: int = AUDIT_PAGES) -> List[Dict[str, Any]]:
    """A seeded draw of *n* sampled pages for a person to check: is the edition the text on that
    page's image?"""
    chosen = sorted(pages, key=lambda p: seeded_hash(seed, "audit", p["page_uid"]))[:n]
    return [dict(p, audit_id=i + 1) for i, p in enumerate(chosen)]


def placement_bound(recall: Optional[float], p_upper: float) -> Optional[List[float]]:
    """Recall of the correctly placed pages, from the recall *recall* over all gold pages and a
    placement error rate *p_upper* (the audit's upper confidence limit): with recall r_w on the
    misplaced pages somewhere in [0, 1], R = (1 - p) r_c + p r_w gives r_c in
    [(R - p) / (1 - p), R / (1 - p)], clipped to [0, 1]."""
    if recall is None:
        return None
    if p_upper >= 1:
        return [0.0, 1.0]
    lo = (recall - p_upper) / (1 - p_upper)
    hi = recall / (1 - p_upper)
    return [round(max(0.0, lo), 4), round(min(1.0, hi), 4)]


#: The occurrence-weighted figure has no bound: misplaced pages may hold more words than the rest.
NO_OCCURRENCE_BOUND = "no bound claimed: the audit estimates a page error rate"


def placement_bounds(words_all: Dict[str, Any], placement: Dict[str, Any]) -> Dict[str, Any]:
    """The bound beside a headline: claimed only from a marked placement audit, at the upper
    limit of its error rate's interval, and only for the page-weighted figure. The audit
    estimates the share of PAGES misplaced; a misplaced page can hold far more words than the
    others, so that share bounds nothing about the occurrence-weighted figure."""
    if placement.get("status") != "audited":
        return {"claimed": False, "note": "no bound claimed: placement unaudited"}
    p_u = placement["error_rate_wilson95"][1]
    return {"claimed": True, "p_upper": p_u,
            "page_weighted": placement_bound(words_all["page_weighted"]["estimate"], p_u),
            "occurrence_weighted": {"claimed": False, "note": NO_OCCURRENCE_BOUND}}


def write_placement_audit(path: str, rows: Sequence[Dict[str, Any]]) -> None:
    with open(path, "w", encoding="utf-8-sig", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=AUDIT_COLUMNS, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, "") for k in AUDIT_COLUMNS})


def read_placement_audit(path: str, sample_pages: set) -> Dict[str, Any]:
    """The verdicts a person marked (right / wrong) on placement_audit.csv: the placement error
    rate and its Wilson interval. A file whose pages are not this run's, or with no verdict, is
    refused."""
    if not os.path.isfile(path):
        raise HarnessError(f"--placement-audit {path} is not a file")
    right = wrong = unmarked = unreadable = 0
    with open(path, encoding="utf-8-sig", newline="") as fh:
        for row in csv.DictReader(fh):
            uid = (row.get("page_uid") or "").strip()
            if uid not in sample_pages:
                raise HarnessError(f"--placement-audit {path} names page {uid!r}, which is not in this run's sample")
            v = (row.get("verdict") or "").strip().lower()
            if not v:
                unmarked += 1
            elif v in _RIGHT:
                right += 1
            elif v in _WRONG:
                wrong += 1
            else:
                unreadable += 1
    marked = right + wrong
    if not marked:
        raise HarnessError(f"--placement-audit {path} has no verdict marked (right / wrong)")
    return {"status": "audited", "right": right, "wrong": wrong, "unmarked": unmarked,
            "unreadable": unreadable, "error_rate": round(wrong / marked, 4),
            "error_rate_wilson95": list(wilson(wrong, marked))}


# --- the holdout: registration, slices and pages consumed ---------------------------------------

REGISTRATION_REQUIRED = ("question", "configs", "metric", "margin", "cells", "seed", "slice", "gold_hash")
REGISTRATION_DEFAULTS = {"slice_pages": SLICE_PAGES, "phrases": True, "rank_sample": 200, "rank_k": 50,
                         "sources": ["fgp", "pgp"]}


def load_registration(path: str) -> Tuple[Dict[str, Any], str]:
    """The registration file (JSON) with its defaults filled in, and its id: the hash of the
    file's content, so any change to it is another registration."""
    if not path or not os.path.isfile(path):
        raise HarnessError(f"--registration {path!r} is not a file")
    with open(path, encoding="utf-8") as fh:
        try:
            reg = json.load(fh)
        except json.JSONDecodeError as e:
            raise HarnessError(f"--registration {path}: not JSON ({e})") from e
    missing = [k for k in REGISTRATION_REQUIRED if k not in reg]
    if missing:
        raise HarnessError(f"--registration {path} lacks {', '.join(missing)}")
    full = dict(REGISTRATION_DEFAULTS, **reg)
    if not isinstance(full["slice"], int) or full["slice"] < 0 or not isinstance(full["slice_pages"], int) \
            or full["slice_pages"] < 1:
        raise HarnessError("the registration's slice must be an index from 0, slice_pages a positive number")
    reg_id = hashlib.sha256(json.dumps(full, sort_keys=True, ensure_ascii=False).encode("utf-8")).hexdigest()[:16]
    return full, reg_id


def holdout_slice(order: Sequence[Tuple[int, str, str]], index: int, size: int) -> List[Tuple[int, str, str]]:
    """Slice *index* of the holdout pages ranked once by seeded hash: ranks [size*index,
    size*(index+1)). Refused when the gold does not afford it."""
    afforded = len(order) // size
    if index >= afforded:
        raise HarnessError(f"the holdout split affords {afforded} slice(s) of {size} pages; slice {index} asked for")
    return list(order[index * size:(index + 1) * size])


CONSUMED = "pages_consumed"


def recall_ledger(path: str):
    """shared/retrieval_eval.py's EvalLedger with one more kind of entry, the holdout pages a
    registration consumed: its reservations and records are unchanged (the parallels evaluation
    shares the class), and the base class ignores the new entries."""
    from shared.retrieval_eval import SPLIT_HOLDOUT, EvalLedger

    class RecallLedger(EvalLedger):
        def consumed(self) -> Dict[str, set]:
            out: Dict[str, set] = defaultdict(set)
            for e in self.entries:
                if e.get("type") == CONSUMED:
                    for uid in e.get("pages") or ():
                        out[uid].add(e["registration_id"])
            return out

        def consumption_counts(self) -> Counter:
            """How many runs have consumed each page."""
            out: Counter = Counter()
            for e in self.entries:
                if e.get("type") == CONSUMED:
                    out.update(set(e.get("pages") or ()))
            return out

        def looks(self, registration_id: str) -> List[int]:
            return sorted(e["look"] for e in self.entries
                          if e.get("type") == CONSUMED and e.get("registration_id") == registration_id)

        def consume(self, *, registration_id: str, look: int, question: str, pages: Sequence[str], out: str):
            entry = {"type": CONSUMED, "method": f"search-recall/{registration_id}", "policy_id": "",
                     "split": SPLIT_HOLDOUT, "query_set": f"look{look}", "registration_id": registration_id,
                     "look": look, "question": question, "pages": sorted(pages), "out": out}
            with open(self.path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(entry, ensure_ascii=False, sort_keys=True) + "\n")
            self.entries.append(entry)
            return entry

    return RecallLedger(path)
