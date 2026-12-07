# -*- coding: utf-8 -*-
"""Decide a registered holdout question of the search recall harness: PASS or NOT PASSED.

Reads the registration (its ``cells``, ``margin`` and ``guards``), the holdout run's own files
under its --out directory, and for a review guard the scored review. Every bound is recomputed
here with the registered seed and resamples, by scripts/search_recall_stats.py's estimators; no
figure is taken from summary.json. PASS only if every cell and every guard meets its rule; a rule
that cannot be computed fails. The method and the review file's format:
docs/guides/SEARCH_RECALL_HARNESS.md, "Deciding a holdout question".

Usage:
  python scripts/decide_search_recall.py --registration R.json --run <the run's --out> ^
      [--review scored_review.json] [--write decision.json]

Writes <run>/decision.json unless --write names another file. Exit codes: 0 PASS; 1 NOT PASSED;
2 refused (the run is not this registration's, or is incomplete; the message says why).
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import subprocess
import sys
import time
import types
from collections import defaultdict
from typing import Any, Dict, List, Optional, Tuple

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from scripts import measure_search_recall as cli  # noqa: E402
from scripts import search_recall as sr  # noqa: E402
from scripts import search_recall_stats as ss  # noqa: E402

EXIT_PASS, EXIT_NOT_PASSED, EXIT_REFUSED = 0, 1, 2
PASS, NOT_PASSED = "PASS", "NOT PASSED"
REVIEW_FORMAT = "search-recall-review/1"
DECISION_FORMAT = "search-recall-decision/1"
#: A row's verdict in the scored review: the row holds the word, it does not, or it cannot be told.
VERDICTS = ("holds", "lacks", "unjudgeable")
_OPS = {">=": lambda v, t: v >= t, ">": lambda v, t: v > t, "<=": lambda v, t: v <= t, "<": lambda v, t: v < t}


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--registration", required=True, help="the registration file the run was made under")
    ap.add_argument("--run", required=True, help="the holdout run's --out directory")
    ap.add_argument("--review", default=None, help="the scored review (JSON) for a review guard")
    ap.add_argument("--write", default=None, help="where to write the decision (default <run>/decision.json)")
    return ap.parse_args(argv)


def sha256_of(path: str) -> Optional[str]:
    if not path or not os.path.isfile(path):
        return None
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


# --- the run's files ---------------------------------------------------------------------------

def load_run(run_dir: str, reg: Dict[str, Any], reg_id: str) -> Dict[str, Any]:
    """The holdout run of this registration, complete and recorded in its ledger, with every
    outcome the decision reads. Refused otherwise: a decision is made on the registered run only."""
    path = os.path.join(run_dir, "holdout.json")
    if not os.path.isfile(path):
        raise sr.HarnessError(f"{run_dir} holds no holdout run (no holdout.json)")
    holdout = cli.read_json(path)
    if holdout.get("registration_id") != reg_id:
        raise sr.HarnessError(f"{run_dir} is a run of registration {holdout.get('registration_id')}, not of this "
                              f"file ({reg_id}): the registration file changed, or this is another run")
    if not holdout.get("recorded"):
        raise sr.HarnessError(f"{run_dir} is not complete and recorded in the ledger: rerun the same command to "
                              "finish it first")
    return dict(load_run_files(run_dir, reg), holdout=holdout)


def load_run_files(run_dir: str, reg: Dict[str, Any]) -> Dict[str, Any]:
    """The run's sample and outcomes, every outcome of the registration's configurations
    present (refused otherwise: the run is incomplete), the unrestricted subsample drawn as the
    run drew it (the registration's rank_sample and seed), and the searches over the time limit.
    It does not ask whether the run is the registration's holdout run: load_run does."""
    queries = [sr.Query(**d) for d in sr.read_jsonl(os.path.join(run_dir, "sample.jsonl"))]
    if not queries:
        raise sr.HarnessError(f"{run_dir} has no sample.jsonl")
    restricted = {(o["config_id"], o["query_id"]): o for o in sr.read_jsonl(os.path.join(run_dir, "outcomes.jsonl"))}
    ranked = {(o["config_id"], o["query_id"]): o
              for o in sr.read_jsonl(os.path.join(run_dir, "outcomes_ranked.jsonl"))}
    ranked_ids = cli.ranked_ids(queries, types.SimpleNamespace(rank_sample=reg["rank_sample"], seed=reg["seed"]))
    gaps = [(cid, q.query_id) for cid in reg["configs"] for q in queries if (cid, q.query_id) not in restricted]
    gaps += [(cid, qid) for cid in reg["configs"] for qid in ranked_ids if (cid, qid) not in ranked]
    if gaps:
        raise sr.HarnessError(f"{run_dir} lacks {len(gaps)} outcome(s) of the registered configurations "
                              f"(e.g. {gaps[0]}): the run is incomplete")
    overruns = sr.overrun_counts(sr.read_jsonl(os.path.join(run_dir, "overruns.jsonl")), restricted, ranked,
                                 reg["query_timeout_s"])
    return {"queries": {q.query_id: q for q in queries}, "restricted": restricted,
            "ranked": ranked, "ranked_ids": ranked_ids, "overruns": overruns,
            "inputs": {name: sha256_of(os.path.join(run_dir, name))
                       for name in ("sample.jsonl", "outcomes.jsonl", "outcomes_ranked.jsonl", "overruns.jsonl",
                                    "holdout.json", "run.json")}}


# --- the rules -------------------------------------------------------------------------------

def _r4(value):
    """A figure as it is printed and written: floats to 4 places, inside lists and dicts too."""
    if isinstance(value, float):
        return round(value, 4)
    if isinstance(value, list):
        return [_r4(v) for v in value]
    if isinstance(value, dict):
        return {k: _r4(v) for k, v in value.items()}
    return value


def _verdict(rule: Dict[str, Any], value: Optional[float], **figures) -> Dict[str, Any]:
    """The rule decided on its unrounded *value*: a bound of -0.01004 does not meet '>= -0.01'.
    ``value`` is written to 4 places, ``value_unrounded`` as computed."""
    met = value is not None and _OPS[rule["op"]](value, rule["threshold"])
    reason = figures.pop("reason", None)
    if value is None and not reason:
        reason = "cannot be computed"
    return dict({k: rule[k] for k in ("id", "group", "kind", "pair", "rule", "statistic", "op", "threshold")},
                value=_r4(value), value_unrounded=value, met=met,
                reason=None if met else (reason or "the rule is not met"), **figures)


def paired_rule(rule: Dict[str, Any], run: Dict[str, Any]) -> Dict[str, Any]:
    """The paired difference, the pair's second configuration minus its first, on the same
    queries; the one-sided 95% lower bound of the chosen estimator, from the manuscript
    bootstrap (search_recall_stats.estimate) with the rule's seed and resamples. Restricted:
    found or not, a query either mode answered with an error left out (as summary.json's paired
    block). Unrestricted: the target among the first k rows, an error counted as not found (as
    summary.json's user_recall@k)."""
    a, b = rule["pair"]
    if rule["searches"] == "restricted":
        done, skip = run["restricted"], True

        def outcome(o):
            return 1.0 if o.get("found") else 0.0
    else:
        done, skip, k = run["ranked"], False, rule["k"]

        def outcome(o):
            return 1.0 if (not o.get("error") and o.get("rank") is not None and o["rank"] < k) else 0.0
    items = ss.paired_items(done, run["queries"], a, b, unit=rule["unit"], outcome=outcome, skip_errors=skip)
    errors = sum(1 for qid, q in run["queries"].items() if (q.unit == "word") == (rule["unit"] == "word")
                 and any((done.get((c, qid)) or {}).get("error") for c in (a, b)))
    est = ss.estimate(items, resamples=rule["resamples"], seed=rule["seed"], rounded=False)
    block = est[rule["weighting"]]
    return _verdict(rule, block.get("lb95_one_sided"), estimate=_r4(block.get("estimate")),
                    ci95=_r4(block.get("ci95")), n_queries=est["n_queries"], n_pages=est["n_pages"],
                    manuscripts=est["manuscripts"], searches=rule["searches"], errors=errors,
                    left_out_for_errors=errors if skip else 0, errors_counted_as_misses=0 if skip else errors,
                    seed=rule["seed"], resamples=rule["resamples"],
                    estimator=rule["weighting"] + (f" user_recall@{rule['k']}" if rule["k"] else ""),
                    reason=None if est["n_queries"] else "no query has an outcome for both configurations")


def time_rule(rule: Dict[str, Any], run: Dict[str, Any], timeout_s: float) -> Dict[str, Any]:
    """Mean seconds per search of the pair's second configuration over its first's, in each kind
    of search the rule names, on the searches (words and phrases) both answered without an error.
    The value is the largest ratio: the rule holds only if it holds in each."""
    a, b = rule["pair"]
    per, reasons = {}, []
    for searches in rule["searches"]:
        done = run["restricted"] if searches == "restricted" else run["ranked"]
        secs = {a: [], b: []}
        for qid in sorted(run["queries"]):
            oa, ob = done.get((a, qid)), done.get((b, qid))
            if oa and ob and not oa.get("error") and not ob.get("error"):
                secs[a].append(float(oa["seconds"]))
                secs[b].append(float(ob["seconds"]))
        n = len(secs[a])
        mean_a = sum(secs[a]) / n if n else None
        mean_b = sum(secs[b]) / n if n else None
        ratio = mean_b / mean_a if n and mean_a else None
        if ratio is None:
            reasons.append(f"{searches}: no search both answered" if not n else f"{searches}: a mean of 0 s")
        per[searches] = {
            "n": n, "ratio": _r4(ratio), "ratio_unrounded": ratio,
            "mean_s": {a: None if mean_a is None else round(mean_a, 4), b: None if mean_b is None else round(mean_b, 4)},
            "p50_s": {c: ss._percentile(secs[c], 0.5) for c in (a, b)},
            "p95_s": {c: ss._percentile(secs[c], 0.95) for c in (a, b)},
            "interrupted": {c: sum(1 for (cid, _q), o in done.items() if cid == c and o.get("interrupted"))
                            for c in (a, b)},
            "over_limit_by_5s": {c: sum(1 for (cid, _q), o in done.items() if cid == c and sr.overran(o, timeout_s))
                                 for c in (a, b)}}
    value = None if reasons else max(p["ratio_unrounded"] for p in per.values())
    return _verdict(rule, value, by_searches=per, reason="; ".join(reasons) or None)


def run_rows(rule: Dict[str, Any], run: Dict[str, Any]) -> Dict[str, Dict[str, Dict[str, Any]]]:
    """word -> configuration -> the unrestricted outcome whose rows the review judges: the
    words of the rule's length among the unrestricted word queries, each word's first query in
    query-id order (one word's searches are the same search, whichever page asked it)."""
    out: Dict[str, Dict[str, Dict[str, Any]]] = {}
    for qid in sorted(run["ranked_ids"]):
        q = run["queries"][qid]
        if q.unit != "word" or sr.hebrew_letters(q.text) != rule["word_letters"] or q.text in out:
            continue
        out[q.text] = {cid: run["ranked"][(cid, qid)] for cid in rule["pair"]}
    return out


def read_review(path: Optional[str], rule: Dict[str, Any], reg_id: str,
                rows_of: Dict[str, Dict[str, Dict[str, Any]]]) -> Tuple[Optional[List[Dict[str, Any]]], List[str]]:
    """The scored review's rows, checked against the run; (None, problems) when it is absent,
    malformed, another registration's, of other words, or its rows are not the run's rows in
    full (every row 1..rows_per_word that the search returned, each once, at its place)."""
    if not path:
        return None, ["no scored review was given (--review)"]
    if not os.path.isfile(path):
        return None, [f"the scored review {path} is not a file"]
    try:
        with open(path, encoding="utf-8") as fh:
            review = json.load(fh)
    except (OSError, json.JSONDecodeError) as e:
        return None, [f"the scored review {path} is not JSON ({e})"]
    if not isinstance(review, dict):
        return None, ["the scored review is not a JSON object"]
    problems = []
    for key, want in (("format", REVIEW_FORMAT), ("registration_id", reg_id), ("guard", rule["id"])):
        if review.get(key) != want:
            problems.append(f"its {key} is {review.get(key)!r}, not {want!r}")
    words, rows = review.get("words"), review.get("rows")
    if not isinstance(words, list) or not isinstance(rows, list):
        return None, problems + ["it needs the lists words and rows"]
    if sorted(set(words)) != sorted(rows_of) or len(set(words)) != len(words):
        extra, lacking = sorted(set(words) - set(rows_of)), sorted(set(rows_of) - set(words))
        problems.append(f"its words are not the run's {len(rows_of)} words of {rule['word_letters']} letters "
                        f"(not the run's: {extra[:5]}; missing: {lacking[:5]}; or listed twice)")
    seen = set()
    for i, r in enumerate(rows):
        if not isinstance(r, dict):
            problems.append(f"row {i} is not an object")
            continue
        word, mode, rank, verdict = r.get("word"), r.get("mode"), r.get("rank"), r.get("verdict")
        where = f"row {i} ({word!r}, {mode!r}, rank {rank!r})"
        if word not in rows_of or mode not in rule["pair"]:
            problems.append(f"{where}: not a word and configuration of this review")
            continue
        if isinstance(rank, bool) or not isinstance(rank, int) or not 1 <= rank <= rule["rows_per_word"]:
            problems.append(f"{where}: rank must be 1 to {rule['rows_per_word']}")
            continue
        if verdict not in VERDICTS:
            problems.append(f"{where}: verdict must be one of {', '.join(VERDICTS)}")
        top = rows_of[word][mode].get("top_uids") or []
        if rank > len(top) or r.get("uid") != top[rank - 1]:
            problems.append(f"{where}: uid {r.get('uid')!r} is not the run's row at that place")
        if (word, mode, rank) in seen:
            problems.append(f"{where}: judged twice")
        seen.add((word, mode, rank))
    for word, by_mode in rows_of.items():
        for mode, o in by_mode.items():
            want = set(range(1, min(rule["rows_per_word"], len(o.get("top_uids") or [])) + 1))
            got = {rank for w, m, rank in seen if w == word and m == mode}
            if got != want:
                problems.append(f"{word!r} in {mode}: rows {sorted(want - got)[:5]} not judged")
    return (None, problems) if problems else (rows, [])


def review_rule(rule: Dict[str, Any], run: Dict[str, Any], reg_id: str, review_path: Optional[str]):
    """The share of judgeable rows that hold the word, the pair's second configuration minus its
    first: pooled over the words, its one-sided 95% lower bound from resampling words
    (search_recall_stats.paired_share_bootstrap) with the rule's seed and resamples. Fails when
    the review cannot be read as the run's, or a configuration has fewer judgeable rows than
    min_judgeable_per_mode."""
    rows_of = run_rows(rule, run)
    rows, problems = read_review(review_path, rule, reg_id, rows_of)
    figures = {"words": len(rows_of), "review": {"path": review_path, "sha256": sha256_of(review_path)}}
    if rows is None:
        return _verdict(rule, None, reason="the review cannot be used: " + "; ".join(problems[:8])
                        + (f" (and {len(problems) - 8} more)" if len(problems) > 8 else ""), **figures)
    a, b = rule["pair"]
    counts = defaultdict(lambda: {a: [0, 0], b: [0, 0]})
    unjudgeable = {a: 0, b: 0}
    for r in rows:
        if r["verdict"] == "unjudgeable":
            unjudgeable[r["mode"]] += 1
            continue
        cell = counts[r["word"]][r["mode"]]
        cell[0] += 1 if r["verdict"] == "holds" else 0
        cell[1] += 1
    clusters = [(c[a][0], c[a][1], c[b][0], c[b][1]) for _w, c in sorted(counts.items())]
    boot = ss.paired_share_bootstrap(clusters, resamples=rule["resamples"], seed=rule["seed"], rounded=False)
    judged = {a: boot["judged_a"], b: boot["judged_b"]}
    short = [m for m in (a, b) if judged[m] < rule["min_judgeable_per_mode"]]
    figures.update(estimate=_r4(boot["estimate"]), ci95=_r4(boot["ci95"]),
                   share={a: _r4(boot["share_a"]), b: _r4(boot["share_b"])},
                   judgeable=judged, unjudgeable=unjudgeable, seed=rule["seed"], resamples=rule["resamples"],
                   min_judgeable_per_mode=rule["min_judgeable_per_mode"])
    if short:
        return _verdict(rule, None, reason=f"below {rule['min_judgeable_per_mode']} judgeable rows: "
                        + ", ".join(f"{m} {judged[m]}" for m in short), **figures)
    return _verdict(rule, boot["lb95_one_sided"], **figures)


def decide(reg: Dict[str, Any], reg_id: str, run_dir: str, review_path: Optional[str] = None) -> Dict[str, Any]:
    """PASS only if every cell and guard meets its rule. The secondary claims are computed as
    paired rules and reported apart (``secondary``); they never change the decision. Refused
    unless this checkout is exactly the registration's frozen code (cli.check_exact_code)."""
    ss.check_holdout_registration(reg)
    rules = ss.decision_rules(reg)
    cli.check_exact_code(reg["freeze"]["dev_commit"])
    run = load_run(run_dir, reg, reg_id)
    results, secondary = [], []
    for rule in rules:
        if rule["group"] == "secondary":
            secondary.append(paired_rule(rule, run))
        elif rule["kind"] == "paired":
            results.append(paired_rule(rule, run))
        elif rule["kind"] == "time":
            results.append(time_rule(rule, run, float(reg["query_timeout_s"])))
        else:
            results.append(review_rule(rule, run, reg_id, review_path))
    failed = [r["id"] for r in results if not r["met"]]
    return {"format": DECISION_FORMAT, "decision": NOT_PASSED if failed else PASS, "failed": failed,
            "registration_id": reg_id, "look": run["holdout"].get("look"), "run": os.path.abspath(run_dir),
            "inputs": run["inputs"], "overruns": run["overruns"], "rules": results, "secondary": secondary,
            "decided": time.strftime("%Y-%m-%d %H:%M:%S"),
            "git_commit": cli.git_commit(), "git_clean": _git_clean()}


def _git_clean() -> Optional[bool]:
    try:
        out = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], cwd=ROOT,
                             capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.SubprocessError):
        return None
    return None if out.returncode else not out.stdout.strip()


def _num(v) -> str:
    return "-" if v is None else f"{v:+.4f}"


def _value(r: Dict[str, Any]) -> str:
    """The rule's value as printed: 4 places, and unrounded as well when the 4 places alone
    would read as the other verdict (a bound of -0.01004 printed -0.0100 against >= -0.01)."""
    shown, raw = r["value"], r.get("value_unrounded")
    if shown is None or raw is None or _OPS[r["op"]](shown, r["threshold"]) == r["met"]:
        return _num(shown)
    return f"{_num(shown)} (unrounded {raw:+.6g})"


def _print_rule(say, r: Dict[str, Any]) -> None:
    mark = "met" if r["met"] else "NOT MET"
    head = f"{r['id']:<20} {r['group']:<5} {r['statistic']} {_value(r)} {r['op']} {r['threshold']:+g}"
    if r["kind"] == "time":
        a, b = r["pair"]
        detail = "; ".join(f"{s} {p['ratio'] if p['ratio'] is not None else '-'} (mean {p['mean_s'][b]} s over "
                           f"{p['mean_s'][a]} s, {p['n']} searches)" for s, p in r["by_searches"].items())
    elif r["kind"] == "review":
        detail = (f"estimate {_num(r.get('estimate'))} {r.get('ci95')}; judgeable {r.get('judgeable')}; "
                  f"{r['words']} words")
    else:
        errors = (f"{r['left_out_for_errors']} queries left out (an error in either configuration)"
                  if r["searches"] == "restricted" else f"{r['errors_counted_as_misses']} errors counted as misses")
        detail = (f"{r['estimator']}, estimate {_num(r['estimate'])} {r['ci95']}; {r['n_queries']} queries, "
                  f"{r['manuscripts']} manuscripts, {errors}")
    say(f"{head}  {mark}: {detail}")
    if not r["met"]:
        say(f"{'':<20}       why: {r['reason']}")


def print_decision(d: Dict[str, Any]) -> None:
    say = cli.say
    say(f"== {d['decision']} -- registration {d['registration_id']}, holdout look {d['look']}")
    for r in d["rules"]:
        _print_rule(say, r)
    if d.get("secondary"):
        say("== secondary, not decisive (reported; they do not change the decision)")
        for r in d["secondary"]:
            _print_rule(say, r)
    say(sr.overrun_line(d["overruns"]))
    if d["failed"]:
        say(f"NOT PASSED: {', '.join(d['failed'])}")


def main(argv=None) -> int:
    args = parse_args(argv)
    try:
        reg, reg_id = ss.load_registration(args.registration)
        decision = decide(reg, reg_id, args.run, args.review)
    except sr.HarnessError as e:
        print(f"REFUSED: {e}", file=sys.stderr, flush=True)
        return EXIT_REFUSED
    decision["registration_file"] = {"path": os.path.abspath(args.registration),
                                     "sha256": sha256_of(args.registration)}
    cli.write_json(args.write or os.path.join(args.run, "decision.json"), decision)
    print_decision(decision)
    return EXIT_PASS if decision["decision"] == PASS else EXIT_NOT_PASSED


if __name__ == "__main__":
    raise SystemExit(main())
