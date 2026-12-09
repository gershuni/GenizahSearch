"""The offers after an empty text search, checked against the scholarly editions (tune split).

After a search that finds nothing, the website will offer other searches. This measures each
offer against a known answer: the scholarly editions (FGP and PGP) are the truth, the automatic
transcriptions (HTR) are what is searched. It reuses the search recall harness
(``scripts/search_recall.py``; method in ``docs/guides/SEARCH_RECALL_HARNESS.md``): its gold, its
tune / holdout split, its ``as_written`` tags, its cold variant lists and time limit, and its 60%
coverage rule for judging a returned page. It changes nothing in the product.

1. **Manuscripts:** those with a usable gold page in the ``tune`` split. No holdout page is read.
2. **Queries:** adjacent ``as_written`` words of one edition text, drawn by a fixed seed, at most
   one per manuscript per length: 2, 3 and 5 words, and passages of 8 to 10 words with at least
   40 Hebrew letters (so Parallels can run on them). A phrase made only of words on more than
   1,000 V0.8 pages of the main index is left out and counted.
3. **The truth of a query:** every manuscript of step 1 whose edition holds the phrase, found by
   an Exact search of the editions (``sources='editions'``, the editions cleaner's text, as the
   website's editions search reads it). Judged by manuscript.
4. **What is searched:** the HTR only (``sources='automatic'``), restricted to step 1's
   manuscripts. A row found only in a V0.7 copy is left out (production holds V0.8 only). A row
   is right when its manuscript is in the truth; wrong when the edition placed on its page covers
   at least 60% of the HTR page's letters (and its manuscript is not in the truth); otherwise
   not judged, and counted.
5. **The offers**, as the website runs them: Exact, Variants Basic, Extended, Fuzzy (Maximum with
   ``--with-maximum``); Exact with Gap 10 (3+ words); one word dropped (every version, Exact;
   three policies: the version that finds most of the truth, the one with the most rows, the
   one with the fewest rows above zero); for passages, Parallels at the page's defaults and with
   Also short passages, restricted the same way.

Run (``--out`` outside the repository; rerunning the command resumes by query):

    python scripts/measure_offers_vs_editions.py --out <dir> \\
        --gold <a harness run's gold.jsonl> [--index-dir <INDEX_DIR>] [--per-length 40] \\
        [--limit 10] [--max-minutes 120] [--with-maximum]

``--gold`` is a harness run's ``gold.jsonl``, with its ``gold_meta.json`` beside it (the pages the
text checks refused). It must have been built on the same index. Exit 0 complete, 3 stopped
early (``--limit``, ``--max-minutes``), 2 refused.

Outputs, all under ``--out``: ``run.json``, ``queries.jsonl``, ``results.jsonl`` (one line per
query), ``summary.json`` and ``summary.md`` (the tables and the suggested order).
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import sys
import time
from collections import Counter, defaultdict
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for _p in (ROOT, os.path.join(ROOT, "scripts")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

import search_recall as sr  # noqa: E402

DEFAULT_SEED = 20261209
#: (label, fewest words, most words): the lengths stand for the usage strata 2-3, 4-7 and 8+.
LENGTHS = (("2", 2, 2), ("3", 3, 3), ("5", 5, 5), ("8-10", 8, 10))
PASSAGE_LABEL = "8-10"
PASSAGE_MIN_LETTERS = 40          # Parallels' normal min_span (shared/passage_policy.py)
FREQUENT_PAGES = 1000             # a phrase made only of words on more pages says nothing
TOP_K = 50
TRIES_PER_MANUSCRIPT = 25         # phrases tried in one manuscript before moving on
PASSAGE_WIDTH = "widest-40"       # the Parallels page's default ("Very wide")
GAP = 10                          # the Gap field's maximum (shared/search_engine.py: MAX_WORD_GAP)
WORD_OFFERS = ("variants", "variants_extended", "fuzzy")
DROP_POLICIES = ("drop_best", "drop_most_rows", "drop_fewest_rows")
OFFER_LABELS = {
    "exact": "Exact (the starting point)", "variants": "Variants Basic", "variants_extended": "Variants Extended",
    "variants_maximum": "Variants Maximum", "fuzzy": "Fuzzy", "exact_gap10": "Exact, Gap 10",
    "drop_best": "One word dropped: the best version (upper bound)",
    "drop_most_rows": "One word dropped: the version with the most rows",
    "drop_fewest_rows": "One word dropped: the version with the fewest rows above zero",
    "parallels": "Parallels (Normal passages)", "parallels_short": "Parallels, Also short passages",
}
ORDER_MIN_PRECISION = 0.5


class Refused(RuntimeError):
    pass


# --- the queries ------------------------------------------------------------------------------

def spans(seq: Sequence[Optional[str]], lo: int, hi: int, min_letters: int = 0) -> List[Tuple[int, int]]:
    """Every (start, length) of *lo* to *hi* adjacent eligible words: no excluded token and no
    part break inside (``GoldUnit.word_sequence`` holds None there), and at least *min_letters*
    Hebrew letters."""
    out = []
    for n in range(lo, hi + 1):
        for i in range(len(seq) - n + 1):
            words = seq[i:i + n]
            if all(words) and (not min_letters or sum(sr.hebrew_letters(w) for w in words) >= min_letters):
                out.append((i, n))
    return out


def draw_queries(pages_by_ms: Dict[str, List[str]], sequences: Dict[str, List[Optional[str]]],
                 word_pages: Callable[[str], Optional[int]], *, seed: int, per_length: int,
                 counts: Counter) -> List[Dict[str, Any]]:
    """The queries: per length, manuscripts in seeded order, at most one query each; in a
    manuscript, its pages in their seeded order and each page's candidate phrases by seeded hash.
    A phrase every word of which is on more than FREQUENT_PAGES pages is skipped (counted) and the
    next candidate tried, up to TRIES_PER_MANUSCRIPT."""
    queries = []
    for label, lo, hi in LENGTHS:
        min_letters = PASSAGE_MIN_LETTERS if label == PASSAGE_LABEL else 0
        order = sorted(pages_by_ms, key=lambda s: sr.seeded_hash(seed, "offers-ms", label, s))
        got = 0
        for sid in order:
            if got >= per_length:
                break
            cands = []
            for uid in pages_by_ms[sid]:
                seq = sequences.get(uid)
                if seq is None:
                    continue
                cands += [(sr.seeded_hash(seed, "offers-span", label, uid, i, n), uid, i, n)
                          for i, n in spans(seq, lo, hi, min_letters)]
            if not cands:
                counts[f"manuscripts_without_a_{label}_phrase"] += 1
                continue
            for _h, uid, i, n in sorted(cands)[:TRIES_PER_MANUSCRIPT]:
                words = sequences[uid][i:i + n]
                pages = [word_pages(w) for w in words]
                if all(p is not None and p > FREQUENT_PAGES for p in pages):
                    counts[f"phrases_skipped_frequent_{label}"] += 1
                    continue
                queries.append({"query_id": f"{sid}#{uid}#{label}", "length": label, "words": n,
                                "text": " ".join(words), "sys_id": sid, "page_uid": uid,
                                "word_pages": pages})
                got += 1
                break
            else:
                counts[f"manuscripts_only_frequent_{label}"] += 1
        counts[f"queries_{label}"] = got
    return queries


def interleave(queries: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Run order: round-robin over the lengths, so a stopped run leaves them balanced."""
    by_len = defaultdict(list)
    for q in queries:
        by_len[q["length"]].append(q)
    out = []
    for k in range(max((len(v) for v in by_len.values()), default=0)):
        for label, _lo, _hi in LENGTHS:
            if k < len(by_len[label]):
                out.append(by_len[label][k])
    return out


# --- judging ----------------------------------------------------------------------------------

def make_judge(truth: Iterable[str], edition_letters: Dict[str, int],
               htr_letters: Callable[[str], int]) -> Callable[[str, Optional[str]], Optional[bool]]:
    """judge(sys_id, uid): True when the row's manuscript is in the truth; False when the edition
    placed on its page covers at least JUDGE_MIN_COVERAGE of the HTR page's letters; else None."""
    truth = set(truth)

    def judge(sys_id: str, uid: Optional[str]) -> Optional[bool]:
        if sys_id in truth:
            return True
        if not uid or uid not in edition_letters:
            return None
        htr = htr_letters(uid)
        if not htr or edition_letters[uid] / htr < sr.JUDGE_MIN_COVERAGE:
            return None
        return False
    return judge


def outcome(found: Dict[str, Any], truth: Iterable[str], judge) -> Dict[str, Any]:
    """What one offer did for one query: rows, the truth manuscripts among them, the verdicts of
    the first TOP_K rows in the page's order, time, and the stop and error signals."""
    truth = set(truth)
    rows = found["rows"]
    hit = sorted({s for s, _u in rows if s in truth})
    return {"n": len(rows), "truth_found": hit, "recall": (len(hit) / len(truth)) if truth else None,
            "top": [judge(s, u) for s, u in rows[:TOP_K]],
            "seconds": round(found["seconds"], 3), "interrupted": found.get("interrupted", False),
            "capped": found.get("capped", False), "error": found.get("error"),
            "v07_rows_left_out": found.get("v07", 0)}


def drop_policies(versions: Sequence[Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """The three ways of choosing one version of the query with one word dropped: the version that
    finds most of the truth (fewer rows on a tie: an upper bound), the one with the most rows (how
    an earlier count of empty searches chose it), and the one with the fewest rows above zero (what a
    reader would most likely pick from a list of words with counts; none above zero finds nothing).
    Each takes the time of every version, since all of them must run to choose."""
    if not versions:
        return {}
    total = round(sum(v["seconds"] for v in versions), 3)
    errors = [v["error"] for v in versions if v.get("error")]
    best = max(versions, key=lambda v: (len(v["truth_found"]), -v["n"]))
    most = max(versions, key=lambda v: v["n"])
    above = [v for v in versions if v["n"] > 0]
    fewest = min(above, key=lambda v: v["n"]) if above else dict(versions[0], n=0, truth_found=[], top=[],
                                                                   recall=0.0 if versions[0]["recall"] is not None else None)
    out = {}
    for name, v in (("drop_best", best), ("drop_most_rows", most), ("drop_fewest_rows", fewest)):
        out[name] = dict(v, seconds=total, error=errors[0] if errors else None,
                         interrupted=any(x.get("interrupted") for x in versions))
    return out


# --- the measures -----------------------------------------------------------------------------

def _median(xs):
    return round(statistics.median(xs), 3) if xs else None


def _p90(xs):
    return round(sorted(xs)[int(0.9 * (len(xs) - 1))], 3) if xs else None


def _share(k, n):
    return {"k": k, "n": n, "value": round(k / n, 3) if n else None}


def precision_at(outcomes: Iterable[Dict[str, Any]], k: int) -> Dict[str, Any]:
    """Pooled over the queries: right rows over judged rows among each query's first *k*."""
    right = judged = 0
    for o in outcomes:
        top = [v for v in o["top"][:k] if v is not None]
        judged += len(top)
        right += sum(1 for v in top if v)
    return _share(right, judged)


def offers_of(result: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    """Every offer's outcome for one query, the one-word-dropped policies included."""
    offers = {k: v for k, v in result["offers"].items() if k != "drop_versions"}
    offers.update(drop_policies(result["offers"].get("drop_versions") or []))
    return offers


def aggregate(results: Sequence[Dict[str, Any]]) -> Dict[str, Any]:
    """Per length and offer: recall, rescue (on the queries where Exact finds no truth manuscript),
    precision at 10 and 50 (and at 10 on the queries the offer rescued), rows not judged among the
    first 50, the median rows, the median and 90th-percentile seconds, stops and errors."""
    out = {}
    for label, _lo, _hi in LENGTHS:
        rs = [r for r in results if r["length"] == label and r["truth"]]
        per = defaultdict(list)
        for r in rs:
            for name, o in offers_of(r).items():
                per[name].append((r, o))
        exact_empty = [r for r in rs if not (offers_of(r).get("exact") or {}).get("truth_found")
                       and not (offers_of(r).get("exact") or {}).get("error")]
        empty_ids = {r["query_id"] for r in exact_empty}
        table = {}
        for name, pairs in per.items():
            ok = [(r, o) for r, o in pairs if not o.get("error")]
            outs = [o for _r, o in ok]
            on_empty = [o for r, o in ok if r["query_id"] in empty_ids]
            rescued = [o for o in on_empty if o["truth_found"]]
            top50 = [v for o in outs for v in o["top"][:TOP_K]]
            table[name] = {
                "queries": len(outs),
                "recall": round(statistics.mean(o["recall"] for o in outs), 3) if outs else None,
                "rescue": _share(len(rescued), len(on_empty)) if name != "exact" else None,
                "precision_at_10": precision_at(outs, 10),
                "precision_at_50": precision_at(outs, TOP_K),
                "precision_at_10_rescued": precision_at(rescued, 10) if name != "exact" else None,
                "rows_not_judged_top50": _share(sum(1 for v in top50 if v is None), len(top50)),
                "median_rows": _median([o["n"] for o in outs]),
                "median_seconds": _median([o["seconds"] for o in outs]),
                "p90_seconds": _p90([o["seconds"] for o in outs]),
                "stopped": sum(1 for o in outs if o.get("interrupted")),
                "errors": len(pairs) - len(ok),
            }
        out[label] = {"queries": len(rs), "exact_finds_no_truth": len(exact_empty), "offers": table,
                      "order": suggested_order(table)}
    return out


def suggested_order(table: Dict[str, Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The plain rule: offers whose precision at 10 on the queries they rescued is at least
    ORDER_MIN_PRECISION, by rescue; then the others, by rescue, marked noisy. One word dropped
    enters by its fewest-rows policy, the version a reader would most likely choose; the best
    version is an upper bound and the most-rows version an earlier count's choice, not offers. An offer
    that rescued nothing has no precision and is marked noisy."""
    rows = []
    for name, t in table.items():
        if name in ("exact", "drop_best", "drop_most_rows") or not t.get("rescue") or not t["rescue"]["n"]:
            continue
        p = (t.get("precision_at_10_rescued") or {}).get("value")
        rows.append({"offer": name, "rescue": t["rescue"]["value"], "precision_at_10_rescued": p,
                     "noisy": p is None or p < ORDER_MIN_PRECISION})
    rows.sort(key=lambda x: (x["noisy"], -(x["rescue"] or 0), x["offer"]))
    return rows


# --- the engine -------------------------------------------------------------------------------

class Searcher:
    """The engine a research worker opens, with the editions attached for the truth, and the
    passage index for Parallels."""

    def __init__(self, index_dir: Optional[str], timeout: float):
        import measure_search_recall as msr
        self.engine = msr.open_engine(index_dir)
        self.engine.attach_editions()
        if not self.engine.editions_ready():
            raise Refused("the editions index is not ready: the truth cannot be read")
        from shared.config import Config
        from shared.passage_index import open_index
        self.passage_index = open_index(os.path.join(index_dir or Config.INDEX_DIR, "passage_index", "current"))
        self.timeout = timeout
        self._pages: Dict[str, Optional[int]] = {}
        self._htr: Dict[str, int] = {}

    def word_pages(self, word: str) -> Optional[int]:
        """V0.8 documents of the main index holding *word* as a whole word (as words_occur asks)."""
        if word in self._pages:
            return self._pages[word]
        from shared.search_engine import _escape_phrase_backslashes, strip_format_chars, strip_search_diacritics
        e = self.engine
        w = strip_search_diacritics(strip_format_chars(word)).replace('"', "").strip()
        n = None
        if w:
            forms = [f'content:"{w}"'] + ([f'content_search:"{w}"'] if getattr(e, "_has_content_search", False) else [])
            try:
                q = e.index.parse_query(_escape_phrase_backslashes(f"({' OR '.join(forms)}) AND source:\"V0.8\""),
                                        ["content"])
                n = e.searcher.search(q, 1, count=True).count
            except Exception:
                n = None
        self._pages[word] = n
        return n

    def htr_letters(self, uid: str) -> int:
        """Hebrew letters of the page's V0.8 transcription (of its longest copy when it has none)."""
        if uid not in self._htr:
            versions = sr.page_versions(self.engine, uid)
            v08 = [t for s, t in versions if s == "V0.8"]
            self._htr[uid] = max((sr.hebrew_letters(t) for t in (v08 or [t for _s, t in versions])), default=0)
        return self._htr[uid]

    def search(self, cfg, text: str, restrict: set, *, sources: str = "automatic", gap: int = 0) -> Dict[str, Any]:
        """One search as the website runs it (the mode's settings, cold variant lists, the time
        limit), restricted to *restrict*, every row: [(sys_id, uid)] in the page's order."""
        from contextlib import nullcontext

        from shared.search_engine import consume_editions_unavailable, consume_last_search_cutoff
        from shared.search_regex import SearchBudgetExceeded, isolated_matching, search_budget

        e = self.engine
        e.var_mgr = sr.fresh_variants(cfg)
        consume_last_search_cutoff()
        consume_editions_unavailable()
        started = time.perf_counter()
        rows, error, stopped = [], None, False
        try:
            with isolated_matching(native=False), (search_budget(self.timeout) if self.timeout else nullcontext()):
                rows = e.execute_search(text, cfg.engine_mode, gap, progress_callback=sr._deadline_callback(self.timeout),
                                        restrict_sys_ids=restrict, corpus_scope="genizah", sources=sources) or []
        except (MemoryError, KeyboardInterrupt):
            raise
        except (InterruptedError, SearchBudgetExceeded):
            stopped = True
        except Exception as ex:  # recorded, never counted as a miss
            error = f"{type(ex).__name__}: {ex}"
        seconds = time.perf_counter() - started
        cut = consume_last_search_cutoff()
        if consume_editions_unavailable() and sources != "automatic" and not error:
            error = "the editions index was not open"
        if isinstance(rows, dict):
            rows, error = [], str(rows.get("error"))
        if sources == "automatic":
            sr._check_no_editions(rows)
        out, v07 = [], 0
        for row in rows:
            display = row.get("display") or {}
            if sources == "automatic" and display.get("source") == "V0.7":
                v07 += 1
                continue
            sids = [str(display.get("id") or "")] + [str((m.get("display") or {}).get("id") or "")
                                                     for m in row.get("members") or ()]
            for sid in dict.fromkeys(s for s in sids if s):
                out.append((sid, row.get("uid")))
        return {"rows": out, "seconds": seconds, "interrupted": stopped or bool(cut.get("interrupted")),
                "capped": bool(cut.get("capped")), "left_out": bool(cut.get("partial") or cut.get("limited")),
                "error": error, "v07": v07}

    def passage(self, text: str, restrict: set, length: str) -> Dict[str, Any]:
        """Parallels at the page's defaults (Very wide, Normal depth), *length* 'normal' or 'short'.
        The time limit goes in as ``checkpoint``, as the website's research worker passes it
        (Parallels ignores ``progress_callback``); a stopped search returns what it had, marked
        ``partial``, and is recorded as stopped."""
        from shared.passage_parallels import PassageSearcher
        from shared.passage_policy import compose_stages
        stages = compose_stages(PASSAGE_WIDTH, length, "normal")
        if len(stages) != 1:
            raise Refused(f"Parallels length {length!r} runs in stages; this script runs one")
        searcher = PassageSearcher(index=self.passage_index, text_fetcher=self.engine, policy=stages[0])
        started = time.perf_counter()
        error, stopped, res = None, False, {}
        try:
            res = searcher.search_composition_logic(full_text=text, restrict_sys_ids=restrict,
                                                    checkpoint=sr._deadline_callback(self.timeout)) or {}
            stopped = bool(res.get("partial"))
        except InterruptedError:
            stopped = True
        except Exception as ex:
            error = f"{type(ex).__name__}: {ex}"
        rows = []
        for r in res.get("main") or ():
            sid = str(r.get("raw_header") or "").split("_", 1)[0]
            if sid:
                rows.append((sid, r.get("uid")))
        return {"rows": rows, "seconds": time.perf_counter() - started, "interrupted": stopped, "error": error}


def measure_query(s: Searcher, q: Dict[str, Any], restrict: set, edition_letters: Dict[str, int],
                  configs: Dict[str, Any], *, with_maximum: bool) -> Dict[str, Any]:
    """Every offer for one query, judged against its truth. A truth search that did not finish
    (an error, the time limit, a cap, crossings left out) gives no truth: the query is recorded
    with ``truth_complete`` false and its status, no offer is run, the measures leave it out,
    and the next invocation runs it again."""
    started = time.perf_counter()
    exact = configs["exact"]
    t = s.search(exact, q["text"], restrict, sources="editions")
    truth = sorted({sid for sid, _u in t["rows"]})
    status = truth_status(t)
    if status:
        return {"query_id": q["query_id"], "length": q["length"], "words": q["words"], "truth": truth,
                "truth_complete": False, "truth_status": status, "truth_seconds": round(t["seconds"], 3),
                "truth_error": t["error"], "own_in_truth": q["sys_id"] in truth, "offers": {},
                "seconds": round(time.perf_counter() - started, 3)}
    judge = make_judge(truth, edition_letters, s.htr_letters)
    offers = {"exact": outcome(s.search(exact, q["text"], restrict), truth, judge)}
    for name in WORD_OFFERS + (("variants_maximum",) if with_maximum else ()):
        offers[name] = outcome(s.search(configs[name], q["text"], restrict), truth, judge)
    words = q["text"].split()
    if len(words) >= 3:
        offers["exact_gap10"] = outcome(s.search(exact, q["text"], restrict, gap=GAP), truth, judge)
    offers["drop_versions"] = [outcome(s.search(exact, " ".join(words[:i] + words[i + 1:]), restrict), truth, judge)
                               for i in range(len(words))]
    if q["length"] == PASSAGE_LABEL:
        offers["parallels"] = outcome(s.passage(q["text"], restrict, "normal"), truth, judge)
        offers["parallels_short"] = outcome(s.passage(q["text"], restrict, "short"), truth, judge)
    return {"query_id": q["query_id"], "length": q["length"], "words": q["words"], "truth": truth,
            "truth_complete": True, "truth_seconds": round(t["seconds"], 3), "truth_error": t["error"],
            "own_in_truth": q["sys_id"] in truth, "offers": offers,
            "seconds": round(time.perf_counter() - started, 3)}


def truth_status(found: Dict[str, Any]) -> List[str]:
    """Why a truth search's rows are not the whole truth; empty when they are."""
    out = []
    if found.get("error"):
        out.append(f"error: {found['error']}")
    for key in ("interrupted", "capped", "left_out"):
        if found.get(key):
            out.append(key)
    return out


def latest(results: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The last line of each query (a query whose truth did not finish is run again and appended),
    in first-seen order."""
    last: Dict[str, Dict[str, Any]] = {}
    for r in results:
        last[r["query_id"]] = r
    return list(last.values())


def complete(results: Sequence[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """The queries with a whole truth (a line written before ``truth_complete`` existed had one:
    a truth search that did not finish was not recorded apart then)."""
    return [r for r in latest(results) if r.get("truth_complete", True)]


# --- files ------------------------------------------------------------------------------------

def read_jsonl(path: str) -> List[Dict[str, Any]]:
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as fh:
        return [json.loads(x) for x in fh if x.strip()]


def write_json(path: str, value: Any) -> None:
    with open(path + ".tmp", "w", encoding="utf-8", newline="\n") as fh:
        json.dump(value, fh, ensure_ascii=False, indent=1)
    os.replace(path + ".tmp", path)


def _cell(x: Optional[Dict[str, Any]]) -> str:
    if not x or not x["n"]:
        return "—"
    return f"{x['value']:.2f} ({x['k']}/{x['n']})"


def _num(v) -> str:
    return "—" if v is None else f"{v:g}"


def tables(summary: Dict[str, Any]) -> str:
    """The report's tables: one per length, and the suggested order."""
    lines = []
    if summary.get("truth_incomplete"):
        lines += [f"**{summary['truth_incomplete']} queries left out: their truth search did not finish** "
                  f"({summary.get('truth_incomplete_status')}). Run the command again to retry them.", ""]
    for label, _lo, _hi in LENGTHS:
        agg = summary["lengths"].get(label)
        if not agg:
            continue
        lines += [f"### {label} words: {agg['queries']} queries; Exact finds no truth manuscript in "
                  f"{agg['exact_finds_no_truth']}", "",
                  "| Offer | Recall | Rescue | Precision at 10 | at 50 | at 10, rescued | Not judged (first 50) "
                  "| Median rows | Seconds: median (p90) | Stopped / errors |",
                  "|---|---|---|---|---|---|---|---|---|---|"]
        for name in OFFER_LABELS:
            t = agg["offers"].get(name)
            if not t:
                continue
            lines.append(f"| {OFFER_LABELS[name]} | {_num(t['recall'])} | {_cell(t['rescue'])} | "
                         f"{_cell(t['precision_at_10'])} | {_cell(t['precision_at_50'])} | "
                         f"{_cell(t['precision_at_10_rescued'])} | {_cell(t['rows_not_judged_top50'])} | "
                         f"{_num(t['median_rows'])} | {_num(t['median_seconds'])} ({_num(t['p90_seconds'])}) | "
                         f"{t['stopped']} / {t['errors']} |")
        lines += ["", "Suggested order: " + (", ".join(
            f"{OFFER_LABELS[o['offer']]}{' (noisy)' if o['noisy'] else ''}" for o in agg["order"]) or "none"), ""]
    return "\n".join(lines) + "\n"


# --- the run ----------------------------------------------------------------------------------

def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--out", required=True)
    ap.add_argument("--gold", required=True, help="a harness run's gold.jsonl (gold_meta.json beside it)")
    ap.add_argument("--index-dir", default=None)
    ap.add_argument("--per-length", type=int, default=40)
    ap.add_argument("--seed", type=int, default=DEFAULT_SEED)
    ap.add_argument("--query-timeout", type=float, default=60.0)
    ap.add_argument("--with-maximum", action="store_true", help="also Variants Maximum (the slowest)")
    ap.add_argument("--limit", type=int, default=0, help="stop after this many queries in this invocation")
    ap.add_argument("--max-minutes", type=float, default=0.0)
    return ap.parse_args(argv)


def load_gold(gold: str, seed: int):
    """The tune split's usable pages by manuscript (page_order's exclusions), the letters of the
    edition placed on each, and each page's word sequence (one edition by seeded hash where a
    page has one of each source)."""
    meta_path = os.path.join(os.path.dirname(gold), "gold_meta.json")
    if not os.path.exists(meta_path):
        raise Refused(f"{meta_path} is missing: the pages the text checks refused are read from it")
    with open(meta_path, encoding="utf-8") as fh:
        meta = json.load(fh)
    counts: Counter = Counter()
    order = sr.page_order(gold, sr.SPLIT_TUNE, seed, counts, meta.get("refused_pages") or ())
    usable = {uid for _h, uid, _s in order}
    pages_by_ms: Dict[str, List[str]] = defaultdict(list)
    for _h, uid, sid in order:
        pages_by_ms[sid].append(uid)
    letters: Dict[str, int] = {}
    units: Dict[str, List[Any]] = defaultdict(list)
    for unit in sr.read_gold(gold):
        if unit.page_uid in usable:
            letters[unit.page_uid] = max(letters.get(unit.page_uid, 0), sr.hebrew_letters(unit.text))
            units[unit.page_uid].append(unit)
    sequences = {uid: sr.choose_unit(us, seed).word_sequence() for uid, us in units.items()}
    return dict(pages_by_ms), letters, sequences, dict(counts), meta.get("hash")


def main(argv=None, *, searcher_factory=None) -> int:
    args = parse_args(argv)
    try:
        import measure_search_recall as msr
        out = msr.check_out_dir(args.out)
        pages_by_ms, letters, sequences, gold_counts, gold_hash = load_gold(args.gold, args.seed)
        restrict = set(pages_by_ms)
        definition = {"gold": os.path.abspath(args.gold), "gold_hash": gold_hash, "seed": args.seed,
                      "per_length": args.per_length, "query_timeout": args.query_timeout,
                      "with_maximum": args.with_maximum, "index_dir": args.index_dir}
        run_path = os.path.join(out, "run.json")
        if os.path.exists(run_path):
            with open(run_path, encoding="utf-8") as fh:
                old = json.load(fh)
            if old.get("definition") != definition:
                raise Refused(f"{out} holds another run ({run_path}); use another --out")
            run = old
        else:
            run = {"definition": definition, "commits": [], "gold_counts": gold_counts,
                   "manuscripts": len(pages_by_ms), "pages": sum(len(v) for v in pages_by_ms.values())}
        run["commits"].append(msr.git_commit())
        s = (searcher_factory or (lambda: Searcher(args.index_dir, args.query_timeout)))()
        q_path = os.path.join(out, "queries.jsonl")
        if os.path.exists(q_path):
            queries = read_jsonl(q_path)
        else:
            counts: Counter = Counter()
            queries = interleave(draw_queries(pages_by_ms, sequences, s.word_pages, seed=args.seed,
                                              per_length=args.per_length, counts=counts))
            run["draw_counts"] = dict(counts)
            with open(q_path, "w", encoding="utf-8", newline="\n") as fh:
                for q in queries:
                    fh.write(json.dumps(q, ensure_ascii=False) + "\n")
        write_json(run_path, run)
    except (Refused, sr.HarnessError) as e:
        print(f"refused: {e}", file=sys.stderr)
        return 2

    from shared.search_engine import FUZZY_RULE_VERSION
    configs = {c.name: c for c in sr.mode_configs(("exact",) + WORD_OFFERS + ("variants_maximum",))}
    res_path = os.path.join(out, "results.jsonl")
    done = {r["query_id"] for r in complete(read_jsonl(res_path))}
    todo = [q for q in queries if q["query_id"] not in done]
    print(f"{len(queries)} queries, {len(done)} done, {len(todo)} to run; {len(restrict):,} manuscripts, "
          f"Fuzzy rule {FUZZY_RULE_VERSION}", flush=True)
    started, ran, stopped = time.monotonic(), 0, False
    per_offer = defaultdict(list)
    with open(res_path, "a", encoding="utf-8", newline="\n") as fh:
        for q in todo:
            if (args.limit and ran >= args.limit) or (args.max_minutes and (time.monotonic() - started) / 60 >= args.max_minutes):
                stopped = True
                break
            r = measure_query(s, q, restrict, letters, configs, with_maximum=args.with_maximum)
            fh.write(json.dumps(r, ensure_ascii=False) + "\n")
            fh.flush()
            ran += 1
            for name, o in offers_of(r).items():
                per_offer[name].append(o["seconds"])
            print(f"{len(done) + ran}/{len(queries)} {q['length']:>4}w truth {len(r['truth'])} "
                  f"own {'y' if r['own_in_truth'] else 'n'} {r['seconds']:.0f}s"
                  + ("" if r["truth_complete"] else f" TRUTH INCOMPLETE ({'; '.join(r['truth_status'])})"),
                  flush=True)
    if ran:
        print("seconds per offer, this invocation (median / max): " + "; ".join(
            f"{k} {_median(v)} / {max(v):g}" for k, v in sorted(per_offer.items())), flush=True)
    seen = latest(read_jsonl(res_path))
    results = complete(seen)
    incomplete = [r for r in seen if not r.get("truth_complete", True)]
    summary = {"definition": run["definition"], "queries": len(queries), "measured": len(results),
               "complete": len(results) >= len(queries),
               "truth_incomplete": len(incomplete),
               "truth_incomplete_status": dict(Counter(x for r in incomplete for x in r["truth_status"])),
               "own_manuscript_not_in_truth": sum(1 for r in results if not r["own_in_truth"]),
               "truth_errors": sum(1 for r in results if r.get("truth_error")),
               "truth_size_median": _median([len(r["truth"]) for r in results]),
               "lengths": aggregate(results)}
    write_json(os.path.join(out, "summary.json"), summary)
    with open(os.path.join(out, "summary.md"), "w", encoding="utf-8", newline="\n") as fh:
        fh.write(tables(summary))
    print(f"{len(results)}/{len(queries)} measured"
          + (f", {len(incomplete)} left out with an unfinished truth search (run again to retry)" if incomplete else "")
          + f"; summary in {out}", flush=True)
    return 3 if stopped or len(results) < len(queries) else 0


if __name__ == "__main__":
    sys.exit(main())
