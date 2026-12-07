# -*- coding: utf-8 -*-
"""The blind review of a registration's review guard (search recall harness): its sheet, and its score.

sheet: from a complete run, the rows the review guard judges -- every distinct word of
``word_letters`` letters among the run's unrestricted word searches (each word's first search in
query-id order), rows 1 to ``rows_per_word`` of each configuration in the guard's ``pair`` --
pooled, so a row both configurations return alike (same word, page and matched text) is judged
once, and shuffled with the guard's ``sheet_seed``. The sheet names no configuration and no
rank; the key, which does, is written to its own file. Judges fill the sheet's ``verdict``
column: holds (the row's page holds the word), lacks (it does not), unjudgeable (it cannot be
told).

score: the judged sheet joined with the key into the scored review that
scripts/decide_search_recall.py --review reads (format search-recall-review/1): every row of the
key with its item's verdict. Refused when an item is unjudged, judged twice, not the sheet's, or
its verdict is not one of the three.

For a holdout run both steps run only on the registration's frozen code: HEAD exactly
freeze.dev_commit and no change to a tracked file (as the run and its decision). A trial sheet,
from a run with no holdout.json, is not checked.

Usage:
  python scripts/search_recall_review.py sheet --registration R.json --run <the run's --out> --out <dir>
  python scripts/search_recall_review.py score --registration R.json --sheet-dir <dir> ^
      --verdicts <judged sheet.csv or .jsonl> [--write scored_review.json]

sheet writes <dir>/sheet.csv (for the judges), <dir>/sheet_meta.json and <dir>/key.jsonl (keep
the key from the judges); score writes <dir>/scored_review.json unless --write names another
file. The method: docs/guides/SEARCH_RECALL_HARNESS.md, "The blind review".
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import re
import sys
import time
from typing import Any, Dict, List, Optional, Tuple

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from scripts import decide_search_recall as dsr  # noqa: E402
from scripts import measure_search_recall as cli  # noqa: E402
from scripts import search_recall as sr  # noqa: E402
from scripts import search_recall_stats as ss  # noqa: E402

EXIT_DONE, EXIT_REFUSED = 0, 2
SHEET_FORMAT = "search-recall-review-sheet/1"
SHEET_COLUMNS = ("item", "word", "matched", "line", "context", "shelfmark", "page_link", "verdict", "note")
#: Other words a judge may write for a verdict, read as the verdict they mean.
VERDICT_ALIASES = {"does not": "lacks", "does not hold": "lacks", "cannot tell": "unjudgeable"}


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="step", required=True)
    sh = sub.add_parser("sheet", help="build the blind sheet and its key from a run")
    sh.add_argument("--registration", required=True)
    sh.add_argument("--run", required=True, help="the run's --out directory")
    sh.add_argument("--out", required=True, help="where the sheet, its key and sheet_meta.json are written")
    sc = sub.add_parser("score", help="join the judged sheet with the key into the scored review")
    sc.add_argument("--registration", required=True)
    sc.add_argument("--sheet-dir", required=True, help="the sheet step's --out (its key and sheet_meta.json)")
    sc.add_argument("--verdicts", required=True, help="the judged sheet: .csv (as the sheet step wrote it) or "
                                                      ".jsonl ({item, verdict} per line)")
    sc.add_argument("--write", default=None, help="the scored review (default <sheet dir>/scored_review.json)")
    return ap.parse_args(argv)


def check_holdout_code(reg: Dict[str, Any]) -> None:
    """The review of a holdout run is part of the holdout: built and scored only on the
    registration's frozen code, exactly (measure_search_recall.check_exact_code)."""
    ss.check_holdout_registration(reg)
    cli.check_exact_code(reg["freeze"]["dev_commit"])


def review_guard(reg: Dict[str, Any]) -> Dict[str, Any]:
    rules = [r for r in ss.decision_rules(reg) if r["kind"] == "review"]
    if not rules:
        raise sr.HarnessError("the registration has no review guard (a guard of kind 'review')")
    return rules[0]


# --- the sheet -----------------------------------------------------------------------------------

def load_run_for_sheet(run_dir: str, reg: Dict[str, Any], reg_id: str) -> Tuple[Dict[str, Any], bool]:
    """(the run, whether it is this registration's holdout run). A holdout run must be this
    registration's, complete and recorded (decide_search_recall.load_run); a run with no
    holdout.json is read as a trial when its run.json drew the unrestricted subsample as the
    registration does, so the sheet is the one a holdout run of the registration would give.
    A holdout run's sheet is built only on the frozen code (check_holdout_code); a trial's on any."""
    if os.path.isfile(os.path.join(run_dir, "holdout.json")):
        check_holdout_code(reg)
        return dsr.load_run(run_dir, reg, reg_id), True
    definition = (cli.read_json(os.path.join(run_dir, "run.json")) if os.path.isfile(os.path.join(run_dir, "run.json"))
                  else {}).get("definition") or {}
    if definition.get("split") == sr.SPLIT_HOLDOUT:
        raise sr.HarnessError(f"{run_dir} is a holdout run with no holdout.json: it was refused or never finished")
    differ = [k for k in ("seed", "rank_sample") if definition.get(k) != reg[k]]
    if differ:
        raise sr.HarnessError(f"{run_dir} drew its unrestricted searches otherwise than the registration "
                              f"({', '.join(differ)} differ): its rows are not the ones the guard would judge")
    return dsr.load_run_files(run_dir, reg), False


#: A corpus page's uid, ``IE<volume>_P<page>_FL<leaf>``: its volume and its page within the volume.
_UID_ADDRESS_RE = re.compile(r"(?:^|_)(IE\d+)_P(\d+)_")


def uid_address(uid: str) -> Tuple[Optional[int], Optional[str]]:
    """(page, volume) of a page's uid, both or neither. The link needs both: a multi-volume
    manuscript numbers its pages per volume, and /browse given a page alone opens that page of
    the first volume that has it (shared/search_engine.py::get_browse_page)."""
    match = _UID_ADDRESS_RE.search(uid) if isinstance(uid, str) else None
    return (int(match.group(2)), match.group(1)) if match else (None, None)


def split_snippet(snippet: str) -> Tuple[str, str, str]:
    """(matched text, its line, the whole snippet on one line) of the engine's snippet, whose
    match is marked between '*' (shared/search_engine.py::_highlight_by_span)."""
    snippet = snippet or ""
    line = next((ln for ln in snippet.split("\n") if "*" in ln), snippet.replace("\n", " / ")).strip()
    matched = line.split("*")[1] if line.count("*") >= 2 else ""
    return matched, line, snippet.replace("\n", " ‖ ").strip()


def build_sheet(rule: Dict[str, Any], run: Dict[str, Any]) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]],
                                                                    List[str], int]:
    """(sheet rows, key rows, the words, rows with no stored snippet). Items are numbered in the
    order of sha256("<sheet_seed>|<word>|<uid>|<matched>"), so the order follows from the seed and
    the items alone and tells nothing of the configurations."""
    from shared.web_links import web_browse_url
    rows_of = dsr.run_rows(rule, run)
    items: Dict[Tuple[str, str, str], Dict[str, Any]] = {}
    key_rows: List[Tuple[Tuple[str, str, str], str, int]] = []
    textless = 0
    for word in sorted(rows_of):
        for mode in rule["pair"]:
            o = rows_of[word][mode]
            top = o.get("top_uids") or []
            snippets = o.get("top_snippets")
            if snippets is None:
                textless += min(rule["rows_per_word"], len(top))
            for rank in range(1, min(rule["rows_per_word"], len(top)) + 1):
                uid = top[rank - 1]
                matched, line, context = split_snippet((snippets or [""] * len(top))[rank - 1])
                key = (word, uid, matched)
                if key not in items:
                    sys_id = (o.get("top_sys_ids") or [""] * len(top))[rank - 1]
                    page, volume = uid_address(uid)
                    link = web_browse_url(sys_id, page, volume) if sys_id and page else None
                    items[key] = {"word": word, "matched": matched, "line": line, "context": context,
                                  "shelfmark": (o.get("top_shelfmarks") or [""] * len(top))[rank - 1],
                                  "page_link": link or ""}
                key_rows.append((key, mode, rank))
    seed = rule["sheet_seed"]
    order = sorted(items, key=lambda k: hashlib.sha256(f"{seed}|{k[0]}|{k[1]}|{k[2]}".encode("utf-8")).hexdigest())
    ids = {k: f"R{i + 1:04d}" for i, k in enumerate(order)}
    sheet = [dict({"item": ids[k]}, **items[k], verdict="", note="") for k in order]
    key = [{"item": ids[k], "word": k[0], "mode": mode, "rank": rank, "uid": k[1]} for k, mode, rank in key_rows]
    return sheet, key, sorted(rows_of), textless


def write_sheet(out: str, reg: Dict[str, Any], reg_id: str, run_dir: str) -> Dict[str, Any]:
    rule = review_guard(reg)
    run, holdout = load_run_for_sheet(run_dir, reg, reg_id)
    sheet, key, words, textless = build_sheet(rule, run)
    os.makedirs(out, exist_ok=True)
    with open(os.path.join(out, "sheet.csv"), "w", encoding="utf-8-sig", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(SHEET_COLUMNS)
        for row in sheet:
            w.writerow([row[c] for c in SHEET_COLUMNS])
    with open(os.path.join(out, "key.jsonl"), "w", encoding="utf-8", newline="\n") as fh:
        for row in key:
            fh.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")
    meta = {"format": SHEET_FORMAT, "registration_id": reg_id, "guard": rule["id"], "pair": rule["pair"],
            "word_letters": rule["word_letters"], "rows_per_word": rule["rows_per_word"],
            "sheet_seed": rule["sheet_seed"], "words": words, "items": len(sheet), "key_rows": len(key),
            "rows_without_snippet": textless, "holdout_run": holdout, "run": os.path.abspath(run_dir),
            "inputs": {k: v for k, v in run["inputs"].items() if v},
            "sheet_sha256": dsr.sha256_of(os.path.join(out, "sheet.csv")),
            "key_sha256": dsr.sha256_of(os.path.join(out, "key.jsonl")),
            "verdicts": list(dsr.VERDICTS), "written": time.strftime("%Y-%m-%d %H:%M:%S"),
            "git_commit": cli.git_commit()}
    cli.write_json(os.path.join(out, "sheet_meta.json"), meta)
    cli.say(f"sheet: {len(words)} words of {rule['word_letters']} letters, {len(key)} rows of {', '.join(rule['pair'])}"
            f" pooled into {len(sheet)} items -> {os.path.join(out, 'sheet.csv')} (the key: key.jsonl, kept from "
            "the judges)")
    if not holdout:
        cli.say(f"note: {run_dir} is not a holdout run; this sheet is a trial of the guard")
    if textless:
        cli.say(f"note: {textless} row(s) have no stored snippet (the run was made before the harness stored them): "
                "the judges have the page's link only")
    return meta


# --- the score -----------------------------------------------------------------------------------

def read_verdicts(path: str) -> List[Dict[str, Any]]:
    if not os.path.isfile(path):
        raise sr.HarnessError(f"the judged sheet {path} is not a file")
    if path.lower().endswith(".jsonl"):
        try:
            return sr.read_jsonl(path)
        except json.JSONDecodeError as e:
            raise sr.HarnessError(f"the judged sheet {path} is not JSON lines ({e})") from e
    try:
        with open(path, encoding="utf-8-sig", newline="") as fh:
            return list(csv.DictReader(fh))
    except UnicodeDecodeError as e:
        raise sr.HarnessError(f"the judged sheet {path} is not UTF-8: save it as 'CSV UTF-8' ({e})") from e


def verdict_of(value: Any) -> Optional[str]:
    v = " ".join(str(value or "").split()).lower()
    v = VERDICT_ALIASES.get(v, v)
    return v if v in dsr.VERDICTS else None


def score(reg: Dict[str, Any], reg_id: str, sheet_dir: str, verdicts_path: str) -> Dict[str, Any]:
    rule = review_guard(reg)
    meta_path = os.path.join(sheet_dir, "sheet_meta.json")
    if not os.path.isfile(meta_path):
        raise sr.HarnessError(f"{sheet_dir} holds no sheet (no sheet_meta.json)")
    meta = cli.read_json(meta_path)
    for k, want in (("format", SHEET_FORMAT), ("registration_id", reg_id), ("guard", rule["id"])):
        if meta.get(k) != want:
            raise sr.HarnessError(f"the sheet's {k} is {meta.get(k)!r}, not {want!r}: it is not this guard's sheet")
    if meta.get("holdout_run"):
        check_holdout_code(reg)
    key_path = os.path.join(sheet_dir, "key.jsonl")
    if dsr.sha256_of(key_path) != meta.get("key_sha256"):
        raise sr.HarnessError(f"{key_path} is not the key the sheet step wrote (its sha256 differs)")
    key = sr.read_jsonl(key_path)
    words_of = {r["item"]: r["word"] for r in key}
    problems, verdict = [], {}
    for i, row in enumerate(read_verdicts(verdicts_path)):
        item = str(row.get("item") or "").strip()
        if item not in words_of:
            problems.append(f"line {i + 1}: item {item!r} is not the sheet's")
            continue
        if item in verdict:
            problems.append(f"{item}: judged twice")
            continue
        if row.get("word") not in (None, "") and row["word"] != words_of[item]:
            problems.append(f"{item}: its word is {row['word']!r}, the sheet's {words_of[item]!r} (rows moved?)")
        v = verdict_of(row.get("verdict"))
        if v is None:
            problems.append(f"{item}: verdict {row.get('verdict')!r} is not one of {', '.join(dsr.VERDICTS)}")
        verdict[item] = v
    unjudged = sorted(set(words_of) - set(verdict))
    if unjudged:
        problems.append(f"{len(unjudged)} item(s) not judged (e.g. {', '.join(unjudged[:5])})")
    if problems:
        raise sr.HarnessError("the judged sheet cannot be scored: " + "; ".join(problems[:8])
                              + (f" (and {len(problems) - 8} more)" if len(problems) > 8 else ""))
    rows = sorted(({"word": r["word"], "mode": r["mode"], "rank": r["rank"], "uid": r["uid"],
                    "verdict": verdict[r["item"]], "item": r["item"]} for r in key),
                  key=lambda r: (r["word"], rule["pair"].index(r["mode"]), r["rank"]))
    return {"format": dsr.REVIEW_FORMAT, "registration_id": reg_id, "guard": rule["id"], "words": meta["words"],
            "rows": rows, "sheet": {"sheet_sha256": meta.get("sheet_sha256"), "key_sha256": meta.get("key_sha256"),
                                    "verdicts_sha256": dsr.sha256_of(verdicts_path), "run": meta.get("run"),
                                    "holdout_run": meta.get("holdout_run")},
            "scored": time.strftime("%Y-%m-%d %H:%M:%S")}


def main(argv=None) -> int:
    args = parse_args(argv)
    try:
        reg, reg_id = ss.load_registration(args.registration)
        if args.step == "sheet":
            write_sheet(args.out, reg, reg_id, args.run)
            return EXIT_DONE
        review = score(reg, reg_id, args.sheet_dir, args.verdicts)
    except sr.HarnessError as e:
        print(f"REFUSED: {e}", file=sys.stderr, flush=True)
        return EXIT_REFUSED
    path = args.write or os.path.join(args.sheet_dir, "scored_review.json")
    cli.write_json(path, review)
    counts = {v: sum(1 for r in review["rows"] if r["verdict"] == v) for v in dsr.VERDICTS}
    cli.say(f"scored review: {len(review['rows'])} rows of {len(review['words'])} words ({counts}) -> {path}")
    return EXIT_DONE


if __name__ == "__main__":
    raise SystemExit(main())
