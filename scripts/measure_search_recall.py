# -*- coding: utf-8 -*-
"""Measure how much the word search modes find: the search recall harness.

Searches words and two-word phrases of scholarly editions (FGP, PGP) in each mode -- Exact,
Variants Basic / Extended / Maximum, Fuzzy -- and checks whether the page the edition is
placed on comes back. The method, what the numbers mean and how to read the files:
docs/guides/SEARCH_RECALL_HARNESS.md. The logic is scripts/search_recall.py and
scripts/search_recall_stats.py.

Needs the real index and sidecars, which only a machine with the full data has. Nothing is written
into the repository: everything goes under --out, and rerunning the same command resumes.

Usage:
  python scripts/measure_search_recall.py --out D:/recall/dev1 ^
      --fgp-db .../fgp_transcriptions.db --pgp-db .../pgp.db --nli-db .../nli_crossref.db ^
      [--index-dir <INDEX_DIR>] [--pages 600] [--limit 50]
  python scripts/measure_search_recall.py ... --split holdout --ledger L.jsonl --registration R.json
  (then: python scripts/decide_search_recall.py --registration R.json --run <out>)

Exit codes: 0 complete; 3 stopped early by --limit, --max-minutes or --max-rss-mb (rerun the
same command to continue); 2 refused (the message says why).
"""
from __future__ import annotations

import argparse
import json
import os
import pickle
import subprocess
import sys
import time
from collections import Counter, defaultdict
from dataclasses import asdict
from typing import List, Optional

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from scripts import search_recall as sr  # noqa: E402
from scripts import search_recall_stats as ss  # noqa: E402

EXIT_COMPLETE, EXIT_REFUSED, EXIT_STOPPED = 0, 2, 3
PROGRESS_EVERY = 25
#: The self-check: after this many words the HTR holds exactly, Exact must have found at least
#: SELF_CHECK_MIN of them, or the harness and the engine disagree about what a word is.
SELF_CHECK_AFTER = 30
SELF_CHECK_MIN = 0.5
#: Errors (not misses) above this share of a mode's queries stop the run.
MAX_ERROR_SHARE = 0.05
#: Placed pages the index does not hold, above this share of those looked at, stop the run.
MAX_MISSING_PAGES = 0.01
DEFAULTS = {"pages": 600, "seed": sr.DEFAULT_SEED, "rank_sample": 200, "rank_k": 50, "sources": "fgp,pgp",
            "query_timeout": 60.0, "resamples": 1000, "training_overlap": "unknown"}


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--out", required=True, help="directory for every output; refused inside the repository")
    ap.add_argument("--index-dir", default=None, help="the index directory (default: the installed one, "
                                                      "Config.INDEX_DIR)")
    ap.add_argument("--browse-map", default=None, help="default: <index-dir>/browse_map.pkl")
    ap.add_argument("--fgp-db", default=None)
    ap.add_argument("--pgp-db", default=None)
    ap.add_argument("--nli-db", default=None, help="the NLI crossref, which places FGP rows on their images")
    ap.add_argument("--sources", default=None, help="which editions are gold: fgp, pgp or both (default both)")
    ap.add_argument("--libraries-csv", default=os.path.join(ROOT, "libraries.csv"))
    ap.add_argument("--modes", default=None, help=f"default: {','.join(sr.MODES)}; also the candidates "
                                                  f"{','.join(sr.CANDIDATES)}, which need "
                                                  "GENIZAH_RECALL_HARNESS_CANDIDATES=1")
    ap.add_argument("--skip-modes", default=None, help="modes left out of the default set, e.g. variants_maximum")
    ap.add_argument("--split", default=sr.SPLIT_TUNE, choices=[sr.SPLIT_TUNE, sr.SPLIT_HOLDOUT])
    ap.add_argument("--pages", type=int, default=None, help="gold pages in a tune sample (default 600)")
    ap.add_argument("--seed", type=int, default=None, help=f"default {sr.DEFAULT_SEED}")
    ap.add_argument("--no-phrases", action="store_true", help="words only, no two-word phrases")
    ap.add_argument("--rank-sample", type=int, default=None,
                    help="queries also searched unrestricted, as the website shows them (default 200; 0: none)")
    ap.add_argument("--rank-k", type=int, default=None, help="rows shown by the unrestricted search (default 50)")
    ap.add_argument("--query-timeout", type=float, default=None,
                    help=f"seconds before a search is stopped (default {DEFAULTS['query_timeout']:g})")
    ap.add_argument("--limit", type=int, default=0, help="stop after this many queries in this run (0: no limit)")
    ap.add_argument("--max-minutes", type=float, default=0, help="stop cleanly after this long (0: no limit)")
    ap.add_argument("--max-rss-mb", type=int, default=4096, help="stop cleanly above this resident memory")
    ap.add_argument("--native-matching", action="store_true", default=None,
                    help="match generated patterns with stdlib re, as the Linux server does (faster, but a "
                         "long match cannot be stopped)")
    ap.add_argument("--resamples", type=int, default=None,
                    help=f"cluster-bootstrap resamples (default {DEFAULTS['resamples']})")
    ap.add_argument("--ledger", default=None, help="the evaluation ledger (shared/retrieval_eval.py)")
    ap.add_argument("--registration", default=None, help="the holdout question's registration file (JSON)")
    ap.add_argument("--another-look", action="store_true",
                    help="look at a registration's holdout slice again; recorded as look 2, 3, ...")
    ap.add_argument("--placement-audit", default=None,
                    help="placement_audit.csv with the verdicts a person marked (right / wrong)")
    ap.add_argument("--training-overlap", default=None, choices=sorted(ss.TRAINING_OVERLAP_LABELS),
                    help="whether the gold pages are in the transcription model's training data; every "
                         f"output carries the matching label (default {DEFAULTS['training_overlap']})")
    return ap.parse_args(argv)


def say(msg: str) -> None:
    print(msg, flush=True)


def check_out_dir(path: str) -> str:
    out = os.path.realpath(os.path.abspath(path))
    root = os.path.realpath(ROOT)
    if out == root or out.startswith(root + os.sep):
        raise sr.HarnessError(f"--out {path} is inside the repository; results go outside it")
    os.makedirs(out, exist_ok=True)
    return out


def git_commit() -> str:
    try:
        return subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True,
                              timeout=20).stdout.strip() or "unknown"
    except (OSError, subprocess.SubprocessError):
        return "unknown"


def _git(repo: str, *args: str) -> Optional[str]:
    """git's output in *repo*, or None when it fails or git is not available."""
    try:
        out = subprocess.run(["git", *args], cwd=repo, capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.SubprocessError):
        return None
    return out.stdout if out.returncode == 0 else None


def head_commit(repo: str = ROOT) -> Optional[str]:
    out = _git(repo, "rev-parse", "HEAD")
    return out.strip() if out else None


def resolve_commit(commit: str, repo: str = ROOT) -> Optional[str]:
    """The full id of *commit* (a short id resolved) in *repo*, or None when it is not one there."""
    out = _git(repo, "rev-parse", "--verify", "--quiet", f"{commit}^{{commit}}")
    return out.strip() if out else None


def changed_tracked_files(repo: str = ROOT) -> Optional[List[str]]:
    """The tracked files with changes (staged or not) in *repo*; None when git cannot tell."""
    out = _git(repo, "status", "--porcelain", "--untracked-files=no")
    if out is None:
        return None
    return [line[3:].strip() for line in out.splitlines() if line.strip()]


def check_exact_code(commit: str, repo: str = ROOT) -> None:
    """A holdout run, its review and its decision run only on the code the registration was
    frozen with: HEAD exactly freeze.dev_commit (a short id resolved, full ids compared), and no
    change to a tracked file. Untracked files are not the code and are not looked at."""
    full = resolve_commit(commit, repo)
    if full is None:
        raise sr.HarnessError(f"freeze.dev_commit {commit} is not a commit of this repository (fetch it), or git is "
                              "not available")
    head = head_commit(repo)
    if head != full:
        raise sr.HarnessError(f"this checkout is at {head}, not freeze.dev_commit {full}: a holdout run, its review "
                              f"and its decision run only on the frozen code. Check out {full}.")
    changed = changed_tracked_files(repo)
    if changed is None:
        raise sr.HarnessError("git cannot say whether the tracked files have changes: the frozen code cannot be "
                              "checked")
    if changed:
        raise sr.HarnessError(f"tracked files have changes: {', '.join(changed[:10])}"
                              + (f" and {len(changed) - 10} more" if len(changed) > 10 else "")
                              + f". A holdout run, its review and its decision run only on freeze.dev_commit {full} "
                              "as committed.")


def check_index(registered: dict, identity: dict) -> None:
    """Refuse an index other than the registered one: its meta.json's sha256, its documents and
    its format."""
    got = {"meta_json_sha256": (identity.get("meta_json") or {}).get("sha256"),
           "num_docs": identity.get("num_docs"),
           "format": (identity.get("format") or {}).get("format")}
    differ = [f"{k} {got[k]!r}, registered {registered[k]!r}" for k in ss.INDEX_KEYS if got[k] != registered[k]]
    if differ:
        raise sr.HarnessError(f"the index at {identity.get('index_dir')} is not the registered one: "
                              f"{'; '.join(differ)}")


def open_engine(index_dir):
    """The engine a research worker opens: the main index, no My Library, no editions."""
    from shared.config import Config
    if index_dir:
        Config.INDEX_DIR = index_dir
        Config.BROWSE_MAP = os.path.join(index_dir, "browse_map.pkl")
    from shared.metadata_manager import MetadataManager
    from shared.search_engine import SearchEngine
    from shared.variants import VariantManager
    meta = MetadataManager()
    meta._load_heavy_caches_bg()      # as shared/research_worker.py::run_query, before searching
    return SearchEngine(meta, VariantManager(), worker_mode=True, open_local=False)


def rss_mb() -> float:
    try:
        import psutil
        return psutil.Process().memory_info().rss / 2 ** 20
    except Exception:
        return 0.0


def load_libraries(path: str) -> dict:
    """sys_id -> (library code, first shelfmark) from libraries.csv; empty, with a warning, when
    absent."""
    import csv
    if not path or not os.path.isfile(path):
        say(f"warning: no libraries.csv at {path}; the library stratum is 'unknown'")
        return {}
    out = {}
    with open(path, encoding="utf-8", newline="") as fh:
        for row in csv.reader(fh):
            if len(row) > 3 and row[0].strip():
                out[row[0].strip()] = (row[3].strip() or "unknown", row[2].split("|")[0].strip())
    return out


def write_json(path: str, value) -> None:
    tmp = path + ".part"
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(value, fh, ensure_ascii=False, indent=1, sort_keys=True)
    os.replace(tmp, path)


def read_json(path: str):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


# --- arguments, the holdout registration and the inputs -------------------------------------------

def resolve(args) -> None:
    """Fill in the defaults; for a holdout run, take them from the registration and refuse any
    argument given that differs from it. A holdout registration must also fix the search
    conditions (time limit, matching route), the training-overlap label and the bootstrap's
    resamples, give a decision the harness can compute (search_recall_stats.decision_rules), and
    be frozen on a commit this code descends from; it may name a candidate configuration only
    while the candidates' switch is on. The index is checked once it is open (check_index)."""
    names = [m.strip() for m in (args.modes or ",".join(sr.MODES)).split(",") if m.strip()]
    skip = {m.strip() for m in (args.skip_modes or "").split(",") if m.strip()}
    unknown = skip - set(sr.MODES)
    if unknown:
        raise sr.HarnessError(f"--skip-modes names unknown modes: {', '.join(sorted(unknown))}")
    mode_names = [m for m in names if m not in skip]
    if not mode_names:
        raise sr.HarnessError("no mode left to measure")
    args.registration_data, args.registration_id = None, None
    if args.split != sr.SPLIT_HOLDOUT:
        if args.registration or args.another_look:
            raise sr.HarnessError("--registration and --another-look belong to --split holdout")
        args.pages = args.pages if args.pages is not None else DEFAULTS["pages"]
        args.seed = args.seed if args.seed is not None else DEFAULTS["seed"]
        args.rank_sample = args.rank_sample if args.rank_sample is not None else DEFAULTS["rank_sample"]
        args.rank_k = args.rank_k if args.rank_k is not None else DEFAULTS["rank_k"]
        args.source_list = [s.strip() for s in (args.sources or DEFAULTS["sources"]).split(",") if s.strip()]
        args.query_timeout = args.query_timeout if args.query_timeout is not None else DEFAULTS["query_timeout"]
        args.native_matching = bool(args.native_matching)
        args.resamples = args.resamples if args.resamples is not None else DEFAULTS["resamples"]
        args.training_overlap = args.training_overlap or DEFAULTS["training_overlap"]
        args.configs = sr.mode_configs(mode_names)
        return
    if not args.ledger or not args.registration:
        raise sr.HarnessError("--split holdout needs --ledger and --registration: an unregistered or unledgered "
                              "holdout run is unaccountable")
    reg, reg_id = ss.load_registration(args.registration)
    ss.check_holdout_registration(reg)
    check_exact_code(reg["freeze"]["dev_commit"])
    differ = []
    if args.pages is not None:
        differ.append("--pages (the holdout sample is the registered slice)")
    if args.seed is not None and args.seed != reg["seed"]:
        differ.append("--seed")
    if args.no_phrases and reg["phrases"]:
        differ.append("--no-phrases")
    if args.rank_sample is not None and args.rank_sample != reg["rank_sample"]:
        differ.append("--rank-sample")
    if args.rank_k is not None and args.rank_k != reg["rank_k"]:
        differ.append("--rank-k")
    if args.sources is not None and [s.strip() for s in args.sources.split(",") if s.strip()] != reg["sources"]:
        differ.append("--sources")
    if args.query_timeout is not None and float(args.query_timeout) != float(reg["query_timeout_s"]):
        differ.append(f"--query-timeout (registered {reg['query_timeout_s']:g} s)")
    if args.native_matching is not None and bool(args.native_matching) != reg["native_matching"]:
        differ.append(f"--native-matching (registered {'on' if reg['native_matching'] else 'off'})")
    if args.training_overlap is not None and args.training_overlap != reg["training_overlap"]:
        differ.append(f"--training-overlap (registered {reg['training_overlap']})")
    if args.resamples is not None and args.resamples != reg["resamples"]:
        differ.append(f"--resamples (registered {reg['resamples']})")
    known = {c.config_id: c for c in sr.mode_configs(sr.MODES)}
    candidate_ids = {cid: name for name, cid in sr.CANDIDATES.items()}
    named = [cid for cid in reg["configs"] if cid in candidate_ids]
    if named:
        from shared.fuzzy_profiles import SWITCH_ENV, switch_on
        if not switch_on():
            raise sr.HarnessError(f"the registration names the candidate configuration(s) {', '.join(named)}, which "
                                  f"are measured only with {SWITCH_ENV}=1 (docs/guides/SEARCH_RECALL_HARNESS.md, "
                                  "'Candidate modes'); set it to run this registration")
        known.update({c.config_id: c for c in sr.mode_configs([candidate_ids[cid] for cid in named])})
    if args.modes is not None or args.skip_modes is not None:
        if [c.config_id for c in sr.mode_configs(mode_names)] != list(reg["configs"]):
            differ.append("--modes / --skip-modes")
    missing = [cid for cid in reg["configs"] if cid not in known]
    if missing:
        raise sr.HarnessError(f"the registration names configurations the modes no longer have: {missing} "
                              "(a website default changed)")
    if differ:
        raise sr.HarnessError(f"arguments differ from the registration {args.registration}: {', '.join(differ)}")
    args.seed, args.rank_sample, args.rank_k = reg["seed"], reg["rank_sample"], reg["rank_k"]
    args.no_phrases = not reg["phrases"]
    args.source_list = list(reg["sources"])
    args.query_timeout, args.native_matching = float(reg["query_timeout_s"]), reg["native_matching"]
    args.training_overlap, args.resamples = reg["training_overlap"], reg["resamples"]
    args.configs = [known[cid] for cid in reg["configs"]]
    args.pages = reg["slice_pages"]
    args.registration_data, args.registration_id = reg, reg_id


def check_inputs(args, browse_map: str, injected_images: bool) -> None:
    """Every refusal that needs no index or sidecar read, before anything is written."""
    if args.pages < 1:
        raise sr.HarnessError("--pages must be at least 1")
    unknown = set(args.source_list) - {"fgp", "pgp"}
    if unknown or not args.source_list:
        raise sr.HarnessError(f"--sources takes fgp, pgp or both, not {args.source_list!r}")
    for kind, path, flag in (("fgp", args.fgp_db, "--fgp-db"), ("pgp", args.pgp_db, "--pgp-db")):
        if kind in args.source_list and (not path or not os.path.isfile(path)):
            raise sr.HarnessError(f"{flag} is required and must be a file (given {path!r}); "
                                  f"or leave {kind} out with --sources")
    if not os.path.isfile(browse_map):
        raise sr.HarnessError(f"no browse map at {browse_map}: the gold pages are placed with it")
    if "fgp" in args.source_list and not injected_images:
        if not args.nli_db:
            raise sr.HarnessError("--nli-db is required: without it no FGP row can be placed on its image")
        from shared.editions_indexer import check_nli_crossref
        try:
            check_nli_crossref(args.nli_db)
        except ValueError as e:
            raise sr.HarnessError(str(e)) from e


def index_identity(engine, index_dir: str, browse_map: str) -> dict:
    from shared.editions_indexer import file_fingerprint
    try:
        status = engine.index_format_status()
    except Exception as e:
        status = {"error": str(e)}
    return {"index_dir": index_dir, "num_docs": engine.searcher.num_docs,
            "meta_json": file_fingerprint(os.path.join(index_dir, "tantivy_db", "meta.json")),
            "format": status, "browse_map": file_fingerprint(browse_map)}


def gold_identity(args, browse_map: str) -> dict:
    from shared.edition_search_text import CLEANER_VERSION
    from shared.editions_indexer import BUILDER_VERSION, file_fingerprint
    return {"fgp": file_fingerprint(args.fgp_db) if "fgp" in args.source_list else None,
            "pgp": file_fingerprint(args.pgp_db) if "pgp" in args.source_list else None,
            "nli_crossref": file_fingerprint(args.nli_db) if args.nli_db else None,
            "browse_map": file_fingerprint(browse_map),
            "cleaner_version": CLEANER_VERSION, "builder_version": BUILDER_VERSION}


def run_definition(args, identity) -> dict:
    """What a run is: a directory holding another run is refused, never mixed into. Every
    argument that can change an outcome is here: the sample (split, seed, pages, phrases,
    sources, the registration), the modes with their settings, the unrestricted subsample and
    its rows, the search time limit and the matching route (each decides which searches are
    stopped), and the index and sidecars. Not here, since they change no outcome: the stop
    rules (--limit, --max-minutes, --max-rss-mb), the summary's own settings (--resamples,
    --placement-audit, --training-overlap) and the ledger's path."""
    return {"harness_version": sr.HARNESS_VERSION, "split": args.split, "seed": args.seed,
            "pages": args.pages, "phrases": not args.no_phrases, "sources": args.source_list,
            "rank_sample": args.rank_sample, "rank_k": args.rank_k,
            "configs": [asdict(c) for c in args.configs], "identity": identity,
            "registration_id": args.registration_id,
            "query_timeout_s": float(args.query_timeout), "native_matching": bool(args.native_matching)}


def ensure_run(out: str, definition: dict) -> dict:
    """The run's record: refused when this directory holds another run; each invocation's code
    commit appended, so a run resumed on other code says so (``invocations``). A holdout run (a
    registration's) resumes only on the commit that started it."""
    path = os.path.join(out, "run.json")
    invocation = {"started": time.strftime("%Y-%m-%d %H:%M:%S"), "git_commit": git_commit()}
    if os.path.exists(path):
        old = read_json(path)
        differ = sorted(k for k in definition if old.get("definition", {}).get(k) != definition[k])
        if differ:
            raise sr.HarnessError(
                f"{out} holds a different run (it differs in: {', '.join(differ)}). Use a new --out, "
                "or the same arguments and the same index and sidecars to resume it.")
        started_on = old.get("git_commit")
        if definition.get("registration_id") and (started_on != invocation["git_commit"]
                                                  or started_on in (None, "unknown")):
            raise sr.HarnessError(
                f"{out} is a holdout run started on commit {started_on}: it resumes only on the commit that "
                f"started it, and this checkout is at {invocation['git_commit']}. Check out {started_on} to "
                "finish it.")
        old.setdefault("invocations", []).append(invocation)
        write_json(path, old)
        commits = {i["git_commit"] for i in old["invocations"]} | {old.get("git_commit")}
        if len(commits - {None}) > 1:
            say(f"warning: this run was resumed on other code ({', '.join(sorted(c for c in commits if c))}); "
                "run.json lists each invocation")
        return old
    run = {"definition": definition, "created": invocation["started"], "git_commit": invocation["git_commit"],
           "invocations": [invocation],
           "rules": {
               "budget_cut": "a restricted search reads one manuscript's documents, far below the 50,000-"
                             "candidate cap, so its cut-off signal (one signal for the cap and the 8,000-form "
                             "variant budget in the engine) is read as the variant budget",
               "page_flag": "a page every sampled word of which is absent from its HTR is flagged "
                            "'possible_misplacement' and kept in the gold; the headline is also given without "
                            "flagged pages as a sensitivity estimate, not a bound",
               "placement_bound": "a bound on the recall of correctly placed pages is claimed only from a "
                                  "marked placement audit, at the upper limit of its error rate's interval",
               "overrun": sr.OVERRUN_RULE}}
    write_json(path, run)
    return run


# --- the gold and the sample ------------------------------------------------------------------------

def ensure_gold(out, args, browse_map, folio_images_for):
    gold_path = os.path.join(out, "gold.jsonl")
    meta_path = os.path.join(out, "gold_meta.json")
    if os.path.exists(gold_path) and os.path.exists(meta_path):
        meta = read_json(meta_path)
        return gold_path, meta
    say("gold: reading the editions and placing them on the index's pages ...")
    with open(browse_map, "rb") as fh:
        bmap = pickle.load(fh)
    fgp_db = args.fgp_db if "fgp" in args.source_list else None
    docs = sr.edition_documents(fgp_db=fgp_db, pgp_db=args.pgp_db if "pgp" in args.source_list else None,
                                browse_map=bmap, folio_images_for=folio_images_for)
    got = sr.collect_gold(docs, gold_path, genuzot_ids=sr.genuzot_rows(fgp_db), progress=say)
    meta = {"counts": got["counts"], "freq": dict(got["freq"]), "hash": got["hash"],
            "refused_pages": got["refused_pages"]}
    write_json(meta_path, meta)
    say(f"gold: {got['counts'].get('pages', 0):,} pages, hash {got['hash'][:16]}; "
        f"counts {json.dumps(got['counts'], sort_keys=True)}")
    return gold_path, meta


def page_image(bmap, folio_images_for, sys_id, page_uid):
    """The NLI image shown at a page (its place among the manuscript's pages, where there are as
    many images as pages), as 'image name (FGP image number)'; '' when it cannot be named."""
    if folio_images_for is None:
        return ""
    pages = sorted(bmap.get(str(sys_id)) or [], key=lambda p: p.get("p_num") or 0)
    idx = next((i for i, p in enumerate(pages) if p.get("uid") == page_uid), None)
    try:
        images = folio_images_for(str(sys_id)) or []
    except Exception:
        return ""
    if idx is None or len(images) != len(pages):
        return ""
    img = images[idx]
    return f"{img.get('image_name') or img.get('folio_label') or ''} ({img.get('fgp_image_number_id') or ''})"


def choose_pages(args, gold_path, gold_meta) -> dict:
    """The pages a sample is drawn from, decided from the gold alone (no transcription is read):
    the split's usable pages in seeded order and, for a holdout, the registered slice of them,
    after checking the gold is the registered one. The holdout guard runs on this, before
    anything is measured."""
    order_counts = Counter()
    order = sr.page_order(gold_path, args.split, args.seed, order_counts, gold_meta.get("refused_pages", ()))
    if args.split == sr.SPLIT_HOLDOUT:
        reg = args.registration_data
        if reg["gold_hash"] != gold_meta["hash"]:
            raise sr.HarnessError(f"the gold's hash {gold_meta['hash']} is not the registered {reg['gold_hash']}: "
                                  "the gold changed since the question was registered")
        candidates = ss.holdout_slice(order, reg["slice"], reg["slice_pages"])
        slice_info = {"slice": reg["slice"], "slice_pages": reg["slice_pages"],
                      "afforded": len(order) // reg["slice_pages"],
                      "page_uids": [uid for _h, uid, _s in candidates]}
        return {"order": order, "order_counts": order_counts, "candidates": candidates,
                "want": len(candidates), "slice": slice_info}
    if len(order) < args.pages:
        raise sr.HarnessError(f"the {args.split} split has {len(order):,} usable gold pages; {args.pages:,} "
                              "asked for. Lower --pages.")
    return {"order": order, "order_counts": order_counts, "candidates": order, "want": args.pages, "slice": None}


def ensure_sample(out, args, engine, gold_path, gold_meta, browse_map, folio_images_for, chosen):
    """The queries, measured on the chosen pages' transcriptions (their HTR classes, overlap and
    letter confusions), written once and reused on resume. For a holdout run this is called only
    after holdout_guard has recorded the slice as consumed."""
    sample_path = os.path.join(out, "sample.jsonl")
    meta_path = os.path.join(out, "sample_meta.json")
    if os.path.exists(sample_path) and os.path.exists(meta_path):
        queries = [sr.Query(**d) for d in sr.read_jsonl(sample_path)]
        return queries, read_json(meta_path)
    from shared.web_links import web_browse_url
    freq = Counter(gold_meta["freq"])
    total = sum(freq.values())
    libraries = load_libraries(args.libraries_csv)
    order, order_counts, slice_info = chosen["order"], chosen["order_counts"], chosen["slice"]
    candidates, want = chosen["candidates"], chosen["want"]
    say(f"sample: {len(order):,} usable gold pages in the {args.split} split; drawing "
        f"{'the registered slice' if slice_info else want}")
    with open(browse_map, "rb") as fh:
        bmap = pickle.load(fh)
    queries, audit_pool = [], []
    facts = Counter(order_counts)
    confusions, lang, overlap, tags = Counter(), Counter(), Counter(), Counter()
    pos, batch = 0, max(64, want // 2)
    while (slice_info or facts["pages"] < want) and pos < len(candidates):
        chunk = candidates[pos:pos + batch]
        pos += len(chunk)
        units = sr.units_for_pages(gold_path, {uid for _h, uid, _s in chunk})
        for _h, uid, sid in chunk:
            if not slice_info and facts["pages"] >= want:
                break
            facts["pages_checked"] += 1
            texts = sr.page_versions(engine, uid)
            if not texts:
                facts["pages_missing_in_index"] += 1
                missing = facts["pages_missing_in_index"]
                if missing >= 3 and missing > MAX_MISSING_PAGES * facts["pages_checked"]:
                    raise sr.HarnessError(f"{missing} of {facts['pages_checked']} placed pages are not in the index "
                                          f"(e.g. {uid}): the browse map and the index disagree.")
                continue
            versions = [sr.htr_tokens(t) for _src, t in texts]
            unit = sr.choose_unit(units[uid], args.seed)
            library, shelfmark = libraries.get(sid, ("unknown", ""))
            qs, page = sr.page_queries(unit, versions, freq, total, args.seed, phrases=not args.no_phrases,
                                       library=library)
            for t, n in (page.get("tags") or {}).items():
                tags[t] += n
            if not qs:
                facts["pages_without_words"] += 1
                continue
            facts["pages"] += 1
            if page.get("flag"):
                facts["pages_flagged_possible_misplacement"] += 1
            lang[page["lang"]] += 1
            overlap[page["overlap_band"]] += 1
            words, readings = sr.page_readings(unit, versions)
            sr.count_confusions(words, readings, confusions)
            queries.extend(qs)
            lines = [ln for ln in unit.text.splitlines() if ln.strip()][:2]
            audit_pool.append({"page_uid": uid, "sys_id": sid, "shelfmark": unit.shelfmark or shelfmark,
                               "page_number": unit.p_num, "image": page_image(bmap, folio_images_for, sid, uid),
                               "browse_url": web_browse_url(sid, unit.p_num) or "", "source": unit.kind,
                               "edition_id": unit.edition_id, "edition_first_lines": " / ".join(lines)})
    if not slice_info and facts["pages"] < want:
        raise sr.HarnessError(f"only {facts['pages']:,} of the {args.split} split's pages hold a query word; "
                              f"{want:,} asked for. Lower --pages. ({json.dumps(facts)})")
    if not queries:
        raise sr.HarnessError(f"the sample holds no query ({json.dumps(facts)})")
    sample_id = (f"search-recall:{args.split}:seed{args.seed}:pages{args.pages}:"
                 f"{'phrases' if not args.no_phrases else 'words'}:{gold_meta['hash'][:12]}"
                 + (f":slice{slice_info['slice']}" if slice_info else ""))
    meta = {"sample_id": sample_id, "facts": dict(facts), "queries": len(queries),
            "by_unit": dict(Counter(q.unit for q in queries)),
            "by_class": dict(Counter(f"{q.unit}:{q.strata['htr_class']}" for q in queries)),
            "tokens_by_tag": dict(tags), "lang_guess": dict(lang), "overlap_band": dict(overlap),
            "freq_cutpoints_per_million": {"rare_below": sr.RARE_BELOW, "common_from": sr.COMMON_FROM},
            "gold_tokens": total, "gold_hash": gold_meta["hash"], "slice": slice_info,
            "sample_pages": sorted({q.page_uid for q in queries})}
    with open(sample_path + ".part", "w", encoding="utf-8") as fh:
        for q in queries:
            fh.write(json.dumps(asdict(q), ensure_ascii=False) + "\n")
    os.replace(sample_path + ".part", sample_path)
    sr.write_confusions_csv(os.path.join(out, "confusions.csv"), confusions)
    ss.write_placement_audit(os.path.join(out, "placement_audit.csv"), ss.audit_pages(audit_pool, args.seed))
    write_json(meta_path, meta)
    say(f"sample: {len(queries):,} queries from {facts['pages']:,} pages ({json.dumps(meta['by_unit'])}); "
        f"{facts.get('pages_flagged_possible_misplacement', 0)} flagged as possibly misplaced")
    return queries, meta


def ranked_ids(queries, args) -> set:
    if args.rank_sample <= 0:
        return set()
    order = sorted(queries, key=lambda q: sr.seeded_hash(args.seed, "rank", q.query_id))
    return {q.query_id for q in order[:args.rank_sample]}


# --- the ledger ---------------------------------------------------------------------------------

def holdout_guard(out, args, slice_info):
    """Before anything is read from a holdout slice's transcriptions (choose_pages decided the
    slice from the gold alone). Every page of the slice is recorded in the ledger
    as consumed by this run. A run that would touch a page any earlier run consumed (this
    registration's or another's) is refused unless --another-look, and is then recorded and
    reported as look N (one more than the most any of its pages has been looked at). This
    directory's own run resumes. Returns (ledger, method, look)."""
    if args.split != sr.SPLIT_HOLDOUT:
        if args.ledger:
            return ss.recall_ledger(args.ledger), "search-recall/dev", None
        return None, None, None
    from shared.retrieval_eval import HoldoutReuse
    reg, reg_id = args.registration_data, args.registration_id
    ledger = ss.recall_ledger(args.ledger)
    method = f"search-recall/{reg_id}"
    pages = slice_info["page_uids"]
    path = os.path.join(out, "holdout.json")
    if os.path.exists(path):
        mine = read_json(path)
        if mine.get("registration_id") != reg_id:
            raise sr.HarnessError(f"{out} holds a holdout run for another registration ({mine.get('registration_id')})")
        if mine.get("recorded"):
            raise sr.HarnessError("this holdout run is complete and recorded in the ledger; nothing to resume")
        return ledger, method, mine["look"]
    seen = ledger.consumption_counts()
    earlier = max((seen.get(uid, 0) for uid in pages), default=0)
    if earlier and not args.another_look:
        touched = sum(1 for uid in pages if seen.get(uid))
        by = sorted({r for uid, regs in ledger.consumed().items() if uid in set(pages) for r in regs})
        raise sr.HarnessError(f"{touched} page(s) of this slice were already looked at (registration(s) "
                              f"{', '.join(by)}): a holdout page is looked at once; --another-look runs it again, "
                              "recorded and reported as a further look")
    look = earlier + 1
    try:
        ledger.reserve_all(configs=[(method, c.config_id) for c in args.configs], split=sr.SPLIT_HOLDOUT,
                           query_set=f"look{look}")
    except HoldoutReuse as e:
        raise sr.HarnessError(str(e)) from e
    ledger.consume(registration_id=reg_id, look=look, question=str(reg["question"]), pages=pages, out=out)
    write_json(path, {"registration_id": reg_id, "registration": reg, "look": look, "recorded": False,
                      "configs": [c.config_id for c in args.configs], "ledger": os.path.abspath(args.ledger)})
    return ledger, method, look


class Stopper:
    def __init__(self, args):
        self.args = args
        self.started = time.monotonic()
        self.worked = 0

    def reason(self):
        a = self.args
        if a.limit and self.worked >= a.limit:
            return f"--limit {a.limit} reached"
        if a.max_minutes and time.monotonic() - self.started >= a.max_minutes * 60:
            return f"--max-minutes {a.max_minutes} reached"
        if a.max_rss_mb and rss_mb() >= a.max_rss_mb:
            return f"resident memory {rss_mb():.0f} MB is above --max-rss-mb {a.max_rss_mb}"
        return None


def append(fh, record) -> None:
    fh.write(json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n")
    fh.flush()


class Tally:
    """Running counts per mode, for the gates and the progress line (no rescans)."""

    def __init__(self, configs, queries_by_id):
        self.queries_by_id = queries_by_id
        self.names = {c.config_id: c.name for c in configs}
        self.n = Counter()
        self.found = Counter()
        self.errors = Counter()
        self.first_error = {}
        self.exact_class = Counter()
        self.exact_class_found = Counter()

    def add(self, o):
        cid = o["config_id"]
        if o.get("error"):
            self.errors[cid] += 1
            self.first_error.setdefault(cid, o["error"])
            return
        self.n[cid] += 1
        self.found[cid] += 1 if o["found"] else 0
        q = self.queries_by_id.get(o["query_id"])
        if q is not None and q.unit == "word" and q.strata.get("htr_class") == "exact":
            self.exact_class[cid] += 1
            self.exact_class_found[cid] += 1 if o["found"] else 0

    def check(self):
        """The run stops when its numbers would be wrong: Exact missing the words the HTR
        holds exactly (the harness and the engine disagree about a word, or the pages are not
        the ones the editions name), or too many errors."""
        for cid, name in self.names.items():
            tried = self.n[cid] + self.errors[cid]
            if tried >= 40 and self.errors[cid] > MAX_ERROR_SHARE * tried:
                raise sr.HarnessError(f"{cid}: {self.errors[cid]} of {tried} searches failed "
                                      f"(e.g. {self.first_error[cid]})")
            if name == "exact" and self.exact_class[cid] >= SELF_CHECK_AFTER:
                if self.exact_class_found[cid] < SELF_CHECK_MIN * self.exact_class[cid]:
                    raise sr.HarnessError(
                        f"Exact found only {self.exact_class_found[cid]} of {self.exact_class[cid]} words the "
                        "HTR page holds exactly: the harness and the engine disagree about what a word is, "
                        "or the pages are not the ones the editions name. outcomes.jsonl and sample.jsonl "
                        "show which; nothing further is measured.")

    def found_line(self):
        return " | ".join(f"{self.names[cid]} {100 * self.found[cid] / self.n[cid]:.0f}%"
                          for cid in self.names if self.n[cid])


def progress_line(done, total, started, tally):
    rate = done / max((time.monotonic() - started) / 60, 1e-9)
    left = (total - done) / rate if rate else 0
    say(f"[{done:>6}/{total} queries] {rate:.1f}/min  ETA {int(left // 60)}h{int(left % 60):02d}m  "
        f"RSS {rss_mb():.0f} MB  found (unweighted): {tally.found_line()}")


# --- the summary ------------------------------------------------------------------------------------

def judge_factory(gold_path, split, queries_by_id, ranked_done, refused=()):
    """judge(query_id, uid) for the gold-judged precision: a returned page that is a usable gold
    page of this split -- with page_order's exclusions, so never a page where two texts of one
    source land nor one *refused* by the text checks -- and never the query's own page, whose
    edition covers JUDGE_MIN_COVERAGE of the
    HTR page's letters, judged by whether its edition holds the query as written: its words in
    order, with no match across an excluded token or a part break (GoldUnit.word_sequence)."""
    wanted = {}
    for o in ranked_done.values():
        for uid, letters in zip(o.get("top_uids") or (), o.get("top_htr_letters") or ()):
            if uid:
                wanted[uid] = max(wanted.get(uid, 0), letters)
    pages = defaultdict(list)
    letters = Counter()
    usable = {uid for _h, uid, _s in sr.page_order(gold_path, split, 0, None, refused)} if wanted else set()
    for unit in sr.read_gold(gold_path) if wanted else ():
        if unit.page_uid not in wanted or unit.page_uid not in usable:
            continue
        pages[unit.page_uid].append(unit.word_sequence())
        letters[unit.page_uid] = max(letters[unit.page_uid], sr.hebrew_letters(unit.text))

    def judge(qid, uid):
        q = queries_by_id.get(qid)
        if q is None or uid == q.page_uid or uid not in pages:
            return None
        htr = wanted.get(uid) or 0
        if not htr or letters[uid] / htr < sr.JUDGE_MIN_COVERAGE:
            return None
        words = q.text.split()
        return any(sr.contains_query(seq, words) for seq in pages[uid])
    return judge


def paired_dump(path, configs, done, queries_by_id):
    """The outcomes for scripts/analyze_paired_outcomes.py: only queries every mode answered
    without an error, so the pairs are complete and an error is never read as a miss. That
    script weighs every query alike; the weighted paired comparisons are summary.json's."""
    by_q = defaultdict(dict)
    for (cid, qid), o in done.items():
        by_q[qid][cid] = o
    ids = [c.config_id for c in configs]
    with open(path, "w", encoding="utf-8") as fh:
        for qid in sorted(by_q):
            row = by_q[qid]
            if all(cid in row and not row[cid].get("error") for cid in ids):
                for cid in ids:
                    o = row[cid]
                    q = queries_by_id.get(qid)
                    fh.write(json.dumps({"config_id": cid, "query_id": qid, "rank": o["rank"],
                                         "n_returned": o["n_returned"], "seconds": o["seconds"],
                                         "strata": o["strata"], "weight": q.weight if q else 1},
                                        ensure_ascii=False, sort_keys=True) + "\n")


def write_summary(out, args, run, queries, sample_meta, gold_meta, restricted_done, ranked_done, gold_path,
                  complete, stop_reason, placement, look, overruns=None):
    queries_by_id = {q.query_id: q for q in queries}
    judge = judge_factory(gold_path, args.split, queries_by_id, ranked_done, gold_meta.get("refused_pages", ()))
    per_config = {}
    for cfg in args.configs:
        r_outs = [o for (cid, _q), o in restricted_done.items() if cid == cfg.config_id]
        k_outs = [o for (cid, _q), o in ranked_done.items() if cid == cfg.config_id]
        restricted_by_q = {o["query_id"]: o for o in r_outs}
        restricted = ss.summarize_restricted(r_outs, queries_by_id, resamples=args.resamples, seed=args.seed)
        per_config[cfg.config_id] = {
            "mode": cfg.name, "engine_mode": cfg.engine_mode, "settings": cfg.settings,
            "restricted": restricted,
            "placement_bound": ss.placement_bounds(restricted["words"]["all"], placement),
            "ranked": (ss.summarize_ranked(k_outs, restricted_by_q, queries_by_id, judge, k=args.rank_k,
                                           resamples=args.resamples, seed=args.seed) if k_outs else None)}
    holdout_order = sr.page_order(gold_path, sr.SPLIT_HOLDOUT, args.seed, None, gold_meta.get("refused_pages", ()))
    summary = {"complete": complete, "stopped": stop_reason, "harness_version": sr.HARNESS_VERSION,
               "written": time.strftime("%Y-%m-%d %H:%M:%S"), "run": run, "gold": gold_meta["counts"],
               "gold_hash": gold_meta["hash"], "sample": sample_meta, "placement": placement,
               "holdout": ({"registration_id": args.registration_id, "registration": args.registration_data,
                            "look": look} if args.split == sr.SPLIT_HOLDOUT else None),
               "holdout_slices_afforded": {"slice_pages": ss.SLICE_PAGES,
                                           "slices": len(holdout_order) // ss.SLICE_PAGES,
                                           "holdout_pages": len(holdout_order)},
               "training_overlap": {"setting": args.training_overlap,
                                    "label": ss.TRAINING_OVERLAP_LABELS[args.training_overlap]},
               "native_matching": args.native_matching, "query_timeout_s": args.query_timeout,
               "overruns": overruns,
               "estimators": "page_weighted (headline): mean over pages of each page's mean outcome; "
                             "occurrence_weighted: each query weighted by the occurrences of its band on its page",
               "configs": per_config,
               "paired": ss.summarize_paired(args.configs, restricted_done, queries_by_id,
                                             resamples=args.resamples, seed=args.seed)}
    write_json(os.path.join(out, "summary.json"), summary)
    sr.write_queries_csv(os.path.join(out, "queries.csv"), queries, args.configs, restricted_done, ranked_done)
    paired_dump(os.path.join(out, "paired_restricted.jsonl"), args.configs, restricted_done, queries_by_id)
    paired_dump(os.path.join(out, "paired_ranked.jsonl"), args.configs, ranked_done, queries_by_id)
    return summary


def _fmt(est, key="page_weighted"):
    e = (est or {}).get(key) or {}
    if e.get("estimate") is None:
        return "-"
    ci = e.get("ci95")
    return f"{e['estimate']:.3f}" + (f" [{ci[0]:.2f},{ci[1]:.2f}]" if ci else "")


def print_table(summary):
    placement = summary["placement"]
    status = ("placement unaudited (no bound claimed)" if placement.get("status") != "audited" else
              f"placement error {placement['error_rate']:.3f} {placement['error_rate_wilson95']} "
              f"({placement['wrong']} wrong of {placement['right'] + placement['wrong']} checked)")
    look = (summary.get("holdout") or {}).get("look")
    say("")
    say(f"NOTE: {summary['training_overlap']['label']}")
    say(f"== words, restricted to their manuscript -- {status}" + (f" -- HOLDOUT look {look}" if look else ""))
    say(f"{'config':<26} {'n':>5}  {'page-weighted':<21} {'occurrence-weighted':<21} {'sensitivity*':<21} "
        + " ".join(f"{c:>6}" for c in sr.CLASSES) + f" {'p50 s':>7} {'p95 s':>7}")
    for cid, s in summary["configs"].items():
        r = s["restricted"]
        w = r["words"]
        by_class = w["strata"].get("htr_class", {})
        cells = []
        for c in sr.CLASSES:
            v = (by_class.get(c) or {}).get("page_weighted") or {}
            cells.append(f"{v['estimate']:>6.2f}" if v.get("estimate") is not None else f"{'-':>6}")
        say(f"{cid:<26} {w['all']['n_queries']:>5}  {_fmt(w['all']):<21} {_fmt(w['all'], 'occurrence_weighted'):<21} "
            f"{_fmt(w['sensitivity_without_flagged_pages']):<21} " + " ".join(cells)
            + f" {r['seconds_p50'] or '-':>7} {r['seconds_p95'] or '-':>7}")
        bound = s["placement_bound"]
        if bound.get("claimed"):
            say(f"{'':<26}        recall of correctly placed pages, page-weighted {bound['page_weighted']} "
                f"(at placement error {bound['p_upper']}); occurrence-weighted: {ss.NO_OCCURRENCE_BOUND}")
    say("* sensitivity estimate only, not a bound: the same figure without pages flagged as possibly misplaced")
    say("(recall by HTR class, page-weighted: of the words the page's HTR holds exactly, split, merged, one or two "
        "edits away, or not at all)")
    say("== phrases, restricted, page-weighted: " + "  ".join(
        f"{cid} {_fmt(s['restricted']['phrases']['all'])}" for cid, s in summary["configs"].items()))
    ranked = [(cid, s["ranked"]) for cid, s in summary["configs"].items() if s["ranked"]]
    if ranked:
        k = ranked[0][1]["k"]
        say(f"== words as a user gets them (unrestricted, first {k} rows; every miss counts), page-weighted:")
        for cid, rk in ranked:
            w = rk["words"]
            say(f"{cid:<26} recall@{k} {_fmt(w[f'user_recall@{k}'])}  causes {json.dumps(w['causes'], sort_keys=True)}")


def main(argv=None, *, engine_factory=None, folio_images_for=None) -> int:
    try:
        return run(parse_args(argv), engine_factory=engine_factory, folio_images_for=folio_images_for)
    except sr.HarnessError as e:
        print(f"REFUSED: {e}", file=sys.stderr, flush=True)
        return EXIT_REFUSED


def run(args, *, engine_factory=None, folio_images_for=None) -> int:
    resolve(args)
    out = check_out_dir(args.out)
    if args.index_dir is None:
        from shared.config import Config
        args.index_dir = Config.INDEX_DIR
    browse_map = args.browse_map or os.path.join(args.index_dir, "browse_map.pkl")
    check_inputs(args, browse_map, folio_images_for is not None)
    if folio_images_for is None and args.nli_db:
        from shared.nli_crossref_service import NliCrossrefService
        folio_images_for = NliCrossrefService(db_path=args.nli_db).get_folio_images
    say(f"modes: {', '.join(c.config_id for c in args.configs)}"
        + (f"; holdout registration {args.registration_id}" if args.registration_id else ""))

    engine = (engine_factory or open_engine)(args.index_dir)
    if engine is None or getattr(engine, "searcher", None) is None:
        raise sr.HarnessError(f"the index at {args.index_dir} did not open: nothing can be measured")
    if engine.searcher.num_docs == 0:
        raise sr.HarnessError(f"the index at {args.index_dir} holds no documents")
    identity = {"index": index_identity(engine, args.index_dir, browse_map),
                "gold_inputs": gold_identity(args, browse_map)}
    if args.registration_data is not None:
        check_index(args.registration_data["index"], identity["index"])
    run_info = ensure_run(out, run_definition(args, identity))

    gold_path, gold_meta = ensure_gold(out, args, browse_map, folio_images_for)
    chosen = choose_pages(args, gold_path, gold_meta)
    # The guard (and the consumption it records) comes before anything is read from the
    # transcriptions: a refused holdout run measures nothing and writes no sample.
    ledger, method, look = holdout_guard(out, args, chosen["slice"])
    queries, sample_meta = ensure_sample(out, args, engine, gold_path, gold_meta, browse_map, folio_images_for,
                                         chosen)
    queries_by_id = {q.query_id: q for q in queries}
    ranked = ranked_ids(queries, args)
    placement = {"status": "unaudited"}
    if args.placement_audit:
        placement = ss.read_placement_audit(args.placement_audit, set(sample_meta["sample_pages"]))

    r_path, k_path = os.path.join(out, "outcomes.jsonl"), os.path.join(out, "outcomes_ranked.jsonl")
    restricted_done = {(o["config_id"], o["query_id"]): o for o in sr.read_jsonl(r_path)}
    ranked_done = {(o["config_id"], o["query_id"]): o for o in sr.read_jsonl(k_path)}
    already = sum(1 for q in queries if all((c.config_id, q.query_id) in restricted_done for c in args.configs))
    say(f"run: {len(queries):,} queries, {already:,} already done, {len(ranked):,} also searched unrestricted"
        f" (first {args.rank_k} rows); timeout {args.query_timeout:g} s; native matching "
        f"{'on' if args.native_matching else 'off'}" + (f"; HOLDOUT look {look}" if look else "")
        + f"; training overlap {args.training_overlap}")
    if args.native_matching:
        say("note: with --native-matching a stdlib match cannot be stopped mid-match; --query-timeout then "
            "bounds a search only between matches")

    tally = Tally(args.configs, queries_by_id)
    for o in restricted_done.values():
        tally.add(o)
    tally.check()
    stopper = Stopper(args)
    stop_reason = None
    started = time.monotonic()
    o_path = os.path.join(out, "overruns.jsonl")
    dropped = sr.read_jsonl(o_path)
    once = {(r["kind"], r["config_id"], r["query_id"]) for r in dropped}
    dropped_now = 0

    def kept(o, kind, cfg, q) -> bool:
        """Store the outcome? Not on a search's first overrun of the limit (sr.OVERRUN_RULE):
        recorded in overruns.jsonl, it is run again by the next invocation."""
        nonlocal dropped_now
        if not sr.overran(o, args.query_timeout):
            return True
        if (kind, cfg.config_id, q.query_id) in once:
            o["overrun"] = True
            return True
        record = {"kind": kind, "config_id": cfg.config_id, "query_id": q.query_id, "seconds": o["seconds"],
                  "limit_s": sr.overrun_limit(args.query_timeout), "at": time.strftime("%Y-%m-%d %H:%M:%S")}
        with open(o_path, "a", encoding="utf-8") as of:
            append(of, record)
        dropped.append(record)
        once.add((kind, cfg.config_id, q.query_id))
        dropped_now += 1
        return False

    with open(r_path, "a", encoding="utf-8") as rf, open(k_path, "a", encoding="utf-8") as kf:
        for q in queries:
            todo = [c for c in args.configs if (c.config_id, q.query_id) not in restricted_done]
            todo_k = [c for c in args.configs if q.query_id in ranked and (c.config_id, q.query_id) not in ranked_done]
            if not todo and not todo_k:
                continue
            stop_reason = stopper.reason()
            if stop_reason:
                break
            for cfg in todo:
                o = sr.restricted_outcome(engine, cfg, q, timeout=args.query_timeout, native=args.native_matching)
                if not kept(o, "restricted", cfg, q):
                    continue
                restricted_done[(cfg.config_id, q.query_id)] = o
                append(rf, o)
                tally.add(o)
            for cfg in todo_k:
                o = sr.ranked_outcome(engine, cfg, q, k=args.rank_k, timeout=args.query_timeout,
                                      native=args.native_matching)
                if not kept(o, "ranked", cfg, q):
                    continue
                ranked_done[(cfg.config_id, q.query_id)] = o
                append(kf, o)
            stopper.worked += 1
            tally.check()
            if stopper.worked % PROGRESS_EVERY == 0:
                progress_line(stopper.worked, len(queries) - already, started, tally)

    complete = all((c.config_id, q.query_id) in restricted_done for c in args.configs for q in queries) and all(
        (c.config_id, qid) in ranked_done for c in args.configs for qid in ranked)
    if dropped_now and not stop_reason:
        stop_reason = (f"{dropped_now} search(es) took longer than {sr.overrun_limit(args.query_timeout):g} s and "
                       "were not stored (overruns.jsonl); the next invocation runs them again")
    overruns = sr.overrun_counts(dropped, restricted_done, ranked_done, args.query_timeout)
    run_info["overruns"] = overruns
    write_json(os.path.join(out, "run.json"), run_info)
    summary = write_summary(out, args, run_info, queries, sample_meta, gold_meta, restricted_done, ranked_done,
                            gold_path, complete, stop_reason, placement, look, overruns)
    print_table(summary)
    say(sr.overrun_line(overruns))
    say(f"gold hash {gold_meta['hash']}; the holdout split affords "
        f"{summary['holdout_slices_afforded']['slices']} slice(s) of {ss.SLICE_PAGES} pages")
    marker = os.path.join(out, "ledger_recorded.json")
    if complete and ledger is not None and not os.path.exists(marker):
        query_set = f"look{look}" if look else f"search-recall:{args.split}"
        for cfg in args.configs:
            s = summary["configs"][cfg.config_id]
            ledger.record(method=method, policy_id=cfg.config_id, split=args.split, query_set=query_set,
                          summary={"sample_id": sample_meta["sample_id"], "out": out, "look": look,
                                   "registration_id": args.registration_id, "placement": placement,
                                   "placement_bound": s["placement_bound"],
                                   "training_overlap": summary["training_overlap"],
                                   "words": s["restricted"]["words"]["all"],
                                   "words_sensitivity_without_flagged":
                                       s["restricted"]["words"]["sensitivity_without_flagged_pages"],
                                   "ranked_words": (s["ranked"] or {}).get("words")},
                          strata=s["restricted"]["words"]["strata"])
        if args.split == sr.SPLIT_HOLDOUT:
            path = os.path.join(out, "holdout.json")
            write_json(path, dict(read_json(path), recorded=True))
        write_json(marker, {"ledger": os.path.abspath(args.ledger), "method": method, "query_set": query_set})
        say(f"ledger: recorded {len(args.configs)} config(s) in {args.ledger}")
    if not complete:
        say(f"stopped: {stop_reason or 'incomplete'}; rerun the same command to continue")
        return EXIT_STOPPED
    say(f"complete: {out}")
    return EXIT_COMPLETE


if __name__ == "__main__":
    raise SystemExit(main())
