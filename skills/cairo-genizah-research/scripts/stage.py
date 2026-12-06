"""Staged phrase discovery orchestrator.

The model in SKILL.md authors 2-4 distinctive phrases from the user's query,
then invokes `python scripts/stage.py --phrase A --phrase B --phrase C ...`.
This script:
  1. Calls /api/search once per phrase (sequentially, throttle-respecting).
  2. Merges results by uid (by locator.sys_id for the title, shelfmark and
     catalog results, which name a manuscript and have an empty uid); counts
     how many phrases each matched. A text result whose page cannot be told
     (uid null) is kept as its own candidate, never merged.
  3. Assigns tier A (>=3 phrases), B (2), C (1). A phrase found on a page
     only in a translation (its `sources` all `*_translation`) is not a phrase
     of the manuscript: it is listed apart and never counted; a page found
     only that way gets tier T, after C.
  4. Sorts: phrase count desc, then score desc.
  5. Emits merged candidate list as JSON to stdout.

The model then picks top-N (default 10) and invokes browse.py per candidate.
"""
from __future__ import annotations
import argparse
import json
import sys
from typing import Any

try:
    from . import _config
    from .search import (
        _METADATA_MODES, SEARCH_MODES, add_text_options, call_search, merge_criteria)
except ImportError:
    import os
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)) + "/..")
    from scripts.search import (  # type: ignore
        _METADATA_MODES, SEARCH_MODES, add_text_options, call_search, merge_criteria)
    from scripts import _config  # type: ignore


def _merge_key(item: dict, search_mode: str) -> str | None:
    """The key results are merged by: the page uid; for a title, shelfmark or
    catalog result (one per manuscript, `uid` empty), its `locator.sys_id`.

    None for a text result with no uid: a match the server could not place on
    a page (docs/SEARCH_API.md, `uid`), whose locator is only the manuscript's
    first page. Two of those in one manuscript may be different places, so
    they are never merged by sys_id.
    """
    uid = item.get("uid")
    if uid:
        return uid
    if search_mode not in _METADATA_MODES:
        return None
    sys_id = (item.get("locator") or {}).get("sys_id")
    return f"sys_id:{sys_id}" if sys_id else None


def translation_only(item: dict) -> bool:
    """Did this result match only in a translation? Its `sources` (what matched on
    the page, docs/SEARCH_API.md) are all FGP or PGP translations: a modern
    translation, not the manuscript's words."""
    sources = item.get("sources") or []
    return bool(sources) and all(str(s).endswith("_translation") for s in sources)


def merge_results(per_phrase_results: list[list[dict]],
                  search_mode: str = "exact") -> list[dict]:
    """Merge multiple /api/search result lists by uid (by sys_id for the title,
    shelfmark and catalog modes, whose results have no uid).

    A text result with no uid that names a manuscript is kept as its own
    candidate (one phrase), never merged; an item that names nothing is skipped.
    Returns merged candidates with `_phrase_count`, `_matched_phrases`, `_tier`
    set, sorted by phrase count desc then score desc. A result that matched only
    in a translation (translation_only) adds its snippet to
    `_translation_matches`, never to `_matched_phrases` or `_phrase_count`; a
    page with no other match gets tier T. A page first found in a translation
    takes the fields (edition, sources, snippet) of its first match in the
    manuscript's own text.
    """
    by_uid: dict[str, dict] = {}
    for p, phrase_results in enumerate(per_phrase_results):
        for i, item in enumerate(phrase_results):
            uid = _merge_key(item, search_mode)
            if not uid and (item.get("locator") or {}).get("sys_id"):
                uid = f"unplaced:{p}:{i}"
            if not uid:
                continue
            if uid not in by_uid:
                by_uid[uid] = {**item, "_matched_phrases": [], "_phrase_count": 0,
                               "_translation_matches": []}
            elif not translation_only(item) and translation_only(by_uid[uid]):
                # The first match on this page was in a translation; this one is in the
                # manuscript's own text. Its fields lead (edition, version, sources, snippet),
                # so following the result reads the text that matched, not the translation.
                kept = {k: v for k, v in by_uid[uid].items() if k.startswith("_") or k == "score"}
                by_uid[uid] = {**item, **kept}
            if translation_only(item):
                by_uid[uid]["_translation_matches"].append(item.get("snippet", "") or "")
            else:
                by_uid[uid]["_matched_phrases"].append(item.get("snippet", "") or "")
                by_uid[uid]["_phrase_count"] += 1
            # Keep the highest score across phrase passes.
            existing = by_uid[uid].get("score") or 0.0
            new_score = item.get("score") or 0.0
            if new_score > existing:
                by_uid[uid]["score"] = new_score

    candidates = list(by_uid.values())
    for c in candidates:
        n = c["_phrase_count"]
        if n >= 3:
            c["_tier"] = "A"
        elif n == 2:
            c["_tier"] = "B"
        elif n == 1:
            c["_tier"] = "C"
        else:
            c["_tier"] = "T"

    candidates.sort(key=lambda c: (-c["_phrase_count"], -(c.get("score") or 0.0)))
    return candidates


def stage_search(
    phrases: list[str],
    *,
    search_mode: str = "exact",
    limit: int = 50,
    gap: int = 0,
    filters: dict | None = None,
    responsa_options: dict | None = None,
    sources: str | None = None,
    near_spellings: bool | None = None,
    include_translations: bool | None = None,
    cursor: str | None = None,
    base_url: str | None = None,
) -> dict[str, Any]:
    """Run /api/search once per phrase; merge by uid (or sys_id).

    Returns a dict {candidates: [...], errors: [...], warnings: [...], more: [...],
    phrase_count: N}.
    Errors per-phrase are collected; merging proceeds with whatever succeeded
    (report each failure inline and continue, as SKILL.md says). Each phrase's warnings
    (results_cut_off, editions_unavailable, ...) are kept with the phrase. ``more`` names
    each phrase with results past this page: its ``next_cursor`` and ``total``.

    *cursor* continues ONE phrase's search (a cursor is bound to its query): it is
    refused with more than one phrase.
    """
    per_phrase: list[list[dict]] = []
    errors: list[dict] = []
    warnings: list[dict] = []
    more: list[dict] = []
    if cursor is not None and len(phrases) != 1:
        return {"candidates": [], "errors": [{"phrase": None, "error": {
                    "code": "invalid_request",
                    "message": "a cursor continues one phrase's search: give exactly one --phrase"}}],
                "warnings": [], "more": [], "phrase_count": len(phrases)}
    for phrase in phrases:
        response = call_search(
            query=phrase,
            search_mode=search_mode,
            limit=limit,
            gap=gap,
            filters=filters,
            responsa_options=responsa_options,
            sources=sources,
            near_spellings=near_spellings,
            include_translations=include_translations,
            cursor=cursor,
            base_url=base_url,
        )
        if "error" in response:
            errors.append({"phrase": phrase, "error": response["error"]})
            per_phrase.append([])
            continue
        if response.get("warnings"):
            warnings.append({"phrase": phrase, "warnings": response["warnings"]})
        if response.get("next_cursor"):
            more.append({"phrase": phrase, "next_cursor": response["next_cursor"],
                         "total": response.get("total")})
        per_phrase.append(response.get("results", []) or [])
    merged = merge_results(per_phrase, search_mode)
    return {"candidates": merged, "errors": errors, "warnings": warnings, "more": more,
            "phrase_count": len(phrases)}


def _main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description="Staged phrase discovery via /api/search fan-out + merge-by-uid"
    )
    p.add_argument(
        "--phrase", action="append", required=True,
        help="Repeat for each distinctive phrase (2-4 typical).",
    )
    p.add_argument(
        "--search-mode", default="exact",
        choices=sorted(SEARCH_MODES),
    )
    p.add_argument("--limit", type=int, default=50)
    p.add_argument("--gap", type=int, default=0)
    p.add_argument("--filters-json", default=None)
    p.add_argument(
        "--responsa-options-json", default=None, dest="responsa_options_json",
        help=('JSON responsa_options dict, e.g. \'{"variants":true,"ja":true}\' '
              '(only with --search-mode responsa)'),
    )
    add_text_options(p)
    p.add_argument("--cursor", default=None,
                   help="A phrase's next_cursor from 'more', with that one --phrase: its next page.")
    p.add_argument("--base-url", default=None)
    args = p.parse_args(argv)
    filters = json.loads(args.filters_json) if args.filters_json else None
    filters = merge_criteria(filters, args.criteria_json)
    responsa_options = (json.loads(args.responsa_options_json)
                        if args.responsa_options_json else None)
    result = stage_search(
        phrases=args.phrase,
        search_mode=args.search_mode,
        limit=args.limit,
        gap=args.gap,
        filters=filters,
        responsa_options=responsa_options,
        sources=args.sources,
        near_spellings=args.near_spellings,
        include_translations=args.include_translations,
        cursor=args.cursor,
        base_url=args.base_url,
    )
    json.dump(result, sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    _config.utf8_output()
    sys.exit(_main())
