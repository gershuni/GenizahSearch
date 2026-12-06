"""POST /api/search transport. Emits JSON envelope to stdout.

Usage: python search.py --query "ויאמר" --search-mode exact [--limit N]
                        [--gap N] [--library CUL,JTS] [--library-mode include|exclude]
                        [--filters-json '{"library":["CUL"],"library_filter_mode":"exclude"}']
                        [--criteria-json '{"style":{"values":["Square"]}}']
                        [--responsa-options-json '{"variants":true}']
                        [--sources all|editions|editions_translations|translations|automatic]
                        [--near-spellings] [--no-translations]
                        [--base-url URL]

The GENIZAH_API_BASE environment variable, when set, overrides --base-url.

Valid search_mode values: exact | variants | responsa | title | shelfmark | fuzzy | catalog
(The website's Extended level, variants_extended, runs only as a background job --
POST /api/search/jobs -- which this synchronous script does not use.)

- catalog searches the catalogue records' text (FJMS, PGP descriptions, library
  titles), not the manuscripts'. A hit says what a catalogue calls a manuscript,
  never what it reads. Only where /api/capabilities lists it in search_modes;
  elsewhere 400 catalog_unavailable. Takes near_spellings and include_translations.
- title takes near_spellings too; include_translations is catalog only.
- sources (all | editions | editions_translations | translations | automatic)
  chooses the texts searched where the server searches the scholarly editions: all
  reads the automatic transcriptions, the editions and, where the server holds them,
  the FGP and PGP translations. Every choice but automatic is refused with title,
  shelfmark and catalog. Results are then one per page, with edition / members.

Combinations the server refuses with 400 are refused here before any request:
on the public API a refused request still spends one from the daily budget.

Runtime notes:
- fuzzy mode is the slowest (variants_maximum tier); the server allows up to
  ~110s (SEARCH_API_FUZZY_TIMEOUT, strictly below the edge proxy's
  origin-response budget). Client timeout default is 130s so the server's 504
  core_timeout envelope wins instead of a socket-level timeout.
- fuzzy limit ceiling is SEARCH_API_FUZZY_MAX_LIMIT (server default 500); pass
  a higher --limit for recall-critical queries (max 2000).
- If a heavy-mode (variants/fuzzy) request hits the server's concurrency cap,
  the server returns 503 heavy_search_busy + Retry-After (search_busy for
  exact/title/shelfmark/responsa); the Retry-After value is passed through.
- 429 daily_limit_reached is the per-address daily budget shared with browse
  and parallels: stop and report it; no pacing gets around it.
"""
from __future__ import annotations
import argparse
import json
import sys

import requests

# Support both `python -m skills.cairo_genizah_research.scripts.search` and
# `python skills/cairo-genizah-research/scripts/search.py` direct invocations.
try:
    from . import _config, throttle
except ImportError:
    import os
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import _config, throttle  # type: ignore

SEARCH_MODES = {"exact", "variants", "responsa", "title", "shelfmark", "fuzzy", "catalog"}
# Which texts a text search reads where the server searches the scholarly editions.
SOURCES = ("all", "editions", "editions_translations", "translations", "automatic")
LIBRARY_FILTER_MODES = ("include", "exclude")
# Modes that search catalogue records, not texts: `sources` other than
# 'automatic' is refused there (400 invalid_combination).
_METADATA_MODES = {"title", "shelfmark", "catalog"}
# near_spellings: catalog and title only; include_translations: catalog only.
_NEAR_SPELLINGS_MODES = {"catalog", "title"}
# The largest word gap the server takes in every mode but Responsa, whose [N]
# tokens take any gap (SearchRequest._check_gap_limit; the drift guard keeps both
# equal to the server's).
MAX_WORD_GAP = 10
GAP_UNLIMITED_MODES = {"responsa"}
# Every mode's absolute gap ceiling, Responsa included (400 invalid_request;
# shared.responsa._MAX_GAP_TOKEN, kept equal by the drift guard).
MAX_GAP_TOKEN = 4_294_967_294
# The largest `limit` the server takes: 100 in every mode but fuzzy (400
# limit_too_high). Fuzzy's own ceiling is the server's setting
# (SEARCH_API_FUZZY_MAX_LIMIT, default 500), never above FUZZY_HARD_MAX, so only
# that is checked here. The drift guard keeps both equal to the server's.
MAX_LIMIT = 100
FUZZY_HARD_MAX = 2000
# The older filter keys the server reads as a manuscript feature: sent together with
# that feature in filters.criteria, 400 invalid_combination (never one silently
# preferred). shared/catalog_criteria.py::LEGACY_FILTER_KEYS; kept equal by the drift guard.
LEGACY_FILTER_KEYS = {"materials": "material", "date_from": "period", "date_to": "period"}
# The longest query the server takes, counted after stripping (400 query_too_long;
# empty after stripping, 400 query_required). Kept equal by the drift guard.
QUERY_LENGTH_CAP = 1000


def _refused_combination(search_mode: str, sources: str | None,
                         near_spellings: bool | None,
                         include_translations: bool | None,
                         gap: int = 0, responsa_options: dict | None = None) -> str | None:
    """The server's own cross-field refusals (docs/SEARCH_API.md, "Cross-field
    validation rejections"), checked before a request spends budget."""
    if responsa_options and search_mode != "responsa":
        return ("responsa_options is only valid when search_mode='responsa' "
                f"(got search_mode={search_mode!r})")
    if gap and search_mode in _METADATA_MODES:
        return f"gap must be 0 with search_mode={search_mode!r} (got gap={gap})"
    if gap > MAX_WORD_GAP and search_mode not in GAP_UNLIMITED_MODES:
        return (f"gap is at most {MAX_WORD_GAP} when search_mode is {search_mode!r} "
                f"(got gap={gap}); search_mode='responsa' has no limit")
    if sources is not None and sources not in SOURCES:
        return f"unknown sources {sources!r}; valid: {list(SOURCES)}"
    if sources not in (None, "automatic") and search_mode in _METADATA_MODES:
        return (f"sources={sources!r} applies to the text searches, "
                f"not search_mode={search_mode!r}")
    if near_spellings is not None and search_mode not in _NEAR_SPELLINGS_MODES:
        return ("near_spellings is only valid when search_mode='catalog' or 'title' "
                f"(got search_mode={search_mode!r})")
    if include_translations is not None and search_mode != "catalog":
        return ("include_translations is only valid when search_mode='catalog' "
                f"(got search_mode={search_mode!r})")
    return None


def _refused_gap(search_mode: str, gap: int) -> dict | None:
    """The server's refusals of `gap` as invalid_request (an error dict): below 0,
    or above the absolute ceiling in a text mode. A non-zero gap with title,
    shelfmark or catalog, and a gap over MAX_WORD_GAP outside Responsa, are
    invalid_combination (_refused_combination)."""
    if gap < 0:
        return {"code": "invalid_request", "message": f"gap must be >= 0 (got gap={gap})"}
    if search_mode not in _METADATA_MODES and gap > MAX_GAP_TOKEN:
        return {"code": "invalid_request",
                "message": f"gap is at most {MAX_GAP_TOKEN} (got gap={gap})"}
    return None


def filter_conflict(filters: dict | None) -> dict | None:
    """The server's refusal of an older filter key sent beside the criterion it is
    read as (`materials` with `criteria.material`, `date_from`/`date_to` with
    `criteria.period`): an error dict, or None. Used by search.py, stage.py and
    parallels.py, whose `filters` the server checks the same way."""
    if not isinstance(filters, dict):
        return None
    criteria = filters.get("criteria") or {}
    if not isinstance(criteria, dict):
        return None
    for old, key in LEGACY_FILTER_KEYS.items():
        if filters.get(old) not in (None, [], "") and criteria.get(key) is not None:
            return {"code": "invalid_combination",
                    "message": (f"filters.{old} and filters.criteria.{key} both set: {old} "
                                f"is read as criteria.{key}, so send one of them")}
    return None


def _refused_query(query: str | None) -> dict | None:
    """The server's refusals of the query (an error dict), counted after stripping
    as the server counts it, checked before a request spends budget."""
    stripped = (query or "").strip()
    if not stripped:
        return {"code": "query_required",
                "message": "query is required and cannot be empty after stripping whitespace"}
    if len(stripped) > QUERY_LENGTH_CAP:
        return {"code": "query_too_long",
                "message": (f"query exceeds cap (max {QUERY_LENGTH_CAP} chars; "
                            f"submitted {len(stripped)})")}
    return None


def _refused_limit(search_mode: str, limit: int | None) -> dict | None:
    """The server's refusals of `limit` (an error dict), checked before a
    request spends budget. None when no limit is sent: the server's default."""
    if limit is None:
        return None
    if limit < 1:
        return {"code": "invalid_request",
                "message": f"limit must be positive (submitted {limit})"}
    if search_mode == "fuzzy":
        if limit > FUZZY_HARD_MAX:
            return {"code": "invalid_request",
                    "message": f"limit is at most {FUZZY_HARD_MAX} (submitted {limit})"}
        return None
    if limit > MAX_LIMIT:
        return {"code": "limit_too_high",
                "message": (f"limit exceeds max for search_mode={search_mode!r} "
                            f"(max {MAX_LIMIT}; submitted {limit})")}
    return None


def call_search(
    *,
    query: str,
    search_mode: str = "exact",
    limit: int | None = None,
    gap: int = 0,
    filters: dict | None = None,
    responsa_options: dict | None = None,
    sources: str | None = None,
    near_spellings: bool | None = None,
    include_translations: bool | None = None,
    cursor: str | None = None,
    base_url: str | None = None,
    timeout: float = 130.0,
) -> dict:
    """POST /api/search and return the parsed JSON response dict.

    Always returns a dict — either the server's success envelope or an
    error envelope matching shared/api_errors.py shape. Never raises.

    The GENIZAH_API_BASE env var, when set, overrides base_url.

    cursor: the previous response's `next_cursor`, unchanged, for the next page of the
    same search (send the same query, mode and options with it).

    limit defaults to None: when omitted, the request carries no `limit` key
    so the SERVER applies its per-mode default (50 for non-fuzzy; a wider
    recall default ~250 for fuzzy via SEARCH_API_FUZZY_MAX_LIMIT). Passing an
    explicit limit overrides that — required to exceed 100 on fuzzy.

    timeout default (130s) is an INVARIANT, not a bare number: it must stay
    strictly ABOVE the server's heaviest documented ceiling — 110s for
    fuzzy/parallels (SEARCH_API_FUZZY_TIMEOUT / SEARCH_API_PARALLELS_TIMEOUT,
    below the edge proxy's origin-response budget) — so the server's JSON 504
    core_timeout envelope wins the race instead of a client-side socket timeout
    or an opaque proxy error page. The margin here is 20s. If the server
    ceiling moves, this value must move with it. For interactive modes (exact/title/shelfmark/responsa) the server
    responds within 30s; the higher default never causes a problem in practice.
    """
    if search_mode not in SEARCH_MODES:
        return {
            "error": {
                "code": "invalid_request",
                "message": f"unknown search_mode '{search_mode}'; valid: {sorted(SEARCH_MODES)}",
            }
        }
    gap_refusal = _refused_gap(search_mode, gap)
    if gap_refusal:
        return {"error": gap_refusal}
    refusal = _refused_combination(search_mode, sources, near_spellings,
                                   include_translations, gap, responsa_options)
    if refusal:
        return {"error": {"code": "invalid_combination", "message": refusal}}
    conflict = filter_conflict(filters)
    if conflict:
        return {"error": conflict}
    query_refusal = _refused_query(query)
    if query_refusal:
        return {"error": query_refusal}
    limit_refusal = _refused_limit(search_mode, limit)
    if limit_refusal:
        return {"error": limit_refusal}
    url =_config.resolve_base_url(base_url) + "/api/search"
    body: dict = {
        "search_mode": search_mode,
        "query": query,
        "gap": gap,
    }
    # Omit `limit` entirely when unset so the server's per-mode default applies
    # (esp. fuzzy's wider recall default — sending a value here would suppress it).
    if limit is not None:
        body["limit"] = limit
    if filters:
        body["filters"] = filters
    if responsa_options:
        body["responsa_options"] = responsa_options
    # Sent only when set: otherwise the server's defaults apply.
    if sources is not None:
        body["sources"] = sources
    if near_spellings is not None:
        body["near_spellings"] = near_spellings
    if include_translations is not None:
        body["include_translations"] = include_translations
    if cursor is not None:
        body["cursor"] = cursor

    throttle.acquire("search")

    try:
        resp = requests.post(url, json=body, headers=_config.request_headers(), timeout=timeout)
    except requests.exceptions.Timeout:
        return {
            "error": {
                "code": "core_timeout",
                "message": f"search request timed out after {timeout}s",
            }
        }
    except requests.exceptions.ConnectionError as e:
        return {"error": {"code": "connection_error", "message": str(e)}}

    # Pass through server response — error envelope OR success envelope.
    try:
        data = resp.json()
    except (json.JSONDecodeError, ValueError):
        return {
            "error": {
                "code": "invalid_response",
                "message": f"non-JSON response (HTTP {resp.status_code})",
            }
        }

    # Surface Retry-After when present so callers can honor the server's
    # backoff hint — applies to BOTH 429 rate_limited AND 503 heavy_search_busy.
    if "Retry-After" in resp.headers and isinstance(data, dict) and "error" in data:
        data["error"]["retry_after"] = resp.headers["Retry-After"]

    return data


def merge_criteria(filters: dict | None, criteria_json: str | None) -> dict | None:
    """Merge --criteria-json into filters.criteria (an explicit
    filters-json criteria wins). Keys and values: GET /api/criteria
    (scripts/criteria.py), copied exactly."""
    if not criteria_json:
        return filters
    criteria = json.loads(criteria_json)
    filters = dict(filters or {})
    filters.setdefault("criteria", criteria)
    return filters


def add_text_options(p: argparse.ArgumentParser) -> None:
    """The request fields of the editions and catalogue searches, shared by
    search.py and stage.py."""
    p.add_argument(
        "--sources", default=None, choices=SOURCES,
        help=(
            "Which texts are searched where the server searches the scholarly "
            "editions (FGP, PGP): all (automatic transcriptions, editions and, where "
            "the server holds them, the translations; the server's default there), "
            "editions, editions_translations, translations (the FGP and PGP "
            "translations only), or automatic. Results are then one per page, each "
            "with `edition` (its `version` reads that text with browse.py --version) "
            "and `members`. Not with title/shelfmark/catalog."
        ),
    )
    p.add_argument(
        "--near-spellings", action="store_const", const=True, default=None,
        dest="near_spellings",
        help=(
            "catalog and title only: also near spellings (Hebrew plene/defective, "
            "Latin-letter words one or two letters different)."
        ),
    )
    p.add_argument(
        "--no-translations", action="store_const", const=False, default=None,
        dest="include_translations",
        help="catalog only: leave the catalogue's automatic translations out.",
    )
    p.add_argument(
        "--criteria-json", default=None, dest="criteria_json",
        help=(
            'Manuscript features, merged into filters.criteria, e.g. '
            '\'{"style":{"values":["Square"]}}\'. Keys and values from criteria.py.'
        ),
    )


def _main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description="POST /api/search — emit JSON envelope to stdout"
    )
    p.add_argument("--query", required=True, help="Search query string")
    p.add_argument(
        "--search-mode",
        default="exact",
        choices=sorted(SEARCH_MODES),
        dest="search_mode",
        help=(
            "Search mode (default: exact). title searches catalogue titles, so a "
            "poem's opening words are searched with exact or variants; shelfmark "
            "matches the beginning of a shelfmark, in shelfmark order (the one asked "
            "for, when it exists, first): compare each result's shelfmark with it; "
            "catalog searches the catalogue records' text."
        ),
    )
    p.add_argument(
        "--limit", type=int, default=None,
        help=(
            "Max results. When omitted, the server's per-mode default applies "
            "(50 for non-fuzzy; ~250 recall default for fuzzy). "
            "Non-fuzzy modes accept 1-100; fuzzy accepts up to 2000 "
            "(SEARCH_API_FUZZY_MAX_LIMIT, server default 500)."
        ),
    )
    p.add_argument("--gap", type=int, default=0,
                   help=f"Token gap for phrase search: 0 for title/shelfmark/catalog, "
                        f"at most {MAX_WORD_GAP} except in responsa")
    p.add_argument(
        "--filters-json",
        default=None,
        dest="filters_json",
        help='JSON filters dict e.g. \'{"library":["CUL"],"domains":["Liturgy"]}\'',
    )
    p.add_argument(
        "--library",
        default=None,
        help=(
            "Comma-separated library codes to restrict to, e.g. CUL,JTS,Oxford "
            "(convenience for filters.library; merged into --filters-json). "
            "Applied server-side BEFORE the result cap."
        ),
    )
    p.add_argument(
        "--library-mode",
        default=None,
        choices=LIBRARY_FILTER_MODES,
        dest="library_mode",
        help=(
            "How --library / filters.library is applied: 'include' (the effective "
            "default when omitted) restricts to those libraries; 'exclude' restricts "
            "to the complement (manuscripts whose library_code is NOT in the set). "
            "Merged into filters.library_filter_mode; when omitted, the field is "
            "not sent."
        ),
    )
    p.add_argument(
        "--responsa-options-json",
        default=None,
        dest="responsa_options_json",
        help='JSON responsa_options dict (only with --search-mode responsa)',
    )
    add_text_options(p)
    p.add_argument(
        "--cursor",
        default=None,
        help=(
            "The previous response's next_cursor, unchanged: the next page of the same "
            "search. Send the same query, mode and options with it; only --limit may change."
        ),
    )
    p.add_argument(
        "--base-url",
        default=None,
        dest="base_url",
        help=f"Base URL (default: {_config.DEFAULT_BASE_URL}; overridden by GENIZAH_API_BASE env)",
    )
    args = p.parse_args(argv)

    filters = json.loads(args.filters_json) if args.filters_json else None
    # --library is a convenience that merges into filters.library (explicit
    # filters-json library wins if both are given).
    if args.library:
        _codes = [c.strip() for c in args.library.split(",") if c.strip()]
        if _codes:
            filters = dict(filters or {})
            filters.setdefault("library", _codes)
    # --library-mode merges into filters.library_filter_mode (explicit filters-json
    # value wins). Only set when provided: an omitted flag leaves the field out of
    # the request, and the server's default (include) applies.
    if args.library_mode:
        filters = dict(filters or {})
        filters.setdefault("library_filter_mode", args.library_mode)
    filters = merge_criteria(filters, args.criteria_json)
    ropts = (
        json.loads(args.responsa_options_json) if args.responsa_options_json else None
    )

    result = call_search(
        query=args.query,
        search_mode=args.search_mode,
        limit=args.limit,
        gap=args.gap,
        filters=filters,
        responsa_options=ropts,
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
