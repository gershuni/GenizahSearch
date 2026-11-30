"""GET /api/browse transport. Emits JSON envelope to stdout.

`--sys-id` is required (the API refuses a request without it): copy a result's
`locator.sys_id`. It names the manuscript; the page is named by one of:

    python browse.py --sys-id 990053090560205171 --uid IE149740278_P000002_FL149740284
    python browse.py --sys-id 990053090560205171 --p-num 2 [--volume-ie IE149740278]
    python browse.py --sys-id <sys_id> --fl-id <fl_id>      # a browse locator's fl_id
    python browse.py --sys-id 990053090560205171          # page 1

(990053090560205171 is ENA 1628.38; its second page is the uid above.)

A scholarly edition (a search result's `edition.version`, `fgp:<id>` / `pgp:<id>`,
with that result's sys_id); a page locator may be added, else the edition's own page:

    python browse.py --sys-id <sys_id> --version fgp:<id>   # both from one result

Optional: --text-cap N (100..10000; default server-side 4000)
          --base-url URL

Copy every value from a result: never build a uid from a shelfmark.

The GENIZAH_API_BASE environment variable, when set, overrides --base-url.
"""
from __future__ import annotations
import argparse
import json
import re
import sys

import requests

# Support both package import and direct script invocation.
try:
    from . import _config, throttle
except ImportError:
    import os
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    import _config, throttle  # type: ignore


_VERSION_RE = re.compile(r"^(fgp|pgp):\d+$")
# A page's uid, the only kind /api/browse takes; any other (an edition hit's own
# uid, a sys:/part: id) is 400 locator_conflict. The text_cap range; outside it,
# 400 invalid_request. The drift guard keeps these equal to web/search_api.py's
# (_UID_PATTERN, _parse_uid, MIN/MAX_BROWSE_TEXT_CAP).
_UID_RE = re.compile(r"^(IE\d+)_(P\d+)_(FL\d+)$")
MIN_TEXT_CAP = 100
MAX_TEXT_CAP = 10000


_SYSTEM_NUMBER_RE = re.compile(r"[0-9]+")


def system_number(sys_id: str | None) -> str | None:
    """`sys_id` as /api/browse reads it (surrounding whitespace removed) when it is a
    system number, digits only; else None: empty, or a shelfmark. The server's
    web/api_near_misses.py::check_sys_id."""
    if not isinstance(sys_id, str):
        return None
    sys_id = sys_id.strip()
    return sys_id if _SYSTEM_NUMBER_RE.fullmatch(sys_id) else None


def page_uid(uid: str | None) -> str | None:
    """`uid` as /api/browse reads it (surrounding whitespace removed) when it names
    a page, `IE<N>_P<M>_FL<K>` with M >= 1; else None. The server's _parse_uid."""
    if not isinstance(uid, str):
        return None
    uid = uid.strip()
    m = _UID_RE.fullmatch(uid)
    if not m or int(m.group(2)[1:]) < 1:
        return None
    return uid


def _refused(uid: str | None, p_num: int | None, text_cap: int | None) -> dict | None:
    """The server's refusals of the page locator and text_cap, checked before a
    request spends budget. p_num is checked only when it is sent (no uid)."""
    if uid and page_uid(uid) is None:
        return {"code": "locator_conflict",
                "message": (f"uid {uid!r} is not a page's (IE<N>_P<M>_FL<K>, M >= 1): name "
                            "the page with the result's locator (--p-num with --volume-ie) "
                            "instead, or read an edition with --sys-id and --version alone")}
    if not uid and p_num is not None and p_num < 1:
        return {"code": "invalid_request", "message": f"p_num must be >= 1 (got {p_num})"}
    if text_cap is not None and not MIN_TEXT_CAP <= text_cap <= MAX_TEXT_CAP:
        return {"code": "invalid_request",
                "message": (f"text_cap must be in [{MIN_TEXT_CAP}, {MAX_TEXT_CAP}] "
                            f"(got {text_cap})")}
    return None


def call_browse(
    *,
    uid: str | None = None,
    sys_id: str | None = None,
    p_num: int | None = None,
    volume_ie: str | None = None,
    fl_id: str | None = None,
    version: str | None = None,
    text_cap: int | None = None,
    base_url: str | None = None,
    timeout: float = 30.0,
) -> dict:
    """GET /api/browse and return the parsed JSON response dict.

    sys_id is required (docs/SEARCH_API.md: the API refuses a request without
    it). The page is named by uid (preferred), p_num (+ optional volume_ie) or
    fl_id, sent WITH the sys_id; none of them opens page 1. version
    (`fgp:<id>` / `pgp:<id>`, a search result's edition.version) reads that
    scholarly edition, or that translation; text_source is then fgp_edition /
    pgp_edition, or fgp_translation / pgp_translation.

    Always returns a dict — never raises.
    The GENIZAH_API_BASE env var, when set, overrides base_url.
    """
    if system_number(sys_id) is None:
        return {
            "error": {
                "code": "invalid_request",
                "message": (f"sys_id {sys_id!r} is not a system number: copy the result's "
                            "locator.sys_id (digits only); a shelfmark is looked up with "
                            "search.py --search-mode shelfmark"),
            }
        }
    sys_id = system_number(sys_id)
    if version is not None and not _VERSION_RE.fullmatch(version):
        return {
            "error": {
                "code": "invalid_request",
                "message": (f"version {version!r} is not 'fgp:<id>' or 'pgp:<id>': copy "
                            "a search result's edition.version"),
            }
        }
    refusal = _refused(uid, p_num, text_cap)
    if refusal:
        return {"error": refusal}

    params: dict[str, str | int] = {"sys_id": sys_id}
    # One page locator, by preference; never two that could disagree
    # (the server answers 400 locator_conflict).
    if uid:
        params["uid"] = page_uid(uid)
    else:
        if p_num is not None:
            params["p_num"] = p_num
        elif fl_id:
            params["fl_id"] = fl_id
        if volume_ie:
            params["volume_ie"] = volume_ie
    if version:
        params["version"] = version

    if text_cap is not None:
        params["text_cap"] = text_cap

    url = _config.resolve_base_url(base_url) + "/api/browse"
    throttle.acquire("browse")

    try:
        resp = requests.get(url, params=params, headers=_config.request_headers(), timeout=timeout)
    except requests.exceptions.Timeout:
        return {
            "error": {
                "code": "core_timeout",
                "message": f"browse request timed out after {timeout}s",
            }
        }
    except requests.exceptions.ConnectionError as e:
        return {"error": {"code": "connection_error", "message": str(e)}}

    try:
        data = resp.json()
    except (json.JSONDecodeError, ValueError):
        return {
            "error": {
                "code": "invalid_response",
                "message": f"non-JSON response (HTTP {resp.status_code})",
            }
        }

    # Surface Retry-After on any error that carries it (429 rate_limited and
    # daily_limit_reached, 503 busy codes).
    if "Retry-After" in resp.headers and isinstance(data, dict) and "error" in data:
        data["error"]["retry_after"] = resp.headers["Retry-After"]

    return data


def _main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(
        description="GET /api/browse — emit JSON envelope to stdout"
    )
    p.add_argument(
        "--sys-id",
        required=True,
        dest="sys_id",
        help="The manuscript's system number: a result's locator.sys_id (digits only)",
    )
    locator = p.add_mutually_exclusive_group()
    locator.add_argument("--uid", default=None,
                         help="Page: a result's uid (IE{N}_P{M}_FL{K}), copied as returned")
    locator.add_argument(
        "--fl-id",
        default=None,
        dest="fl_id",
        help="Page: a browse locator's fl_id",
    )
    locator.add_argument(
        "--p-num",
        type=int,
        default=None,
        dest="p_num",
        help="Page: 1-based page number within the manuscript",
    )
    p.add_argument(
        "--volume-ie",
        default=None,
        dest="volume_ie",
        help="Volume IE identifier (with --p-num, for multi-volume manuscripts)",
    )
    p.add_argument(
        "--version",
        default=None,
        help=(
            "A scholarly edition or translation: a search result's edition.version "
            "(fgp:<id> or pgp:<id>), with that result's sys_id. Without a page "
            "locator, the edition's own page."
        ),
    )
    p.add_argument(
        "--text-cap",
        type=int,
        default=None,
        dest="text_cap",
        help="Max transcription chars (100..10000)",
    )
    p.add_argument(
        "--base-url",
        default=None,
        dest="base_url",
        help=f"Base URL (default: {_config.DEFAULT_BASE_URL}; overridden by GENIZAH_API_BASE env)",
    )
    args = p.parse_args(argv)

    # --sys-id alone opens page 1.
    result = call_browse(
        uid=args.uid,
        sys_id=args.sys_id,
        p_num=args.p_num,
        volume_ie=args.volume_ie,
        fl_id=args.fl_id,
        version=args.version,
        text_cap=args.text_cap,
        base_url=args.base_url,
    )
    json.dump(result, sys.stdout, ensure_ascii=False)
    sys.stdout.write("\n")
    return 0


if __name__ == "__main__":
    _config.utf8_output()
    sys.exit(_main())
