"""Output formatting for the cairo-genizah-research skill.

Three public functions:
- honesty_annotation(browse_response): the disclaimers to append when full
  text or image is unavailable.
- apply_known_witness_policy(candidates, known_uids, policy): 'flag' marks;
  'exclude' drops.
- render_markdown(candidates, base_url): the ranked list as Markdown, one
  entry per candidate (shelfmark, library, catalog title, tier, known-witness
  flag, matching phrases, justification, browse URL, image URL or
  '(no image available)').

text_source mapping: the API has no 'full' value. Its values are
`pgp_transcription | snippet | none | fgp_edition | pgp_edition |
fgp_translation | pgp_translation` (docs/SEARCH_API.md, "`text_source` enum").
A PGP transcription and a named scholarly edition (`GET /api/browse?version=`)
are full text; a named translation is whole too, but a modern translation, not
the manuscript's words, and gets its own annotation; `snippet`, `none` and any
value this module does not know get the snippet annotation.
"""
from __future__ import annotations
import json
from typing import Iterable

# The text_source values that mean the text shown is a whole transcription or
# edition rather than a snippet of the automatic transcription.
_FULL_TEXT_SOURCES = frozenset({"pgp_transcription", "fgp_edition", "pgp_edition"})
# The values that are not: part of the automatic transcription, or no text. Every
# value the API documents is in exactly one of the two sets
# (tests/test_skill_api_drift.py); an unknown one is treated as a snippet.
_SNIPPET_TEXT_SOURCES = frozenset({"snippet", "none"})
# A translation (`GET /api/browse?version=` naming one): the whole of a modern
# translation, never the manuscript's own words. Never quoted as a witness's
# text; credit its translator (edition.credit).
_TRANSLATION_TEXT_SOURCES = frozenset({"fgp_translation", "pgp_translation"})
_TRANSLATION_NOTE = "(a modern translation, not the manuscript's words)"


def _library_name(candidate: dict) -> str | None:
    """The library of a search, parallels or browse item: `library: {code, name}`.

    No search or parallels item has a `metadata` key, so the library is never
    read from there (docs/SEARCH_API.md, "Response item fields").
    """
    library = candidate.get("library")
    if isinstance(library, dict):
        return library.get("name") or library.get("code") or None
    if isinstance(library, str) and library:
        return library
    return None


def honesty_annotation(browse_response: dict) -> str:
    """Return one or both honesty disclaimers, joined by space, or empty string.

    Triggers:
    - text_source a translation → _TRANSLATION_NOTE
    - else text_source not in _FULL_TEXT_SOURCES → '(full text unavailable; based on snippet of N chars)'
    - image.url is None AND image.sources is empty → '(no image available)'

    Both can fire on the same response.
    """
    parts: list[str] = []
    text_source = (browse_response or {}).get("text_source", "none")
    if text_source in _TRANSLATION_TEXT_SOURCES:
        parts.append(_TRANSLATION_NOTE)
    elif text_source not in _FULL_TEXT_SOURCES:
        text = (browse_response or {}).get("text", "") or ""
        n = len(text)
        parts.append(f"(full text unavailable; based on snippet of {n} chars)")
    image = (browse_response or {}).get("image") or {}
    url = image.get("url")
    sources = image.get("sources") or []
    if not url and not sources:
        parts.append("(no image available)")
    return " ".join(parts)


def apply_known_witness_policy(
    candidates: list[dict],
    known_uids: "set[str] | Iterable[str]",
    policy: str = "flag",
) -> list[dict]:
    """Apply known-witness policy to a candidate list.

    - policy='flag': mark each candidate with `known_witness: bool`, keep all.
    - policy='exclude': drop candidates whose uid is in known_uids.
    Raises ValueError for unknown policy.
    """
    known = set(known_uids)
    if policy == "exclude":
        return [c for c in candidates if c.get("uid") not in known]
    if policy == "flag":
        out = []
        for c in candidates:
            marked = dict(c)
            marked["known_witness"] = c.get("uid") in known
            out.append(marked)
        return out
    raise ValueError(f"Unknown known_witness_policy: {policy!r}. Expected 'flag' or 'exclude'.")


def _browse_url(base_url: str, candidate: dict) -> str:
    """The site's /browse address for a candidate: its manuscript, its page (`page`,
    `volume_ie`, when the page was identified) and, for an edition or translation hit,
    that text (`version`), so the link opens what matched rather than page 1's default."""
    from urllib.parse import urlencode
    loc = candidate.get("locator") or {}
    sys_id = loc.get("sys_id") or candidate.get("sys_id")
    if not sys_id:
        return ""
    params = {"sys_id": sys_id}
    if loc.get("p_num") and candidate.get("page_identified") is not False:
        params["page"] = loc["p_num"]
        if loc.get("volume_ie"):
            params["volume_ie"] = loc["volume_ie"]
    version = (candidate.get("edition") or {}).get("version")
    if version:
        params["version"] = version
    return f"{base_url.rstrip('/')}/browse?{urlencode(params)}"


def render_markdown(candidates: list[dict], base_url: str = "https://genizahsearch.com") -> str:
    """Render ranked candidates as Markdown, one section per candidate.

    Each candidate must have: uid, locator, score (or aggregate_score),
    shelfmark, title, library ({code, name}), _tier, _matched_phrases,
    _justification (added by the model from SKILL.md instructions),
    _browse_response (so we can compute honesty + image URL).
    """
    lines: list[str] = []
    lines.append(f"# Cairo Genizah candidates — {len(candidates)} result(s)\n")
    for i, c in enumerate(candidates, 1):
        shelfmark = c.get("shelfmark", "(unknown shelfmark)")
        library = (_library_name(c) or _library_name(c.get("_browse_response") or {})
                   or "(unknown library)")
        title = c.get("title", "")
        tier = c.get("_tier", "?")
        known_flag = " known witness" if c.get("known_witness") else ""
        phrases = c.get("_matched_phrases", []) or []
        justification = c.get("_justification", "(no justification produced)")
        browse_resp = c.get("_browse_response") or {}
        honesty = honesty_annotation(browse_resp)
        browse_url = _browse_url(base_url, c)
        image = (browse_resp.get("image") or {}) if browse_resp else {}
        img_url = image.get("url")
        image_line = img_url if img_url else "(no image available)"

        lines.append(f"## {i}. {shelfmark} — Tier {tier}{known_flag}")
        lines.append(f"- **Library:** {library}")
        if title:
            lines.append(f"- **Title:** {title}")
        if phrases:
            lines.append(
                f"- **Matching phrases:** {len(phrases)} "
                f"({', '.join(p[:40] + '...' if len(p) > 40 else p for p in phrases[:3])})"
            )
        translations = c.get("_translation_matches") or []
        if translations:
            lines.append(
                f"- **Matched only in a translation (not the manuscript's words):** {len(translations)} "
                f"({', '.join(t[:40] + '...' if len(t) > 40 else t for t in translations[:3])})"
            )
        lines.append(f"- **Justification:** {justification} {honesty}".rstrip())
        lines.append(f"- **Browse:** {browse_url}")
        lines.append(f"- **Image:** {image_line}")
        lines.append("")
    return "\n".join(lines)


def render_json(candidates: list[dict], base_url: str = "https://genizahsearch.com") -> str:
    """Render ranked candidates as JSON (one object per line, or wrapping array)."""
    out = []
    for c in candidates:
        browse_resp = c.get("_browse_response") or {}
        out.append({
            "uid": c.get("uid"),
            "shelfmark": c.get("shelfmark"),
            "library": _library_name(c) or _library_name(browse_resp),
            "title": c.get("title"),
            "tier": c.get("_tier"),
            "known_witness": c.get("known_witness", False),
            "matched_phrases": c.get("_matched_phrases", []),
            "translation_matches": c.get("_translation_matches", []),
            "justification": c.get("_justification", ""),
            "honesty_annotation": honesty_annotation(browse_resp),
            "browse_url": _browse_url(base_url, c),
            "image_url": (browse_resp.get("image") or {}).get("url"),
            "locator": c.get("locator"),
        })
    return json.dumps(out, ensure_ascii=False, indent=2)
