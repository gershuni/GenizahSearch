"""Lightweight shelfmark normalization for known-witness comparison.

Best-effort, intentionally simple. Edge cases (paired-leaf bifolios, library
code prefixes) are left to a shelfmark search (`search.py --search-mode
shelfmark`), which the agent runs as SKILL.md describes, NOT this script.

This skill does NOT depend on genizah_core: the normalization is duplicated
here so the skill runs on systems without the GenizahSearch repository.
"""
from __future__ import annotations
import re
import unicodedata

_MS_PREFIX_RE = re.compile(r"^(MS\.?\s+|MS_)", re.IGNORECASE)
_MULTI_WS_RE = re.compile(r"\s+")
_PUNCT_PAD_RE = re.compile(r"\s*([.\-])\s*")


def normalize(s: str) -> str:
    """Return a normalized shelfmark string for case-insensitive comparison.

    Idempotent: normalize(normalize(s)) == normalize(s) for all str s.

    Steps:
    1. NFKC unicode normalization + strip
    2. Strip leading 'MS ' or 'MS. ' prefix (case-insensitive)
    3. Collapse multiple whitespace to single space
    4. Remove padding whitespace around '.' and '-'
    5. Uppercase
    """
    if not s:
        return ""
    s = unicodedata.normalize("NFKC", s).strip()
    s = _MS_PREFIX_RE.sub("", s)
    s = _MULTI_WS_RE.sub(" ", s)
    s = _PUNCT_PAD_RE.sub(r"\1", s)
    return s.upper()
