# -*- coding: utf-8 -*-
"""Versioned safe_storage helpers for the ``joins_lab`` namespace.

All Joins Lab per-user state is funnelled through this module — callers never
touch NiceGUI storage directly; that raw access is forbidden by the
CI guard (``tests/test_no_raw_storage_access.py``, allowlist ``[]``).

Schema (same ``schema_version: 1`` since the anchor-only shape):

.. code-block:: python

    {
        'schema_version': 1,            # int; increment ONLY on breaking shape change
        # Anchor identity:
        'anchor_sys_id': str | None,
        'anchor_fl_id': str | None,
        'anchor_volume_ie': str | None,
        # Additions (additive, non-breaking):
        # builder_rows is the builder's WORD-MODEL lines_state — each row is a LINE:
        #   {'words': [{'term', 'mods', 'gap_to_next_word'}], 'line_start',
        #    'line_end', 'gap_to_next_line'}.  (A legacy flat shape
        #   {'term', 'gap_to_next', 'modifiers'} is still tolerated on read.)
        'builder_rows': list,           # word-model lines_state; max 20 lines
        'builder_mode': str,            # UI SEARCH TYPE: responsa|exact|variants|fuzzy|regex
        'variants_on': bool,            # Responsa-style Variants toggle
        'single_text': str,             # single-line-mode query (not in lines_state)
        'text_position': str,           # 'anywhere' | 'start' | 'end' | 'line_start' | 'line_end'
        'flex_spacing': bool,
        'bidirectional': bool,
        'other_side_enabled': bool,
        'other_side_rows': list,        # same shape as builder_rows; max 20 lines
        'other_side_combine': str,      # 'narrow' | 'widen'
        'other_side_text_position': str,  # the other side's own position (as text_position)
        'triage': dict,                 # {sys_id: 'yes'|'maybe'|'no'} max 500 entries
        'active_filter': dict,          # compact filter discriminants only (< 4 KB)
        'view_mode': str,               # 'grid' | 'table'
    }

**Schema version note (STAYS AT 1):**
The later fields only ADD keys — they are non-breaking.  Old v1 blobs (anchor only)
are missing the new keys; callers read them with ``.get(key, default)`` so they
restore cleanly.  Do NOT bump to 2 — ``read_joins_lab_state()`` performs an
exact-match version check and would DISCARD every existing user's anchor blob.
Bump the version ONLY when a key is removed or its type changes.

**Size discipline (search-history-bloat class of bug):**
NEVER write ``full_text``, image bytes, result lists, or other blobs.  Payload
is built explicitly from named parameters — no arbitrary ``**kwargs`` are
copied into the stored dict.  See CHANGELOG v7.16 for the 778 MB
``search_history.json`` incident that motivated this constraint.
"""
from __future__ import annotations

import dataclasses

from typing import Any, Optional

from shared import text_corrections
from shared.shelfmark_tree_limits import PUZZLE_MAX_ITEMS
from web.safe_storage import safe_user_get, safe_user_set, safe_user_pop

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

_JOINS_LAB_KEY = 'joins_lab'
_SCHEMA_VERSION = 1  # KEEP AT 1 — the added keys are non-breaking (see docstring)

_PUZZLE_STAGING_KEY = 'puzzle_staging'

# ---------------------------------------------------------------------------
# Results snapshot — survives navigation so /joins-lab restores results intact
# ---------------------------------------------------------------------------
# The candidate result set is persisted under its OWN per-user key (NOT the main
# ``joins_lab`` blob, so its schema-version gate is independent), via the
# safe_storage chokepoint — exactly how /search persists ``search_results``
# (``persist_search_snapshot``).  This is read in the deferred page bootstrap,
# where per-user storage is reliably available (``app.storage.tab`` is NOT — the
# client has not re-handshaked its tab id yet, so a tab read comes back empty).
#
# Blob discipline (the 778 MB ``search_history.json`` lesson): this is a SINGLE,
# strictly-bounded snapshot — full_text truncated to _SNAPSHOT_FULLTEXT_CAP and
# at most _MAX_SNAPSHOT_CANDIDATES candidates per list (well under /search's
# 5000 cap).  It is NOT the unbounded "store every result of every search"
# pattern that caused the incident.
_RESULTS_KEY = 'joins_lab_results'
_RESULTS_SNAPSHOT_VERSION = 1
_MAX_SNAPSHOT_CANDIDATES = 300       # hard cap on either candidate list
_SNAPSHOT_FULLTEXT_CAP = 500         # chars; truncate heavy transcription text

# Size-cap constants
_MAX_BUILDER_ROWS = 20          # max lines per builder (matches UI widget max)
_MAX_WORDS_PER_ROW = 50         # max words per line (generous; UI rarely exceeds a few)
_MAX_TERM_CHARS = 200           # max chars per word term
_MAX_TRIAGE_ENTRIES = 500       # max entries in the sys_id-keyed triage dict
MAX_FILL_CHARS = 200            # max chars in one box of "Fill in the missing words"
_MAX_FILL_BOXES, _MAX_FILL_LINE = 60, 500

MAX_TEXT_CHARS, MAX_GAP = 500, 10    # the simple search: its box, and the words between two of its words

#: The ways to look for the other piece: fragments that look alike, the missing words, and a search of the
#: texts, simple (one box) or line by line.
SEARCH_WAYS = ('vs', 'fill', 'text', 'build')
#: Where the fragment is torn.
MISSING_SIDES = ('left', 'right', 'top', 'bottom')
#: The page's first line and its last: those the fragment has; in a simple search, where on the page to look.
PAGE_EDGES = ('first', 'last')
#: How the missing words are looked for (joins_fill.FillOptions).
FILL_OPTIONS = ('prefixes', 'suffixes', 'gap')


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _cap_rows(rows: Any) -> list:
    """Sanitise and cap a builder ``lines_state`` list (blob discipline).

    Caps at :data:`_MAX_BUILDER_ROWS` lines and truncates every term to
    :data:`_MAX_TERM_CHARS`.  Preserves the builder's CURRENT word-model line
    shape so the persisted query actually round-trips:

        {'words': [{'term', 'mods', 'gap_to_next_word'}, ...],
         'line_start': bool, 'line_end': bool, 'gap_to_next_line': int}

    Historical bug (fixed here): this used to coerce every row to a flat
    ``{'term', 'gap_to_next', 'modifiers'}`` shape.  The builder hasn't produced
    that shape since the word-level model landed — each line carries ``words``,
    NOT a top-level ``term`` — so persistence silently flattened every query to
    empty terms and a session restore came back with an empty builder ("Enter at
    least one search line to run").  We now preserve the word-model and only fall
    back to the flat shape for genuinely legacy rows (no ``words`` key).
    """
    if not isinstance(rows, list):
        return []
    capped: list = []
    for row in rows[:_MAX_BUILDER_ROWS]:
        if not isinstance(row, dict):
            continue
        if isinstance(row.get('words'), list):
            # Current word-model line — preserve words + line anchors/gap.
            words: list = []
            for w in row['words'][:_MAX_WORDS_PER_ROW]:
                if not isinstance(w, dict):
                    continue
                term = w.get('term', '')
                if not isinstance(term, str):
                    term = str(term)
                mods = w.get('mods', {})
                words.append({
                    'term': term[:_MAX_TERM_CHARS],
                    'mods': mods if isinstance(mods, dict) else {},
                    'gap_to_next_word': w.get('gap_to_next_word', 0),
                })
            capped.append({
                'words': words,
                'line_start': bool(row.get('line_start', False)),
                'line_end': bool(row.get('line_end', False)),
                'gap_to_next_line': row.get('gap_to_next_line', 0),
            })
        else:
            # Legacy flat row {'term', 'gap_to_next', 'modifiers'} — tolerated.
            term = row.get('term', '')
            if not isinstance(term, str):
                term = str(term)
            capped.append({
                'term': term[:_MAX_TERM_CHARS],
                'gap_to_next': row.get('gap_to_next', 0),
                'modifiers': row.get('modifiers', {}),
            })
    return capped


def clean_way(value: Any) -> Optional[str]:
    """One of :data:`SEARCH_WAYS`, or None: the page then chooses."""
    return value if isinstance(value, str) and value in SEARCH_WAYS else None


def clean_hits(raw: Any) -> list:
    """The words marked in the text results, [[line, how many, 'any'|'start'|'end'], ...], or []: the
    whole match is then marked."""
    out = [[int(row[0]), int(row[1]), row[2]] for row in raw if (
        isinstance(row, (list, tuple)) and len(row) == 3 and row[2] in ('any', 'start', 'end')
        and all(isinstance(n, int) and 0 <= n < 200 for n in row[:2]))] if isinstance(raw, list) else []
    return out if isinstance(raw, list) and len(out) == len(raw) else []


def clean_fill(raw: Any) -> dict:
    """The "Fill in the missing words" form as kept or linked, each value checked and capped:
    ``{'sides', 'page', 'words', 'both', 'other', 'variants'}``, and when they are on 'edges' and FILL_OPTIONS;
    {} with no words in it.

    ``words`` / ``other`` are {side: {the box's place among the page's lines: what was typed}}, ``other`` those
    of the leaf's other page."""
    if not isinstance(raw, dict):
        return {}
    left = [_MAX_FILL_BOXES]

    def _words(value: Any) -> dict:
        out: dict = {}
        for side in MISSING_SIDES:
            typed = value.get(side) if isinstance(value, dict) else None
            for key, text in (typed.items() if isinstance(typed, dict) else ()):
                if (left[0] and str(key).isdecimal() and int(key) < _MAX_FILL_LINE
                        and isinstance(text, str) and text.strip()):
                    out.setdefault(side, {})[str(int(key))] = text[:MAX_FILL_CHARS]
                    left[0] -= 1
        return out

    words, other = _words(raw.get('words')), _words(raw.get('other'))
    if not words and not other:
        return {}
    page, sides = raw.get('page'), raw.get('sides')
    sides = [s for s in MISSING_SIDES if isinstance(sides, list) and s in sides]
    edges = [e for e in PAGE_EDGES if isinstance(raw.get('edges'), list) and e in raw['edges']]
    return {
        'sides': sides or [s for s in MISSING_SIDES if s in words] or ['left'],
        'page': page if isinstance(page, int) and not isinstance(page, bool) and 1 <= page <= 100_000 else 1,
        'words': words,
        'both': bool(raw.get('both', False)),
        'other': other,
        'variants': bool(raw.get('variants', False)),
        **({'edges': edges} if edges else {}),
        **{key: True for key in FILL_OPTIONS if raw.get(key)},
    }


def clean_text_search(raw: Any) -> dict:
    """The simple search as kept or linked, ``{'q', 'type', 'gap'}``, and 'page' where one of its edges was chosen;
    {} with nothing typed."""
    if not isinstance(raw, dict) or not isinstance(raw.get('q'), str) or not raw['q'].strip():
        return {}
    kind, gap = raw.get('type'), raw.get('gap')
    return {'q': raw['q'][:MAX_TEXT_CHARS],
            'type': kind if kind in ('exact', 'variants', 'fuzzy', 'regex', 'responsa') else 'exact',
            'gap': gap if isinstance(gap, int) and not isinstance(gap, bool) and 0 <= gap <= MAX_GAP else 0,
            **({'page': raw['page']} if raw.get('page') in PAGE_EDGES else {})}


def clean_fits(raw: Any) -> list:
    """How each page found stands at the tear, ``[sys_id, page, {'places', 'of', 'sides', 'lines'}]``
    (shared/torn_lines.py), as kept with the results; a malformed one is dropped."""
    def _lines(value: Any) -> Optional[list]:
        out: list = []
        for line in value[:12] if isinstance(value, list) else ():
            if line is None:
                out.append(None)
                continue
            if not (isinstance(line, (list, tuple)) and len(line) == 2 and isinstance(line[0], str)
                    and isinstance(line[1], (list, tuple))):
                return None
            text = line[0][:400]
            out.append([text, [[int(a), int(b)] for a, b in line[1] if 0 <= int(a) < int(b) <= len(text)]])
        return out

    kept = []
    for item in raw[:_MAX_SNAPSHOT_CANDIDATES] if isinstance(raw, list) else ():
        try:
            sys_id, page, fit = item
            lines = _lines(fit.get('lines'))
            if lines:
                kept.append([str(sys_id), page if isinstance(page, int) else None, {
                    'places': int(fit['places']), 'of': int(fit['of']), 'lines': lines,
                    'sides': [s for s in ('left', 'right', 'above', 'below') if s in fit.get('sides', ())]}])
        except (AttributeError, KeyError, TypeError, ValueError):
            continue
    return kept


def _cap_triage(triage: Any) -> dict:
    """Cap the triage dict at :data:`_MAX_TRIAGE_ENTRIES` entries.

    Eviction policy (LRU-style): when ``len(triage) > _MAX_TRIAGE_ENTRIES``,
    preserve all entries whose verdict is ``'yes'`` or ``'no'`` (decided), then
    fill up to the cap with ``'maybe'`` entries (undecided), discarding the
    oldest undecided entries first (dict insertion order preserved in Python
    3.7+).
    """
    if not isinstance(triage, dict):
        return {}
    if len(triage) <= _MAX_TRIAGE_ENTRIES:
        return dict(triage)

    # Split into decided (yes/no) and undecided (maybe)
    decided: dict = {}
    undecided: dict = {}
    for sys_id, verdict in triage.items():
        if verdict in ('yes', 'no'):
            decided[sys_id] = verdict
        else:
            undecided[sys_id] = verdict

    # Fill from decided first, then undecided up to cap
    result: dict = {}
    for sys_id, verdict in decided.items():
        if len(result) >= _MAX_TRIAGE_ENTRIES:
            break
        result[sys_id] = verdict

    remaining_slots = _MAX_TRIAGE_ENTRIES - len(result)
    # Guard remaining_slots > 0 BEFORE slicing: when the cap is already filled by
    # decided verdicts (≥500 yes/no on one anchor), remaining_slots is 0 and the
    # slice `undecided_values[-0:]` would return the WHOLE undecided list (Python
    # `[-0:]` == `[:]`), defeating the cap (120-VERIFICATION WARNING). With the
    # guard the result stays ≤ _MAX_TRIAGE_ENTRIES in every case.
    if remaining_slots > 0:
        undecided_values = list(undecided.items())
        # Keep the NEWEST undecided entries (tail of insertion order = most recent)
        for sys_id, verdict in undecided_values[-remaining_slots:]:
            result[sys_id] = verdict

    return result


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def read_joins_lab_state() -> Optional[dict]:
    """Return the stored ``joins_lab`` dict, or ``None`` on cold start.

    Returns ``None`` when:
    - the key is absent from storage,
    - the stored value is not a ``dict``,
    - the ``schema_version`` field does not equal :data:`_SCHEMA_VERSION`.

    Callers treat a ``None`` return as a cold start (no previously pinned
    anchor).
    """
    data: Any = safe_user_get(_JOINS_LAB_KEY, default=None)
    if not isinstance(data, dict):
        return None
    if data.get('schema_version') != _SCHEMA_VERSION:
        return None  # stale or forged schema — discard, cold start
    return data


def write_full_state(
    anchor_sys_id: Optional[str] = None,
    anchor_fl_id: Optional[str] = None,
    anchor_volume_ie: Optional[str] = None,
    builder_rows: Optional[list] = None,
    builder_mode: str = 'exact',
    variants_on: bool = False,
    single_text: str = '',
    text_position: str = 'anywhere',
    flex_spacing: bool = False,
    bidirectional: bool = False,
    other_side_enabled: bool = False,
    other_side_rows: Optional[list] = None,
    other_side_combine: str = 'narrow',
    other_side_text_position: str = 'anywhere',
    triage: Optional[dict] = None,
    active_filter: Optional[dict] = None,
    view_mode: str = 'grid',
    anchor_page: Optional[int] = None,
    way: Optional[str] = None,
    fill: Optional[dict] = None,
    text_search: Optional[dict] = None,
) -> bool:
    """Persist the full Joins Lab working state to per-user storage.

    Builds the payload explicitly from named parameters so that no blob key
    (``full_text``, image bytes, candidate lists, etc.) can ever be copied
    in — even if a caller mistakenly tries to pass one.  Size caps are enforced
    at write time.

    :returns: ``True`` if the write succeeded, ``False`` on storage failure.

    Blob discipline: ONLY the named parameters are persisted.  Do NOT add
    ``full_text``, image data, result lists, or other blobs.  See the module
    docstring for the 778 MB ``search_history.json`` incident reference.
    """
    # Build the payload explicitly — whitelist ONLY known schema keys.
    # This is the primary blob-prevention mechanism.
    payload: dict = {
        'schema_version': _SCHEMA_VERSION,  # MUST stay 1 (see module docstring)

        # Anchor identity fields
        'anchor_sys_id': str(anchor_sys_id) if anchor_sys_id is not None else None,
        'anchor_fl_id': anchor_fl_id,
        'anchor_volume_ie': anchor_volume_ie,

        # Additional fields — caps enforced below
        'builder_rows': _cap_rows(builder_rows),
        # builder_mode holds the UI SEARCH TYPE ('responsa'|'exact'|'variants'|
        # 'fuzzy'|'regex'), not the engine mode — see joins_lab._persist_state.
        'builder_mode': builder_mode if isinstance(builder_mode, str) else 'responsa',
        'variants_on': bool(variants_on),
        # single-line-mode query text (Exact/Variants/Fuzzy/Regex) — NOT in the
        # word-model lines_state, so it must be persisted separately or it is lost
        # on restore (the search phrase would not be remembered).
        'single_text': (single_text[:_MAX_TERM_CHARS] if isinstance(single_text, str) else ''),
        'text_position': text_position if isinstance(text_position, str) else 'anywhere',
        'flex_spacing': bool(flex_spacing),
        'bidirectional': bool(bidirectional),
        'other_side_enabled': bool(other_side_enabled),
        'other_side_rows': _cap_rows(other_side_rows),
        'other_side_combine': other_side_combine if isinstance(other_side_combine, str) else 'narrow',
        'other_side_text_position': (other_side_text_position
                                     if isinstance(other_side_text_position, str) else 'anywhere'),
        'triage': _cap_triage(triage),
        'active_filter': active_filter if isinstance(active_filter, dict) else {},
        'view_mode': view_mode if isinstance(view_mode, str) else 'grid',
        # The page the fragment was turned to (None: its first).
        'anchor_page': (anchor_page if isinstance(anchor_page, int) and not isinstance(anchor_page, bool)
                        and anchor_page > 0 else None),
        # The way to search on show (None in a blob from before there were three), and the
        # words typed where the fragment breaks off.
        'way': clean_way(way),
        'fill': clean_fill(fill),
        'text_search': clean_text_search(text_search),
    }
    return safe_user_set(_JOINS_LAB_KEY, payload)


def read_full_state() -> Optional[dict]:
    """Return the stored ``joins_lab`` dict (including the added fields), or ``None``.

    Delegates to :func:`read_joins_lab_state` for the schema-version gate.
    Keys absent in legacy v1 blobs can be read by callers with
    ``.get(key, <default>)`` — they will simply be missing from the dict, not
    ``None`` at the top level.

    Returns ``None`` on cold start, schema mismatch, or absent key.
    """
    return read_joins_lab_state()


def write_anchor(
    anchor_sys_id: Optional[str],
    anchor_fl_id: Optional[str] = None,
    anchor_volume_ie: Optional[str] = None,
) -> bool:
    """Persist the current anchor fragment identity to per-user storage.

    Backward-compatible convenience wrapper.  Writes ONLY the
    anchor identity fields; the other keys are absent in the blob (which is
    fine — :func:`read_full_state` callers use ``.get()`` to access them with
    defaults).

    :param anchor_sys_id: The manuscript system number (e.g. ``'990001234'``).
        Pass ``None`` to write an explicit "no anchor" record.
    :param anchor_fl_id: Optional folio/leaf ID (e.g. ``'T-S 12.123.1r'``).
    :param anchor_volume_ie: Optional volume IE identifier for multi-volume MSS.
    :returns: ``True`` if the write succeeded, ``False`` on prune-race or other
        storage failure (mirroring :func:`web.safe_storage.safe_user_set`).

    Blob discipline: only identity fields are written.  Do NOT pass
    ``full_text``, image data, or search result lists.
    """
    payload: dict = {
        'schema_version': _SCHEMA_VERSION,
        'anchor_sys_id': str(anchor_sys_id) if anchor_sys_id is not None else None,
        'anchor_fl_id': anchor_fl_id,
        'anchor_volume_ie': anchor_volume_ie,
    }
    return safe_user_set(_JOINS_LAB_KEY, payload)


def read_anchor() -> Optional[dict]:
    """Convenience alias for the page restore path.

    Returns the validated storage dict (or ``None``) — identical to
    :func:`read_joins_lab_state`.  A caller can use this to check for a
    previously pinned anchor without knowing the internal schema details.
    """
    return read_joins_lab_state()


# What the puzzle page takes from one handoff (web/pages/puzzle.py): the Puzzle's limit, the same
# number on both sides (a join may be 20 fragments; the shelf picker's Add to Puzzle hands over up to 30).
PUZZLE_STAGING_MAX = PUZZLE_MAX_ITEMS
PUZZLE_STAGING_SOURCE_JOIN = 'join'  # a whole join or document, opened as a puzzle of its own
PUZZLE_STAGING_SOURCE_SHELF = 'shelf'  # the shelf picker's Add to Puzzle: added to the canvas the tab has


def stage_fragments_for_puzzle(sys_ids, source: str = PUZZLE_STAGING_SOURCE_JOIN) -> int:
    """Leave ``sys_ids`` for the puzzle page to add when it next opens; the number left. One may name its
    image as ``/puzzle?add=`` does (``web/puzzle_add_link.py::puzzle_add_param``).

    The one-time handoff the Joins Lab already uses (``puzzle_staging``): the
    caller then navigates to ``/puzzle``, which takes the key and adds each
    fragment in order. Ids are kept once each, in order, up to
    :data:`PUZZLE_STAGING_MAX`. Nothing is written for an empty list. 0 also
    when the storage refused the write: the caller must then stay where it is
    (at ``/puzzle`` there would be nothing to take).
    """
    from datetime import datetime, timezone

    kept = []
    for sys_id in sys_ids or []:
        sys_id = str(sys_id or '').strip()
        if sys_id and sys_id not in kept:
            kept.append(sys_id)
    kept = kept[:PUZZLE_STAGING_MAX]
    if not kept:
        return 0
    written = safe_user_set(_PUZZLE_STAGING_KEY, {
        'schema_version': 1,
        'fragments': kept,
        'source': source,
        'created_at': datetime.now(tz=timezone.utc).isoformat(),
    })
    return len(kept) if written else 0


# ---------------------------------------------------------------------------
# Results snapshot helpers (per-TAB transient cache — see constants above)
# ---------------------------------------------------------------------------

def _compact_candidate(c: Any) -> dict:
    """Serialise a ``Candidate`` dataclass (or dict) to a light JSON-able dict.

    Truncates the heavy ``full_text`` transcription field to
    :data:`_SNAPSHOT_FULLTEXT_CAP` chars — enough to keep the card snippet but
    not the whole page (blob discipline, even though tab storage is transient).
    """
    if dataclasses.is_dataclass(c) and not isinstance(c, type):
        d = dataclasses.asdict(c)
    elif isinstance(c, dict):
        d = dict(c)
    else:
        return {}
    ft = d.get('full_text') or ''
    if ft:
        d['full_text'] = str(ft)[:_SNAPSHOT_FULLTEXT_CAP]
    return d


def persist_results_snapshot(
    *,
    anchor_sys_id: Optional[str],
    raw_text_candidates: Any,
    vs_candidates: Any,
    vs_on: bool,
    vs_anchor_sid: Optional[str],
    enrichment: Any,
    ran: Optional[str] = None,
    hits: Any = None,
    fits: Any = None,
) -> bool:
    """Persist the current candidate result set under the per-user results key.

    Strictly bounded (see module constants): full_text truncated, candidate
    lists capped.  ``raw_text_candidates`` is the RAW text+cross-side baseline
    (NOT the merged display set) so the VS toggle keeps working after restore.
    ``ran`` is the way ('fill' | 'text' | 'build') the text results were asked for, ``hits`` the words
    marked in them (web/pages/joins_sentence.py::hit_lines), ``fits`` how those of the missing words
    stand at the tear (clean_fits).

    More results than the cap are not kept at all (``too_many``) and the search runs again: a part of
    them read as all ("300 results"), and those that look alike could be missing from it.

    :returns: ``True`` on success, ``False`` on storage failure (prune race).
    """
    found = list(raw_text_candidates or [])
    too_many = len(found) > _MAX_SNAPSHOT_CANDIDATES
    payload: dict = {
        'version': _RESULTS_SNAPSHOT_VERSION,
        'anchor_sys_id': str(anchor_sys_id or ''),
        'too_many': too_many,
        'raw_text_candidates': [] if too_many else [_compact_candidate(c) for c in found],
        'vs_candidates': [
            _compact_candidate(c)
            for c in list(vs_candidates or [])[:_MAX_SNAPSHOT_CANDIDATES]
        ],
        'vs_on': bool(vs_on),
        'vs_anchor_sid': vs_anchor_sid,
        'ran': clean_way(ran),
        'hits': clean_hits(hits),
        'fits': clean_fits(fits),
        'enrichment': enrichment if isinstance(enrichment, dict) and not too_many else {},
        'corrections': text_corrections.stamp(),
    }
    return safe_user_set(_RESULTS_KEY, payload)


def read_results_snapshot() -> Optional[dict]:
    """Return the per-user candidate snapshot, or ``None`` when absent/stale.

    Returns ``None`` when the key is absent, the value is not a dict, or its
    ``version`` does not match the current snapshot version. Where MiDRASH's texts have other corrections now
    (shared/text_corrections.py), its results are left out as ``too_many`` are: the search runs again.
    """
    data: Any = safe_user_get(_RESULTS_KEY, default=None)
    if not isinstance(data, dict) or data.get('version') != _RESULTS_SNAPSHOT_VERSION:
        return None
    if data.get('corrections') != text_corrections.stamp():
        return {**data, 'too_many': True, 'raw_text_candidates': [], 'vs_candidates': [], 'enrichment': {}}
    return data


def clear_results_snapshot() -> None:
    """Drop the per-user candidate snapshot (e.g. on New Search)."""
    safe_user_pop(_RESULTS_KEY, None)
