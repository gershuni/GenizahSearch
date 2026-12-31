# -*- coding: utf-8 -*-
"""
Exclusion Service for filtering out known manuscripts from search results.

Provides shared data models and logic for both web and desktop apps:
- ExclusionSource / ResolvedEntry dataclasses for multi-source tracking
- File parsing (txt one-per-line, CSV with column auto-detect)
- Shelfmark resolution via normalize_shelfmark + csv_bank lookup
- Serialization for session persistence
"""

import csv
import io
import logging
import uuid
from dataclasses import dataclass, field

from shared.browse_map_utils import normalize_shelfmark
from shared.same_manuscript import both_records
from shared.shown_shelfmark import contested

logger = logging.getLogger(__name__)

# Keywords for auto-detecting the shelfmark column in CSV headers
_SHELFMARK_KEYWORDS = {
    'shelfmark', 'shelf_mark', 'call_number', 'signature',
    'classmark', 'shelf mark', 'call_numbers',
}


@dataclass
class ResolvedEntry:
    """Per-row resolution detail for the resolution report table."""
    original: str
    normalized: str
    sys_id: str | None
    status: str  # 'found', 'not_found', 'duplicate'


@dataclass
class ExclusionSource:
    """A single source of excluded manuscripts (file import or list selection)."""
    label: str
    source_type: str  # 'list', 'file' or 'shelf'
    source_id: str
    sys_ids: set = field(default_factory=set)
    unresolved: list = field(default_factory=list)
    resolved_entries: list = field(default_factory=list)  # transient, not serialized


def parse_shelfmark_file(content: str) -> list[str]:
    """Parse a plain-text file with one shelfmark per line.

    Strips whitespace, ignores blank lines and comment lines (starting with #).
    """
    results = []
    for line in content.splitlines():
        stripped = line.strip()
        if stripped and not stripped.startswith('#'):
            results.append(stripped)
    return results


def parse_csv_shelfmarks(content: str) -> list[str]:
    """Parse a CSV file, auto-detecting the shelfmark column.

    Checks headers against known keywords (case-insensitive). Falls back to
    column 0 if no keyword match. Handles UTF-8 BOM encoding.
    """
    reader = csv.reader(io.StringIO(content))
    try:
        headers = next(reader)
    except StopIteration:
        return []

    # Strip BOM from first header cell
    if headers and headers[0].startswith('\ufeff'):
        headers[0] = headers[0].lstrip('\ufeff')

    # Auto-detect shelfmark column
    col_idx = 0
    for i, h in enumerate(headers):
        if h.strip().lower() in _SHELFMARK_KEYWORDS:
            col_idx = i
            break

    results = []
    for row in reader:
        if col_idx < len(row):
            val = row[col_idx].strip()
            if val:
                results.append(val)
    return results


def build_shelf_map(csv_bank: dict) -> dict[str, str]:
    """Build {normalized_shelfmark: sys_id} from csv_bank.

    Indexes both the primary shelfmark and all call_numbers_raw variants.
    Uses first-write-wins so the first sys_id mapped to a normalized form wins. Without the shelfmarks
    ``shelfmark_map`` leaves out (shown_shelfmark.py::contested).
    """
    shelf_map = {}
    names = []
    for sys_id, entry in csv_bank.items():
        # Primary shelfmark
        primary = entry.get('shelfmark', '')
        if primary:
            norm = normalize_shelfmark(primary)
            names.append((norm, sys_id, 'former_shelfmark' in entry))
            if norm and norm not in shelf_map:
                shelf_map[norm] = sys_id
        if entry.get('former_shelfmark'):
            names.append((normalize_shelfmark(entry['former_shelfmark']), sys_id, True))
        # Variant shelfmarks
        for variant in (entry.get('call_numbers_raw') or []):
            if variant:
                norm = normalize_shelfmark(variant)
                if norm and norm not in shelf_map:
                    shelf_map[norm] = sys_id
    for norm in contested(names):
        shelf_map.pop(norm, None)
    return shelf_map


def resolve_shelfmarks(
    raw_lines: list[str],
    shelf_map: dict[str, str],
    fallback=None,
) -> tuple[set[str], list[str], list[ResolvedEntry]]:
    """Resolve raw shelfmark strings to sys_ids via the shelf_map.

    ``fallback`` (optional) is called ONCE with every line the map missed and returns
    ``{line: sys_id}`` for the lines it resolves to a single record -- normally
    ``catalog_fallback(meta_mgr)``, the shared resolver's exact-or-catalogue-form answer
    (the catalogue-form fallback). Lines the map finds are never
    sent to it, so nothing found today changes.

    Returns:
        (resolved_sys_ids, unresolved_lines, resolved_entries)
    """
    resolved_ids: set[str] = set()
    unresolved: list[str] = []
    entries: list[ResolvedEntry] = []
    seen_ids: set[str] = set()

    rescued: dict[str, str] = {}
    if fallback is not None:
        misses = [raw for raw in raw_lines if shelf_map.get(normalize_shelfmark(raw)) is None]
        if misses:
            rescued = fallback(list(dict.fromkeys(misses))) or {}

    for raw in raw_lines:
        norm = normalize_shelfmark(raw)
        sys_id = shelf_map.get(norm)
        if sys_id is None:
            sys_id = rescued.get(raw)

        if sys_id is None:
            unresolved.append(raw)
            entries.append(ResolvedEntry(raw, norm, None, 'not_found'))
        elif sys_id in seen_ids:
            entries.append(ResolvedEntry(raw, norm, sys_id, 'duplicate'))
        else:
            resolved_ids.add(sys_id)
            seen_ids.add(sys_id)
            entries.append(ResolvedEntry(raw, norm, sys_id, 'found'))

    return resolved_ids, unresolved, entries


def catalog_fallback(meta_mgr):
    """A ``resolve_shelfmarks`` fallback over ``MetadataManager.resolve_catalog_forms``.

    One index pass for all the lines the map missed. Only a single-record answer counts:
    a catalogue form naming several fragments (a Mosseri unit with parts) stays not found.
    """
    def _fallback(lines):
        answers = meta_mgr.resolve_catalog_forms(lines)
        return {line: a['sys_id'] for line, a in answers.items() if a.get('sys_id')}
    return _fallback


def shelf_exclusion_source(sys_ids, label: str) -> ExclusionSource:
    """An exclusion chosen on the shelf (the shelf tree picker's multiple choice, PR 4): the picker's
    ids as they are, never resolved again from shelfmarks; an id of its own, so removing it never
    removes another source."""
    return ExclusionSource(label=label, source_type='shelf', source_id=f"shelf:{uuid.uuid4().hex[:12]}",
                           sys_ids=set(sys_ids), unresolved=[])


def compute_excluded_ids(sources: list[ExclusionSource]) -> set[str]:
    """Return the union of all sys_ids across sources, a manuscript with two records under both."""
    if not sources:
        return set()
    return both_records(set().union(*(s.sys_ids for s in sources)))


def serialize_sources(sources: list[ExclusionSource]) -> list[dict]:
    """Serialize sources for session persistence.

    Does NOT include resolved_entries (transient, too large for storage).
    """
    return [
        {
            'label': s.label,
            'source_type': s.source_type,
            'source_id': s.source_id,
            'sys_ids': sorted(s.sys_ids),
            'unresolved': s.unresolved,
        }
        for s in sources
    ]


def deserialize_sources(data: list[dict]) -> list[ExclusionSource]:
    """Reconstruct ExclusionSource list from serialized dicts.

    Handles missing/malformed entries gracefully — skips bad items with a warning.
    """
    sources = []
    if not isinstance(data, list):
        logger.warning("deserialize_sources: expected list, got %s", type(data).__name__)
        return sources

    for i, item in enumerate(data):
        try:
            sources.append(ExclusionSource(
                label=item['label'],
                source_type=item['source_type'],
                source_id=item['source_id'],
                sys_ids=set(item.get('sys_ids', [])),
                unresolved=item.get('unresolved', []),
                resolved_entries=[],
            ))
        except (KeyError, TypeError) as e:
            logger.warning("deserialize_sources: skipping malformed entry %d: %s", i, e)

    return sources
