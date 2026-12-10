#!/usr/bin/env python3
"""
Full PGP Data Import Script

Comprehensive import pipeline for the complete PGP dataset (~36K documents,
~36K fragments, ~24K footnotes, ~9K document sources). Replaces the two
v1 scripts (import_pgp_documents.py, import_document_sources.py) with a
single multi-pass pipeline.

Input files (in pgp_data/):
  - documents.csv       -- 35,839 PGP document records with full metadata
  - fragments.csv       -- 36,162 fragment records with collection/library metadata
  - footnotes.csv       -- 24,388 scholarship/footnotes records
  - transcriptions_linked.csv -- 9,364 transcriptions with sys_id links

Also requires:
  - libraries.csv       -- GenizahSearch shelfmark -> sys_id mapping
  - pgp_data/fist_shelfmarks_supplement.csv -- FIST supplement for matching

Output:
  - Populated 'documents' table (upsert, on_conflict=pgpid)
  - Populated 'document_sources' table (upsert, on_conflict=pgpid,source_scholar,doc_relation)
  - Populated 'document_footnotes' table (upsert, on_conflict=pgpid,source_slug,doc_relation)
  - Populated 'document_fragments' table (upsert, on_conflict=document_id,sys_id)
  - pgp_data/full_import_report.txt (verification report; gitignored, the kept copy is in the private repository)

Usage:
  python scripts/import_pgp_full.py --dry-run   # Validate and report (default)
  python scripts/import_pgp_full.py --execute    # Actually import data

Prerequisites:
  1. Run migrations in Supabase SQL Editor:
     - add_pgp_documents_tables.sql
     - add_pgp_metadata_columns.sql
     - add_page_info_column.sql
     - create_document_sources_table.sql
     - add_full_pgp_columns.sql
     - create_footnotes_table.sql
  2. Set SUPABASE_SERVICE_KEY environment variable (for --execute)
"""

import argparse
import csv
import io
import json
import os
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from dotenv import load_dotenv
load_dotenv()

try:
    from tqdm import tqdm
except ImportError:
    print("ERROR: tqdm not installed. Run: pip install tqdm")
    sys.exit(1)

try:
    from supabase import create_client, Client
except ImportError:
    print("ERROR: supabase not installed. Run: pip install supabase")
    sys.exit(1)

# Import normalize_shelfmark from existing export script
sys.path.insert(0, str(Path(__file__).parent))
from pgp_transcriptions_export import (
    normalize_shelfmark,
    load_genizahsearch_shelfmarks,  # noqa: F401 -- kept importable for older callers
    load_genizahsearch_shelfmarks_from_bytes,
)
from fetch_pgp_metadata import (
    PROVENANCE_FILENAME,
    verify_against_provenance,
)

IMPORT_PROVENANCE_FILENAME = 'import_provenance.json'

# Constants
BATCH_SIZE = 500  # Proven in v1 imports


def is_edition_relation(doc_relation: str) -> bool:
    '''Does this doc_relation denote an edition (i.e. transcribed source text)?

    ONE predicate, used by both the transcription selection here and the classification
    in scripts/update_doc_relation.py. They used to disagree: the classifier accepted any
    relation containing 'Edition' while this required exactly 'Digital Edition', so a
    compound 'Edition ; Translation' row -- or the bare 'Edition' that pgpid 38267 carries
    -- was classified as an edition while no row was selected for the transcription,
    leaving whatever was there before. The app then labels stale text with a fresh claim.
    '''
    return 'Edition' in (doc_relation or '')


def require_fist_supplement(path, allow_missing: bool) -> None:
    """Refuse to run without the FIST shelfmark supplement.

    It contributes ~35,600 shelfmarks that libraries.csv does not carry. Without it the
    PGP fragment match rate drops from 94.5% to 87.5% -- roughly 2,900 fragments that
    quietly fail to link, taking their IIIF image URLs with them. The old behaviour was
    to shrug and continue, so the loss showed up only as a slightly worse number in a
    report nobody diffed.
    """
    import os as _os
    if _os.path.exists(path):
        return
    if allow_missing:
        print("WARNING: proceeding WITHOUT the FIST supplement (--no-fist-supplement).")
        print("         Expect a materially lower fragment match rate.")
        print()
        return
    print("ERROR: FIST shelfmark supplement not found:", file=__import__("sys").stderr)
    print("         %s" % path, file=__import__("sys").stderr)
    print("", file=__import__("sys").stderr)
    print("Regenerate it with:  python scripts/fist_shelfmarks_export.py",
          file=__import__("sys").stderr)
    print("(it needs fist_data/FIST.db). Without it the fragment match rate falls from",
          file=__import__("sys").stderr)
    print("94.5% to 87.5%, so thousands of fragments lose their IIIF image links.",
          file=__import__("sys").stderr)
    print("Pass --no-fist-supplement if you really mean to run without it.",
          file=__import__("sys").stderr)
    raise SystemExit(1)



# ============================================
# DATA LOADING FUNCTIONS
# ============================================

def parse_tags(tags_str: str) -> List[str]:
    """
    Parse comma-separated tags into list.

    Example: "communal, marriage, trade" -> ["communal", "marriage", "trade"]
    """
    if not tags_str or tags_str.strip() == '':
        return []
    return [t.strip() for t in tags_str.split(',') if t.strip()]


def load_documents_full(documents_path: str) -> Dict[int, Dict]:
    """Path form of load_documents_full_from_bytes(), for callers that stamp no provenance.

    The pipeline's main() must NOT use this: it verifies a file's bytes and then parses
    the SAME bytes, so nothing can be swapped between the two. Re-opening by path here is
    exactly the window that closes.
    """
    with open(documents_path, 'rb') as fh:
        return load_documents_full_from_bytes(fh.read())


def load_documents_full_from_bytes(raw: bytes) -> Dict[int, Dict]:
    """
    Load ALL columns from documents.csv.

    Returns: Dict mapping pgpid (int) to full document record
    """
    documents = {}

    with io.StringIO(raw.decode('utf-8-sig'), newline=None) as f:
        reader = csv.DictReader(f)

        for row in reader:
            # Handle BOM in first column
            pgpid_str = row.get('\ufeffpgpid') or row.get('pgpid', '')

            if not pgpid_str:
                continue

            try:
                pgpid = int(pgpid_str)
            except ValueError:
                continue

            documents[pgpid] = {
                'pgpid': pgpid,
                'shelfmark_combined': row.get('shelfmark', ''),
                'document_type': row.get('type', ''),
                'tags': parse_tags(row.get('tags', '')),
                'description': row.get('description', '') or None,
                'doc_date_original': row.get('doc_date_original', '') or None,
                'doc_date_standard': row.get('doc_date_standard', '') or None,
                'doc_date_calendar': row.get('doc_date_calendar', '') or None,
                'inferred_date_display': row.get('inferred_date_display', '') or None,
                'inferred_date_standard': row.get('inferred_date_standard', '') or None,
                'inferred_date_rationale': row.get('inferred_date_rationale', '') or None,
                'inferred_date_notes': row.get('inferred_date_notes', '') or None,
                'languages_primary': row.get('languages_primary', '') or None,
                'languages_secondary': row.get('languages_secondary', '') or None,
                'language_note': row.get('language_note', '') or None,
                'scholarship_records': row.get('scholarship_records', '') or None,
                'shelfmarks_historic': row.get('shelfmarks_historic', '') or None,
                'has_transcription': row.get('has_transcription', '') == 'Y',
                'has_translation': row.get('has_translation', '') == 'Y',
                'input_by': row.get('input_by', '') or None,
                # Keep raw fields for fragment processing
                '_side': row.get('side', ''),
                '_shelfmark_raw': row.get('shelfmark', ''),
            }

    return documents


def load_fragment_metadata(fragments_path: str) -> Dict[str, Dict]:
    """Path form of load_fragment_metadata_from_bytes(), for callers that stamp no provenance.

    The pipeline's main() must NOT use this: it verifies a file's bytes and then parses
    the SAME bytes, so nothing can be swapped between the two. Re-opening by path here is
    exactly the window that closes.
    """
    with open(fragments_path, 'rb') as fh:
        return load_fragment_metadata_from_bytes(fh.read())


def load_fragment_metadata_from_bytes(raw: bytes) -> Dict[str, Dict]:
    """
    Load fragments.csv into shelfmark -> metadata lookup.

    Each row represents a unique physical fragment with its collection/library
    metadata and pgpid references (semicolon-separated for multi-document fragments).

    Returns: Dict mapping shelfmark to fragment metadata
    """
    fragments = {}

    with io.StringIO(raw.decode('utf-8-sig'), newline=None) as f:
        reader = csv.DictReader(f)

        for row in reader:
            # Handle BOM in first column
            shelfmark = row.get('\ufeffshelfmark') or row.get('shelfmark', '')

            if not shelfmark:
                continue

            fragments[shelfmark] = {
                'pgpids': row.get('pgpids', ''),
                'collection': row.get('collection', '') or None,
                'library': row.get('library', '') or None,
                'library_abbrev': row.get('library_abbrev', '') or None,
                'url': row.get('url', '') or None,
                'iiif_url': row.get('iiif_url', '') or None,
            }

    return fragments


def load_footnotes(footnotes_path: str) -> List[Dict]:
    """Path form of load_footnotes_from_bytes(), for callers that stamp no provenance.

    The pipeline's main() must NOT use this: it verifies a file's bytes and then parses
    the SAME bytes, so nothing can be swapped between the two. Re-opening by path here is
    exactly the window that closes.
    """
    with open(footnotes_path, 'rb') as fh:
        return load_footnotes_from_bytes(fh.read())


def load_footnotes_from_bytes(raw: bytes) -> List[Dict]:
    """
    Load footnotes.csv into list of footnote records.

    Each row has: document, document_id, source, source_slug, location,
    doc_relation, emendations, notes, url, content.

    Returns: List of footnote dicts (multiple per pgpid)
    """
    footnotes = []

    with io.StringIO(raw.decode('utf-8-sig'), newline=None) as f:
        reader = csv.DictReader(f)

        for row in reader:
            # Handle BOM in first column - document column is the URL, document_id is pgpid
            doc_id_str = row.get('\ufeffdocument_id') or row.get('document_id', '')

            # If document_id is empty, try extracting from 'document' URL column
            if not doc_id_str:
                doc_url = row.get('\ufeffdocument') or row.get('document', '')
                # URL format: https://geniza.princeton.edu/documents/1234/
                if doc_url:
                    parts = doc_url.rstrip('/').split('/')
                    doc_id_str = parts[-1] if parts else ''

            if not doc_id_str:
                continue

            try:
                pgpid = int(doc_id_str)
            except ValueError:
                continue

            content = row.get('content', '') or None
            content_length = len(content) if content else None

            # Combine emendations and notes into notes field
            emendations = row.get('emendations', '') or ''
            notes_raw = row.get('notes', '') or ''
            notes_combined = ''
            if emendations and notes_raw:
                notes_combined = f"{emendations}\n{notes_raw}"
            elif emendations:
                notes_combined = emendations
            elif notes_raw:
                notes_combined = notes_raw

            footnotes.append({
                'pgpid': pgpid,
                'source': row.get('source', ''),
                'source_slug': row.get('source_slug', '') or None,
                'doc_relation': row.get('doc_relation', '') or '',
                'location': row.get('location', '') or None,
                'url': row.get('url', '') or None,
                'notes': notes_combined or None,
                'content': content,
                'content_length': content_length,
            })

    return footnotes


def load_transcriptions(transcriptions_path: str) -> List[Dict]:
    """Path form of load_transcriptions_from_bytes(), for callers that stamp no provenance.

    The pipeline's main() must NOT use this: it verifies a file's bytes and then parses
    the SAME bytes, so nothing can be swapped between the two. Re-opening by path here is
    exactly the window that closes.
    """
    with open(transcriptions_path, 'rb') as fh:
        return load_transcriptions_from_bytes(fh.read())


def load_transcriptions_from_bytes(raw: bytes) -> List[Dict]:
    """
    Load ALL records from transcriptions_linked.csv.

    Each row is a source record (Digital Edition or Digital Translation)
    with pgpid, source_scholar, doc_relation, languages, content, content_length.

    Returns: List of all source records
    """
    records = []
    skipped = {'blank_pgpid': 0, 'non_integer_pgpid': 0}

    with io.StringIO(raw.decode('utf-8-sig'), newline=None) as f:
        reader = csv.DictReader(f)

        for row in reader:
            # Handle BOM in first column
            pgpid_str = row.get('\ufeffpgpid') or row.get('pgpid') or ''

            # The actual column might be sys_id first, pgpid second
            if not pgpid_str:
                pgpid_str = row.get('sys_id', '')

            # In transcriptions_linked.csv, pgpid is the second column
            if 'pgpid' in row:
                pgpid_str = row['pgpid']
            elif '\ufeffpgpid' in row:
                pgpid_str = row['\ufeffpgpid']

            if not pgpid_str:
                skipped['blank_pgpid'] += 1
                continue

            try:
                pgpid = int(pgpid_str)
            except ValueError:
                skipped['non_integer_pgpid'] += 1
                continue

            records.append({
                'pgpid': pgpid,
                'source_scholar': row.get('source_scholar', ''),
                'doc_relation': row.get('doc_relation', ''),
                'languages': row.get('languages', ''),
                'content': row.get('content', ''),
                'content_length': row.get('content_length', ''),
            })

    # Every row scripts/pgp_transcriptions_export.py writes carries an integer pgpid
    # (measured 2026-09-22: 10,037 rows, 0 skipped). A row this loop cannot use is a
    # format change under this importer, and a bare `continue` used to hide it.
    if any(skipped.values()):
        raise SystemExit(
            "ERROR: %d row(s) in transcriptions_linked.csv have no usable pgpid (%s). "
            "Regenerate it with scripts/pgp_transcriptions_export.py."
            % (sum(skipped.values()),
               ", ".join("%s=%d" % kv for kv in sorted(skipped.items()) if kv[1]))
        )

    return records


# ============================================
# RECORD PREPARATION FUNCTIONS
# ============================================

def detect_translation_language(content: str) -> str:
    """
    Detect if translation is Hebrew or English based on content.

    Check for Hebrew characters (U+0590-U+05FF) in first 500 chars.
    If >10 Hebrew chars found -> "Hebrew"
    Otherwise -> "English"
    """
    if not content:
        return "English"

    hebrew_count = sum(
        1 for c in content[:500]
        if 0x0590 <= ord(c) <= 0x05FF
    )
    return "Hebrew" if hebrew_count > 10 else "English"


def build_transcription_lookup(transcription_records: List[Dict]) -> Dict[int, Dict]:
    """pgpid -> the edition whose text becomes ``documents.transcription``.

    Two passes, and the order of both matters:

    1. The FIRST row whose relation is exactly ``Digital Edition``.
    2. Only if there is none, the first row of any other ``Edition`` relation -- which
       rescues documents like pgpid 38267 whose sole edition carries the bare relation
       ``Edition``.

    Both passes keep the FIRST match. That guard was briefly dropped from pass 1, so the
    LAST exact edition won instead: 657 documents silently received a different scholar's
    text and a different attribution (Gil where it should have been Goitein, Friedman
    where it should have been Olszowy-Schlanger). Attribution is not cosmetic here -- it
    is what the citation machinery prints -- so this lives in a function that can be
    tested rather than inline in main().
    """
    lookup: Dict[int, Dict] = {}

    for rec in transcription_records:
        pgpid = rec['pgpid']
        if pgpid not in lookup and rec['doc_relation'] == 'Digital Edition':
            lookup[pgpid] = {
                'content': rec['content'],
                'source_scholar': rec['source_scholar'],
            }

    for rec in transcription_records:
        pgpid = rec['pgpid']
        if pgpid not in lookup and is_edition_relation(rec['doc_relation']):
            lookup[pgpid] = {
                'content': rec['content'],
                'source_scholar': rec['source_scholar'],
            }

    return lookup


def prepare_document_records(
    documents: Dict[int, Dict],
    transcription_lookup: Dict[int, Dict]
) -> Tuple[List[Dict], List[Dict]]:
    """
    Prepare document records for upsert from full documents.csv data.

    For documents that have transcription content available in
    transcriptions_linked.csv, merges transcription text into the record.
    For documents WITHOUT transcription content, omits transcription/
    transcription_source keys so upsert does not null out existing data.

    Args:
        documents: Dict from load_documents_full()
        transcription_lookup: Dict[pgpid -> {content, source_scholar}] from
                              transcriptions_linked.csv (first Digital Edition per pgpid)

    Returns: (valid_records, issues)
    """
    valid_records = []
    issues = []
    with_transcription = 0
    without_transcription = 0

    for pgpid, doc in documents.items():
        # Build base record with all metadata columns
        doc_record = {
            'pgpid': pgpid,
            'shelfmark_combined': doc['shelfmark_combined'],
            'document_type': doc['document_type'],
            'tags': doc['tags'],
            'description': doc['description'],
            'doc_date_original': doc['doc_date_original'],
            'doc_date_standard': doc['doc_date_standard'],
            'doc_date_calendar': doc['doc_date_calendar'],
            'inferred_date_display': doc['inferred_date_display'],
            'inferred_date_standard': doc['inferred_date_standard'],
            'inferred_date_rationale': doc['inferred_date_rationale'],
            'inferred_date_notes': doc['inferred_date_notes'],
            'languages_primary': doc['languages_primary'],
            'languages_secondary': doc['languages_secondary'],
            'language_note': doc['language_note'],
            'scholarship_records': doc['scholarship_records'],
            'shelfmarks_historic': doc['shelfmarks_historic'],
            'has_transcription': doc['has_transcription'],
            'has_translation': doc['has_translation'],
            'input_by': doc['input_by'],
        }

        # Merge transcription text if available
        trans = transcription_lookup.get(pgpid)
        if trans and trans.get('content'):
            doc_record['transcription'] = trans['content']
            doc_record['transcription_source'] = trans['source_scholar']
            with_transcription += 1
        else:
            # Do NOT set transcription/transcription_source keys
            # so upsert preserves any existing data
            without_transcription += 1

        valid_records.append(doc_record)

    print(f"    Documents with transcription text: {with_transcription:,}")
    print(f"    Documents without transcription text: {without_transcription:,}")

    return valid_records, issues


def prepare_source_records(
    transcription_records: List[Dict]
) -> Tuple[List[Dict], Dict]:
    """
    Prepare document_sources records from transcriptions_linked.csv data.

    Reuses the exact pattern from import_document_sources.py:
    - Detects translation language (Hebrew vs English)
    - Computes sequence_order within (pgpid, doc_relation) groups
    - Maps fields to document_sources schema

    Returns: (prepared_records, stats)
    """
    prepared = []
    stats = {
        'total': 0,
        'digital_editions': 0,
        'digital_translations': 0,
        'translation_hebrew': 0,
        'translation_english': 0,
        'hybrid_types': 0,
        'pgpids_with_multiple_sources': 0,
    }

    # Track sequence order within (pgpid, doc_relation) groups
    sequence_tracker = defaultdict(int)
    pgpid_source_count = defaultdict(int)

    for row in transcription_records:
        pgpid = row['pgpid']
        source_scholar = row['source_scholar']
        doc_relation = row['doc_relation']
        languages = row['languages']
        content = row['content']
        content_length = row.get('content_length', '')

        # Compute content_length if missing
        try:
            content_len = int(content_length) if content_length else len(content or '')
        except ValueError:
            content_len = len(content or '')

        # Determine language based on doc_relation
        if doc_relation == 'Digital Translation':
            language = detect_translation_language(content)
            stats['digital_translations'] += 1
            if language == 'Hebrew':
                stats['translation_hebrew'] += 1
            else:
                stats['translation_english'] += 1
        elif doc_relation == 'Digital Edition':
            language = languages if languages else None
            stats['digital_editions'] += 1
        else:
            language = languages if languages else None
            stats['hybrid_types'] += 1

        # Compute sequence order
        key = (pgpid, doc_relation)
        sequence_tracker[key] += 1
        seq_order = sequence_tracker[key]

        pgpid_source_count[pgpid] += 1

        prepared.append({
            'pgpid': pgpid,
            'source_scholar': source_scholar,
            'doc_relation': doc_relation,
            'language': language,
            'content': content,
            'content_length': content_len,
            'sequence_order': seq_order,
        })

        stats['total'] += 1

    stats['pgpids_with_multiple_sources'] = sum(
        1 for count in pgpid_source_count.values() if count > 1
    )

    return prepared, stats


def prepare_footnote_records(
    footnotes: List[Dict],
    valid_pgpids: Optional[set] = None
) -> Tuple[List[Dict], List[Dict]]:
    """
    Prepare document_footnotes records for upsert.

    Deduplicates by (pgpid, source_slug, doc_relation) composite key.
    Filters out footnotes referencing pgpids not in documents table (FK safety).

    Returns: (valid_records, issues)
    """
    valid_records = []
    issues = []
    seen_keys = set()
    duplicate_count = 0
    orphan_count = 0

    for fn in footnotes:
        pgpid = fn['pgpid']
        source = fn.get('source', '')
        source_slug = fn.get('source_slug')
        doc_relation = fn.get('doc_relation', '')

        # Filter out footnotes referencing pgpids not in documents table
        if valid_pgpids is not None and pgpid not in valid_pgpids:
            orphan_count += 1
            continue

        if not source:
            issues.append({
                'pgpid': pgpid,
                'issue_type': 'missing_source',
                'details': 'Footnote has no source text'
            })
            continue

        if not doc_relation:
            issues.append({
                'pgpid': pgpid,
                'issue_type': 'missing_doc_relation',
                'details': f'Footnote has no doc_relation (source: {source[:60]})'
            })
            continue

        # Deduplicate by composite key
        key = (pgpid, source_slug, doc_relation)
        if key in seen_keys:
            duplicate_count += 1
            continue
        seen_keys.add(key)

        valid_records.append({
            'pgpid': pgpid,
            'source': source,
            'source_slug': source_slug,
            'doc_relation': doc_relation,
            'location': fn.get('location'),
            'url': fn.get('url'),
            'notes': fn.get('notes'),
            'content': fn.get('content'),
            'content_length': fn.get('content_length'),
        })

    if orphan_count > 0:
        print(f"    Orphan footnotes (pgpid not in documents): {orphan_count:,}")
    if duplicate_count > 0:
        print(f"    Deduplicated: removed {duplicate_count:,} duplicate footnotes")

    return valid_records, issues


def build_page_info_lookup(documents: Dict[int, Dict]) -> Dict[Tuple[int, str], str]:
    """(pgpid, normalized fragment shelfmark) -> side, e.g. 'recto' / 'verso'.

    documents.csv carries a combined shelfmark ("A + B") and a parallel side string
    ("recto ; verso"); zipping them is how the superseded v1 importer populated
    document_fragments.page_info. import_pgp_full.py loaded `side` and never used it, so
    the column has gone unmaintained since February.

    It decides which document a two-sided fragment resolves to
    (shared/document_service.py) and which page's text is shown
    (shared/browse_service.py), so losing it shows the wrong side's transcription.
    """
    lookup: Dict[Tuple[int, str], str] = {}

    for pgpid, doc in documents.items():
        shelfmark = doc.get('_shelfmark_raw') or ''
        side = doc.get('_side') or ''
        if not shelfmark or not side.strip():
            continue

        parts = [p.strip() for p in shelfmark.split(' + ')]
        sides = [x.strip() for x in side.split(' ; ')]

        for index, part in enumerate(parts):
            if index >= len(sides) or not sides[index]:
                continue
            normalized = normalize_shelfmark(part)
            if normalized:
                # setdefault, not assignment: a combined shelfmark can repeat a fragment
                # ("T-S 12.1 + T-S 12.1", side "recto ; verso"). document_fragments is
                # unique on (document_id, sys_id) so only one row can exist for the pair
                # anyway -- keep the FIRST side rather than silently keeping the last.
                lookup.setdefault((pgpid, normalized), sides[index])

    return lookup


def prepare_fragment_records_from_csv(
    fragment_metadata: Dict[str, Dict],
    gs_lookup: Dict[str, str],
    valid_pgpids: Optional[set] = None,
    page_info_lookup: Optional[Dict[Tuple[int, str], str]] = None
) -> Tuple[List[Dict], List[Dict]]:
    """
    Build document_fragments records from fragments.csv.

    Each fragment row has pgpids (semicolon-separated) and metadata.
    For each fragment+pgpid combination, creates a record with sys_id
    looked up via shelfmark normalization.

    Filters out fragments referencing pgpids not in documents table (FK safety).

    Assigns sequence_order by grouping fragments per pgpid and ordering
    them by order of encounter.

    Returns: (valid_records, issues)
    """
    valid_records = []
    issues = []
    seen_keys = set()
    orphan_count = 0

    # First pass: collect all records grouped by pgpid for sequence ordering
    pgpid_fragments = defaultdict(list)

    for shelfmark, meta in fragment_metadata.items():
        pgpids_str = meta['pgpids']
        normalized = normalize_shelfmark(shelfmark)
        sys_id = gs_lookup.get(normalized)

        if not sys_id:
            issues.append({
                'shelfmark': shelfmark,
                'issue_type': 'unmatched_fragment',
                'details': f'Normalized "{normalized}" not in libraries.csv'
            })
            continue

        for pgpid_str in pgpids_str.split(';'):
            pgpid_str = pgpid_str.strip()
            if not pgpid_str:
                continue
            try:
                pgpid = int(pgpid_str)
            except ValueError:
                continue

            # Filter out fragments referencing pgpids not in documents table
            if valid_pgpids is not None and pgpid not in valid_pgpids:
                orphan_count += 1
                continue

            key = (pgpid, sys_id)
            if key in seen_keys:
                continue
            seen_keys.add(key)

            pgpid_fragments[pgpid].append({
                'sys_id': sys_id,
                'shelfmark': shelfmark,
                'page_info': (page_info_lookup or {}).get((pgpid, normalized)),
                'collection': meta.get('collection'),
                'library': meta.get('library'),
                'library_abbrev': meta.get('library_abbrev'),
                'fragment_url': meta.get('url'),
                'iiif_url': meta.get('iiif_url'),
            })

    if orphan_count > 0:
        print(f"    Orphan fragments (pgpid not in documents): {orphan_count:,}")

    # Second pass: assign sequence_order and flatten
    for pgpid, frags in pgpid_fragments.items():
        for seq, frag in enumerate(frags, start=1):
            valid_records.append({
                'document_id': pgpid,
                'sys_id': frag['sys_id'],
                'shelfmark': frag['shelfmark'],
                'sequence_order': seq,
                'collection': frag['collection'],
                'library': frag['library'],
                'library_abbrev': frag['library_abbrev'],
                'fragment_url': frag['fragment_url'],
                'iiif_url': frag['iiif_url'],
                'page_info': frag['page_info'],
            })

    return valid_records, issues


# ============================================
# INFRASTRUCTURE
# ============================================

def upsert_in_batches(
    client: Client,
    table_name: str,
    records: List[Dict],
    on_conflict: str,
    dry_run: bool = True
) -> int:
    """
    Upsert records in batches, grouped by COLUMN SET, with a progress bar.

    The grouping is load-bearing, not tidiness. prepare_document_records() deliberately
    omits `transcription` / `transcription_source` for documents that have no edition
    content, so the upsert leaves whatever is already stored alone. PostgREST sends one
    request per batch whose column list is the UNION of the payload's keys, and a record
    that omitted a key is then written as NULL because another record in the same batch
    carried it. That silently erased both fields on 8 documents in the 2026-09-22 refresh
    (897, 4093, 7336, 11073, 11265, 11266, 26420, 38240), and re-running does not repair
    them -- omitting the key now preserves the NULL.

    Batching each distinct column set separately restores the omission semantics.

    Returns: Number of records processed
    """
    if not records:
        return 0

    groups: Dict[frozenset, List[Dict]] = defaultdict(list)
    for record in records:
        groups[frozenset(record.keys())].append(record)

    if len(groups) > 1:
        sizes = ", ".join(str(len(g)) for g in sorted(groups.values(), key=len, reverse=True))
        print(f"    {len(groups)} distinct column sets ({sizes}); batched separately "
              f"so omitted columns are preserved")

    processed = 0
    total = len(records)
    with tqdm(total=total, desc=f"Importing {table_name}") as progress:
        for group in groups.values():
            for i in range(0, len(group), BATCH_SIZE):
                batch = group[i:i + BATCH_SIZE]

                if not dry_run:
                    client.table(table_name).upsert(
                        batch, on_conflict=on_conflict
                    ).execute()

                processed += len(batch)
                progress.update(len(batch))

    return processed


def read_optional_bytes(path) -> Optional[bytes]:
    """The file's bytes; None when it is missing OR cannot be read (reported). For the
    manifest: an unreadable manifest is a verification problem the override may waive,
    not a crash."""
    try:
        with open(path, 'rb') as fh:
            return fh.read()
    except FileNotFoundError:
        return None
    except OSError as exc:
        print(f"WARNING: could not read {path}: {exc}")
        return None


def invalidate_import_provenance(pgp_data_dir: str) -> None:
    """Remove the previous import record BEFORE the first row is pushed.

    The record is written last, after all four passes. Until then the old record still
    describes the previous import -- with the same row counts, because upserts change
    content, not counts -- so a run that dies between the first push and the final write
    (Ctrl-C, a PostgREST error, a locked report file) left a record the exporter would
    corroborate and stamp onto half-applied data. With no record on disk, an interrupted
    import simply cannot be stamped until it is re-run to completion.
    """
    path = os.path.join(pgp_data_dir, IMPORT_PROVENANCE_FILENAME)
    if os.path.exists(path):
        os.remove(path)
        print(f"Removed the previous {IMPORT_PROVENANCE_FILENAME}; a new one is written only "
              "if this import completes.")


def write_import_provenance(pgp_data_dir: str, after_counts: Dict[str, int],
                            verified: bool = True, supabase_url: Optional[str] = None,
                            upstream: Optional[Dict] = None) -> None:
    """Write what this import pushed, and the row counts it left behind.

    The sidecar export reads THIS file, not the fetch-time one, and only stamps the
    upstream commit into pgp.db's meta if the counts it exports corroborate these -- and
    if it is exporting from the same project this record names.

    `upstream` is the manifest PARSED FROM THE BYTES THAT VERIFIED THE IMPORT. This
    function opens nothing: re-reading upstream_provenance.json here let a fetch that
    landed during the (long) push record the new commit against rows prepared from the
    old one -- and the after-counts still corroborated, so the sidecar published A's data
    as B.
    """
    from datetime import timezone

    # A manifest that FAILED verification must not lend its commit id to the import
    # record: --no-provenance-check means "import these anyway", not "and vouch for
    # them". Row-count corroboration downstream cannot detect altered files with
    # unchanged counts, so the sidecar would carry a commit whose checksums did not match.
    upstream = dict(upstream or {}) if verified else {}

    record = {
        'imported_at': datetime.now(timezone.utc).isoformat(),
        'imported_by': 'scripts/import_pgp_full.py',
        'supabase_counts_after': dict(after_counts),
        # Explicit either way. A record without the key used to be indistinguishable
        # from one written by an older importer that did not know about verification.
        'inputs_verified': bool(verified),
    }
    if supabase_url:
        record['supabase_url'] = supabase_url
    if not verified:
        record['note'] = ('imported with --no-provenance-check; no upstream commit is '
                          'recorded because the CSVs did not match their manifest')
    for key in ('upstream_repo', 'upstream_commit', 'upstream_committed'):
        if upstream.get(key):
            record[key] = upstream[key]

    path = os.path.join(pgp_data_dir, IMPORT_PROVENANCE_FILENAME)
    with open(path, 'w', encoding='utf-8') as fh:
        json.dump(record, fh, indent=2, sort_keys=True)
        fh.write('\n')
    print(f"Wrote {path}")


def capture_table_counts(client) -> Dict[str, int]:
    """Capture current row counts for all PGP tables.

    A failed count query used to be recorded as 0. These numbers go into
    import_provenance.json, which is the sidecar exporter's only corroboration, so a
    transient error here silently turned a good import into one the exporter must reject
    (or, before the push, into a before-count of 0 and a report full of false deltas).
    Let it raise: no record is better than a wrong one.
    """
    counts = {}
    for table in ['documents', 'document_fragments', 'document_sources', 'document_footnotes']:
        response = client.table(table).select('*', count='exact', head=True).execute()
        if response.count is None:
            raise RuntimeError(f"Supabase returned no row count for {table}")
        counts[table] = response.count
    return counts


DRY_RUN_REPORT_FILENAME = 'full_import_dry_run_report.txt'


def write_verification_report(
    before: Dict[str, int],
    after: Dict[str, int],
    stats: Dict,
    all_issues: List[Dict],
    report_path: str,
    dry_run: bool = False,
):
    """Write comprehensive before/after verification report.

    A dry run writes one too (to DRY_RUN_REPORT_FILENAME, not the execute report): the
    procedure says "read the report, then --execute", and until this existed the file it
    pointed at was the PREVIOUS execute's report.
    """
    with open(report_path, 'w', encoding='utf-8') as f:
        f.write("=" * 60 + "\n")
        f.write("Full PGP Import Verification Report%s\n" % (" -- DRY RUN" if dry_run else ""))
        f.write("=" * 60 + "\n")
        f.write(f"Generated: {datetime.now().isoformat()}\n\n")

        if dry_run:
            f.write("DRY RUN: nothing was written to Supabase and no row counts were "
                    "captured.\nThe figures below describe what --execute WOULD push.\n\n")
        else:
            f.write("Table Row Counts (Before -> After):\n")
            f.write("-" * 50 + "\n")
            for table in ['documents', 'document_fragments', 'document_sources',
                          'document_footnotes']:
                b = before.get(table, 0)
                a = after.get(table, 0)
                delta = a - b
                f.write(f"  {table:25s}: {b:>8,} -> {a:>8,} (delta: {delta:+,d})\n")
            f.write("\n")

        f.write("Records Prepared Per Pass:\n")
        f.write("-" * 50 + "\n")
        f.write(f"  Pass 1 - Documents:          {stats.get('doc_count', 0):>8,}\n")
        f.write(f"  Pass 2 - Document Sources:   {stats.get('source_count', 0):>8,}\n")
        f.write(f"  Pass 3 - Footnotes:          {stats.get('footnote_count', 0):>8,}\n")
        f.write(f"  Pass 4 - Fragment Links:     {stats.get('fragment_count', 0):>8,}\n")
        f.write("\n")

        f.write("Source Statistics:\n")
        f.write("-" * 50 + "\n")
        f.write(f"  Digital Editions:   {stats.get('digital_editions', 0):>8,}\n")
        f.write(f"  Digital Translations: {stats.get('digital_translations', 0):>6,}\n")
        f.write(f"    Hebrew:           {stats.get('translation_hebrew', 0):>8,}\n")
        f.write(f"    English:          {stats.get('translation_english', 0):>8,}\n")
        f.write("\n")

        f.write("Issues:\n")
        f.write("-" * 50 + "\n")
        f.write(f"  Total issues: {len(all_issues):,}\n")
        if all_issues:
            issue_types = defaultdict(int)
            for issue in all_issues:
                issue_types[issue.get('issue_type', 'unknown')] += 1
            for itype, count in sorted(issue_types.items()):
                f.write(f"    {itype}: {count:,}\n")
        f.write("\n")

        # Success rate
        total_attempted = (
            stats.get('doc_count', 0) +
            stats.get('source_count', 0) +
            stats.get('footnote_count', 0) +
            stats.get('fragment_count', 0)
        )
        total_delta = sum(
            after.get(t, 0) - before.get(t, 0)
            for t in ['documents', 'document_fragments', 'document_sources', 'document_footnotes']
        )
        f.write(f"Success Rate:\n")
        f.write(f"  Total records attempted: {total_attempted:,}\n")
        if not dry_run:
            f.write(f"  Total new/updated rows:  {total_delta:,}\n")


# ============================================
# MAIN PIPELINE
# ============================================

def main():
    parser = argparse.ArgumentParser(
        description='Full PGP data import into Supabase',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python scripts/import_pgp_full.py --dry-run   # Validate data (default)
  python scripts/import_pgp_full.py --execute   # Actually import

Prerequisites:
  1. Run all migrations in Supabase SQL Editor
  2. Set SUPABASE_SERVICE_KEY environment variable
        """
    )

    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        '--dry-run', action='store_true', default=True,
        help='Validate data and show what would be imported (default)'
    )
    group.add_argument(
        '--execute', action='store_true',
        help='Actually import data to Supabase'
    )
    parser.add_argument(
        '--no-fist-supplement', action='store_true',
        help='Run without pgp_data/fist_shelfmarks_supplement.csv (much worse matching)'
    )
    parser.add_argument(
        '--no-provenance-check', action='store_true',
        help='Import CSVs that were not fetched by scripts/fetch_pgp_metadata.py'
    )

    args = parser.parse_args()
    dry_run = not args.execute

    print("=" * 60)
    print("Full PGP Data Import")
    print("=" * 60)
    print()
    print(f"Mode: {'DRY RUN (validation only)' if dry_run else 'EXECUTE (writing to database)'}")
    print()

    # Determine paths
    script_dir = Path(__file__).parent
    project_dir = script_dir.parent

    documents_path = project_dir / 'pgp_data' / 'documents.csv'
    fragments_path = project_dir / 'pgp_data' / 'fragments.csv'
    footnotes_path = project_dir / 'pgp_data' / 'footnotes.csv'
    transcriptions_path = project_dir / 'pgp_data' / 'transcriptions_linked.csv'
    libraries_path = project_dir / 'libraries.csv'
    fist_supplement_path = project_dir / 'pgp_data' / 'fist_shelfmarks_supplement.csv'
    report_path = project_dir / 'pgp_data' / 'full_import_report.txt'

    # Verify input files exist
    missing_files = []
    for path, desc in [
        (documents_path, 'pgp_data/documents.csv'),
        (fragments_path, 'pgp_data/fragments.csv'),
        (footnotes_path, 'pgp_data/footnotes.csv'),
        (transcriptions_path, 'pgp_data/transcriptions_linked.csv'),
        (libraries_path, 'libraries.csv'),
    ]:
        if not path.exists():
            missing_files.append(desc)

    if missing_files:
        print("ERROR: Missing input files:")
        for f in missing_files:
            print(f"  - {f}")
        return 1

    # Check environment for execute mode
    client = None
    if not dry_run:
        supabase_url = os.environ.get('SUPABASE_URL')
        supabase_key = os.environ.get('SUPABASE_SERVICE_KEY')

        if not supabase_url:
            print("ERROR: SUPABASE_URL environment variable not set.")
            print("       Set it to the project URL this run should write to.")
            return 1

        if not supabase_key:
            print("ERROR: SUPABASE_SERVICE_KEY environment variable not set.")
            print("       This is required to bypass RLS for bulk insert.")
            print("       Get it from: Supabase Dashboard -> Settings -> API -> service_role secret")
            return 1

        print(f"Supabase URL: {supabase_url}")
        print()

        client = create_client(supabase_url, supabase_key)

    # ============================================
    # STEP 1: LOAD ALL DATA SOURCES
    # ============================================
    print("Step 1: Loading data sources...")
    print()

    require_fist_supplement(str(fist_supplement_path), args.no_fist_supplement)

    # The three CSVs are replaced one at a time by the fetch step, so an interrupted run
    # can leave a mixed-vintage set -- exactly what pinning to one upstream commit is
    # meant to prevent. Verify the checksums the fetch recorded before importing anything.
    pgp_data_dir = str(project_dir / 'pgp_data')

    # Read every input ONCE. The verifier checks THESE bytes and the loaders below parse
    # THESE bytes; verifying by path and then re-opening the files left a window in which
    # a swapped-and-restored CSV was imported under a clean manifest.
    raw = {
        'documents.csv': documents_path.read_bytes(),
        'fragments.csv': fragments_path.read_bytes(),
        'footnotes.csv': footnotes_path.read_bytes(),
        'transcriptions_linked.csv': transcriptions_path.read_bytes(),
        'libraries.csv': libraries_path.read_bytes(),
        'fist_shelfmarks_supplement.csv': (
            fist_supplement_path.read_bytes() if fist_supplement_path.exists() else None
        ),
    }
    # The manifest too: the commit recorded at the end comes from THESE bytes.
    manifest_path = project_dir / 'pgp_data' / PROVENANCE_FILENAME
    raw[PROVENANCE_FILENAME] = read_optional_bytes(manifest_path)
    problems = verify_against_provenance(pgp_data_dir, contents=raw)
    verified_upstream = {}
    if raw[PROVENANCE_FILENAME] is not None:
        try:
            verified_upstream = json.loads(raw[PROVENANCE_FILENAME].decode('utf-8')) or {}
        except (ValueError, UnicodeDecodeError):
            verified_upstream = {}
    provenance_problems = list(problems)
    if problems:
        if args.no_provenance_check:
            print("WARNING: importing CSVs that do not match %s (--no-provenance-check):"
                  % PROVENANCE_FILENAME)
            for problem in problems:
                print("  %s" % problem)
            print()
        else:
            print("ERROR: the CSVs in pgp_data/ do not match %s:" % PROVENANCE_FILENAME,
                  file=sys.stderr)
            for problem in problems:
                print("  %s" % problem, file=sys.stderr)
            print("", file=sys.stderr)
            print("Re-run:  python scripts/fetch_pgp_metadata.py", file=sys.stderr)
            print("Or pass --no-provenance-check to import them anyway.", file=sys.stderr)
            return 1
    else:
        print("  CSV set verified against %s" % PROVENANCE_FILENAME)
    print()

    print("  Loading GenizahSearch shelfmarks from libraries.csv...")
    gs_lookup = load_genizahsearch_shelfmarks_from_bytes(
        raw['libraries.csv'], raw['fist_shelfmarks_supplement.csv']
    )
    print(f"    Loaded {len(gs_lookup):,} normalized shelfmarks")
    print()

    print("  Loading documents from documents.csv...")
    documents = load_documents_full_from_bytes(raw['documents.csv'])
    print(f"    Loaded {len(documents):,} document records")
    print()

    print("  Loading fragment metadata from fragments.csv...")
    fragment_metadata = load_fragment_metadata_from_bytes(raw['fragments.csv'])
    print(f"    Loaded {len(fragment_metadata):,} fragment records")
    print()

    print("  Loading footnotes from footnotes.csv...")
    footnotes = load_footnotes_from_bytes(raw['footnotes.csv'])
    print(f"    Loaded {len(footnotes):,} footnote records")
    print()

    print("  Loading transcriptions from transcriptions_linked.csv...")
    transcription_records = load_transcriptions_from_bytes(raw['transcriptions_linked.csv'])
    print(f"    Loaded {len(transcription_records):,} transcription/source records")
    print()

    # ============================================
    # STEP 2: CAPTURE BEFORE COUNTS (execute only)
    # ============================================
    before_counts = {}
    if not dry_run:
        print("Step 2: Capturing before-counts...")
        before_counts = capture_table_counts(client)
        for table, count in before_counts.items():
            print(f"    {table}: {count:,}")
        print()

    # ============================================
    # STEP 3: BUILD TRANSCRIPTION LOOKUP
    # ============================================
    print("Step 3: Building transcription lookup...")

    transcription_lookup = build_transcription_lookup(transcription_records)

    print(f"    Documents with Digital Edition content: {len(transcription_lookup):,}")
    print()

    # ============================================
    # STEP 4: PREPARE ALL RECORD SETS
    # ============================================
    print("Step 4: Preparing records for import...")
    print()

    print("  Preparing document records...")
    doc_records, doc_issues = prepare_document_records(documents, transcription_lookup)
    print(f"    Valid documents: {len(doc_records):,}")
    if doc_issues:
        print(f"    Issues: {len(doc_issues):,}")
    print()

    print("  Preparing document_sources records...")
    source_records, source_stats = prepare_source_records(transcription_records)
    print(f"    Valid sources: {len(source_records):,}")
    print(f"    Digital Editions: {source_stats['digital_editions']:,}")
    print(f"    Digital Translations: {source_stats['digital_translations']:,}")
    print(f"      Hebrew: {source_stats['translation_hebrew']:,}")
    print(f"      English: {source_stats['translation_english']:,}")
    print(f"    Documents with multiple sources: {source_stats['pgpids_with_multiple_sources']:,}")
    print()

    # Build set of valid pgpids for FK safety filtering
    valid_pgpids = set(documents.keys())

    print("  Preparing footnote records...")
    footnote_records, footnote_issues = prepare_footnote_records(footnotes, valid_pgpids)
    print(f"    Valid footnotes: {len(footnote_records):,}")
    if footnote_issues:
        print(f"    Issues: {len(footnote_issues):,}")
    print()

    print("  Preparing fragment records...")
    page_info_lookup = build_page_info_lookup(documents)
    print(f"    Fragment sides known (recto/verso): {len(page_info_lookup):,}")
    frag_records, frag_issues = prepare_fragment_records_from_csv(
        fragment_metadata, gs_lookup, valid_pgpids, page_info_lookup
    )
    with_page_info = sum(1 for r in frag_records if r.get('page_info'))
    print(f"    Fragment links carrying page_info: {with_page_info:,}")
    print(f"    Valid fragment links: {len(frag_records):,}")
    print(f"    Unmatched fragments: {len(frag_issues):,}")
    if fragment_metadata:
        match_rate = len(frag_records) / (len(frag_records) + len(frag_issues)) * 100 if (len(frag_records) + len(frag_issues)) > 0 else 0
        print(f"    Match rate: {match_rate:.1f}%")
    print()

    # Combine all issues
    all_issues = doc_issues + footnote_issues + frag_issues

    # ============================================
    # STEP 5: REPORT STATISTICS
    # ============================================
    print("=" * 60)
    print("SUMMARY")
    print("=" * 60)
    print()
    print(f"  Documents to upsert:         {len(doc_records):>8,}")
    print(f"  Document sources to upsert:  {len(source_records):>8,}")
    print(f"  Footnotes to upsert:         {len(footnote_records):>8,}")
    print(f"  Fragment links to upsert:    {len(frag_records):>8,}")
    print()
    print(f"  Total issues:                {len(all_issues):>8,}")
    if all_issues:
        issue_types = defaultdict(int)
        for issue in all_issues:
            issue_types[issue.get('issue_type', 'unknown')] += 1
        for itype, count in sorted(issue_types.items()):
            print(f"    {itype}: {count:,}")
    print()

    # ============================================
    # STEP 6: EXECUTE OR DRY-RUN EXIT
    # ============================================
    stats = {
        'doc_count': len(doc_records),
        'source_count': len(source_records),
        'footnote_count': len(footnote_records),
        'fragment_count': len(frag_records),
        'digital_editions': source_stats['digital_editions'],
        'digital_translations': source_stats['digital_translations'],
        'translation_hebrew': source_stats['translation_hebrew'],
        'translation_english': source_stats['translation_english'],
    }

    if dry_run:
        # The procedure says "read the report, then --execute". Write one for THIS run --
        # the execute report on disk describes the previous import, not these inputs.
        dry_run_report_path = project_dir / 'pgp_data' / DRY_RUN_REPORT_FILENAME
        write_verification_report({}, {}, stats, all_issues, str(dry_run_report_path),
                                  dry_run=True)
        print("DRY RUN COMPLETE")
        print()
        print(f"Would import {len(doc_records):,} documents")
        print(f"Would import {len(source_records):,} document sources")
        print(f"Would import {len(footnote_records):,} footnotes")
        print(f"Would create {len(frag_records):,} fragment links")
        print()
        print(f"Report: {dry_run_report_path}")
        print("To execute import, run with --execute flag")
        return 0

    # Execute mode
    print("Step 6: Importing to Supabase...")
    print()

    # From the first upsert onward the previous import record describes a Supabase that
    # no longer exists. Drop it now, so an interrupted run leaves nothing for the
    # exporter to corroborate; it is rewritten below only if every pass completes.
    invalidate_import_provenance(pgp_data_dir)
    print()

    # Pass 1: Documents (no FK dependencies)
    print("Pass 1: Upserting documents...")
    docs_processed = upsert_in_batches(
        client, 'documents', doc_records,
        on_conflict='pgpid', dry_run=False
    )
    print(f"  Processed {docs_processed:,} documents")
    print()

    # Pass 2: Document sources (FK to documents.pgpid)
    print("Pass 2: Upserting document_sources...")
    sources_processed = upsert_in_batches(
        client, 'document_sources', source_records,
        on_conflict='pgpid,source_scholar,doc_relation', dry_run=False
    )
    print(f"  Processed {sources_processed:,} document sources")
    print()

    # Pass 3: Footnotes (FK to documents.pgpid)
    print("Pass 3: Upserting document_footnotes...")
    footnotes_processed = upsert_in_batches(
        client, 'document_footnotes', footnote_records,
        on_conflict='pgpid,source_slug,doc_relation', dry_run=False
    )
    print(f"  Processed {footnotes_processed:,} footnotes")
    print()

    # Pass 4: Fragment links (FK to documents.pgpid)
    print("Pass 4: Upserting document_fragments...")
    frags_processed = upsert_in_batches(
        client, 'document_fragments', frag_records,
        on_conflict='document_id,sys_id', dry_run=False
    )
    print(f"  Processed {frags_processed:,} fragment links")
    print()

    # Capture after-counts
    print("Capturing after-counts...")
    after_counts = capture_table_counts(client)
    for table, count in after_counts.items():
        delta = count - before_counts.get(table, 0)
        print(f"    {table}: {count:,} (delta: {delta:+,d})")
    print()

    # Write verification report
    print(f"Writing verification report to {report_path}...")
    write_verification_report(before_counts, after_counts, stats, all_issues, str(report_path))

    # Record what was actually PUSHED, so the sidecar export can stamp provenance that
    # describes the Supabase snapshot rather than whatever CSVs happen to sit on this
    # machine. Without this the exporter can label a database with a commit that was
    # downloaded but never imported -- or that another machine imported instead.
    write_import_provenance(pgp_data_dir, after_counts, verified=not provenance_problems,
                            supabase_url=supabase_url, upstream=verified_upstream)
    print()

    print("IMPORT COMPLETE")
    print()
    print(f"  Documents processed:    {docs_processed:,}")
    print(f"  Sources processed:      {sources_processed:,}")
    print(f"  Footnotes processed:    {footnotes_processed:,}")
    print(f"  Fragments processed:    {frags_processed:,}")
    print(f"  Issues:                 {len(all_issues):,}")

    return 0


if __name__ == '__main__':
    sys.exit(main())
