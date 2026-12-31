# -*- coding: utf-8 -*-
"""
Document Service for PGP document-fragment relationships.

This module provides PgpService class and module-level functions for accessing
PGP document data from the local pgp.db SQLite sidecar:
- get_document_for_fragment(sys_id) -> dict | None
- get_fragments_for_document(pgpid) -> list[dict]
- get_transcription_for_document(pgpid) -> str | None
- get_document_metadata(pgpid) -> dict | None
- get_sources_for_document(pgpid) -> list[dict]
- get_all_sources_for_fragment(sys_id) -> list[dict]
- get_editions_for_document(pgpid) -> list[dict]
- get_translations_for_document(pgpid) -> list[dict]
- get_sys_ids_with_transcriptions(sys_ids) -> set[str]
- get_fragments_by_tag(tag) -> list[dict]
- pgp_join_label(row) -> str
- split_pgp_languages(value) -> list[str]
- get_all_distinct_tags() -> list[str]
- parse_transcription_sections(transcription) -> dict
- get_section_for_page(transcription, page_num, sections) -> str | None
- parse_html_sections(html_content) -> dict

All functions handle errors gracefully, returning None or empty lists
rather than raising exceptions. When the sidecar database is missing,
the service degrades gracefully (is_available() returns False).

Thread-safe: uses per-thread SQLite connections via ThreadLocalConnection
so concurrent NiceGUI run.io_bound() calls each get their own connection.
"""

import json
import logging
import re
import sqlite3
from html import unescape
from html.parser import HTMLParser
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

from shared.same_manuscript import also, of_either_record, with_other_records
from shared.thread_local_db import ThreadLocalConnection, sqlite_file_uri

logger = logging.getLogger(__name__)

# Default sidecar location
_SIDECAR_FILENAME = "pgp.db"
_SIDECAR_DIR = "pgp_data"


def _find_project_root() -> Optional[Path]:
    """Find the project root by looking for libraries.csv up from this file."""
    current = Path(__file__).resolve().parent
    for _ in range(5):  # Up to 5 levels
        if (current / "libraries.csv").exists():
            return current
        current = current.parent
    return None


def _row_to_dict(row: sqlite3.Row, json_columns: tuple = ()) -> dict:
    """Convert sqlite3.Row to dict with JSON deserialization.

    Args:
        row: A sqlite3.Row object.
        json_columns: Column names whose TEXT values should be parsed
            via json.loads() back to Python objects (lists/dicts).

    Returns:
        Plain dict with JSON columns deserialized.
    """
    d = dict(row)
    for col in json_columns:
        if col in d and d[col] is not None:
            try:
                d[col] = json.loads(d[col])
            except (json.JSONDecodeError, TypeError):
                pass  # Leave as-is if parsing fails
    return d


def select_pgp_page_entry(entries, page_num=None):
    """Pick the PGP fragment link that belongs to a given page.

    ``entries`` is an ordered sequence of mappings carrying a
    ``page_info`` key -- rows of ``document_fragments`` for one sys_id, or
    anything shaped like them. Returns the chosen entry, or ``None`` when
    there is nothing to choose from.

    The rule: with a page number AND more than one candidate, the first
    entry whose ``page_info`` is exactly 'recto' (page 1) or 'verso'
    (anything else) wins; otherwise the first entry does. Note that
    'recto and verso' -- 768 rows in the live sidecar -- deliberately
    matches NEITHER, which is the behaviour every existing caller of
    get_document_for_fragment already has.

    Extracted so the desktop results-table PGP badge resolves the SAME
    document the reading dialog opens for that row.
    144 manuscripts in the live sidecar have both a recto-tagged and a
    verso-tagged document, and the lowest pgpid is not reliably the recto,
    so 'pick one per manuscript' sends verso rows to the wrong page.
    """
    entries = list(entries or [])
    if not entries:
        return None
    if page_num and len(entries) > 1:
        target_page = 'recto' if page_num == 1 else 'verso'
        for entry in entries:
            if entry['page_info'] == target_page:
                return entry
    return entries[0]


class PgpService:
    """Service for accessing PGP document data from the SQLite sidecar."""

    def __init__(self, db_path: str = None, thread_safe: bool = False):
        """
        Initialize PgpService.

        Args:
            db_path: Path to pgp.db. If None, auto-detect from project root.
            thread_safe: If True, use per-thread connections for NiceGUI web app.
                        Desktop app should leave this False (single-threaded).
        """
        self._conn = None  # ThreadLocalConnection or sqlite3.Connection
        self._db_path: Optional[str] = None

        # Resolve db_path
        if db_path is None:
            # Check user-updated sidecar location first (the user's data folder)
            import os
            from shared import data_location
            user_path = data_location.data_path(_SIDECAR_DIR, _SIDECAR_FILENAME,
                                                without_localappdata=data_location.RELATIVE)
            if os.path.isfile(user_path):
                db_path = user_path
            else:
                root = _find_project_root()
                if root:
                    db_path = str(root / _SIDECAR_DIR / _SIDECAR_FILENAME)

        if db_path is None:
            logger.warning("PgpService: No db_path provided and project root not found")
            return

        self._db_path = db_path
        db_file = Path(db_path)

        if not db_file.exists():
            logger.warning(f"PgpService: Sidecar database not found at {db_path}")
            return

        try:
            uri = sqlite_file_uri(db_path)
            if thread_safe:
                self._conn = ThreadLocalConnection(
                    uri, row_factory=sqlite3.Row, timeout=10.0
                )
            else:
                self._conn = sqlite3.connect(
                    uri, uri=True, check_same_thread=True, timeout=10.0
                )
                self._conn.row_factory = sqlite3.Row
            logger.info(f"PgpService: Connected to {db_path}")
        except Exception as e:
            logger.error(f"PgpService: Failed to connect to {db_path}: {e}")
            self._conn = None

    def is_available(self) -> bool:
        """Returns True if the sidecar database connection is active."""
        return self._conn is not None

    def get_document_for_fragment(self, sys_id: str, page_num: int = None, *,
                                  strict: bool = False) -> Optional[Dict[str, Any]]:
        """
        Get the PGP document associated with a fragment.

        Args:
            sys_id: The GenizahSearch system ID for the fragment
            page_num: Optional page number (1=recto, 2=verso) to select the correct
                      document when multiple PGP documents exist for the same fragment

        Returns:
            Document dict with all fields (pgpid, shelfmark_combined, document_type,
            tags, doc_date_original, doc_date_standard, inferred_date_display,
            description, transcription, transcription_source, pgp_url, doc_relation),
            or None if not found or on error.

        Note:
            The doc_relation field indicates the source type ('Digital Edition' for
            transcriptions, 'Digital Translation' for translations). The transcription
            field always contains the imported content regardless of doc_relation.
            Future: translations could be offered as a separate version option.

            *strict*: raise when a query fails instead of answering None (a caller that must tell "none" from "could not read": the plain record page); a sidecar that is not there still answers None.
        """
        if not sys_id or not self._conn:
            return None

        try:
            # Step 1: Find all fragment links for this sys_id.
            # ORDER BY document_id: the 'first fragment' fallback below was
            # relying on unspecified SQLite row order, so which document a
            # multi-document fragment resolved to was not guaranteed to be
            # stable -- and the desktop badge's batch query (ordered by
            # pgpid) could disagree with it. Same rule, same order, both.
            cursor = self._conn.execute(
                "SELECT document_id, page_info FROM document_fragments "
                "WHERE sys_id = ? ORDER BY document_id",
                (sys_id,)
            )
            frags = cursor.fetchall()

            if not frags:
                return None

            # One rule, shared with the desktop badge's batch path.
            chosen = select_pgp_page_entry(frags, page_num)
            pgpid = chosen['document_id'] if chosen else None
            matched_page_info = chosen['page_info'] if chosen else None

            if not pgpid:
                return None

            # Step 2: Get the full document
            cursor = self._conn.execute(
                "SELECT * FROM documents WHERE pgpid = ?", (pgpid,)
            )
            row = cursor.fetchone()
            doc = _row_to_dict(row, json_columns=('tags',)) if row else None
            if doc and matched_page_info:
                doc['_fragment_page_info'] = matched_page_info
            return doc

        except Exception as e:
            if strict:
                raise
            logger.error(f"Error getting document for fragment {sys_id}: {e}")
            return None

    def get_document_ids_for_fragment(self, sys_id: str) -> List[int]:
        """Every PGP document a fragment is linked to (a fragment may have one for its recto and one for
        its verso), by id, each once. ``get_document_for_fragment`` chooses one of them; this lists all.
        Returns an empty list if none, or on error."""
        if not sys_id or not self._conn:
            return []
        try:
            cursor = self._conn.execute(
                "SELECT DISTINCT document_id FROM document_fragments "
                "WHERE sys_id = ? AND document_id IS NOT NULL ORDER BY document_id",
                (sys_id,)
            )
            return [row[0] for row in cursor]
        except Exception as e:
            logger.error(f"Error getting documents for fragment {sys_id}: {e}")
            return []

    def get_fragments_for_document(self, pgpid: int, *, strict: bool = False) -> List[Dict[str, Any]]:
        """
        Get all fragments for a PGP document, ordered by sequence.

        Args:
            pgpid: The PGP document ID

        Returns:
            List of fragment dicts (id, document_id, sys_id, shelfmark,
            sequence_order, page_info), ordered by sequence_order ASC.
            Returns empty list if not found or on error.

            *strict*: raise when the query fails instead of answering empty (the plain pages, which
            must tell "one fragment" from "could not read"); a sidecar that is not there still answers empty.
        """
        if not pgpid or not self._conn:
            return []

        try:
            cursor = self._conn.execute(
                "SELECT * FROM document_fragments WHERE document_id = ? ORDER BY sequence_order",
                (pgpid,)
            )
            return [dict(row) for row in cursor]

        except Exception as e:
            if strict:
                raise
            logger.error(f"Error getting fragments for document {pgpid}: {e}")
            return []

    def get_transcription_for_document(self, pgpid: int) -> Optional[str]:
        """
        Get the transcription text for a PGP document.

        Args:
            pgpid: The PGP document ID

        Returns:
            Transcription string, or None if not found, empty, or on error.
        """
        if not pgpid or not self._conn:
            return None

        try:
            cursor = self._conn.execute(
                "SELECT transcription FROM documents WHERE pgpid = ?", (pgpid,)
            )
            row = cursor.fetchone()

            if row:
                transcription = row['transcription']
                # Return None for empty strings as well
                return transcription if transcription else None

            return None

        except Exception as e:
            logger.error(f"Error getting transcription for document {pgpid}: {e}")
            return None

    def get_document_metadata(self, pgpid: int) -> Optional[Dict[str, Any]]:
        """
        Get metadata for a PGP document.

        Args:
            pgpid: The PGP document ID

        Returns:
            Dict with document_type, tags, date fields, description, pgp_url,
            shelfmark_combined. Returns None if not found or on error.

        Note:
            Date columns are: doc_date_original, doc_date_standard, inferred_date_display
        """
        if not pgpid or not self._conn:
            return None

        try:
            cursor = self._conn.execute(
                "SELECT document_type, tags, doc_date_original, doc_date_standard, "
                "inferred_date_display, description, pgp_url, shelfmark_combined "
                "FROM documents WHERE pgpid = ?", (pgpid,)
            )
            row = cursor.fetchone()
            return _row_to_dict(row, json_columns=('tags',)) if row else None

        except Exception as e:
            logger.error(f"Error getting metadata for document {pgpid}: {e}")
            return None

    def get_sources_for_document(self, pgpid: int) -> List[Dict[str, Any]]:
        """
        Get all sources (editions and translations) for a PGP document.

        Args:
            pgpid: The PGP document ID

        Returns:
            List of source dicts ordered by: doc_relation (Edition first, then Translation),
            then sequence_order. Returns empty list if not found or on error.

        Note:
            Each source dict contains: id, pgpid, source_scholar, doc_relation,
            content, language, content_length, sequence_order, created_at.
        """
        if not pgpid or not self._conn:
            return []

        try:
            # Order by doc_relation (Editions first alphabetically before Translations)
            # then by sequence_order
            cursor = self._conn.execute(
                "SELECT * FROM document_sources WHERE pgpid = ? "
                "ORDER BY doc_relation, sequence_order",
                (pgpid,)
            )
            return [_row_to_dict(row, json_columns=('sections',)) for row in cursor]

        except Exception as e:
            logger.error(f"Error getting sources for document {pgpid}: {e}")
            return []

    def get_all_sources_for_fragment(self, sys_id: str, *, strict: bool = False) -> List[Dict[str, Any]]:
        """
        Get all sources (editions and translations) for ALL PGP documents linked to a fragment.

        Some fragments have multiple PGP documents (e.g., one for recto, one for verso).
        This function retrieves sources from ALL linked documents.

        Args:
            sys_id: The GenizahSearch system ID for the fragment

        Returns:
            List of source dicts from all linked documents, ordered by: doc_relation
            (Edition first), then sequence_order. Each source includes 'page_info'
            from fragment link (recto/verso). Returns empty list if not found.

            *strict*: raise when a query fails instead of answering empty (a caller that must tell "none" from "could not read"); a sidecar that is not there still answers empty, as the chooser shows nothing from it.
        """
        if not sys_id or not self._conn:
            return []

        try:
            # Get all fragment links for this sys_id
            cursor = self._conn.execute(
                "SELECT document_id, page_info FROM document_fragments WHERE sys_id IN (?, ?)",
                (sys_id, also(sys_id) or sys_id)      # a manuscript the catalogue has twice: both its records'
            )
            frags = cursor.fetchall()

            if not frags:
                return []

            # Build page_info map
            page_map = {f['document_id']: f['page_info'] for f in frags}
            pgpids = list(page_map.keys())

            # Batch get sources for all linked documents (2 queries instead of N+1)
            placeholders = ','.join('?' * len(pgpids))
            cursor = self._conn.execute(
                f"SELECT * FROM document_sources WHERE pgpid IN ({placeholders}) "
                f"ORDER BY doc_relation, sequence_order",
                pgpids
            )

            all_sources = []
            for row in cursor:
                source = _row_to_dict(row, json_columns=('sections',))
                source['page_info'] = page_map.get(source['pgpid'])
                all_sources.append(source)

            # Sort: Editions first, then by sequence_order
            all_sources.sort(key=lambda x: (
                0 if 'Edition' in (x.get('doc_relation') or '') else 1,
                x.get('sequence_order', 0)
            ))

            return all_sources

        except Exception as e:
            if strict:
                raise
            logger.error(f"Error getting all sources for fragment {sys_id}: {e}")
            return []

    def get_editions_for_document(self, pgpid: int) -> List[Dict[str, Any]]:
        """
        Get Digital Editions for a PGP document.

        Args:
            pgpid: The PGP document ID

        Returns:
            List of edition source dicts (doc_relation contains 'Edition').
            Useful for transcription selector with multiple scholars.
        """
        if not pgpid or not self._conn:
            return []

        try:
            cursor = self._conn.execute(
                "SELECT * FROM document_sources WHERE pgpid = ? "
                "AND doc_relation LIKE '%Edition%' ORDER BY sequence_order",
                (pgpid,)
            )
            return [_row_to_dict(row, json_columns=('sections',)) for row in cursor]

        except Exception as e:
            logger.error(f"Error getting editions for document {pgpid}: {e}")
            return []

    def get_translations_for_document(self, pgpid: int) -> List[Dict[str, Any]]:
        """
        Get Digital Translations for a PGP document.

        Args:
            pgpid: The PGP document ID

        Returns:
            List of translation source dicts (doc_relation contains 'Translation').
            Each includes a 'language' field (Hebrew or English).
        """
        if not pgpid or not self._conn:
            return []

        try:
            cursor = self._conn.execute(
                "SELECT * FROM document_sources WHERE pgpid = ? "
                "AND doc_relation LIKE '%Translation%' ORDER BY sequence_order",
                (pgpid,)
            )
            return [_row_to_dict(row, json_columns=('sections',)) for row in cursor]

        except Exception as e:
            logger.error(f"Error getting translations for document {pgpid}: {e}")
            return []

    def get_sys_ids_with_transcriptions(self, sys_ids: List[str]) -> Set[str]:
        """
        Batch check which sys_ids have PGP transcriptions.

        Args:
            sys_ids: List of system IDs to check

        Returns:
            Set of sys_ids that have linked PGP documents with transcriptions
        """
        if not sys_ids or not self._conn:
            return set()

        try:
            result_set = set()
            # Chunk to stay under SQLite variable limit (999)
            batch_size = 500
            for i in range(0, len(sys_ids), batch_size):
                batch = sys_ids[i:i + batch_size]
                placeholders = ','.join('?' * len(batch))
                cursor = self._conn.execute(
                    f"SELECT DISTINCT sys_id FROM document_fragments "
                    f"WHERE sys_id IN ({placeholders})",
                    batch
                )
                result_set.update(row['sys_id'] for row in cursor)
            return result_set

        except Exception as e:
            logger.error(f"Error batch checking transcriptions: {e}")
            return set()

    def get_descriptions_for_sys_ids(self, sys_ids: List[str]) -> Dict[str, str]:
        """What PGP says each of these manuscripts is: ``{sys_id: description}``, whole, for those
        a PGP document describes. A manuscript of several documents gets the first one's (the order
        of ``get_document_for_fragment``). Raises when the query fails."""
        found: Dict[str, str] = {}
        sys_ids = list(sys_ids or [])
        if not self._conn:
            return found
        for i in range(0, len(sys_ids), 500):       # stay under the SQLite variable limit (999)
            batch = sys_ids[i:i + 500]
            for row in self._conn.execute(
                    "SELECT f.sys_id, d.description FROM document_fragments f "
                    "JOIN documents d ON d.pgpid = f.document_id "
                    f"WHERE f.sys_id IN ({','.join('?' * len(batch))}) AND d.description <> '' "
                    "ORDER BY f.document_id", batch):
                found.setdefault(row['sys_id'], row['description'])
        return found

    def get_sys_ids_with_pgp_text(self, sys_ids: List[str]) -> Set[str]:
        """Batch check which sys_ids have actual readable PGP transcription OR
        translation TEXT.

        DISTINCT from :meth:`get_sys_ids_with_transcriptions`, which only checks
        whether a sys_id is *linked* to any PGP document (document_fragments
        presence -- ~34K sys_ids, nearly the whole corpus). This method joins
        through to ``documents`` and requires the precomputed availability flags
        ``has_transcription`` / ``has_translation`` (~7.3K sys_ids), i.e. there is
        genuine manual text to READ. Used by the new "has manual transcription"
        indicator; the existing PGP badge keeps its link-presence helper untouched.

        Args:
            sys_ids: List of system IDs to check.

        Returns:
            Set of sys_ids linked to a PGP document with transcription/translation text.
        """
        asked = list(sys_ids or [])
        sys_ids = with_other_records(asked)     # its texts are shown under both
        if not sys_ids or not self._conn:
            return set()

        try:
            result_set: Set[str] = set()
            batch_size = 500  # stay under the SQLite variable limit (999)
            for i in range(0, len(sys_ids), batch_size):
                batch = sys_ids[i:i + batch_size]
                placeholders = ','.join('?' * len(batch))
                cursor = self._conn.execute(
                    f"SELECT DISTINCT f.sys_id FROM document_fragments f "
                    f"JOIN documents d ON d.pgpid = f.document_id "
                    f"WHERE f.sys_id IN ({placeholders}) "
                    f"AND (d.has_transcription = 1 OR d.has_translation = 1)",
                    batch
                )
                result_set.update(row['sys_id'] for row in cursor)
            return of_either_record(asked, result_set)
        except Exception as e:
            logger.error(f"Error batch checking PGP text presence: {e}")
            return set()

    def get_all_pgp_link_sys_ids(self) -> Set[str]:
        """Return the FULL corpus set of sys_ids that have a PGP link.

        This is the same link-presence signal the green "PGP" badge uses
        (``document_fragments`` row presence, ~34K sys_ids) -- "has PGP info" --
        but corpus-wide with no input list, so the catalog "Browse by
        identification" PGP filter can intersect it against the full result set
        before pagination. Distinct from the text-presence helper
        :meth:`get_sys_ids_with_pgp_text`.
        """
        if not self._conn:
            return set()
        try:
            cursor = self._conn.execute(
                "SELECT DISTINCT sys_id FROM document_fragments"
            )
            return {row['sys_id'] for row in cursor if row['sys_id']}
        except Exception as e:
            logger.error(f"Error fetching all PGP-link sys_ids: {e}")
            return set()

    def get_all_joined_sys_ids(self) -> Set[str]:
        """Every fragment of a PGP document of several fragments, corpus-wide: the joins PGP
        knows, the fragments the shelf picker's details name PGP partners for (its join sign,
        ``shared/shelfmark_tree_signs.py``). Empty without the sidecar or on error."""
        if not self._conn:
            return set()
        try:
            cursor = self._conn.execute(
                "SELECT DISTINCT sys_id FROM document_fragments WHERE document_id IN ("
                "  SELECT document_id FROM document_fragments GROUP BY document_id"
                "  HAVING COUNT(DISTINCT sys_id) > 1)"
            )
            return {row['sys_id'] for row in cursor if row['sys_id']}
        except Exception as e:
            logger.error(f"Error fetching PGP joined sys_ids: {e}")
            return set()

    def get_sys_ids_with_editions(self, sys_ids: Optional[List[str]] = None, *,
                                  strict: bool = False) -> Set[str]:
        """Batch check which sys_ids have a PGP scholarly EDITION.

        EDITIONS-ONLY: matches ``document_sources.doc_relation LIKE '%Edition%'``
        (e.g. 'Edition', 'Digital Edition', 'Edition ; Translation'), so a
        translation-only manuscript is NOT in the set. This is distinct from
        the :meth:`get_sys_ids_with_pgp_text` (which also counts
        translations) and from :meth:`get_sys_ids_with_transcriptions` (link
        presence). Pairs with :func:`shared.fgp_service.get_sys_ids_with_fgp_editions`
        (FGP 'Digital Edition') to form the full scholarly-editions union.

        Args:
            sys_ids: List of system IDs to check, or ``None`` for the FULL corpus
                set (used by the catalog editions filter). An empty list returns
                ``set()``.

        Returns:
            Set of sys_ids linked to a PGP document with a scholarly edition.
            *strict*: raise when a query fails instead of answering empty (a caller that must tell "none" from "could not read"); a sidecar that is not there still answers empty, as the chooser shows nothing from it.
        """
        if not self._conn:
            return set()
        if sys_ids is not None and not sys_ids:
            return set()

        base = (
            "SELECT DISTINCT f.sys_id FROM document_fragments f "
            "JOIN documents d ON d.pgpid = f.document_id "
            "JOIN document_sources ds ON ds.pgpid = d.pgpid "
            "WHERE ds.doc_relation LIKE '%Edition%'"
        )
        try:
            result_set: Set[str] = set()
            if sys_ids is None:
                cursor = self._conn.execute(base)
                result_set.update(row['sys_id'] for row in cursor if row['sys_id'])
                return of_either_record(None, result_set)
            asked, sys_ids = sys_ids, with_other_records(sys_ids)
            batch_size = 500  # stay under the SQLite variable limit (999)
            for i in range(0, len(sys_ids), batch_size):
                batch = sys_ids[i:i + batch_size]
                placeholders = ','.join('?' * len(batch))
                cursor = self._conn.execute(
                    f"{base} AND f.sys_id IN ({placeholders})",
                    batch,
                )
                result_set.update(row['sys_id'] for row in cursor if row['sys_id'])
            return of_either_record(asked, result_set)
        except Exception as e:
            if strict:
                raise
            logger.error(f"Error batch checking PGP editions: {e}")
            return set()

    def get_pgp_page_urls_for_sys_ids(
        self, sys_ids: List[str]
    ) -> Dict[str, List[Dict[str, Any]]]:
        """Batch every PGP page candidate for each sys_id, ordered by pgpid.

        Companion to :meth:`get_sys_ids_with_transcriptions`, which answers
        only *whether* a manuscript has PGP info. The desktop badge needs a
        real url to be clickable, and one query for the whole visible page
        is far cheaper than a lookup per click.

        Returns the CANDIDATES rather than one url per manuscript, because
        a manuscript can be linked to several documents and which one a
        given results row means depends on that row's page. Hand the list
        to :func:`select_pgp_page_entry` with the row's page number -- the
        same rule :meth:`get_document_for_fragment` applies.

        Args:
            sys_ids: System IDs to look up. An empty list returns ``{}``.

        EVERY linked document is returned, including one whose ``pgp_url``
        is empty -- filtering those out HERE would hide a candidate from
        the page selection that follows, and the row would then fall back
        to a different page's document instead of correctly offering no
        link at all. Decide link availability from the
        CHOSEN entry, after selecting.

        Returns:
            ``{sys_id: [{'page_info': ..., 'pgp_url': ...}, ...]}`` ordered
            by pgpid. ``pgp_url`` is nullable TEXT in the sidecar, so an
            entry's url may be ``None`` or ``''``.
        """
        if not self._conn or not sys_ids:
            return {}
        pages: Dict[str, List[Dict[str, Any]]] = {}
        try:
            batch_size = 500  # stay under the SQLite variable limit (999)
            for i in range(0, len(sys_ids), batch_size):
                batch = sys_ids[i:i + batch_size]
                placeholders = ','.join('?' * len(batch))
                cursor = self._conn.execute(
                    "SELECT f.sys_id AS sys_id, f.page_info AS page_info, "
                    "d.pgp_url AS pgp_url "
                    "FROM document_fragments f "
                    "JOIN documents d ON d.pgpid = f.document_id "
                    f"WHERE f.sys_id IN ({placeholders}) "
                    "ORDER BY f.sys_id, d.pgpid",
                    batch,
                )
                for row in cursor:
                    sid = row['sys_id']
                    if sid:
                        pages.setdefault(sid, []).append({
                            'page_info': row['page_info'],
                            'pgp_url': row['pgp_url'],
                        })
            return pages
        except Exception as e:
            logger.error(f"Error batch fetching PGP page urls: {e}")
            return {}

    def get_pgp_urls_for_pgpids(self, pgpids: List[int], *, strict: bool = False) -> Dict[int, str]:
        """Batch map ``pgpid -> pgp_url``.

        For rows that name one SPECIFIC PGP document rather than a
        manuscript -- a PGP-tag hit, whose snippet is that document's
        transcription. Stronger than resolving by page
        (:meth:`get_pgp_page_urls_for_sys_ids` +
        :func:`select_pgp_page_entry`), and needs no page at all.

        Returns:
            ``{pgpid: pgp_url}`` for the pgpids with a non-empty url; the
            others are absent, never mapped to ''.

            *strict*: raise when a query fails instead of answering {} (the plain record page,
            whose PGP credits must not go out without their addresses); a sidecar that is not
            there still answers {}.
        """
        if not self._conn or not pgpids:
            return {}
        urls: Dict[int, str] = {}
        try:
            batch_size = 500  # stay under the SQLite variable limit (999)
            for i in range(0, len(pgpids), batch_size):
                batch = pgpids[i:i + batch_size]
                placeholders = ','.join('?' * len(batch))
                cursor = self._conn.execute(
                    "SELECT pgpid, pgp_url FROM documents "
                    f"WHERE pgpid IN ({placeholders})",
                    batch,
                )
                for row in cursor:
                    if row['pgpid'] is not None and row['pgp_url']:
                        urls[row['pgpid']] = row['pgp_url']
            return urls
        except Exception as e:
            if strict:
                raise
            logger.error(f"Error batch fetching PGP urls by pgpid: {e}")
            return {}

    def get_fragments_by_tag(self, tag: str) -> List[Dict[str, Any]]:
        """
        Get all fragments linked to PGP documents with a specific tag.

        Uses SQLite json_each() for efficient tag matching.
        Returns one row per (document, fragment) pair with document metadata,
        ordered by document and then fragment order. A fragment in two tagged
        documents appears twice.

        Args:
            tag: Tag string to search for (e.g., "communal", "marriage")

        Returns:
            List of dicts with sys_id, shelfmark, document_type, description, pgpid,
            transcription, and fragment_index / fragment_count (its place in the document).
            Returns empty list if not found or on error.
        """
        if not tag or not self._conn:
            return []

        try:
            # Step 1: Find documents with this tag via json_each()
            cursor = self._conn.execute(
                "SELECT pgpid, shelfmark_combined, document_type, description, transcription "
                "FROM documents d, json_each(d.tags) je "
                "WHERE je.value = ?",
                (tag,)
            )
            docs = cursor.fetchall()

            if not docs:
                return []

            # Step 2: Batch get all fragments for matching documents, ordered so
            # the fragments of one joined document come together, in their order.
            doc_ids = [d['pgpid'] for d in docs]
            placeholders = ','.join('?' * len(doc_ids))
            frag_cursor = self._conn.execute(
                f"SELECT sys_id, shelfmark, document_id FROM document_fragments "
                f"WHERE document_id IN ({placeholders}) "
                f"ORDER BY document_id, sequence_order, id",
                doc_ids
            )
            frags = frag_cursor.fetchall()

            if not frags:
                return []

            # Step 3: Join fragment info with document metadata. A join gives one
            # row per fragment, all with the document's text, so each row also
            # carries its place in the document (fragment_index of fragment_count).
            doc_map = {d['pgpid']: dict(d) for d in docs}
            counts: Dict[int, int] = {}
            for frag in frags:
                counts[frag['document_id']] = counts.get(frag['document_id'], 0) + 1
            seen: Dict[int, int] = {}
            results = []
            for frag in frags:
                doc_id = frag['document_id']
                doc = doc_map.get(doc_id, {})
                seen[doc_id] = seen.get(doc_id, 0) + 1
                results.append({
                    'sys_id': frag['sys_id'],
                    'shelfmark': frag['shelfmark'],
                    'document_type': doc.get('document_type', ''),
                    'description': doc.get('description', ''),
                    'pgpid': doc_id,
                    'transcription': doc.get('transcription', ''),
                    'fragment_index': seen[doc_id],
                    'fragment_count': counts[doc_id],
                })

            return results

        except Exception as e:
            logger.error(f"Error searching by tag '{tag}': {e}")
            return []

    def get_all_distinct_tags(self) -> List[str]:
        """Get all distinct PGP tags across all documents, sorted alphabetically."""
        if not self._conn:
            return []

        try:
            cursor = self._conn.execute(
                "SELECT DISTINCT je.value as tag "
                "FROM documents d, json_each(d.tags) je "
                "WHERE je.value != '' "
                "ORDER BY tag"
            )
            return [row['tag'] for row in cursor]

        except Exception as e:
            logger.error(f"Error getting distinct tags: {e}")
            return []

    def close(self):
        """Close the database connection if open."""
        if self._conn is not None:
            try:
                self._conn.close()
                logger.info("PgpService: Connection closed")
            except Exception as e:
                logger.error(f"PgpService.close error: {e}")
            finally:
                self._conn = None

    def get_version(self) -> Optional[str]:
        """
        Get the sidecar database version.

        Returns:
            Version string (e.g., '1.0.0') or None if unavailable.
        """
        return self.get_meta_value('version')

    def count_documents(self) -> int:
        """How many documents the sidecar has; 0 without it."""
        if self._conn is None:
            return 0
        return self._conn.execute("SELECT count(*) FROM documents").fetchone()[0]

    def get_meta_value(self, key: str) -> Optional[str]:
        """One value of the sidecar's ``meta`` (e.g. ``upstream_commit``), or None."""
        if self._conn is None:
            return None
        try:
            cursor = self._conn.execute(
                "SELECT value FROM meta WHERE key = ?", (key,)
            )
            row = cursor.fetchone()
            return row["value"] if row else None
        except Exception as e:
            logger.error(f"PgpService.get_meta_value({key!r}) error: {e}")
            return None


# ── Pure Functions (no database dependency) ────────────────────────


# A side heading at the start of a line: "Recto", "Verso", and their variants:
#   bare: Recto\n, Verso\n
#   period: Verso.\n, Recto.\n
#   period+qualifier: Verso. Address.\n
#   parenthetical: Verso (address)\n, Verso (upside down)\n
#   dash/comma: Recto - right margin\n
#   space+word: Recto Margin\n
# Uses explicit [Rr]ecto/[Vv]erso (not IGNORECASE) to avoid matching
# content lines like "recto text..." which start with the keyword.
# \b word boundary prevents matching "Rectory" etc.
_SIDE_MARKER_RE = re.compile(
    r'^([Rr]ecto|[Vv]erso)\b'
    r'(?:'
    r'[.\s]*'                            # optional periods/spaces after keyword
    r'(?:'
    r'[-,]\s*[^\n]{0,40}'               # dash/comma modifier
    r'|'
    r'\([^\n)]{0,40}\)'                  # parenthetical modifier
    r'|'
    r'[A-Z][a-z]*(?:\.[^\n]{0,30})?'    # capitalized qualifier word(s)
    r')?'
    r')?'
    r'\s*\n',
    re.MULTILINE
)


def has_side_markers(transcription: str) -> bool:
    """Whether the text carries at least one Recto/Verso heading
    (the headings ``parse_transcription_sections`` splits on)."""
    return bool(transcription) and _SIDE_MARKER_RE.search(transcription) is not None


def parse_transcription_sections(transcription: str) -> dict:
    """
    Parse PGP transcription text into sections by recto/verso markers.

    Args:
        transcription: Full transcription text with section markers

    Returns:
        Dict with 'recto' and 'verso' lists, each containing section text.
        Sections include variations like "Recto - right margin".
        If no markers found, returns {'recto': [transcription], 'verso': []}.
    """
    if not transcription:
        return {'recto': [], 'verso': []}

    # Find all section markers with their positions
    markers = list(_SIDE_MARKER_RE.finditer(transcription))

    if not markers:
        # No markers found - treat entire text as recto
        return {'recto': [transcription.strip()], 'verso': []}

    sections = {'recto': [], 'verso': []}

    for i, match in enumerate(markers):
        # Determine section type from marker text
        marker_text = match.group(0).lower()
        section_type = 'recto' if marker_text.startswith('recto') else 'verso'

        # Get text from after this marker to before next marker (or end)
        start = match.end()
        end = markers[i + 1].start() if i + 1 < len(markers) else len(transcription)
        section_text = transcription[start:end].strip()

        if section_text:
            sections[section_type].append(section_text)

    # Handle text before first marker (if any)
    if markers and markers[0].start() > 0:
        preamble = transcription[:markers[0].start()].strip()
        if preamble:
            # Preamble goes to recto by default
            sections['recto'].insert(0, preamble)

    return sections


def get_section_for_page(transcription: str, page_num: int, sections: list = None, fragment_page_info: str = None) -> Optional[str]:
    """
    Get the appropriate transcription section for a page number.

    When structured sections are available (from pgp-text HTML import),
    uses canvas_num matching for reliable page mapping.
    Falls back to regex-based parsing when sections are not available.

    Args:
        transcription: Full transcription text
        page_num: Page number (1 = recto, 2 = verso for single-fragment docs)
        sections: Optional structured sections from document_sources.sections JSONB.
                  List of dicts with canvas_url, canvas_num, label, text.
                  When provided, uses canvas_num matching instead of regex parsing.
        fragment_page_info: Optional page_info from document_fragments ('recto' or 'verso').
                  When set and the transcription has no recto/verso markers, used to
                  suppress display on the wrong page (e.g. verso-only doc on recto page).

    Returns:
        Section text for the page, None if no content exists for this page,
        or full transcription if no recto/verso markers found at all.
    """
    # Path 0: fragment_page_info override — if the fragment is linked to a
    # specific page (recto/verso) and the transcription has no recto/verso
    # markers, use fragment_page_info to decide which page gets the text.
    if fragment_page_info:
        target_page = 'recto' if page_num == 1 else 'verso'
        # Check if the transcription actually has recto+verso markers
        parsed_check = parse_transcription_sections(transcription)
        has_both_markers = bool(parsed_check.get('recto')) and bool(parsed_check.get('verso'))
        if not has_both_markers:
            # No markers — the entire text belongs to fragment_page_info side only
            if fragment_page_info == target_page:
                return transcription
            else:
                return None

    # Path 1: Structured sections (reliable canvas-based lookup)
    if sections:
        for section in sections:
            if section.get('canvas_num') == page_num:
                text = section.get('text')
                if text:
                    # Validate section text belongs to this source's content.
                    # The import may have assigned the same sections to all sources
                    # for a PGPID; if so, fall through to regex on the actual content.
                    sample = ''.join(text.split())[:40]
                    if sample and sample in ''.join(transcription.split()):
                        return text
                # Section empty or doesn't match -- fall through to regex
                break
        else:
            # page_num beyond available canvases -- return full transcription
            return transcription

    # Path 2: Regex fallback (existing logic)
    parsed = parse_transcription_sections(transcription)

    # Check if the transcription has any recto/verso markers
    has_recto = bool(parsed.get('recto'))
    has_verso = bool(parsed.get('verso'))

    # Map page number to section type
    # For single-fragment: page 1 = recto, page 2 = verso
    if page_num == 1:
        section_list = parsed.get('recto', [])
        # If document has verso-only content, return None for recto page
        if not section_list and has_verso:
            return None
    elif page_num == 2:
        section_list = parsed.get('verso', [])
        # If document has recto-only content, return None for verso page
        if not section_list and has_recto:
            return None
    else:
        # For pages beyond 2, return full content (multi-fragment case)
        # TODO: Enhance for multi-fragment documents in future
        return transcription

    if section_list:
        return '\n\n'.join(section_list)

    # No markers found at all - return full transcription
    # (handles documents without recto/verso structure)
    return transcription


class PGPHTMLParser(HTMLParser):
    """Parse PGP HTML into structured per-canvas sections.

    Handles the pgp-text HTML structure where h3 elements are INSIDE
    data-canvas divs, with multiple h3+ol sub-sections possible per canvas.
    """

    def __init__(self):
        super().__init__()
        self.sections = []          # Final list of canvas sections
        self.language = None
        self.direction = None

        self._in_canvas_div = False
        self._current_canvas_url = None
        self._current_canvas_num = None
        self._current_subsections = []  # [{label, lines}]
        self._current_label = None
        self._current_lines = []

        self._in_h3 = False
        self._h3_text = ''
        self._in_li = False
        self._in_p_inside_canvas = False
        self._li_text = ''
        self._p_text = ''
        self._canvas_count = 0
        self._div_depth = 0         # Track nested div depth inside canvas

    def handle_starttag(self, tag, attrs):
        attrs_dict = dict(attrs)

        if tag == 'section':
            self.language = attrs_dict.get('lang')
            self.direction = attrs_dict.get('dir')

        elif tag == 'div' and 'data-canvas' in attrs_dict:
            self._canvas_count += 1
            self._in_canvas_div = True
            self._div_depth = 1
            self._current_canvas_url = attrs_dict['data-canvas']
            # Try to extract numeric canvas ID from URL
            m = re.search(r'/canvas/(\d+)/?$', self._current_canvas_url)
            self._current_canvas_num = int(m.group(1)) if m else self._canvas_count
            self._current_subsections = []
            self._current_label = None
            self._current_lines = []

        elif tag == 'div' and self._in_canvas_div:
            self._div_depth += 1

        elif tag == 'h3' and self._in_canvas_div:
            self._in_h3 = True
            self._h3_text = ''

        elif tag == 'li' and self._in_canvas_div:
            self._in_li = True
            self._li_text = ''

        elif tag == 'p' and self._in_canvas_div and not self._in_li:
            # Standalone <p> in canvas div (not <li><p>)
            self._in_p_inside_canvas = True
            self._p_text = ''

    def handle_data(self, data):
        if self._in_h3:
            self._h3_text += data
        elif self._in_li:
            self._li_text += data
        elif self._in_p_inside_canvas:
            self._p_text += data

    def handle_endtag(self, tag):
        if tag == 'h3' and self._in_h3:
            self._in_h3 = False
            # Save any accumulated lines under the previous label
            if self._current_lines:
                self._current_subsections.append({
                    'label': self._current_label,
                    'lines': self._current_lines[:]
                })
                self._current_lines = []
            self._current_label = unescape(self._h3_text.strip())

        elif tag == 'li' and self._in_li:
            self._in_li = False
            text = unescape(self._li_text.strip())
            if text:
                self._current_lines.append(text)

        elif tag == 'p' and self._in_p_inside_canvas:
            self._in_p_inside_canvas = False
            text = unescape(self._p_text.strip())
            if text and text != '...':
                self._current_lines.append(text)

        elif tag == 'div' and self._in_canvas_div:
            self._div_depth -= 1
            if self._div_depth <= 0:
                # Closing the canvas div -- finalize
                if self._current_lines:
                    self._current_subsections.append({
                        'label': self._current_label,
                        'lines': self._current_lines[:]
                    })

                # Build merged text from all sub-sections
                all_text_parts = []
                for sub in self._current_subsections:
                    if sub['label'] and len(self._current_subsections) > 1:
                        all_text_parts.append(f"[{sub['label']}]")
                    all_text_parts.extend(sub['lines'])

                self.sections.append({
                    'canvas_url': self._current_canvas_url,
                    'canvas_num': self._current_canvas_num,
                    'label': self._current_subsections[0]['label'] if self._current_subsections else None,
                    'text': '\n'.join(all_text_parts),
                    'subsections': self._current_subsections if len(self._current_subsections) > 1 else None,
                })

                self._in_canvas_div = False
                self._current_canvas_url = None
                self._current_canvas_num = None
                self._current_subsections = []
                self._current_label = None
                self._current_lines = []

    def handle_entityref(self, name):
        self.handle_data(unescape(f'&{name};'))

    def handle_charref(self, name):
        self.handle_data(unescape(f'&#{name};'))


def parse_html_sections(html_content: str) -> dict:
    """
    Parse PGP HTML into structured per-canvas sections.

    Parses pgp-text HTML files that use <div data-canvas="..."> elements
    to map transcription sections to IIIF canvas URLs. Handles h3 elements
    INSIDE data-canvas divs, multiple sub-sections per canvas, and both
    ol/li and standalone p text containers.

    Args:
        html_content: Raw HTML string from a pgp-text file

    Returns:
        Dict with:
        - sections: list of {canvas_url, canvas_num, label, text, subsections}
        - language: language code from section element (e.g. 'jrb', 'he', 'en')
        - direction: text direction from section element ('rtl' or 'ltr')
    """
    if not html_content:
        return {'sections': [], 'language': None, 'direction': None}

    parser = PGPHTMLParser()
    parser.feed(html_content)

    return {
        'sections': parser.sections,
        'language': parser.language,
        'direction': parser.direction,
    }


# ── Module-level Singleton ─────────────────────────────────────────

_default_service: Optional[PgpService] = None


def get_pgp_service(thread_safe: bool = True) -> PgpService:
    """Get or create the default PgpService singleton.

    Args:
        thread_safe: If True, use check_same_thread=False. Defaults to True
            since read-only SQLite connections are safe across threads and
            this eliminates the web vs desktop initialization concern.

    Returns:
        PgpService instance (may have is_available() == False if pgp.db missing).
    """
    global _default_service
    if _default_service is None:
        _default_service = PgpService(thread_safe=thread_safe)
    return _default_service


def reset_pgp_service():
    """Reset the singleton PgpService instance.

    Call this after replacing the pgp.db sidecar file to force
    re-initialization on next access. Closes the existing connection
    before clearing the singleton.
    """
    global _default_service
    if _default_service is not None:
        _default_service.close()
        _default_service = None


# ── Module-level Wrapper Functions (backward-compatible API) ───────


def get_document_for_fragment(sys_id: str, page_num: int = None) -> Optional[Dict[str, Any]]:
    """
    Get the PGP document associated with a fragment.

    Args:
        sys_id: The GenizahSearch system ID for the fragment
        page_num: Optional page number (1=recto, 2=verso) to select the correct
                  document when multiple PGP documents exist for the same fragment

    Returns:
        Document dict with all fields (pgpid, shelfmark_combined, document_type,
        tags, doc_date_original, doc_date_standard, inferred_date_display,
        description, transcription, transcription_source, pgp_url, doc_relation),
        or None if not found or on error.

    Note:
        The doc_relation field indicates the source type ('Digital Edition' for
        transcriptions, 'Digital Translation' for translations). The transcription
        field always contains the imported content regardless of doc_relation.
        Future: translations could be offered as a separate version option.
    """
    svc = get_pgp_service()
    return svc.get_document_for_fragment(sys_id, page_num)


def get_document_ids_for_fragment(sys_id: str) -> List[int]:
    """Every PGP document id a fragment is linked to, each once (``DocumentService.get_document_ids_for_fragment``)."""
    svc = get_pgp_service()
    return svc.get_document_ids_for_fragment(sys_id)


def get_fragments_for_document(pgpid: int) -> List[Dict[str, Any]]:
    """
    Get all fragments for a PGP document, ordered by sequence.

    Args:
        pgpid: The PGP document ID

    Returns:
        List of fragment dicts (id, document_id, sys_id, shelfmark,
        sequence_order, page_info), ordered by sequence_order ASC.
        Returns empty list if not found or on error.
    """
    svc = get_pgp_service()
    return svc.get_fragments_for_document(pgpid)


def get_transcription_for_document(pgpid: int) -> Optional[str]:
    """
    Get the transcription text for a PGP document.

    Args:
        pgpid: The PGP document ID

    Returns:
        Transcription string, or None if not found, empty, or on error.
    """
    svc = get_pgp_service()
    return svc.get_transcription_for_document(pgpid)


def get_document_metadata(pgpid: int) -> Optional[Dict[str, Any]]:
    """
    Get metadata for a PGP document.

    Args:
        pgpid: The PGP document ID

    Returns:
        Dict with document_type, tags, date fields, description, pgp_url,
        shelfmark_combined. Returns None if not found or on error.

    Note:
        Date columns are: doc_date_original, doc_date_standard, inferred_date_display
    """
    svc = get_pgp_service()
    return svc.get_document_metadata(pgpid)


def get_sources_for_document(pgpid: int) -> List[Dict[str, Any]]:
    """
    Get all sources (editions and translations) for a PGP document.

    Args:
        pgpid: The PGP document ID

    Returns:
        List of source dicts ordered by: doc_relation (Edition first, then Translation),
        then sequence_order. Returns empty list if not found or on error.

    Note:
        Each source dict contains: id, pgpid, source_scholar, doc_relation,
        content, language, content_length, sequence_order, created_at.
    """
    svc = get_pgp_service()
    return svc.get_sources_for_document(pgpid)


def get_all_sources_for_fragment(sys_id: str, *, strict: bool = False) -> List[Dict[str, Any]]:
    """
    Get all sources (editions and translations) for ALL PGP documents linked to a fragment.

    Some fragments have multiple PGP documents (e.g., one for recto, one for verso).
    This function retrieves sources from ALL linked documents.

    Args:
        sys_id: The GenizahSearch system ID for the fragment

    Returns:
        List of source dicts from all linked documents, ordered by: doc_relation
        (Edition first), then sequence_order. Each source includes 'page_info'
        from fragment link (recto/verso). Returns empty list if not found.
    """
    svc = get_pgp_service()
    return svc.get_all_sources_for_fragment(sys_id, strict=strict)


def get_editions_for_document(pgpid: int) -> List[Dict[str, Any]]:
    """
    Get Digital Editions for a PGP document.

    Args:
        pgpid: The PGP document ID

    Returns:
        List of edition source dicts (doc_relation contains 'Edition').
        Useful for transcription selector with multiple scholars.
    """
    svc = get_pgp_service()
    return svc.get_editions_for_document(pgpid)


def get_translations_for_document(pgpid: int) -> List[Dict[str, Any]]:
    """
    Get Digital Translations for a PGP document.

    Args:
        pgpid: The PGP document ID

    Returns:
        List of translation source dicts (doc_relation contains 'Translation').
        Each includes a 'language' field (Hebrew or English).
    """
    svc = get_pgp_service()
    return svc.get_translations_for_document(pgpid)


def get_sys_ids_with_transcriptions(sys_ids: List[str]) -> Set[str]:
    """
    Batch check which sys_ids have PGP transcriptions.

    Args:
        sys_ids: List of system IDs to check

    Returns:
        Set of sys_ids that have linked PGP documents with transcriptions
    """
    svc = get_pgp_service()
    return svc.get_sys_ids_with_transcriptions(sys_ids)


def get_sys_ids_with_pgp_text(sys_ids: List[str]) -> Set[str]:
    """Batch check which sys_ids have readable PGP transcription/translation TEXT
    See :meth:`PGPDocumentService.get_sys_ids_with_pgp_text` -- this is
    the text-presence predicate (has_transcription/has_translation), NOT the
    link-presence helper used by the existing PGP badge."""
    svc = get_pgp_service()
    return svc.get_sys_ids_with_pgp_text(sys_ids)


def get_all_pgp_link_sys_ids() -> Set[str]:
    """Full-corpus set of sys_ids with a PGP link. See
    :meth:`PGPDocumentService.get_all_pgp_link_sys_ids` -- "has PGP info"
    link-presence, corpus-wide, for the catalog browse PGP filter."""
    svc = get_pgp_service()
    return svc.get_all_pgp_link_sys_ids()


def get_all_joined_sys_ids() -> Set[str]:
    """Full-corpus set of the fragments of PGP documents of several fragments. See
    :meth:`PGPDocumentService.get_all_joined_sys_ids`."""
    svc = get_pgp_service()
    return svc.get_all_joined_sys_ids()


def get_pgp_page_urls_for_sys_ids(sys_ids: List[str]) -> Dict[str, List[Dict[str, Any]]]:
    """Batch every PGP page candidate per sys_id, for the desktop badge.
    Pair with :func:`select_pgp_page_entry`. See
    :meth:`PgpService.get_pgp_page_urls_for_sys_ids`."""
    svc = get_pgp_service()
    return svc.get_pgp_page_urls_for_sys_ids(sys_ids)


def get_pgp_urls_for_pgpids(pgpids: List[int]) -> Dict[int, str]:
    """Batch ``pgpid -> pgp_url`` for rows that name their own PGP document.
    See :meth:`PgpService.get_pgp_urls_for_pgpids`."""
    svc = get_pgp_service()
    return svc.get_pgp_urls_for_pgpids(pgpids)


def get_sys_ids_with_editions(sys_ids: Optional[List[str]] = None, *,
                              strict: bool = False) -> Set[str]:
    """sys_ids with a PGP scholarly edition (EDITIONS-ONLY). ``None``
    => full corpus. See :meth:`PGPDocumentService.get_sys_ids_with_editions`."""
    svc = get_pgp_service()
    return svc.get_sys_ids_with_editions(sys_ids, strict=strict)


def get_fragments_by_tag(tag: str) -> List[Dict[str, Any]]:
    """
    Get all fragments linked to PGP documents with a specific tag.

    Uses SQLite json_each() for efficient tag matching.
    Returns one row per (document, fragment) pair, the fragments of a document
    together. See :meth:`PGPDocumentService.get_fragments_by_tag`.

    Args:
        tag: Tag string to search for (e.g., "communal", "marriage")

    Returns:
        List of dicts with sys_id, shelfmark, document_type, description, pgpid,
        transcription, fragment_index, fragment_count.
        Returns empty list if not found or on error.
    """
    svc = get_pgp_service()
    return svc.get_fragments_by_tag(tag)


def pgp_join_label(row: Dict[str, Any]) -> str:
    """``"PGP 7403 · 1/4"`` for a tag-search row from a joined document, else ``""``.

    The rows of a join all show the document's text; this says they are one
    document and which fragment each row is.
    """
    count = row.get('fragment_count') or 0
    if count < 2 or not row.get('pgpid'):
        return ''
    return f"PGP {row['pgpid']} · {row.get('fragment_index', 0)}/{count}"


def split_pgp_languages(value: Any) -> List[str]:
    """A document's languages as a list of names: pgp.db stores ``languages_primary`` and
    ``languages_secondary`` as one TEXT each (``"Hebrew, Judaeo-Arabic"``; PGP's own export
    writes some without the space), so ``list()`` would split them into letters. A name may hold
    a slash or brackets (``Greek/Coptic Numerals``); none holds a comma. A list stays a list."""
    if isinstance(value, str):
        return [name.strip() for name in value.split(',') if name.strip()]
    if isinstance(value, list):
        return [str(name).strip() for name in value if name and str(name).strip()]
    return []


def pgp_join_snippet(row: Dict[str, Any], snippet: str) -> str:
    """The desktop tag-search row's text, led by ``[PGP 7403 · 1/4]`` when it is a
    joined document's fragment (``pgp_join_label``); unchanged otherwise."""
    label = pgp_join_label(row)
    return f"[{label}] {snippet}" if label else snippet


def get_all_distinct_tags() -> List[str]:
    """Get all distinct PGP tags across all documents, sorted alphabetically."""
    svc = get_pgp_service()
    return svc.get_all_distinct_tags()


def get_version() -> Optional[str]:
    """Get the PGP sidecar database version."""
    svc = get_pgp_service()
    return svc.get_version() if svc.is_available() else None
