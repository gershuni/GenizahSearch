# -*- coding: utf-8 -*-
"""The editions index: FGP and PGP scholarly editions as a second Tantivy index.

Editions search plan (private repository), §3.1 and §3.7, PR 1: this module builds one
**generation** of the index from the two sidecars and nothing serves it yet. A generation is
a directory holding

* ``tantivy_db/`` -- the main index's schema (``build_main_schema``), one document per
  searchable edition text, with ``index_format.json`` inside it (reversed words, no seams);
* ``editions_browse_map.pkl`` -- sys_id -> that manuscript's edition documents;
* ``editions_meta.json`` -- written last: the build id shared by all three, the inputs'
  versions and fingerprints, the counts and the cleaner's rule counts.

**The canonical set** is a written rule that ``scripts/verify_editions_index.py`` recomputes
on its own:

* FGP: the ``Digital Edition`` sources the version chooser keeps for the manuscript
  (``FgpService.chooser_sources``: its manuscript-wide deduplication, no page filter); of two
  whose search text is identical, the lower id is indexed and the other listed in its
  ``also_ids``.
* PGP: every ``Edition`` source that is not a translation, once per manuscript it is linked
  to (``document_fragments``), so a joined document is found on each fragment.
* From builder 3 (translations plan, private repository), the **translations** too, by the
  same rules: FGP's ``Digital Translation`` sources the chooser keeps, PGP's translation
  sources once per linked manuscript. Each document says which it is (``relation``:
  ``edition`` / ``translation``, an indexed field a search keeps or leaves out, and the
  browse map's entry, with the translation's ``language``); an FGP translation whose text is
  an edition's is still its own document. ``content_search`` is lower-cased from builder 3,
  so an English word is found in any case.

**Locating.** Every document carries ``boundaries`` in the format of the main index's
aggregate documents, covering its whole search text: each part names the main index's page
(``uid`` copied verbatim from the main browse map) or ``None`` when no page can be named.
A page is named only from evidence that it holds the text, and only in a manuscript with one
image set (IE):

* an FGP per-image row whose C-number is the FGP image number of exactly one NLI image, in a
  manuscript with as many pages as images. Two such rows with one text, placed on different
  pages, leave that text unplaced;
* a PGP section whose canvas is ``<this fragment's IIIF manifest>/canvas/N``, on page N
  (the page whose own number is N). Nothing else is read as an image number: the sidecar's
  ``canvas_num`` counts sections across the whole edition when the canvas has no number, and
  PGP's own and other libraries' canvases do not number this fragment's images; an FGP
  whole-document row's sections are the pages of a PDF. A joined text (several fragments) is
  placed by these sections alone, each fragment holding its own, and is never placed whole on
  one fragment's page, whatever its fragment link says. A section whose canvas is
  ``<another fragment's manifest>/canvas/<id>`` is on that fragment, numbered or not: in this
  fragment's copy its part is unlocated and names the other fragment (``elsewhere``), and the
  search answers it on that fragment alone (builder 6, GS-323);
* a PGP text on one fragment that no canvas placed: whole on the side its fragment link names,
  in a two-page manuscript (the chooser's rule), or whole on the manuscript's only page; an FGP
  text with no image, whole on the only page. The only page is one where the NLI image list has
  no more images than the index has pages. A whole-text rule holds only when the text says
  nothing against it: headings or labels for more than one page (``_names_both_sides``: Recto
  and Verso, ע"א and ע"ב, צד א and צד ב, 1r and 1v, 1a and 1b, r and v, each a line of its own
  as the search-text cleaner reads it, or a second side headed after text),
  sections on two canvases, or a numbered canvas on another page. Section labels and headings
  place nothing themselves: a heading naming one side is the document's own (its recto may be
  on the fragment's verso).

A section is found by its words, spacing folded, only where they occur once in the text and no
other section's words overlap them; a section heading more than one page is never placed.

Everything else is unlocated, and its hits stay results of their own.
"""
from __future__ import annotations

import datetime
import hashlib
import json
import logging
import os
import pickle
import re
import shutil
import sqlite3
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Sequence, Tuple

from shared.edition_search_text import CLEANER_VERSION, SOURCE_FGP, SOURCE_PGP, SearchText, search_text
from shared.tantivy_commit import commit as commit_index
from shared.thread_local_db import sqlite_file_uri

LOGGER = logging.getLogger("genizah." + __name__)

BUILDER_VERSION = 6   # 2: each edition's credit in the browse map; 3: the translations, case folded;
                      # 4: the head, tail and line fields lower-cased too;
                      # 5: a joined PGP text placed by its sections' canvases, never whole by its side;
                      # 6: a joined text's part on another fragment names it (``elsewhere``)
#: A document's relation to its manuscript (the ``relation`` field, from builder 3).
RELATION_EDITION = "edition"
RELATION_TRANSLATION = "translation"
RELATIONS = (RELATION_EDITION, RELATION_TRANSLATION)
EDITIONS_DIRNAME = "Editions"
DB_DIRNAME = "tantivy_db"
BROWSE_MAP_FILENAME = "editions_browse_map.pkl"
META_FILENAME = "editions_meta.json"
INDEX_SOURCES = {SOURCE_FGP: "FGP", SOURCE_PGP: "PGP"}
UID_PREFIX = "ED"
#: Fields every editions index must have (the readiness check reads the real schema).
REQUIRED_FIELDS = ("unique_id", "content", "content_search", "content_head", "content_tail",
                   "line_starts", "line_ends", "source", "full_header", "shelfmark", "scope",
                   "boundaries")


class BuildCancelled(Exception):
    """A build stopped by its caller's *should_stop* (the desktop's background build, at exit
    or when the main index is rebuilt). What it wrote is left for the caller to remove."""


def _check_stop(should_stop: Optional[Callable[[], bool]]) -> None:
    if should_stop is not None and should_stop():
        raise BuildCancelled("the editions build was stopped")


def default_generation_dir() -> str:
    """``<INDEX_DIR>/Editions``, beside My Library's ``LocalIndex``. ``GENIZAH_EDITIONS_DIR``
    (dev and gates only: scripts/verify_editions_search.py --web-timing) names another; read at
    each call, so research workers started with it read the same generation."""
    override = os.environ.get("GENIZAH_EDITIONS_DIR")
    if override:
        return override
    from shared.config import Config
    return os.path.join(Config.INDEX_DIR, EDITIONS_DIRNAME)


def edition_uid(kind: str, edition_id: Any, sys_id: Optional[str] = None) -> str:
    """``ED:fgp:<id>`` / ``ED:pgp:<id>:<sys_id>`` (a PGP text is indexed once per fragment)."""
    if kind == SOURCE_PGP:
        return f"{UID_PREFIX}:{kind}:{edition_id}:{sys_id}"
    return f"{UID_PREFIX}:{kind}:{edition_id}"


def edition_header(kind: str, edition_id: Any, sys_id: str, page_uid: Optional[str] = None) -> str:
    """``<sys_id>_ED_<kind>_<id>``, plus ``_<IE>_P<n>_FL<k>`` when the whole text lies on one
    known page. An unknown page is never written as page zero."""
    header = f"{sys_id}_{UID_PREFIX}_{kind}_{edition_id}"
    return f"{header}_{page_uid}" if page_uid else header


# --- documents ---------------------------------------------------------------------------

@dataclass
class EditionDoc:
    kind: str
    edition_id: Any
    sys_id: str
    search: SearchText
    shelfmark: str = ""
    also_ids: List[Any] = field(default_factory=list)
    boundaries: List[Dict[str, Any]] = field(default_factory=list)
    #: Who made the edition, as the version chooser credits it: ``{'en': ..., 'he': ...}``.
    credit: Dict[str, Optional[str]] = field(default_factory=dict)
    #: ``edition`` or ``translation`` (RELATIONS).
    relation: str = RELATION_EDITION
    #: A translation's language as its source row names it (``Hebrew``, ``English``), or None.
    language: Optional[str] = None

    @property
    def uid(self) -> str:
        return edition_uid(self.kind, self.edition_id, self.sys_id)

    @property
    def page_uid(self) -> Optional[str]:
        """The page when every located part is on one page and nothing is unlocated."""
        uids = {b.get("uid") for b in self.boundaries}
        return next(iter(uids)) if len(uids) == 1 and None not in uids else None

    @property
    def header(self) -> str:
        return edition_header(self.kind, self.edition_id, self.sys_id, self.page_uid)


class PageLocator:
    """Names the main index's page for a part of an edition, from the main browse map and
    the NLI image list; None whenever the answer is not certain."""

    def __init__(self, browse_map: Dict[Any, List[Dict[str, Any]]],
                 folio_images_for: Optional[Callable[[str], List[Dict[str, Any]]]] = None):
        self._map = {str(k): v for k, v in (browse_map or {}).items()}
        self._folio_images_for = folio_images_for

    def pages(self, sys_id: str) -> List[Dict[str, Any]]:
        """The manuscript's pages, when they form one image set (one IE); else []."""
        pages = self._map.get(str(sys_id)) or []
        ies = {p.get("ie_id") or _ie_of(p.get("uid")) for p in pages}
        return list(pages) if len(ies) == 1 else []

    def only_page(self, sys_id: str) -> Optional[Dict[str, Any]]:
        """The manuscript's page when it has exactly one: a text with no side or image of
        its own can only be on it. Not when the NLI image list has more images than the index
        has pages (FGP 4332: page 1 indexed, the verso's image listed): one indexed page is
        then not the manuscript's only image."""
        pages = self.pages(sys_id)
        if len(pages) != 1:
            return None
        if self._folio_images_for is not None:
            try:
                images = self._folio_images_for(str(sys_id)) or []
            except Exception:  # an unreadable crossref: unplaced, never an error
                LOGGER.warning("NLI folio images unavailable for %s", sys_id, exc_info=True)
                return None
            if len(images) > 1:
                return None
        return pages[0]

    def page_at(self, sys_id: str, number: Any) -> Optional[Dict[str, Any]]:
        """The page whose own number is *number* (an int or a string of digits), else None. By
        the page's number, never its place in the list: a manuscript whose page 18 has no image
        lists page 21 twentieth."""
        if isinstance(number, bool):
            return None
        if isinstance(number, int):
            n = number
        elif isinstance(number, str) and number.strip().isdigit():
            n = int(number.strip())
        else:
            return None
        hits = [p for p in self.pages(sys_id) if _page_number(p) == n]
        return hits[0] if len(hits) == 1 else None

    def page_of_fgp_image(self, sys_id: str, image_number: str, folio_label: str) -> Optional[Dict[str, Any]]:
        """The page shown for an FGP image: the NLI image whose FGP image number (else folio
        label) is the row's, in a manuscript with exactly one page per image."""
        if self._folio_images_for is None:
            return None
        pages = self.pages(sys_id)
        try:
            images = self._folio_images_for(str(sys_id)) or []
        except Exception:  # an unreadable crossref: unlocated, never an error
            LOGGER.warning("NLI folio images unavailable for %s", sys_id, exc_info=True)
            return None
        if not pages or len(pages) != len(images):
            return None
        hits: List[int] = []
        if image_number:
            hits = [i for i, img in enumerate(images)
                    if str(img.get("fgp_image_number_id") or "").strip() == image_number]
        elif folio_label:
            hits = [i for i, img in enumerate(images)
                    if str(img.get("folio_label") or "").strip().lower() == folio_label]
        return pages[hits[0]] if len(hits) == 1 else None


def _ie_of(uid: Optional[str]) -> Optional[str]:
    m = re.match(r"(IE\d+)_", uid or "")
    return m.group(1) if m else None


def _page_number(page: Dict[str, Any]) -> Optional[int]:
    """A browse-map page's own number: its ``p_num``, else the ``_P<n>_`` of its uid."""
    value = page.get("p_num")
    if isinstance(value, int) and not isinstance(value, bool):
        return value
    if isinstance(value, str) and value.strip().isdigit():
        return int(value.strip())
    m = re.search(r"_P(\d+)_", page.get("uid") or "")
    return int(m.group(1)) if m else None


def _boundary(start: int, end: int, page: Optional[Dict[str, Any]], kind: str, sys_id: str,
              elsewhere: Optional[str] = None) -> Dict[str, Any]:
    out = {
        "start": start, "end": end,
        "uid": page.get("uid") if page else None,
        "p_num": page.get("p_num") if page else None,
        "full_header": page.get("full_header", "") if page else "",
        "source": INDEX_SOURCES[kind],
        "sys_id": str(sys_id),
    }
    if elsewhere:
        # On another fragment of a join (builder 6): unlocated here, and never this fragment's.
        out["elsewhere"] = str(elsewhere)
    return out


def _cover(parts: List[Tuple[Any, ...]], length: int, kind: str, sys_id: str) -> List[Dict[str, Any]]:
    """Boundaries covering ``[0, length)``: the *parts* ``(start, end, page)`` or
    ``(start, end, None, other sys_id)`` (on another fragment: ``elsewhere``), non-overlapping,
    the gaps between them as unlocated parts."""
    out: List[Dict[str, Any]] = []
    pos = 0
    for start, end, page, *rest in sorted(parts, key=lambda p: p[0]):
        if start < pos or end <= start:
            continue
        if start > pos:
            out.append(_boundary(pos, start, None, kind, sys_id))
        out.append(_boundary(start, end, page, kind, sys_id, rest[0] if rest else None))
        pos = end
    if pos < length or not out:
        out.append(_boundary(pos, length, None, kind, sys_id))
    return out


def _fold_spaces(text: str) -> Tuple[str, List[int]]:
    """*text* with every run of whitespace (a no-break space too) as one space, and the index in
    *text* of each character kept. Only spacing is folded: letters and marks are untouched."""
    out: List[str] = []
    where: List[int] = []
    in_space = False
    for i, ch in enumerate(text):
        if ch.isspace():
            if in_space:
                continue
            out.append(" ")
            in_space = True
        else:
            out.append(ch)
            in_space = False
        where.append(i)
    return "".join(out), where


def _heading_page(line: str) -> Optional[str]:
    """The page a heading line names: ``recto``, ``verso``, or a folio's ``<n>r`` / ``<n>v``
    (``a`` / ``b`` are recto and verso too)."""
    low = line.lower()
    m = re.search(r"(\d{1,4})\s*([rvab])\b", low)
    if m:
        return f"{int(m.group(1))}{'r' if m.group(2) in 'ra' else 'v'}"
    if "recto" in low or re.search(r"(?:צד\s+|ע[\"״])א", line) or low.strip("():[] ") == "r":
        return "recto"
    if "verso" in low or re.search(r"(?:צד\s+|ע[\"״])ב", line) or low.strip("():[] ") == "v":
        return "verso"
    return None


def _page_headings(text: str) -> List[Tuple[str, int]]:
    """The pages *text*'s heading lines name, in order, with where each line starts. A heading
    line is one the search-text cleaner drops as a folio or side label
    (``edition_search_text.is_page_heading_line``), also in square brackets (``[ע"ב]``)."""
    from shared.edition_search_text import is_page_heading_line
    out = []
    pos = 0
    for line in (text or "").split("\n"):
        core = line.strip()
        if core.startswith("[") and core.endswith("]"):
            core = core[1:-1].strip()
        if core and is_page_heading_line(core):
            name = _heading_page(core)
            if name:
                out.append((name, pos))
        pos += len(line) + 1
    return out


def _names_both_sides(text: str) -> bool:
    """Does *text* head more than one page? Two different page headings (Recto and Verso,
    ע"א and ע"ב, 1r and 1v: FGP 15546, PGP 4863's one section), or a heading for a second side
    (Verso, צד ב, ע"ב, <n>v) with text before it, which is then on the other side (FGP 4332: a
    letter, then ``[ע"ב]`` and its address). Such a text is not on one page, whatever number
    its section carries."""
    heads = _page_headings(text)
    if len({name for name, _at in heads}) > 1:
        return True
    return any((name == "verso" or name.endswith("v")) and (text or "")[:at].strip() for name, at in heads)


def _section_spans(original: str, sections: Sequence[Any]) -> List[Optional[Tuple[int, int]]]:
    """Each section's span in *original*, in the order of *sections*: where its words, spacing
    folded (``_fold_spaces``: the sidecar's sections drop no-break spaces the text keeps at some
    line ends), occur exactly once. None for a section found nowhere or more than once, and for
    two sections whose spans overlap: which occurrence a section came from is then unknown,
    and a wrong guess would put one section's words on another's page."""
    folded, where = _fold_spaces(original)
    spans: List[Optional[Tuple[int, int]]] = []
    for sec in sections:
        text = (sec.get("text") or sec.get("content")) if isinstance(sec, dict) else None
        needle = _fold_spaces(text.strip())[0] if isinstance(text, str) else ""
        at = folded.find(needle) if needle.strip() else -1
        if at < 0 or folded.find(needle, at + 1) >= 0:
            spans.append(None)
            continue
        spans.append((where[at], where[at + len(needle) - 1] + 1))
    clash = {i for i, a in enumerate(spans) for j, b in enumerate(spans)
             if a and b and i != j and a[0] < b[1] and b[0] < a[1]}
    return [None if i in clash else span for i, span in enumerate(spans)]


def _found_sections(st: SearchText, sections: Any) -> Iterator[Tuple[Dict[str, Any], Tuple[int, int]]]:
    """Each section found in the edition (``_section_spans``) with its span in the search text.
    A section that heads both sides (``_names_both_sides``) is never given."""
    sections = [s for s in sections or [] if isinstance(s, dict)]
    for sec, found in zip(sections, _section_spans(st.original, sections)):
        if found is None or _names_both_sides(sec.get("text") or sec.get("content") or ""):
            continue
        span = st.span_from_original(*found)
        if span is not None:
            yield sec, span


def _section_parts(st: SearchText, sections: Any, page_for: Callable[[Dict[str, Any]], Optional[Dict[str, Any]]]):
    """Search-text parts for each section found in the edition (``_found_sections``) whose page
    *page_for* names."""
    parts = []
    for sec, span in _found_sections(st, sections):
        page = page_for(sec)
        if page is not None:
            parts.append((span[0], span[1], page))
    return parts


def _elsewhere_parts(st: SearchText, sections: Any, owner: Callable[[Dict[str, Any]], Optional[str]],
                     sys_id: str):
    """Search-text parts, ``(start, end, None, other sys_id)``, of the sections found in the
    edition (``_found_sections``) whose canvas *owner* (``_canvas_owner``) puts on another
    fragment than *sys_id*: in this fragment's copy they are that fragment's text (GS-323)."""
    parts = []
    for sec, span in _found_sections(st, sections):
        other = owner(sec)
        if other is not None and other != str(sys_id):
            parts.append((span[0], span[1], None, other))
    return parts


# --- FGP ---------------------------------------------------------------------------------

def _connect_ro(path: str) -> sqlite3.Connection:
    con = sqlite3.connect(sqlite_file_uri(path), uri=True)
    con.row_factory = sqlite3.Row
    return con


def fgp_documents(fgp_db: str, locator: PageLocator, rules: Optional[Counter] = None,
                  should_stop: Optional[Callable[[], bool]] = None) -> Iterator[EditionDoc]:
    """Every FGP edition document, by the canonical rule (module docstring). *should_stop*:
    asked before each manuscript; True raises BuildCancelled."""
    from shared.fgp_marks_legend import uses_genuzot_marks
    from shared.fgp_service import (FgpService, _fgp_match_folio, _fgp_match_image_number, pick_fgp_credit,
                                    source_relation_kind)

    service = FgpService(db_path=fgp_db, thread_safe=False)
    if not service.is_available():
        raise RuntimeError(f"FGP sidecar not readable: {fgp_db}")
    try:
        con = _connect_ro(fgp_db)
        try:
            rows = con.execute("SELECT DISTINCT sys_id FROM fgp_transcriptions "
                               "WHERE sys_id IS NOT NULL AND sys_id <> '' ORDER BY sys_id").fetchall()
            sys_ids = [str(r[0]) for r in rows]
        finally:
            con.close()
        for sys_id in sys_ids:
            _check_stop(should_stop)
            editions = [s for s in service.chooser_sources(sys_id)
                        if source_relation_kind(s) in RELATIONS and (s.get("content") or "").strip()]
            # An edition and a translation of one text are two documents (a search keeps or
            # leaves out each kind); two of one kind are one, the other id in also_ids.
            by_text: Dict[Tuple[str, str], EditionDoc] = {}
            for src in sorted(editions, key=lambda s: int(s.get("id") or 0)):
                relation = source_relation_kind(src)
                st = search_text(src.get("content"), SOURCE_FGP, genuzot_marks=uses_genuzot_marks(src))
                if not st.text.strip():
                    continue
                if rules is not None:
                    for name in st.rules:
                        rules[name] += 1
                image_number = _fgp_match_image_number(src)
                folio = _fgp_match_folio(src)
                if image_number or folio:
                    page = locator.page_of_fgp_image(sys_id, image_number, folio)
                    parts = [(0, len(st.text), page)] if page else []
                else:
                    # A whole-document row's sections are the pages of the document it came from
                    # (a PDF), not the manuscript's images: they name no page (FGP 5057's first
                    # section is on the fragment's second image).
                    only = locator.only_page(sys_id)
                    parts = ([(0, len(st.text), only)] if only is not None
                             and not _names_both_sides(src.get("content") or "") else [])
                boundaries = _cover(parts, len(st.text), SOURCE_FGP, sys_id)
                twin = by_text.get((relation, st.text))
                if twin is not None:
                    twin.also_ids.append(src.get("id"))
                    # The same text placed on two different pages: neither page is the text's.
                    placed = {b["uid"] for b in boundaries} - {None}
                    if placed and placed != {b["uid"] for b in twin.boundaries} - {None} != set():
                        twin.boundaries = _cover([], len(st.text), SOURCE_FGP, sys_id)
                    continue
                doc = EditionDoc(kind=SOURCE_FGP, edition_id=src.get("id"), sys_id=sys_id, search=st,
                                 shelfmark=str(src.get("full_shelfmark") or ""),
                                 credit={"en": pick_fgp_credit(src, "en"), "he": pick_fgp_credit(src, "he")},
                                 relation=relation, language=_language(src, relation))
                doc.boundaries = boundaries
                by_text[(relation, st.text)] = doc
            yield from by_text.values()
    finally:
        service.close()


def _language(src: Dict[str, Any], relation: str) -> Optional[str]:
    """A translation's language as its row names it (what the version chooser shows), else None."""
    if relation != RELATION_TRANSLATION:
        return None
    return str(src.get("language") or "").strip() or None


# --- PGP ---------------------------------------------------------------------------------

def pgp_canonical_pairs(con: sqlite3.Connection,
                        relations: Sequence[str] = RELATIONS) -> List[sqlite3.Row]:
    """The PGP (source, fragment) pairs to index: the sources the chooser counts as editions
    (``"Edition"`` in the relation, so "Edition ; Translation" too: ``source_relation_kind``)
    and, from builder 3, as translations -- of *relations* -- with content, once per linked
    sys_id."""
    from shared.fgp_service import source_relation_kind
    rows = con.execute(
        "SELECT s.id AS id, s.pgpid AS pgpid, s.doc_relation AS doc_relation, s.content AS content, "
        "s.source_scholar AS source_scholar, s.language AS language, "
        "s.sections AS sections, f.sys_id AS sys_id, f.page_info AS page_info, f.shelfmark AS shelfmark "
        "FROM document_sources s JOIN document_fragments f ON f.document_id = s.pgpid "
        "WHERE f.sys_id IS NOT NULL AND f.sys_id <> '' AND s.content IS NOT NULL AND s.content <> '' "
        "ORDER BY s.id, f.sys_id").fetchall()
    out = []
    seen = set()
    for r in rows:
        if source_relation_kind({"doc_relation": r["doc_relation"]}) not in relations:
            continue
        key = (r["id"], str(r["sys_id"]))
        if key in seen:
            continue
        seen.add(key)
        out.append(r)
    return out


def pgp_documents(pgp_db: str, locator: PageLocator, rules: Optional[Counter] = None,
                  should_stop: Optional[Callable[[], bool]] = None) -> Iterator[EditionDoc]:
    """Every PGP edition document, by the canonical rule (module docstring). *should_stop*:
    asked before each text; True raises BuildCancelled."""
    from shared.fgp_service import source_relation_kind

    con = _connect_ro(pgp_db)
    try:
        pairs = pgp_canonical_pairs(con)
        fragments_of: Dict[Any, set] = defaultdict(set)
        # Each fragment's IIIF manifest (sys_id -> manifest), where the sidecar has the column.
        manifests_of: Dict[Any, Dict[str, str]] = defaultdict(dict)
        has_iiif = "iiif_url" in {r[1] for r in con.execute("PRAGMA table_info(document_fragments)")}
        for r in con.execute("SELECT document_id, sys_id, "
                             + ("iiif_url" if has_iiif else "NULL")
                             + " FROM document_fragments WHERE sys_id IS NOT NULL AND sys_id <> ''"):
            fragments_of[r[0]].add(str(r[1]))
            manifest = _manifest_key(r[2])
            if manifest:
                manifests_of[r[0]][str(r[1])] = manifest
    finally:
        con.close()
    cache: Dict[Any, SearchText] = {}
    for r in pairs:
        _check_stop(should_stop)
        sys_id = str(r["sys_id"])
        st = cache.get(r["id"])
        if st is None:
            st = search_text(r["content"], SOURCE_PGP)
            cache[r["id"]] = st
            if rules is not None:
                for name in st.rules:
                    rules[name] += 1
        if not st.text.strip():
            continue
        scholar = str(r["source_scholar"] or "").strip() or None
        relation = source_relation_kind({"doc_relation": r["doc_relation"]})
        doc = EditionDoc(kind=SOURCE_PGP, edition_id=r["id"], sys_id=sys_id, search=st,
                         shelfmark=str(r["shelfmark"] or ""), credit={"en": scholar, "he": scholar},
                         relation=relation, language=_language(dict(r), relation))
        try:
            sections = json.loads(r["sections"]) if r["sections"] else None
        except (TypeError, ValueError):
            sections = None
        secs = [s for s in sections if isinstance(s, dict)] if isinstance(sections, list) else []
        manifests = manifests_of.get(r["pgpid"]) or {}
        canvas_number = _canvas_numbers(manifests, sys_id)
        parts = _section_parts(st, secs, lambda sec: locator.page_at(sys_id, canvas_number(sec)))
        if manifests and len(fragments_of.get(r["pgpid"], ())) > 1:
            # A joined text: what its canvases put on another fragment is never this one's.
            parts += _elsewhere_parts(st, secs, _canvas_owner(manifests), sys_id)
        if not parts and len(fragments_of.get(r["pgpid"], ())) == 1:
            numbers = {n for n in (canvas_number(s) for s in secs) if n is not None}
            parts = _one_fragment_parts(st, r["content"] or "", secs, (r["page_info"] or "").strip().lower(),
                                        locator.pages(sys_id), locator.only_page(sys_id), numbers)
        doc.boundaries = _cover(parts, len(st.text), SOURCE_PGP, sys_id)
        yield doc


def _one_fragment_parts(st: SearchText, content: str, sections: List[Dict[str, Any]], side: str,
                        pages: Sequence[Dict[str, Any]], only: Optional[Dict[str, Any]], numbers: set):
    """A one-fragment PGP text that no canvas placed: whole on the side its fragment link names,
    in a two-page manuscript; else whole on the manuscript's only page (*only*,
    ``PageLocator.only_page``). Either holds only where
    nothing in the text says otherwise: markers or labels for both sides, sections on two
    canvases, or a section's numbered canvas (*numbers*, ``_canvas_numbers``: sections whose
    words are not in this text, as when one source's sections were imported for another) on
    another page. Section labels and headings place nothing themselves: a heading naming one
    side is the document's own (its recto may be written on the fragment's verso, as the link
    and the library's canvas then agree)."""
    def agrees(page: Dict[str, Any]) -> bool:
        return not numbers or numbers == {_page_number(page)}

    from shared.document_service import has_side_markers, parse_transcription_sections
    # Without a heading the parser files the whole text under recto: that is no evidence.
    parsed = parse_transcription_sections(content) if has_side_markers(content) else {}
    labels = {_side_label(s) for s in sections} - {None}
    images = {s.get("canvas_url") for s in sections if s.get("canvas_url")}
    against = ((bool(parsed.get("recto")) and bool(parsed.get("verso"))) or _names_both_sides(content)
               or len(labels) > 1 or len(images) > 1)
    if side in ("recto", "verso"):
        page = (pages[0] if side == "recto" else pages[1]) if len(pages) == 2 else None
    elif side in ("", "recto and verso"):
        page = only
    else:
        page = None
    if page is None or against or not agrees(page):
        return []
    return [(0, len(st.text), page)]


def _manifest_key(url: Any) -> Optional[str]:
    """An IIIF address as compared here: without its scheme, query, closing slash or doubled
    slashes, its host in lower case (the sidecar names one manifest as http:// and https://,
    and some with ``//iiif``). The path keeps its case."""
    text = str(url or "").strip().split("#", 1)[0].split("?", 1)[0]
    text = re.sub(r"^https?://", "", text, flags=re.IGNORECASE)
    host, _, path = text.partition("/")
    path = re.sub(r"/{2,}", "/", path).strip("/")
    if not host:
        return None
    return f"{host.lower()}/{path}" if path else host.lower()


def _own_manifest(manifests: Dict[str, str], sys_id: str) -> Optional[str]:
    """Fragment *sys_id*'s manifest (*manifests*: each of the document's fragments',
    ``_manifest_key``), unless it has none or another fragment shares it."""
    mine = manifests.get(str(sys_id))
    if not mine or sum(1 for m in manifests.values() if m == mine) > 1:
        return None
    return mine


def _canvas_owner(manifests: Dict[str, str]) -> Callable[[Dict[str, Any]], Optional[str]]:
    """The fragment a section's canvas is on: the one whose own manifest (``_own_manifest``) the
    canvas is ``<manifest>/canvas/<one segment>`` of, a number or an identifier (Princeton's
    Figgy canvases). None for any other canvas: PGP's own textblock canvases, another library's,
    a nested form (Bodleian's ``canvas/<shelfmark>/N.json``), or a manifest two fragments share."""
    owned = {sid: m for sid in manifests if (m := _own_manifest(manifests, sid))}

    def owner(section: Dict[str, Any]) -> Optional[str]:
        canvas = _manifest_key(section.get("canvas_url"))
        if not canvas:
            return None
        hits = [sid for sid, m in owned.items()
                if canvas.startswith(m + "/") and re.fullmatch(r"/canvas/[^/]+", canvas[len(m):])]
        return hits[0] if len(hits) == 1 else None

    return owner


def _canvas_numbers(manifests: Dict[str, str], sys_id: str) -> Callable[[Dict[str, Any]], Optional[int]]:
    """The image number a section's canvas names on fragment *sys_id* (*manifests*: each of the
    document's fragments', ``_manifest_key``): N where the canvas is
    ``<this fragment's manifest>/canvas/N``. None for any other canvas: one addressed by an
    identifier (the sidecar's ``canvas_num`` then counts the sections across the whole edition,
    not this fragment's images), PGP's own or another library's manifest, or a manifest two
    fragments share. A fragment without a manifest has no numbered canvas."""
    mine = _own_manifest(manifests, sys_id)
    if not mine:
        return lambda section: None

    def number(section: Dict[str, Any]) -> Optional[int]:
        canvas = _manifest_key(section.get("canvas_url"))
        if not canvas or not canvas.startswith(mine + "/"):
            return None
        m = re.fullmatch(r"/canvas/(\d+)", canvas[len(mine):])
        return int(m.group(1)) if m else None

    return number


def _side_label(section: Dict[str, Any]) -> Optional[str]:
    label = str(section.get("label") or "").strip().lower().strip("():")
    return label if label in ("recto", "verso") else None


# --- the generation ----------------------------------------------------------------------

def file_fingerprint(path: Optional[str]) -> Optional[Dict[str, Any]]:
    """sha256 and size of an input file, or None when there is none."""
    if not path or not os.path.isfile(path):
        return None
    digest = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            digest.update(chunk)
    return {"sha256": digest.hexdigest(), "bytes": os.path.getsize(path)}


def _sidecar_meta(path: str, table: str, keys: Sequence[str]) -> Dict[str, Any]:
    con = _connect_ro(path)
    try:
        rows = dict(con.execute(f"SELECT key, value FROM {table}").fetchall())
    finally:
        con.close()
    return {k: rows.get(k) for k in keys}


def input_stamp(fgp_db: str, pgp_db: str, browse_map_path: str, nli_db: Optional[str],
                fingerprint: Callable[[Optional[str]], Optional[Dict[str, Any]]] = None) -> Dict[str, Any]:
    """The inputs a generation is built from, as recorded in its meta: a change in any of
    them is a reason to rebuild. *fingerprint*: file_fingerprint, or one that
    gives the same answer from a cache (the desktop's check at each start)."""
    fingerprint = fingerprint or file_fingerprint
    return {
        "fgp": dict(_sidecar_meta(fgp_db, "fgp_meta", ("version", "built_at", "rows", "built_from_gate3_digest")),
                    file=fingerprint(fgp_db)),
        "pgp": dict(_sidecar_meta(pgp_db, "meta", ("version", "upstream_commit", "imported_at")),
                    file=fingerprint(pgp_db)),
        "browse_map": fingerprint(browse_map_path),
        "nli_crossref": fingerprint(nli_db),
        "cleaner_version": CLEANER_VERSION,
        "builder_version": BUILDER_VERSION,
    }


#: The inputs a generation records (input_stamp), in the order a drift report names them.
INPUT_KEYS = ("fgp", "pgp", "browse_map", "nli_crossref", "cleaner_version", "builder_version")


def changed_inputs(recorded: Optional[Dict[str, Any]], installed: Dict[str, Any]) -> List[str]:
    """The keys of INPUT_KEYS whose installed value is not the one a generation was built
    from (*recorded*: its meta's ``inputs``): a sidecar by its file (sha256 and size; its
    version rows describe the file), anything else as it is. Empty: the generation is
    current (plan section 3.7)."""
    recorded = recorded or {}

    def fingerprint(value):
        return value.get("file") if isinstance(value, dict) and "file" in value else value
    return [key for key in INPUT_KEYS if fingerprint(recorded.get(key)) != fingerprint(installed.get(key))]


def search_fold(text: str) -> str:
    """The folded form the editions index retrieves by: ``strip_search_diacritics`` (as the
    main index's ``content_search``) and, unlike the main index, the points too, since 1,764
    editions are pointed and a query is not. The maqaf becomes a space first so
    ``על־פי`` stays two words. Only derived, unstored fields use it: ``content`` keeps every
    mark, and the engine's check looks past marks. Paseq and sof pasuq are deleted, not spaced
    (``strip_nikud_joining_words``), as every built editions index and the check's ``_DROP_RE``
    have them: changing that needs a new builder generation."""
    from shared.text_normalize import strip_nikud_joining_words, strip_search_diacritics
    return strip_nikud_joining_words(strip_search_diacritics(text.replace("־", " ")))


#: What the build reads from the NLI crossref (``NliCrossrefService.get_images``).
NLI_IMAGE_COLUMNS = ("NLI_AlmaId", "FGPImageNumberId", "FGPNumber", "ImageName", "ImageSourceName", "Shelfmark")


def check_nli_crossref(path: str) -> None:
    """Raise ValueError unless *path* is a readable NLI crossref with its image table and
    rows: the service swallows query errors and answers ``[]``, which would leave every FGP
    per-image text unplaced without a word."""
    try:
        con = sqlite3.connect(sqlite_file_uri(path), uri=True)
        try:
            cols = {r[1] for r in con.execute("PRAGMA table_info(nli_images)")}
            missing = [c for c in NLI_IMAGE_COLUMNS if c not in cols]
            if missing:
                raise ValueError(f"NLI crossref {path}: table nli_images lacks {', '.join(missing)}")
            if con.execute("SELECT 1 FROM nli_images LIMIT 1").fetchone() is None:
                raise ValueError(f"NLI crossref {path}: table nli_images is empty")
        finally:
            con.close()
    except sqlite3.Error as e:
        raise ValueError(f"NLI crossref {path} is not a readable SQLite database: {e}") from e


def position_fields(text: str, analyzer, fold: Callable[[str], str], head_words: int = 10) -> Dict[str, str]:
    """The head, tail and line fields of a search text, from its folded, tokenizer-split
    words: a folded query then finds a pointed or punctuated first or last word.
    Lines are numbered as the text's non-empty lines are, so ``L<n>:`` agrees with the
    content even where a line holds no word."""
    words_by_line = []
    for line in text.split("\n"):
        if line.strip():
            words_by_line.append(list(analyzer.analyze(fold(line))))
    words = [w for line in words_by_line for w in line]
    ls_parts: List[str] = []
    le_parts: List[str] = []
    for n, line_words in enumerate(words_by_line, 1):
        if line_words:
            ls_parts += [line_words[0], f"L{n}:{line_words[0]}"]
            le_parts += [line_words[-1], f"L{n}:{line_words[-1]}"]
    return {
        "content_head": " ".join(words[:head_words]),
        "content_tail": " ".join(words[-head_words:]),
        "line_starts": " ".join(ls_parts),
        "line_ends": " ".join(le_parts),
    }


def build_generation(out_dir: str, *, fgp_db: str, pgp_db: str, browse_map_path: str,
                     nli_db: Optional[str] = None,
                     folio_images_for: Optional[Callable[[str], List[Dict[str, Any]]]] = None,
                     documents: Optional[Iterable[EditionDoc]] = None,
                     force: bool = False, progress: Optional[Callable[[str], None]] = None,
                     should_stop: Optional[Callable[[], bool]] = None,
                     tick: Optional[Callable[[str, int, int], None]] = None) -> Dict[str, Any]:
    """Build one generation into *out_dir* and return its meta.

    *folio_images_for* defaults to the NLI crossref at *nli_db*. *documents* replaces the
    canonical documents (the gate's fault injections and tests); the meta then still
    records the real inputs, so a build from other documents fails the membership check.
    *should_stop* (the desktop's background build): asked as the documents are read and
    written; True raises BuildCancelled, before the meta is written, so what is left in
    *out_dir* never reads as a generation. *tick(phase, done, total)*: how far it is
    (shared/index_build_progress.py, ``EDITIONS_WEIGHTS``).

    The meta records the inputs as they were **before** anything was read from them: an
    input replaced while the build reads (the desktop's sidecar update) then leaves the
    generation stale against the new file, never stamped with it.
    """
    import tantivy

    from shared.index_format import write_index_format
    from shared.index_seams import REVERSED_WORDS_FIELD, hebword_analyzer, reversed_words
    from shared.indexer import build_main_schema
    from shared.search_tokenizer import register_search_tokenizers

    say = progress or (lambda msg: LOGGER.info(msg))
    tick = tick or (lambda _phase, _done, _total: None)
    if folio_images_for is None:
        if not nli_db:
            raise ValueError("an NLI crossref (nli_db) is required to place FGP texts on their pages")
        check_nli_crossref(nli_db)
    stamp = input_stamp(fgp_db, pgp_db, browse_map_path, nli_db)
    if os.path.exists(out_dir):
        if not force:
            raise FileExistsError(f"{out_dir} exists; pass force=True to replace it")
        shutil.rmtree(out_dir)
    db_path = os.path.join(out_dir, DB_DIRNAME)
    os.makedirs(db_path)

    with open(browse_map_path, "rb") as f:
        browse_map = pickle.load(f)
    if folio_images_for is None:
        from shared.nli_crossref_service import NliCrossrefService
        nli = NliCrossrefService(db_path=nli_db)
        folio_images_for = nli.get_folio_images
    locator = PageLocator(browse_map, folio_images_for)

    rules = {SOURCE_FGP: Counter(), SOURCE_PGP: Counter()}
    if documents is None:
        say("reading FGP editions")
        tick('fgp', 0, 0)
        docs = list(fgp_documents(fgp_db, locator, rules[SOURCE_FGP], should_stop))
        say("reading PGP editions")
        tick('pgp', 0, 0)
        docs += list(pgp_documents(pgp_db, locator, rules[SOURCE_PGP], should_stop))
    else:
        docs = list(documents)

    # Builder 3: content_search lower-cased (hebword_lower) and each document's relation.
    schema = build_main_schema(reversed_words=True, fold_case=True, relation=True)
    index = tantivy.Index(schema, path=db_path)
    register_search_tokenizers(index)
    analyzer = hebword_analyzer()
    writer = index.writer(heap_size=512 * 1024 * 1024)
    edition_map: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    counts = Counter()
    relations = {SOURCE_FGP: Counter(), SOURCE_PGP: Counter()}
    located = {SOURCE_FGP: Counter(), SOURCE_PGP: Counter()}
    say(f"indexing {len(docs):,} documents")
    for n, doc in enumerate(docs):
        if n % 500 == 0:
            _check_stop(should_stop)
            tick('pages', n, len(docs))
        text = doc.search.text
        folded = search_fold(text)
        fields = {
            "unique_id": doc.uid,
            "content": text,
            "content_search": folded,
            # Built from content_search, lower-cased as it is.
            REVERSED_WORDS_FIELD: reversed_words(folded.lower(), analyzer),
            "source": INDEX_SOURCES[doc.kind],
            "full_header": doc.header,
            "shelfmark": doc.shelfmark,
            "scope": "page",
            "boundaries": json.dumps(doc.boundaries, ensure_ascii=False),
            "relation": doc.relation,
        }
        # Lower-cased as content_search is (from builder 4): a start, end or line search finds
        # an English translation's first or last word in any case (the engine lower-cases
        # what it looks up there on such a generation: SearchEngine._position_folds_case).
        fields.update(position_fields(text, analyzer, lambda s: search_fold(s).lower()))
        writer.add_document(tantivy.Document(**fields))
        counts[doc.kind] += 1
        relations[doc.kind][doc.relation] += 1
        state = {u is not None for u in (b["uid"] for b in doc.boundaries)}
        located[doc.kind]["all" if state == {True} else "part" if True in state else "none"] += 1
        entry = {
            "uid": doc.uid, "full_header": doc.header, "source": INDEX_SOURCES[doc.kind],
            "edition_id": doc.edition_id, "also_ids": list(doc.also_ids), "page_uid": doc.page_uid,
            "credit": dict(doc.credit), "relation": doc.relation,
        }
        if doc.language:
            entry["language"] = doc.language
        edition_map[doc.sys_id].append(entry)
    tick('finish', 0, 0)
    # Windows may refuse it for a moment: tried again, and checked complete
    commit_index(writer, db_path, index=index, written=len(docs),
                 check_cancel=lambda: _check_stop(should_stop))   # Stop while it waits
    writer.wait_merging_threads()
    _check_stop(should_stop)

    marker = write_index_format(db_path, reversed_field=True, seams=None)
    build_id = marker["build_id"]
    with open(os.path.join(out_dir, BROWSE_MAP_FILENAME), "wb") as f:
        pickle.dump({"build_id": build_id, "map": dict(edition_map)}, f)
    meta = {
        "build_id": build_id,
        "created": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
        "inputs": stamp,
        "counts": {
            "documents": sum(counts.values()),
            "documents_by_source": {k: counts[k] for k in (SOURCE_FGP, SOURCE_PGP)},
            # Per source, how many are editions and how many translations (builder 3).
            "relations": {k: {r: relations[k][r] for r in RELATIONS} for k in (SOURCE_FGP, SOURCE_PGP)},
            "manuscripts": len(edition_map),
            "also_ids": sum(len(d.also_ids) for d in docs),
            "located": {k: dict(v) for k, v in located.items()},
        },
        "rules_texts": {k: dict(v) for k, v in rules.items()},
    }
    tmp = os.path.join(out_dir, META_FILENAME + ".tmp")
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        json.dump(meta, f, ensure_ascii=False, indent=1)
    os.replace(tmp, os.path.join(out_dir, META_FILENAME))
    say(f"built {meta['counts']['documents']:,} documents for {meta['counts']['manuscripts']:,} manuscripts")
    return meta


def translation_count(meta: Optional[Dict[str, Any]]) -> int:
    """How many translations a generation's meta counts: 0 for one built before builder 3,
    which has none (and no ``relation`` field to tell them apart)."""
    by_source = ((meta or {}).get("counts") or {}).get("relations") or {}
    total = 0
    for counts in by_source.values():
        try:
            total += int((counts or {}).get(RELATION_TRANSLATION) or 0)
        except (TypeError, ValueError, AttributeError):
            continue
    return total


def read_generation(gen_dir: str) -> Tuple[Optional[Dict[str, Any]], Optional[Dict[str, Any]]]:
    """``(meta, browse map payload)`` of a generation, or None for what is missing."""
    meta = None
    try:
        with open(os.path.join(gen_dir, META_FILENAME), "r", encoding="utf-8") as f:
            meta = json.load(f)
    except (OSError, ValueError):
        pass
    payload = None
    try:
        with open(os.path.join(gen_dir, BROWSE_MAP_FILENAME), "rb") as f:
            payload = pickle.load(f)
    except (OSError, pickle.UnpicklingError, EOFError):
        pass
    return meta, payload


def restore_previous_generation(live_dir: str) -> bool:
    """Put ``<live>.prev`` back in place of *live_dir* (a deploy's rollback, plan section 3.7).
    The generation it replaces is kept as ``<live>.failed`` (an older one is deleted first), for
    a look at what went wrong. False when there is no ``.prev`` to restore. Readers must have
    closed the live generation (the deploy stops the service first)."""
    prev, failed = live_dir + ".prev", live_dir + ".failed"
    if not os.path.isdir(prev):
        return False
    if os.path.exists(live_dir):
        if os.path.exists(failed):
            shutil.rmtree(failed)
        os.replace(live_dir, failed)
    os.replace(prev, live_dir)
    return True


def set_aside_generation(live_dir: str) -> bool:
    """Take *live_dir* out of service, kept as ``<live>.failed`` (an older one is deleted first):
    the rollback of a FIRST install, which has no ``.prev`` to put back -- the site then serves
    without editions, as before the install. False when there is nothing live."""
    failed = live_dir + ".failed"
    if not os.path.isdir(live_dir):
        return False
    if os.path.exists(failed):
        shutil.rmtree(failed)
    os.replace(live_dir, failed)
    return True


def promote_generation(new_dir: str, live_dir: str) -> None:
    """Replace *live_dir* with *new_dir*, keeping the old one as ``<live>.prev`` (an older
    ``.prev`` is deleted first). Readers must have closed the live generation."""
    prev = live_dir + ".prev"
    if os.path.exists(prev):
        shutil.rmtree(prev)
    if os.path.exists(live_dir):
        os.replace(live_dir, prev)
    try:
        os.replace(new_dir, live_dir)
    except OSError:
        if os.path.exists(prev) and not os.path.exists(live_dir):
            os.replace(prev, live_dir)
        raise
