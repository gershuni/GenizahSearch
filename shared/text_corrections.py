# -*- coding: utf-8 -*-
"""Corrections to MiDRASH's transcriptions (V0.8, V0.7), applied where a text is read.

The transcriptions file and the search indexes made from it are never changed. A small file,
``text_corrections_data/text_corrections.db``, names pieces of a page's text that do not belong to it (another
manuscript's text at its end, say). While it is there, and ``TEXT_CORRECTIONS_ENABLED`` is not off:

* the engine reads its documents through ``CorrectingSearcher``, which puts ``[…]`` in a piece's place: in the
  page, in the whole-manuscript documents and in the texts of two pages that meet. A search checks every match on
  the text it reads, so nothing is found in a removed piece, nor across it, and no index is built again;
* the letter-level search (shared/passage_search.py) reads a page's letters with the piece blanked;
* the text as MiDRASH published it is one call away (``published_text``): the version choosers offer it on every
  corrected page.

Without the file, or with a page whose text is not the one a correction was made for (its hash), the text stays as
it is. A new file, downloaded or deployed, is all that a new or withdrawn correction takes.

The file (schema 1):

* ``meta(key, value)``: ``schema_version``, ``version``, ``build_id`` (new with every build);
* ``pages(id, uid, header, source, text_sha256, letters_sha256)``: a page's text as it was when it was corrected,
  by the hash of its characters without whitespace (an index may keep the line ends differently), and of its
  letters as the letter-level index has them (shared/passage_normalize.py);
* ``cuts(page, start, end, sha256, first_letter, end_letter, reason, added)``: a removed piece, by its first
  character and the one after its last, whitespace not counted, with the hash of its characters; the same place
  counted in letters; why, and the month it was added.

Inside the program a removed piece is ``MARK``, one code point that no text has and that no gap of a query passes
over (``Config.NOT_A_BREAK``). ``shown`` puts an ellipsis for it, one character for one, so a place in the text a
search read is the same place in the text on screen.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import sqlite3
import threading
import uuid
import weakref
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence, Tuple

from shared import data_location
from shared.config import Config
from shared.dictionary_switch import OFF, ON, read_switch
from shared.passage_normalize import norm_stream_fast
from shared.thread_local_db import sqlite_file_uri

LOGGER = logging.getLogger("genizah." + __name__)

SWITCH_ENV = "TEXT_CORRECTIONS_ENABLED"
ENV_DB_PATH = "GENIZAH_TEXT_CORRECTIONS_DB_PATH"
SIDECAR_DIR = "text_corrections_data"
SIDECAR_FILENAME = "text_corrections.db"
SCHEMA_VERSION = "1"

#: A removed piece in the texts the program reads, and what a reader sees for it.
MARK = Config.REMOVED_TEXT_MARK
SHOWN_MARK = "\u2026"
#: What stands between the letters of a removed piece in the letter-level search: equal to no letter.
_NO_LETTER = "\x00"

_TABLES = {
    "pages": {"id", "uid", "header", "source", "text_sha256", "letters_sha256"},
    "cuts": {"page", "start", "end", "sha256", "first_letter", "end_letter", "reason", "added"},
}
_UID_RE = re.compile(r"IE\d+_P\d+_FL\d+")
_BOUNDARY_UID_RE = re.compile(r'"uid": "([^"]+)"')
_SOURCES = ("V0.8", "V0.7")


def squeezed(text: str) -> str:
    """*text* without its whitespace: what places are counted in and hashes are made of."""
    return "".join(text.split())


def sha256(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8", "surrogatepass")).hexdigest()


def shown(text: Optional[str]) -> Optional[str]:
    """*text* as a reader sees it, character for character."""
    return text.replace(MARK, SHOWN_MARK) if text and MARK in text else text


def shown_row(row: Any) -> Any:
    """A result row (or any of its parts) as a reader sees it."""
    if isinstance(row, str):
        return shown(row)
    if isinstance(row, dict):
        return {k: shown_row(v) if isinstance(v, (str, dict, list, tuple)) else v for k, v in row.items()}
    if isinstance(row, (list, tuple)):
        return type(row)(shown_row(v) for v in row)
    return row


# --- a page's correction ------------------------------------------------------------------------

@dataclass(frozen=True)
class Cut:
    start: int
    end: int
    sha256: str
    first_letter: int
    end_letter: int
    reason: str
    added: str


@dataclass(frozen=True)
class CorrectedText:
    """A page's text with its removed pieces marked, and where each place of the original went."""
    original: str
    text: str
    #: ``(start, end)`` in the original, ``(start, end)`` of the mark that stands for it.
    pieces: Tuple[Tuple[int, int, int, int], ...]

    def place(self, at: int, end: bool = False) -> int:
        """Where the original's place *at* is now; inside a removed piece, its mark's start (*end*: its end)."""
        moved = at
        for start, stop, new_start, new_stop in self.pieces:
            if at < start or (end and at == start):
                break
            if at < stop:
                return new_stop if end else new_start
            moved = new_stop + (at - stop)
        return moved

    def slice(self, start: int, end: int) -> str:
        return self.text[self.place(start):self.place(end, end=True)]


@dataclass(frozen=True)
class PageCorrection:
    uid: str
    header: str
    source: str
    text_sha256: str
    letters_sha256: str
    cuts: Tuple[Cut, ...]

    def apply(self, text: Optional[str]) -> Optional[CorrectedText]:
        """*text* corrected; None when it is not the text the correction was made for."""
        if not text or sha256(squeezed(text)) != self.text_sha256:
            return None
        places = [i for i, ch in enumerate(text) if not ch.isspace()]
        out: List[str] = []
        pieces = []
        at = length = 0
        for cut in self.cuts:
            start, stop = places[cut.start], places[cut.end - 1] + 1
            if sha256(squeezed(text[start:stop])) != cut.sha256:
                return None
            before, after = text[at:start], text[stop:stop + 1]
            # The mark is a word of its own, also once a search has taken the brackets out.
            left = " " if start and not text[start - 1].isspace() else ""
            right = " " if after and not after.isspace() else ""
            mark = f"{left}[{MARK}]{right}"
            pieces.append((start, stop, length + len(before), length + len(before) + len(mark)))
            out += (before, mark)
            length += len(before) + len(mark)
            at = stop
        out.append(text[at:])
        return CorrectedText(text, "".join(out), tuple(pieces))


class Letters:
    """A page's letters for the letter-level search, its removed pieces blanked."""

    def __init__(self, stream: str, cuts: Sequence[Cut]):
        self._cuts = tuple((c.first_letter, c.end_letter) for c in cuts if c.end_letter > c.first_letter)
        letters = list(stream)
        for first, end in self._cuts:
            letters[first:end] = _NO_LETTER * (end - first)
        self.stream = "".join(letters)

    @property
    def text(self) -> str:
        """The corrected text's letters: what ``place`` counts in."""
        return self.stream.replace(_NO_LETTER, "")

    def place(self, at: int) -> int:
        """The place *at* of the stored letters among those of the corrected text."""
        return at - sum(min(at, end) - first for first, end in self._cuts if at > first)


# --- the file -----------------------------------------------------------------------------------

class Corrections:
    """The open file, read into memory whole (it holds places and hashes, no text)."""

    def __init__(self, meta: Dict[str, str], pages: Iterable[PageCorrection]):
        self.version, self.build_id = meta["version"], meta["build_id"]
        self.by_uid: Dict[str, List[PageCorrection]] = {}
        self._by_header: Dict[str, List[PageCorrection]] = {}
        for page in pages:
            self.by_uid.setdefault(page.uid, []).append(page)
            self._by_header.setdefault(page.header, []).append(page)
        self._said: set = set()
        self.unplaced = 0                # texts that a correction names and that were left as they are

    def corrected(self, uid: Optional[str], source: Optional[str], text: Optional[str]) -> Optional[CorrectedText]:
        """The page's text corrected, or None: no correction is for this text."""
        mine = [p for p in self.by_uid.get(uid or "", ()) if p.source == source]
        for page in mine:
            done = page.apply(text)
            if done is not None:
                return done
        if mine and text:
            self._left(uid, source, "its text is not the one the correction was made for")
        return None

    def letters(self, header: str, read: Callable[[], str]) -> Optional[Letters]:
        """The letters of the page *header* (the letter-level index's record id; *read* gives them), corrected,
        or None."""
        pages = [p for p in self._by_header.get(header, ()) if any(c.end_letter > c.first_letter for c in p.cuts)]
        if not pages:
            return None
        stream = read()
        hashed = sha256(stream)
        for page in pages:
            if hashed == page.letters_sha256:
                return Letters(stream, page.cuts)
        self._left(pages[0].uid, pages[0].source, "the letter-level index holds other letters of it")
        return None

    def _left(self, uid, source, why: str) -> None:
        self.unplaced += 1
        if (uid, source) not in self._said:
            self._said.add((uid, source))
            LOGGER.warning("Text corrections: page %s (%s) stays as it is: %s", uid, source, why)

    # -- documents --

    def document(self, doc: Any, pages: "RawPages") -> Any:
        """*doc* corrected, or *doc* itself."""
        raw = _field(doc, "boundaries")
        if not raw:
            uid = _field(doc, "unique_id")
            if uid not in self.by_uid:
                return doc
            done = self.corrected(uid, _field(doc, "source"), _field(doc, "content"))
            return CorrectedDocument(doc, content=done.text) if done is not None else doc
        if self.by_uid.keys().isdisjoint(_BOUNDARY_UID_RE.findall(raw)):
            return doc
        return self._of_several_pages(doc, raw, pages)

    def _of_several_pages(self, doc: Any, raw: str, pages: "RawPages") -> Any:
        """A whole manuscript's, a part's, or two pages' where they meet: each page's piece of the text is cut
        anew from the page corrected, and every place after it moves."""
        try:
            boundaries = json.loads(raw)
        except ValueError:
            return doc
        content, cut = _field(doc, "content") or "", _field(doc, "cut")
        out: List[str] = []
        at = length = 0
        new_cut, touched = cut, False
        for b in boundaries:
            start, end = int(b.get("start", 0)), int(b.get("end", 0))
            between = content[at:start]
            out.append(between)
            length += len(between)
            piece = content[start:end]
            if b.get("uid") in self.by_uid:
                corrected = self._slice(b, piece, pages)
                if corrected is not None:
                    piece, offset = corrected
                    if "offset" in b:
                        b["offset"] = offset
                    touched = True
            if cut is not None and start == cut:
                new_cut = length
            b["start"], b["end"] = length, length + len(piece)
            out.append(piece)
            length += len(piece)
            at = max(at, end)
        if not touched:
            return doc
        out.append(content[at:])
        more = {} if cut is None else {"cut": new_cut}
        return CorrectedDocument(doc, content="".join(out), boundaries=json.dumps(boundaries, ensure_ascii=False), **more)

    def _slice(self, b: Dict[str, Any], piece: str, pages: "RawPages") -> Optional[Tuple[str, int]]:
        uid, source, offset = b.get("uid"), b.get("source"), int(b.get("offset", 0) or 0)
        if not any(p.source == source for p in self.by_uid[uid]):
            return None
        texts = pages.corrected(self, uid, source)
        for page in texts:
            for end in ("", "\n"):
                body = piece[:-1] if end and piece.endswith(end) else piece
                if page.original.startswith(body, offset):
                    return page.slice(offset, offset + len(body)) + piece[len(body):], page.place(offset)
        if texts:
            self._left(uid, source, "a document of several pages holds another text of it")
        return None


def _field(doc: Any, name: str) -> Any:
    try:
        values = doc[name]
    except (KeyError, IndexError, ValueError):
        return None
    return values[0] if values else None


class CorrectedDocument:
    """An index document with another text."""

    def __init__(self, doc: Any, **fields: Any):
        self._doc, self._fields = doc, {name: [value] for name, value in fields.items()}

    def __getitem__(self, name: str) -> List[Any]:
        return self._fields[name] if name in self._fields else self._doc[name]

    def get_first(self, name: str) -> Any:
        return self._fields[name][0] if name in self._fields else self._doc.get_first(name)

    def get_all(self, name: str) -> List[Any]:
        return self._fields[name] if name in self._fields else self._doc.get_all(name)

    def to_dict(self) -> Dict[str, List[Any]]:
        return {**self._doc.to_dict(), **self._fields}

    def __getattr__(self, name: str) -> Any:
        return getattr(self._doc, name)


class RawPages:
    """The corrected pages' own texts as the main index stores them: what a document of several pages is cut
    from. Each is read once."""

    def __init__(self, index: Any, searcher: Any):
        self._index, self._searcher = index, searcher
        self._kept: Dict[Tuple[str, str, str], Tuple[CorrectedText, ...]] = {}
        self._fits: Dict[Tuple[str, str], bool] = {}

    def texts(self, uid: str, source: Optional[str] = None) -> List[str]:
        """The stored texts of a page (one reading's, or all)."""
        query = self._index.parse_query(f'unique_id:"{uid}"', ["unique_id"])
        docs = [self._searcher.doc(address) for _score, address in self._searcher.search(query, 8).hits]
        return [_field(d, "content") or "" for d in docs
                if _field(d, "unique_id") == uid and source in (None, _field(d, "source"))]

    def published(self, corrections: Corrections, uid: str) -> Optional[str]:
        """The page's text before its correction; None when what is shown is as published."""
        for source in _SOURCES:             # the reading that is shown is the newer (get_full_text_by_id)
            for text in self.texts(uid, source)[:1]:
                return text if corrections.corrected(uid, source, text) is not None else None
        return None

    def fits(self, corrections: Corrections, uid: str) -> bool:
        """Is the text that is shown of the page the corrected one? Not where the index has another text of it than the
        one the correction was made for."""
        key = (corrections.build_id, uid)
        if key not in self._fits:
            self._fits[key] = self.published(corrections, uid) is not None
        return self._fits[key]

    def corrected(self, corrections: Corrections, uid: str, source: str) -> Tuple[CorrectedText, ...]:
        key = (corrections.build_id, uid, source)
        if key not in self._kept:
            found = (corrections.corrected(uid, source, text) for text in self.texts(uid, source))
            self._kept[key] = tuple(c for c in found if c is not None)
        return self._kept[key]


class CorrectingSearcher:
    """A Tantivy searcher whose documents are read corrected (``plain``: the searcher itself)."""

    def __init__(self, searcher: Any, pages: Optional[RawPages] = None, index: Any = None):
        """*pages*: the main index's; None makes it of this searcher and its *index*."""
        self.plain = searcher
        self.pages = pages or RawPages(index, searcher)

    def doc(self, address: Any) -> Any:
        doc = self.plain.doc(address)
        corrections = current()
        return doc if corrections is None else corrections.document(doc, self.pages)

    def __getattr__(self, name: str) -> Any:
        return getattr(self.plain, name)


# --- opening it ---------------------------------------------------------------------------------

def default_sidecar_path() -> str:
    override = os.environ.get(ENV_DB_PATH, "").strip()
    if override:
        return override
    user_path = data_location.data_path(SIDECAR_DIR, SIDECAR_FILENAME, without_localappdata=data_location.NONE)
    if user_path and os.path.isfile(user_path):
        return user_path
    return str(Path(__file__).resolve().parents[1] / SIDECAR_DIR / SIDECAR_FILENAME)


@dataclass
class _Open:
    read: bool = False
    corrections: Optional[Corrections] = None
    lock: Any = field(default_factory=threading.Lock)


_open = _Open()


def current() -> Optional[Corrections]:
    """The corrections in force: read once, from then on out of memory. None: the texts are as published."""
    if _open.read:
        return _open.corrections
    with _open.lock:
        if not _open.read:
            _open.corrections = _load()
            _open.read = True
    return _open.corrections


def reset_text_corrections() -> None:
    """The file was replaced, installed or removed (the data catalogue's ``reset``): read it again."""
    with _open.lock:
        _open.read, _open.corrections = False, None


def stamp() -> Optional[str]:
    """Which corrections a kept result was made with; None: none."""
    corrections = current()
    return corrections.build_id if corrections is not None else None


def restorable(rows: Any, saved_stamp: Optional[str]) -> bool:
    """May saved *rows* be shown again? Not those of a page that has been corrected since. Where they were found
    with other corrections, none: the pages those had changed are not known any more."""
    if saved_stamp == stamp():
        return True
    if saved_stamp is not None:
        return not rows
    return current().by_uid.keys().isdisjoint(_pages_named(rows))


#: What names a page in a result row, in the pages of a grouped row and in the passages of either.
_PAGE_KEYS = ("uid", "match_page_uid", "raw_header", "match_page_header", "full_header")


def _pages_named(value: Any) -> Iterable[str]:
    if isinstance(value, dict):
        for key in _PAGE_KEYS:
            yield from _UID_RE.findall(str(value.get(key) or ""))
        value = value.values()
    elif not isinstance(value, (list, tuple)):
        return
    for part in value:
        if isinstance(part, (dict, list, tuple)):
            yield from _pages_named(part)


def is_corrected(uid: Optional[str]) -> bool:
    """Is the text that is shown of the page *uid* a corrected one? What a credit says: the file names the page, and the open
    index has the text of it that was corrected (``touches`` asks only the first)."""
    corrections, pages = current(), _pages()
    if corrections is None or uid not in corrections.by_uid:
        return False
    try:
        return pages is None or pages.fits(corrections, uid)
    except MemoryError:
        raise
    except Exception as e:  # noqa: BLE001 - said as the file has it
        LOGGER.warning("The text of %s could not be compared with its correction: %s", uid, e)
        return True


def any_corrected(rows: Any) -> bool:
    """Is a page of *rows* corrected (``is_corrected``)?"""
    corrections = current()
    return corrections is not None and any(map(is_corrected, corrections.by_uid.keys() & set(_pages_named(rows))))


def without_corrected(saved: Dict[str, Any], *lists: str) -> Dict[str, Any]:
    """A saved answer, *saved*, whose *lists* hold its rows and ``corrections`` its ``stamp``: as it is while its
    rows are ``restorable``, else without them. The rest (what was searched for) stays, and the search runs again."""
    if all(restorable(saved.get(name), saved.get("corrections")) for name in lists):
        return saved
    return {**saved, **{name: [] for name in lists}}


#: The open main index's pages (shared/search_engine.py sets it; it goes with the engine's index).
_pages: Callable[[], Optional[RawPages]] = lambda: None


def serve(pages: RawPages) -> None:
    global _pages
    _pages = weakref.ref(pages)


def published_text(uid: Optional[str]) -> Optional[str]:
    """A corrected page's text as MiDRASH published it; None for a page that is shown as published."""
    corrections, pages = current(), _pages()
    if corrections is None or pages is None or uid not in corrections.by_uid:
        return None
    try:
        return pages.published(corrections, uid)
    except MemoryError:
        raise
    except Exception as e:  # noqa: BLE001 - the page is shown without this version
        LOGGER.warning("The published text of %s could not be read: %s", uid, e)
        return None


def touches(header: Any) -> bool:
    """Does the file name the page of *header* (a full header or a uid)? For what another file keeps of its text; a credit
    asks ``is_corrected``."""
    corrections = current()
    uid = str(header or "").partition("_")[2] if not str(header or "").startswith("IE") else str(header)
    return corrections is not None and uid in corrections.by_uid


def _load() -> Optional[Corrections]:
    path = default_sidecar_path()
    if read_switch(SWITCH_ENV, ON) == OFF or not os.path.isfile(path):
        return None
    try:
        corrections = read_file(path)
    except (sqlite3.Error, OSError, ValueError) as e:
        LOGGER.error("The text corrections at %s cannot be used; every text stays as it was published: %s", path, e)
        return None
    LOGGER.info("Text corrections %s: %d pages", corrections.version, len(corrections.by_uid))
    return corrections


def read_file(path: str) -> Corrections:
    """The corrections of the file at *path*; ValueError when this app cannot use it."""
    con = sqlite3.connect(sqlite_file_uri(path, "mode=ro&immutable=1"), uri=True)
    try:
        reason, meta = _validate(con)
        if reason:
            raise ValueError(reason)
        return Corrections(meta, _read_pages(con))
    finally:
        con.close()


def _read_pages(con) -> List[PageCorrection]:
    cuts: Dict[int, List[Cut]] = {}
    for page, *rest in con.execute('SELECT page, start, "end", sha256, first_letter, end_letter, reason, added '
                                   'FROM cuts ORDER BY page, start'):
        cuts.setdefault(page, []).append(Cut(*rest))
    return [PageCorrection(uid, header, source, text_hash, letters_hash, tuple(cuts.get(page, ())))
            for page, uid, header, source, text_hash, letters_hash in con.execute(
                "SELECT id, uid, header, source, text_sha256, letters_sha256 FROM pages ORDER BY id")]


def _validate(con) -> Tuple[str, Dict[str, str]]:
    """``(why this app cannot use the file or '', its meta)`` (the data catalogue's check)."""
    try:
        meta = {str(k): str(v) for k, v in con.execute("SELECT key, value FROM meta")}
        if meta.get("schema_version") != SCHEMA_VERSION:
            return f"schema {meta.get('schema_version')!r}, this app reads {SCHEMA_VERSION}", meta
        if not meta.get("build_id") or not meta.get("version"):
            return "no version or build id", meta
        for table, columns in _TABLES.items():
            if not columns <= {r[1] for r in con.execute(f"PRAGMA table_info({table})")}:
                return f"table {table} is not as this app reads it", meta
        for page in _read_pages(con):
            why = _wrong(page)
            if why:
                return f"{page.uid}: {why}", meta
        known = con.execute("SELECT 1 FROM cuts WHERE page NOT IN (SELECT id FROM pages) LIMIT 1").fetchone()
        if known is not None:
            return "a correction of no page", meta
    except (sqlite3.Error, TypeError, ValueError) as e:
        return f"cannot be read: {e}", {}
    return "", meta


def _wrong(page: PageCorrection) -> str:
    if not _UID_RE.fullmatch(page.uid) or not page.header.endswith("_" + page.uid):
        return "not a page's id"
    if page.source not in _SOURCES:
        return f"no reading is called {page.source!r}"
    if not page.cuts:
        return "nothing is removed"
    end = letter = 0
    for cut in page.cuts:
        if not end <= cut.start < cut.end or not letter <= cut.first_letter <= cut.end_letter:
            return "its pieces are out of order"
        end, letter = cut.end, cut.end_letter
    return ""


# --- writing it ---------------------------------------------------------------------------------

def page_correction(header: str, source: str, text: str, spans: Iterable[Tuple[int, int, str, str]]) -> PageCorrection:
    """A page's correction from its text and *spans* ``(start, end, reason, added)``, places in *text*."""
    before = [0]
    for ch in text:
        before.append(before[-1] + (not ch.isspace()))
    stream = norm_stream_fast(text)
    cuts = []
    for start, end, reason, added in sorted(spans):
        if not 0 <= start < end <= len(text) or not squeezed(text[start:end]):
            raise ValueError(f"{header}: no text between {start} and {end}")
        first, last = len(norm_stream_fast(text[:start])), len(norm_stream_fast(text[:end]))
        cuts.append(Cut(before[start], before[end], sha256(squeezed(text[start:end])), first, last, reason, added))
    page = PageCorrection(header.split("_", 1)[1], header, source, sha256(squeezed(text)), sha256(stream), tuple(cuts))
    why = _wrong(page)
    if why:
        raise ValueError(f"{header}: {why}")
    if page.apply(text) is None:
        raise ValueError(f"{header}: the correction does not fit its own text")
    return page


def write_file(path: str, *, version: str, pages: Sequence[PageCorrection]) -> None:
    """Write the file. It takes *path*'s place when it is whole. No page: a file that corrects nothing, which is
    how every correction is withdrawn."""
    part = path + ".part"
    if os.path.exists(part):
        os.remove(part)
    con = sqlite3.connect(part)
    try:
        con.executescript(
            "CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT);"
            "CREATE TABLE pages(id INTEGER PRIMARY KEY, uid TEXT NOT NULL, header TEXT NOT NULL, source TEXT NOT NULL, "
            "text_sha256 TEXT NOT NULL, letters_sha256 TEXT NOT NULL, UNIQUE(uid, source, text_sha256));"
            'CREATE TABLE cuts(page INTEGER NOT NULL REFERENCES pages(id), start INTEGER NOT NULL, "end" INTEGER NOT NULL, '
            "sha256 TEXT NOT NULL, first_letter INTEGER NOT NULL, end_letter INTEGER NOT NULL, reason TEXT NOT NULL, "
            "added TEXT NOT NULL, PRIMARY KEY(page, start));")
        con.executemany("INSERT INTO meta VALUES(?, ?)", [
            ("schema_version", SCHEMA_VERSION), ("version", version), ("build_id", uuid.uuid4().hex)])
        for at, page in enumerate(pages, start=1):
            con.execute("INSERT INTO pages VALUES(?, ?, ?, ?, ?, ?)",
                        (at, page.uid, page.header, page.source, page.text_sha256, page.letters_sha256))
            con.executemany("INSERT INTO cuts VALUES(?, ?, ?, ?, ?, ?, ?, ?)", [
                (at, c.start, c.end, c.sha256, c.first_letter, c.end_letter, c.reason, c.added) for c in page.cuts])
        reason, _meta = _validate(con)
        if reason:
            raise ValueError(reason)
        con.commit()
    finally:
        con.close()
    os.replace(part, path)


__all__ = ["CorrectedText", "CorrectingSearcher", "Corrections", "Cut", "Letters", "MARK", "PageCorrection", "RawPages",
           "current", "page_correction", "published_text", "read_file", "reset_text_corrections", "restorable", "serve",
           "shown", "shown_row", "stamp", "without_corrected", "write_file"]
