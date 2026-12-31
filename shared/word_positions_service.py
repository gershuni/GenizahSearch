# -*- coding: utf-8 -*-
"""The word positions sidecar: where the words of a page's transcriptions are on its photograph.

A read-only SQLite file, ``word_positions_data/word_positions.db``, served to both apps when
``WORD_POSITIONS_ENABLED`` is on AND the file opened and passed ``_validate``; otherwise
``is_available()`` is False and no page changes. The matching and the geometry are
``shared/word_positions.py``.

The file (schema 2):

* ``page`` (sys_id, ie, p_num): a page as the site numbers it.
* ``photo`` (width, height): a photograph that positions were made on.
* ``fit`` (page, photo, provider): how the photograph lies on the image that *provider*'s route shows
  for the page. Written only where the two are known to be one photograph. No row, no overlay.
* ``reading`` (photo, origin, layer, text_hash, body): the positions. ``layer`` names the model that
  read them, so a file can hold several readings of a photograph. An edition's reading has no text of
  its own: it is served to the text whose hash is ``text_hash`` only.

``body`` is zlib: a JSON line ``[text or null, lines, words]``, then two runs of numbers
(``_numbers``). The first has, per line, the step to its start, its length and its number of points;
then, per word, the step to its start, its length, the step to its line and its number of points. The
second has every point, lines first, each as a step from the point before.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import struct
import threading
import zlib
from dataclasses import dataclass, replace
from itertools import accumulate
from pathlib import Path
from typing import Any, Callable, Iterable, Optional

from shared import data_location
from shared.line_measure import Page, Strip, measure, strips_of
from shared.misbound_volumes import CORRECTIONS, is_misbound
from shared.same_manuscript import with_pages
from shared.thread_local_db import ThreadLocalConnection, sqlite_file_uri
from shared.word_positions import (Fit, Mark, PlacedLine, PlacedWord, Point, Polygon, Reading, marks_for,
                                   on_image, straightened)

logger = logging.getLogger(__name__)

ENV_ENABLED = "WORD_POSITIONS_ENABLED"
ENV_DB_PATH = "GENIZAH_WORD_POSITIONS_DB_PATH"
SIDECAR_DIR = "word_positions_data"
SIDECAR_FILENAME = "word_positions.db"
SCHEMA_VERSION = "2"

FGP = "fgp"
KRAKEN = "kraken"

_TABLES = {
    "page": {"id", "sys_id", "ie", "p_num"},
    "photo": {"id", "width", "height"},
    "fit": {"page", "photo", "provider", "a", "b", "c", "d", "e", "f", "aspect"},
    "reading": {"id", "photo", "origin", "layer", "text_hash", "body"},
}


#: What an unset switch means: off on the website; on in the desktop, whose reader has the file only by
#: choosing its download (desktop/word_places.py::browse_places).
_on_when_unset = False


def on_when_unset() -> None:
    global _on_when_unset
    _on_when_unset = True


def word_positions_enabled() -> bool:
    chosen = os.environ.get(ENV_ENABLED, "").strip().lower()
    return chosen in ("1", "true", "yes", "on") if chosen else _on_when_unset


#: Whose work Kraken's readings are and where their lines came from, a sentence a line (translation keys):
#: said wherever a reading, or a place or a size taken from it, is shown.
KRAKEN_BY = ("Kraken, with the PP-OCRv6 model (B. Kiessling).",
             "Lines found with isaacmg's Cairo Genizah segmenter, trained on pages from Ktiv, "
             "the National Library of Israel.")


def kraken_credit(tr: Callable[[str], str], said: str = "{who}") -> str:
    """``KRAKEN_BY`` in the app's language. *said*: what the credit is for, a translation key with ``{who}``."""
    return tr(said).format(who="\n".join(tr(line) for line in KRAKEN_BY))


def text_hash(text: str) -> str:
    """The hash an edition's positions are kept under: of the text as it is, code point for code point."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def default_sidecar_path() -> str:
    override = os.environ.get(ENV_DB_PATH, "").strip()
    if override:
        return override
    user_path = data_location.data_path(SIDECAR_DIR, SIDECAR_FILENAME,
                                        without_localappdata=data_location.NONE)
    if user_path and os.path.isfile(user_path):
        return user_path
    return str(Path(__file__).resolve().parents[1] / SIDECAR_DIR / SIDECAR_FILENAME)


def file_is_here() -> bool:
    """Whether there is a file to ask at all: without one the desktop starts no worker for it."""
    return os.path.isfile(default_sidecar_path())


@dataclass(frozen=True)
class Overlay:
    """The shown text's places on one provider's image of the page, as fractions of that image."""
    provider: str
    origin: str
    aspect: float
    marks: tuple[Mark, ...]


@dataclass(frozen=True)
class PageLines:
    """The page's lines of writing on one provider's image, measured in shares of that image's width."""
    provider: str
    aspect: float
    page: Page


def pack_reading(reading: Reading) -> bytes:
    """See the module docstring. Offsets are kept as steps from the word before, points as steps from
    the point before: small numbers, which compress well."""
    spans: list[int] = []
    points: list[int] = []
    at = 0
    for pl in reading.lines:
        spans += (pl.start - at, pl.end - pl.start, 0 if pl.polygon is None else len(pl.polygon))
        at = pl.end
        points += (round(v) for p in pl.polygon or () for v in p)
    at = line = 0
    for w in reading.words:
        spans += (w.start - at, w.end - w.start, w.line - line, len(w.polygon))
        at, line = w.end, w.line
        points += (round(v) for p in w.polygon for v in p)
    steps = points[:2] + [v - before for before, v in zip(points, points[2:])]
    head = json.dumps([reading.text, len(reading.lines), len(reading.words)], ensure_ascii=False)
    return zlib.compress(head.encode("utf-8") + b"\n" + _numbers(spans) + _numbers(steps), 9)


def _numbers(values: list[int]) -> bytes:
    """Signed 16-bit numbers, the low bytes and then the high ones. A number that does not fit raises."""
    raw = struct.pack(f"<{len(values)}h", *values)
    return raw[::2] + raw[1::2]


def _read_numbers(raw: bytes) -> tuple[int, ...]:
    half = len(raw) // 2
    both = bytearray(len(raw))
    both[::2], both[1::2] = raw[:half], raw[half:]
    return struct.unpack(f"<{half}h", both)


def unpack_reading(origin: str, body: bytes) -> Reading:
    head, _, raw = zlib.decompress(body).partition(b"\n")
    text, n_lines, n_words = json.loads(head)
    cut = 2 * (3 * n_lines + 4 * n_words)
    spans, steps = _read_numbers(raw[:cut]), _read_numbers(raw[cut:])
    xs, ys = list(accumulate(steps[::2])), list(accumulate(steps[1::2]))
    points = list(zip(xs, ys))
    at = used = 0

    def polygon(n: int) -> Polygon:
        nonlocal used
        used += n
        return tuple(points[used - n:used])
    lines, words = [], []
    for k in range(0, 3 * n_lines, 3):
        start = at + spans[k]
        at = start + spans[k + 1]
        lines.append(PlacedLine(start, at, polygon(spans[k + 2]) or None))
    at = line = 0
    for k in range(3 * n_lines, len(spans), 4):
        start = at + spans[k]
        at = start + spans[k + 1]
        line += spans[k + 2]
        words.append(PlacedWord(start, at, line, polygon(spans[k + 3])))
    return Reading(origin, text, tuple(lines), tuple(words))


def _validate(conn: Any) -> tuple[str, dict[str, str]]:
    """('' or why the file is refused, its meta)."""
    meta = {r[0]: r[1] for r in conn.execute("SELECT key, value FROM meta").fetchall()}
    if meta.get("schema_version") != SCHEMA_VERSION:
        return f"schema {meta.get('schema_version')!r}, not {SCHEMA_VERSION!r}", meta
    for table, columns in _TABLES.items():
        have = {r[1] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}
        if columns - have:
            return f"table {table} lacks {sorted(columns - have)}", meta
        if not conn.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchall():
            return f"table {table} is empty", meta
    return "", meta


class WordPositionsService:
    """Read-only access to the sidecar. See the module docstring."""

    def __init__(self, db_path: Optional[str] = None):
        self._conn: Any = None
        self._meta: dict[str, str] = {}
        self.db_path = db_path or default_sidecar_path()
        self.unavailable_reason = ""
        if not os.path.isfile(self.db_path):
            self.unavailable_reason = f"no sidecar at {self.db_path}"
            return
        conn = None
        try:
            conn = ThreadLocalConnection(sqlite_file_uri(Path(self.db_path).resolve().as_posix()), timeout=10.0)
            problem, self._meta = _validate(conn)
        except Exception as exc:  # not a database, locked, a missing table
            problem = f"cannot open: {exc}"
        if problem:
            self.unavailable_reason = problem
            logger.warning("Word positions: %s is not served: %s", self.db_path, problem)
            if conn is not None:
                conn.close()
            return
        self._conn = conn

    def is_ready(self) -> bool:
        return self._conn is not None

    def is_available(self) -> bool:
        return self.is_ready() and word_positions_enabled()

    def meta(self, key: str) -> str:
        return self._meta.get(key, "")

    def close(self) -> None:
        if self._conn is not None:
            self._conn.close()
            self._conn = None
            self.unavailable_reason = "closed"

    def has_page(self, sys_id: str, ie: Any, p_num: int) -> bool:
        return self.is_available() and bool(self._page(sys_id, ie, p_num))

    def page_numbers(self, sys_id: str, most: int) -> list[int]:
        """The first *most* pages of a manuscript that are in the file; [] where the file has several series of
        them, whose page numbers do not tell them apart."""
        sys_id = with_pages(sys_id)
        rows = self._conn.execute("SELECT p_num, ie FROM page WHERE sys_id = ? ORDER BY p_num", (str(sys_id),)
                                  ).fetchall() if self.is_available() else []
        if str(sys_id) in CORRECTIONS:
            rows = [(p, i) for p, i in rows if not is_misbound(sys_id, f"IE{i}")]
        return [p_num for p_num, _ie in rows[:most]] if len({ie for _p_num, ie in rows}) == 1 else []

    def _page(self, sys_id: str, ie: Any, p_num: int) -> Optional[int]:
        """The page's row. Without an *ie* (a manuscript with one series names none), only where
        the file has one series for that page number."""
        sys_id = with_pages(sys_id)
        if not ie:
            rows = self._conn.execute("SELECT id, ie FROM page WHERE sys_id = ? AND p_num = ?",
                                      (str(sys_id), int(p_num))).fetchall()
            kept = [row_id for row_id, i in rows if not is_misbound(sys_id, f"IE{i}")]
            return kept[0] if len(kept) == 1 else None
        try:
            number = int(str(ie).removeprefix("IE"))
        except ValueError:
            return None
        if is_misbound(sys_id, f"IE{number}"):
            return None
        rows = self._conn.execute("SELECT id FROM page WHERE sys_id = ? AND ie = ? AND p_num = ?",
                                  (str(sys_id), number, int(p_num))).fetchall()
        return rows[0][0] if rows else None

    def overlays(self, sys_id: str, ie: Any, p_num: int, text: str) -> list[Overlay]:
        """The shown *text*'s places on each image the page may show; [] when there are none.

        An edition's own positions come first; otherwise the text is matched to the page's automatic
        reading, its boxes made even. A provider whose image was not compared with the photograph is left out."""
        if not text or not self.is_available():
            return []
        page = self._page(sys_id, ie, p_num)
        if page is None:
            return []
        fits: dict[int, list[tuple[str, Fit]]] = {}
        for photo, provider, *numbers in self._conn.execute(
                "SELECT photo, provider, a, b, c, d, e, f, aspect FROM fit WHERE page = ? "
                "ORDER BY provider, photo", (page,)).fetchall():
            fits.setdefault(photo, []).append((provider, Fit(*numbers)))
        if not fits:
            return []
        rows = self._conn.execute(
            f"SELECT photo, origin, text_hash, body FROM reading WHERE photo IN ({','.join('?' * len(fits))}) "
            "ORDER BY id", tuple(fits)).fetchall()
        own = text_hash(text)
        exact = [r for r in rows if r[2] == own]
        out: dict[str, Overlay] = {}
        for photo, origin, _hash, body in exact + [r for r in rows if not r[2]]:
            wanted = [(p, f) for p, f in fits[photo] if p not in out or _hash == own]
            if not wanted:
                continue
            reading = unpack_reading(origin, body)
            marks = marks_for(text, straightened(reading) if origin == KRAKEN else reading, same_text=_hash == own)
            for provider, fit in wanted:
                placed = on_image(marks, fit)
                if not placed:
                    continue
                before = out.get(provider)
                # The columns of one edition are readings of their own: together they are its page.
                kept = before.marks if before is not None else ()
                out[provider] = Overlay(provider, origin, fit.aspect,
                                        tuple(sorted(kept + tuple(placed), key=lambda m: (m.start, m.end))))
        return list(out.values())

    def readings(self, sys_id: str, ie: Any, p_num: int) -> list[tuple[str, Fit, Reading]]:
        """The page's automatic readings, their words made even, on each image the page may show: whose image
        it is (provider), the way from the photograph's pixels to it, and the reading; [] when it has none."""
        page = self._page(sys_id, ie, p_num) if self.is_available() else None
        if page is None:
            return []
        read: dict[int, list[Reading]] = {}      # one a photograph: a second is another model's, of the same writing
        out = []
        for photo, provider, *numbers in self._conn.execute(
                "SELECT photo, provider, a, b, c, d, e, f, aspect FROM fit WHERE page = ? "
                "ORDER BY provider, photo", (page,)).fetchall():
            if photo not in read:
                read[photo] = [straightened(unpack_reading(KRAKEN, body)) for (body,) in self._conn.execute(
                    "SELECT body FROM reading WHERE photo = ? AND origin = ? ORDER BY id LIMIT 1", (photo, KRAKEN)).fetchall()]
            out += [(provider, Fit(*numbers), reading) for reading in read[photo]]
        return out

    def editions(self, sys_id: str, ie: Any, p_num: int, texts: Iterable[str]) -> list[tuple[str, Fit, Reading]]:
        """As ``readings``, the editors': those of *texts* that have places on the page, each with its text, its
        columns together, a word that was placed in pieces whole, and its corners in ``straightened``'s order."""
        page = self._page(sys_id, ie, p_num) if self.is_available() else None
        known = {text_hash(text): text for text in texts if text} if page is not None else {}
        out: dict[tuple[str, int, str], tuple[Fit, Reading]] = {}
        for photo, provider, *numbers in self._conn.execute(
                "SELECT photo, provider, a, b, c, d, e, f, aspect FROM fit WHERE page = ? "
                "ORDER BY provider, photo", (page,)).fetchall() if known else ():
            for own, body in self._conn.execute(
                    "SELECT text_hash, body FROM reading WHERE photo = ? AND origin = ? ORDER BY id", (photo, FGP)).fetchall():
                if own not in known:
                    continue
                column = _whole_words(unpack_reading(FGP, body))
                fit, before = out.get((provider, photo, own), (Fit(*numbers), Reading(FGP, known[own], (), ())))
                out[provider, photo, own] = fit, replace(
                    before, lines=before.lines + column.lines,
                    words=before.words + tuple(replace(w, line=w.line + len(before.lines)) for w in column.words))
        return [(provider, fit, reading) for (provider, _photo, _own), (fit, reading) in out.items()]

    def lines(self, sys_id: str, ie: Any, p_num: int) -> list[PageLines]:
        """The page's lines of writing on each image it may show, whatever text is shown with it, from its
        automatic reading; [] when it has none. The editors' lines do not end where the writing does
        (``line_measure.strips_of``)."""
        strips: dict[str, tuple[Fit, list[Strip]]] = {}
        for provider, fit, reading in self.readings(sys_id, ie, p_num):
            strips.setdefault(provider, (fit, []))[1].extend(strips_of(reading, in_widths(fit)))
        found = [PageLines(provider, fit.aspect, measure(its)) for provider, (fit, its) in strips.items()]
        return [one for one in found if one.page.lines]


def _whole_words(reading: Reading) -> Reading:
    """An edition's places, a corner of each word after another round it, as a recogniser's: top left, bottom left,
    bottom right, top right; and the pieces of one word as one."""
    words: list[PlacedWord] = []
    for w in reading.words:
        if len(w.polygon) != 4:
            continue
        a, d, c, b = w.polygon
        if words and (words[-1].line, words[-1].end) == (w.line, w.start):
            _a, _b, right, high = words[-1].polygon
            words[-1] = PlacedWord(words[-1].start, w.end, w.line, (a, b, right, high))
        else:
            words.append(PlacedWord(w.start, w.end, w.line, (a, b, c, d)))
    return replace(reading, words=tuple(words))


def in_widths(fit: Fit) -> Callable[[float, float], Point]:
    """From the photograph's pixels to shares of the shown image's width, as long down as across."""
    def place(x: float, y: float) -> Point:
        u, v = fit.point(x, y)
        return u, v / fit.aspect
    return place


_service: Optional[WordPositionsService] = None
_lock = threading.Lock()


def get_word_positions_service() -> WordPositionsService:
    """The process's one service, opened on first use."""
    global _service
    with _lock:
        if _service is None:
            _service = WordPositionsService()
        return _service


def peek_word_positions_service() -> Optional[WordPositionsService]:
    """The service if it was opened, never opening it."""
    return _service


def reset_word_positions_service() -> None:
    """Close the file, so that a downloaded one can take its place (shared/data_catalog.py)."""
    global _service
    with _lock:
        if _service is not None:
            _service.close()
        _service = None
