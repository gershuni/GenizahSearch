# -*- coding: utf-8 -*-
"""A second automatic transcription (MiDRASH-Dicta) beside V0.8, added in dated batches. A PREVIEW.

``NEW_READINGS_ENABLED`` (off by default) AND a generation at ``GENIZAH_READINGS_DIR`` (default
``<INDEX_DIR>/Readings``), never the switch alone. A generation is a folder with

* ``tantivy_db/``: an index of the readings' SEARCH text, built as the main index is, one document
  per page under the page's own V0.8 uid. Its points are folded away, and ``xbreakx`` stands where
  the text is broken (a lacuna, another column), so that no phrase is found across it;
* ``readings.db``: ``readings(uid, batch, text)``, the text a reader sees, its marks untouched;
* ``readings.json``: ``{"name": ..., "batches": {"1": {"added": "2026-11"}, ...}}``;
* where MiDRASH has no transcription of some pages read since, ``new_pages.db`` (shared/new_pages.py).

V0.8 is never replaced: both are searched, a page is one result, and the reading leads it where
both matched. A result is NEW when neither V0.8 nor a scholarly edition (FGP, PGP) of the page has
the match. A page's batch alone does not say so: much of what is found on a newly read page was
found there before.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import sqlite3
import threading
from bisect import bisect_left
from typing import Any, Callable, Dict, Iterable, List, Optional, Sequence

from shared import new_pages, text_corrections
from shared.dictionary_switch import OFF, ON, read_switch
from shared.misbound_volumes import misbound_header
from shared.text_normalize import ALEF_LAMED, ALEF_LAMED_LETTERS, spell_alef_lamed
from shared.thread_local_db import sqlite_file_uri

LOGGER = logging.getLogger("genizah." + __name__)

SWITCH_ENV = "NEW_READINGS_ENABLED"
DIR_ENV = "GENIZAH_READINGS_DIR"
DB_DIRNAME = "tantivy_db"
TEXTS_FILENAME = "readings.db"
#: Where the desktop's downloaded file is, under the data folder (shared/data_catalog.py).
SIDECAR_DIR, SIDECAR_FILENAME = "readings_data", TEXTS_FILENAME
META_FILENAME = "readings.json"

#: ``version_info['source']`` and a result's ``display['source']`` for a reading.
SOURCE = "MiDRASH-Dicta"
#: The names a reading can have (``name_of``): one of a page MiDRASH has no transcription of is Dicta's own.
SOURCES = (SOURCE, new_pages.NAME)
#: The word that stands for a break in the search text. Never shown.
BREAK_WORD = "xbreakx"
#: The result filter's values: every new result, or those added since a month
#: (``new:2026-11``: that month's batches and every later one).
FILTER_NEW = "new"

#: Modes that read no transcription text.
_NO_TEXT_MODES = frozenset({"Title", "Shelfmark", "Catalog"})
_BREAK_RE = re.compile(r"[ \t]*\b%s\b[ \t]*" % BREAK_WORD)
#: A piece of it where a snippet's window cut it, at the snippet's start or end.
_CUT_BREAK_RE = re.compile(r"^(?:%s)\b[ \t]*|[ \t]*\b(?:%s)$" % (
    "|".join(BREAK_WORD[i:] for i in range(1, len(BREAK_WORD))),
    "|".join(BREAK_WORD[:i] for i in range(len(BREAK_WORD) - 1, 0, -1))))
#: What may stand between the letters of a word in the shown text and not in the searched one:
#: the points and accents, and the reader's own marks of doubt and erasure.
_IN_WORD_CHARS = "\u0591-\u05bd\u05bf\u05c1\u05c2\u05c4\u05c5\u05c7?|^%{}"
_IN_WORD = f"[{_IN_WORD_CHARS}]*"
_IN_WORD_RE, _SPACE_AND_IN_WORD_RE = re.compile(_IN_WORD), re.compile(rf"[\s{_IN_WORD_CHARS}]*")
_LETTER_RE, _NOT_LETTERS_RE = re.compile(r"\w"), re.compile(r"\W*")
#: What a shown text has and the searched one does not: a point, or alef and lamed written as one sign.
_POINTED_RE = re.compile(f"[\u0591-\u05bd\u05bf\u05c1\u05c2\u05c4\u05c5\u05c7{ALEF_LAMED}]")
_BETWEEN_WORDS = r"(?:[\s\u05be/?|^%{}])+"

_MONTHS = {
    "en": ("January", "February", "March", "April", "May", "June", "July", "August", "September",
           "October", "November", "December"),
    "he": ("ינואר", "פברואר", "מרץ", "אפריל", "מאי", "יוני", "יולי", "אוגוסט", "ספטמבר",
           "אוקטובר", "נובמבר", "דצמבר"),
}


def readings_dir() -> str:
    override = os.environ.get(DIR_ENV, "").strip()
    if override:
        return os.path.abspath(override)
    from shared.config import Config
    return os.path.join(Config.INDEX_DIR, "Readings")


class Readings:
    """The open generation: its batches, and a page's reading by uid."""

    def __init__(self, folder: str, texts: Optional[str] = None, pages: Optional[str] = None):
        """*texts*, *pages*: the readings' file and the new pages', where they are not in *folder*
        (shared/readings_data.py)."""
        self.folder = folder
        with open(os.path.join(folder, META_FILENAME), encoding="utf-8") as f:
            meta = json.load(f)
        self.batches: Dict[str, Dict[str, Any]] = {str(k): dict(v) for k, v in meta["batches"].items()}
        for batch in self.batches.values():
            _month(batch["added"])      # a batch without a date cannot be offered as "added in"
        self._db = texts or os.path.join(folder, TEXTS_FILENAME)
        #: The pages that have no other text (shared/new_pages.py), or None.
        self.new_pages = new_pages.open_pages(pages or (None if texts else os.path.join(folder, new_pages.ARTIFACT)),
                                              meta.get("new_pages"))
        for path in (self._db, os.path.join(folder, DB_DIRNAME)):
            if not os.path.exists(path):
                raise FileNotFoundError(path)
        #: How many readings there are, the new pages' apart. A generation that says so was checked as it was made
        #: (readings_data.count_dated); reading the file through here, gigabytes, would delay each search on the website.
        self.count = meta.get("pages")
        con = self._connect()
        try:
            if self.count is None:
                used = {str(b): n for b, n in con.execute("SELECT batch, count(*) FROM readings GROUP BY batch")}
                if not used.keys() <= self.batches.keys():
                    raise ValueError(f"batches without a date: {sorted(used.keys() - self.batches.keys())}")
                self.count = sum(used.values())
            con.execute("SELECT uid, batch, text FROM readings LIMIT 1").fetchone()
            self._has_header = any(row[1] == "header" for row in con.execute("PRAGMA table_info(readings)"))
        finally:
            con.close()
        import tantivy  # noqa: PLC0415
        if not tantivy.Index.open(os.path.join(folder, DB_DIRNAME)).searcher().num_docs:
            raise ValueError("the search index is empty")
        stat = os.stat(self._db)
        with open(os.path.join(folder, DB_DIRNAME, "meta.json"), encoding="utf-8") as f:
            index = f.read()        # the index's own list of its segments: another build, another list
        #: Which generation a saved result came from (``restorable``).
        self.stamp = hashlib.sha1(json.dumps(
            [self.batches, stat.st_size, stat.st_mtime_ns, index] + ([self.new_pages.build_id] if self.new_pages else []),
            sort_keys=True).encode()).hexdigest()[:16]

    def _connect(self):
        return sqlite3.connect(sqlite_file_uri(self._db), uri=True)

    def get_many(self, uids: Iterable[str]) -> Dict[str, Dict[str, Any]]:
        """``{uid: {'text', 'batch', 'added'}}`` for those of *uids* that have a reading; one of shared/new_pages.py
        has its ``'source'`` too, and ``'only': True`` where the page has no other text of the index. A reading
        of a batch without a date is left out: it cannot be offered as "added in"."""
        wanted = [u for u in dict.fromkeys(uids) if u]
        out: Dict[str, Dict[str, Any]] = {}
        con = self._connect()
        try:
            for i in range(0, len(wanted), 500):
                part = wanted[i:i + 500]
                header = "header" if self._has_header else "NULL"
                for uid, batch, text, source in con.execute(
                        f"SELECT uid, batch, text, {header} FROM readings WHERE uid IN (%s)" % ",".join("?" * len(part)), part):
                    batch = str(batch)
                    if batch not in self.batches or misbound_header(source):
                        continue
                    out[uid] = {"text": text, "batch": batch, "added": self.batches[batch]["added"]}
        finally:
            con.close()
        if self.new_pages is not None:
            out.update(self.new_pages.get_many(u for u in wanted if u not in out))
        return out

    def get(self, uid: Optional[str]) -> Optional[Dict[str, Any]]:
        return self.get_many([uid]).get(uid) if uid else None

    def served(self) -> Dict[str, List[str]]:
        """The names of the readings there are, each with the months they were added in."""
        own = {SOURCE: sorted({b["added"] for b in self.batches.values()}, key=_month)}
        return {**own, new_pages.NAME: self.new_pages.months} if self.new_pages and self.new_pages.months else own


_open: Dict[str, Optional[Readings]] = {}
_open_lock = threading.Lock()
_installed: Optional[Readings] = None


def install(readings: Optional[Readings]) -> None:
    """The desktop's generation (desktop/readings_index.py), opened and checked: served from now
    on, whatever the switch's default. None: none is."""
    global _installed
    _installed = readings


def close_installed() -> None:
    """Its file is being replaced or removed (the data catalogue's ``reset``)."""
    install(None)


def open_readings() -> Optional[Readings]:
    """The generation when the switch is on and it is whole, else None (said once in the log); the
    desktop's own (``install``) first."""
    if _installed is not None:
        return _installed
    if read_switch(SWITCH_ENV, OFF) != ON:
        return None
    folder = readings_dir()
    with _open_lock:
        if folder not in _open:
            try:
                _open[folder] = Readings(folder)
            except Exception as exc:
                LOGGER.warning("%s is on, but the readings at %s cannot be used: %s", SWITCH_ENV, folder, exc)
                _open[folder] = None
        return _open[folder]


def stamp() -> Optional[str]:
    """The open generation's stamp, kept with a saved search; None without one."""
    readings = open_readings()
    return readings.stamp if readings is not None else None


def restorable(rows: Any, saved_stamp: Optional[str]) -> bool:
    """May saved *rows* be shown again? Not those that name a reading of a generation no longer
    served: their text, their credit and what was new have changed."""
    known = any(isinstance(r, dict) and row_reading(r) for r in rows or ())
    return not known or (saved_stamp is not None and saved_stamp == stamp())


def reading_for(uid: Optional[str]) -> Optional[Dict[str, Any]]:
    """A page's reading (``get_many``), or None. Blocking (a small sqlite read)."""
    readings = open_readings()
    if readings is None:
        return None
    try:
        return readings.get(uid)
    except sqlite3.Error:
        LOGGER.exception("The reading of %s could not be read", uid)
        return None


# --- the search ---------------------------------------------------------------------------

def reads_new(payload: Dict[str, Any]) -> bool:
    """Does this research request search the readings too: a text search of the Genizah that reads
    the automatic transcriptions, by the search page (*max_rows*, the API's, is left as it is)?"""
    if payload.get("kind") != "search" or open_readings() is None:
        return False
    args = payload.get("arguments") or {}
    if args.get("mode") in _NO_TEXT_MODES or args.get("corpus_scope") == "local" or args.get("max_rows"):
        return False
    if payload.get("method") == "execute_search_leg":
        return args.get("leg") == "main"
    if payload.get("method") != "execute_search":
        return False
    return str(args.get("sources") or "automatic").strip().lower() == "automatic"


def search_beside(meta_mgr, var_mgr, method: str, arguments: Dict[str, Any], value: Any, capped: bool) -> Any:
    """*value* (what the main index's search returned) with the readings' results joined in.
    *capped*: the V0.8 search stopped at its limit, so what it did not return may still be there."""
    from shared.query_clean import clean_words, strip_format_chars
    from shared.search_engine import SearchEngine
    readings = open_readings()
    engine = SearchEngine(meta_mgr, var_mgr, worker_mode=True, open_local=False,
                          index_path=os.path.join(readings.folder, DB_DIRNAME))
    if engine.searcher is None:
        raise RuntimeError("The readings' search index could not be opened.")
    names = ("progress_callback", "exclude_words", "responsa_options", "restrict_sys_ids",
             "text_position", "phase_callback", "ids_only")
    args = {k: arguments[k] for k in names if k in arguments}
    args["exclude_words"] = clean_words(args.get("exclude_words"))
    query = arguments["query_str"]
    if arguments["mode"] != "Regex":
        query = spell_alef_lamed(strip_format_chars(query))
    grouped = method == "execute_search_leg"
    try:
        rows = _joined(engine, readings, value["rows"] if grouped else value, query, arguments["mode"],
                       arguments["gap"], args, capped=capped, grouped=grouped)
    finally:
        engine.close_index()
    return {**value, "rows": rows} if grouped else rows


def _joined(engine, readings: Readings, main: Sequence[Dict[str, Any]], query: str, mode: str, gap,
            args: Dict[str, Any], *, capped: bool, grouped: bool) -> List[Dict[str, Any]]:
    """*main*, the V0.8 rows, with those *engine* (the readings' index) finds joined in. *grouped*:
    they are the main leg of a search with the editions."""
    from shared.search_engine import SearchEngine, _all_star_count
    leg: Dict[str, Any] = {}
    found = engine._execute_search_leg(query, mode, gap, _leg=leg, **{**args, "corpus_scope": "genizah"})
    order = None
    if leg.get("all_star"):
        # Counted on the text searched: the row shows the page's own. Grouped, the caller orders.
        for row in found:
            row["_matches"] = _all_star_count(row, leg.get("regex"), leg.get("strip"))
        if not grouped:
            def order(rows):
                return SearchEngine._order_all_star(rows, leg.get("regex"), leg.get("strip"))
    return merge(main, found, readings, capped=capped, ids_only=bool(args.get("ids_only")), order=order)


def join_in_process(engine, main: Sequence[Dict[str, Any]], query: str, mode: str, gap, args: Dict[str, Any], *,
                    grouped: bool) -> Sequence[Dict[str, Any]]:
    """The desktop's search (SearchEngine._main_leg): *main* with the readings' rows, found by
    *engine*; *main* as it is where it was stopped, or they cannot be searched."""
    from shared.search_engine import peek_search_cutoff
    readings, cut = open_readings(), peek_search_cutoff()
    if readings is None or cut.get("interrupted"):
        return main
    try:
        return _joined(engine, readings, main, query, mode, gap, args,
                       capped=bool(cut.get("capped") or cut.get("failed")), grouped=grouped)
    except InterruptedError:
        raise
    except Exception:
        LOGGER.exception("The readings could not be searched; the V0.8 results stand alone")
        return main


def search_beside_or_alone(meta_mgr, var_mgr, method: str, arguments: Dict[str, Any], value: Any,
                           capped: bool) -> Any:
    """``search_beside``; where the readings cannot be searched, *value* as it is: the V0.8 rows are
    complete, and stand alone. A Stop or the time limit still ends the search."""
    try:
        return search_beside(meta_mgr, var_mgr, method, arguments, value, capped)
    except InterruptedError:
        raise
    except Exception:
        LOGGER.exception("The readings could not be searched; the V0.8 results stand alone")
        return value


def shown(text: Optional[str]) -> str:
    """A piece of search text without the break word."""
    return _BREAK_RE.sub(" … ", _CUT_BREAK_RE.sub("", text or ""))


#: What the engine says of the whole search on its first row.
_FIRST_ROW_KEYS = ("responsa_warning", "responsa_expanded_count", "responsa_pattern_count")


def merge(main: Sequence[Dict[str, Any]], found: Sequence[Dict[str, Any]], readings: Readings, *,
          capped: bool = False, ids_only: bool = False, order: Optional[Callable] = None) -> List[Dict[str, Any]]:
    """One result per page from the V0.8 rows and the readings' rows, each in rank order. A page
    stands where the text that puts it higher has it (V0.8's page first on a tie); then by *order*,
    where the search has an order of its own (a query of starred words only: the most matches first).

    The two ranks are not added up, as the editions' are: about half the pages have no reading, and
    every page found in both texts would then come before a page that has only one to be found in.

    A row of a page with a reading gets ``reading``: ``{'batch', 'added', 'in': 'both' | 'new' |
    'v08'}``, by which text matched. ``both`` and ``new`` rows show the reading. Where the V0.8
    search was *capped*, a match in the reading alone is ``unknown``: not called new. That of a page with no
    V0.8 text is new all the same, and ``'only': True`` says why. A row of a page the page map does not have
    is left out: there is no page to open for it."""
    texts = readings.get_many([r.get("uid") for r in found] + [r.get("uid") for r in main])
    first = {k: main[0][k] for k in _FIRST_ROW_KEYS if main and k in main[0]}
    by_uid: Dict[str, Dict[str, Any]] = {}
    best: Dict[str, int] = {}
    pages: List[str] = []
    for rank, row in enumerate(main, start=1):
        uid = row.get("uid") or f"#{rank}"
        if uid not in by_uid:
            pages.append(uid)
        by_uid[uid] = row
        best.setdefault(uid, rank)
    in_v08 = set(by_uid)
    older = {uid: (row.get("display") or {}).get("source") for uid, row in by_uid.items()}
    in_reading = set()
    for rank, row in enumerate(found, start=1):
        uid = row.get("uid")
        if uid not in texts:
            continue
        if uid not in by_uid:
            pages.append(uid)
        in_reading.add(uid)
        best[uid] = min(rank, best.get(uid, rank))
        by_uid[uid] = row if ids_only else _reading_row(row, texts[uid])
    out = []
    for uid in sorted(pages, key=best.__getitem__):
        row = by_uid[uid]
        if uid in texts and not ids_only:
            only = texts[uid].get("only") and uid not in in_v08
            where = ("v08" if uid not in in_reading else "both" if uid in in_v08
                     else "unknown" if capped and not only else "new")
            row = {**row, "reading": {"batch": texts[uid]["batch"], "added": texts[uid]["added"], "in": where}}
            if texts[uid].get("source"):
                row["reading"]["source"] = texts[uid]["source"]
            if only:
                row["reading"]["only"] = True
            if older.get(uid) not in (None, "V0.8"):
                row["reading"]["older"] = older[uid]        # the V0.7 text matched, not V0.8's
        out.append({k: v for k, v in row.items() if k not in _FIRST_ROW_KEYS})
    if order is not None:
        out = order(out)
    if out and first:
        out[0].update(first)
    return out


def _reading_row(row: Dict[str, Any], reading: Dict[str, Any]) -> Dict[str, Any]:
    display, text = dict(row.get("display") or {}), reading["text"]
    display["source"] = name_of(reading)
    snippet = shown(row.get("snippet"))
    return {**row, "display": display, "full_text": text, "snippet": snippet,
            "snippet_shown": as_written(snippet, text), "raw_file_hl": shown(row.get("raw_file_hl"))}


def has_points(text: Optional[str]) -> bool:
    """Has *text* points, or another sign that the search looked past (``_POINTED_RE``)?"""
    return bool(_POINTED_RE.search(text or ""))


def as_written(snippet: str, text: str) -> str:
    """*snippet* (search text, the hit between ``*``) as *text* has it: with its points and accents,
    and the breaks as they are marked there. The snippet itself where *text* does not hold it,
    or has no points."""
    if "*" not in snippet or not has_points(text):
        return snippet
    parts = spell_alef_lamed(snippet).split("\u2026")         # a break: what the search left out there, a restoration too
    pieces = [_NOT_LETTERS_RE.sub("", part) for part in parts]
    letters = [(m.start(), letter) for m in _LETTER_RE.finditer(text)
               for letter in spell_alef_lamed(m[0])]
    places = [at for at, _letter in letters]
    found = _letters_of(pieces, "".join(letter for _at, letter in letters), places)
    if found is None:
        return snippet
    first, starts = found
    begin = cursor = places[first - 1] + 1 if first else 0
    marks, stars, at_letter = [], 0, iter(starts)
    for n, part in enumerate(parts):
        letter = next(at_letter) if pieces[n] else None
        if n:
            left_from, cursor = cursor, _NOT_LETTERS_RE.match(text, cursor).end()
            if letter is not None and places[letter] > cursor:      # words the search does not have
                cursor = places[letter - 1] + 2
            marks.append(("\u2026", left_from, cursor))
        for char in part:
            if char == "*":
                cursor = (_IN_WORD_RE if stars % 2 else _NOT_LETTERS_RE).match(text, cursor).end()
                stars += 1
                marks.append(("*", cursor, cursor))
            elif _LETTER_RE.match(char):
                cursor, letter = places[letter] + 1, letter + 1
    end = _IN_WORD_RE.match(text, cursor).end()
    # a window cut inside a word starts on a letter, not on the point of the one before it
    at = _SPACE_AND_IN_WORD_RE.match(text, begin, end).end()
    out = ""
    for mark, start, stop in marks:
        out += text[at:start].replace("*", " ")
        if mark == "*":
            out += mark
        else:
            out += text[max(at, start):stop].replace("*", " ") if stop - start <= 40 else " \u2026 "
        at = max(at, stop)
    return (out + text[at:end].replace("*", " ")).replace("\n", " \u2016 ")


#: The most characters a break of a snippet stands for.
_LEFT_OUT = 200


def _letters_of(pieces: Sequence[str], held: str, places: Sequence[int]) -> Optional[tuple]:
    """Where the *pieces* of a snippet, cut at its breaks, are in a text: *held* its letters alone, *places*
    where each stands. ``(first letter, [each piece's first letter])``, None where they are not there.

    A piece follows the one before it at once, or at the head of a word up to ``_LEFT_OUT`` characters on;
    the nearest that lets the rest follow. Each piece is tried once at each letter: a pattern with these
    gaps tries every combination of them, for hours, and nothing else in the program can run meanwhile."""
    wanted = [piece for piece in pieces if piece]
    if not wanted or any(piece not in held for piece in wanted):
        return None
    dead = set()

    def heads(piece: str, after: int):
        at = held.find(piece, after)
        while at != -1 and (at == after or places[at - 1] + 1 - places[after] <= _LEFT_OUT):
            if at == after or places[at] > places[at - 1] + 1:
                yield at
            at = held.find(piece, at + 1)

    def rest(n: int, after: int) -> Optional[list]:
        if n == len(wanted):
            return []
        if (n, after) not in dead:
            for at in heads(wanted[n], after):
                more = rest(n + 1, at + len(wanted[n]))
                if more is not None:
                    return [at] + more
            dead.add((n, after))
        return None

    best, at = None, held.find(wanted[0])
    while at != -1:
        more = rest(1, at + len(wanted[0]))
        if more is not None:
            if pieces[0]:
                return at, [at] + more
            # It begins with a break: as far back as one reaches.
            heads_a_word = at > 0 and places[at] > places[at - 1] + 1
            first = bisect_left(places, places[at - 1] + 1 - _LEFT_OUT) if heads_a_word else at
            if best is None or first < best[0]:
                best = first, [at] + more
            if heads_a_word:
                break
        at = held.find(wanted[0], at + 1)
    return best


def result_text(row: Dict[str, Any]) -> Optional[str]:
    """The whole text of an automatic result found in its reading (a saved or exported row keeps
    none); '' when the reading cannot be read now, so that no other text is given under its name;
    None for a result found in another text. Blocking."""
    source = (row.get("display") or {}).get("source") or row.get("source")
    return (reading_for(row.get("uid")) or {}).get("text") or "" if source in SOURCES else None


# --- what is shown --------------------------------------------------------------------------

def name_of(reading: Optional[Dict[str, Any]]) -> str:
    """What a *reading* (``reading_for``, a row's ``reading``) is called."""
    return (reading or {}).get("source") or SOURCE


def row_reading(row: Dict[str, Any]) -> Dict[str, Any]:
    """A result's ``reading`` (``merge``), its automatic member's where the result is grouped with
    the scholarly editions (editions_search.group_results); {} without one."""
    return next((r["reading"] for r in (row, *(row.get("members") or ())) if r.get("reading")), {})


def page_note(page: Any, tr: Callable[[str], str] = str) -> str:
    """" · MiDRASH-Dicta" after the number of a page whose text is its reading (get_full_manuscript), " ·
    MiDRASH-v0.8 (Corrected)" of one whose text was corrected (shared/text_corrections.py); '' of any other."""
    get = page.get if isinstance(page, dict) else lambda name: getattr(page, name, None)
    if get("reading"):
        return f" \u00b7 {name_of(get('reading'))}"
    if not text_corrections.touches(get("full_header") or get("uid")):
        return ""
    from shared.transcription_credits import MIDRASH_V08_NAME  # noqa: PLC0415 (it imports this module)
    return f" \u00b7 {MIDRASH_V08_NAME} ({tr('Corrected')})"


def is_new(row: Dict[str, Any], since: Optional[str] = None) -> bool:
    """A result only the reading has (one added in the month *since* or later, when given): neither
    V0.8 nor a scholarly edition matched there. A translation is not the page's text, and does not count. Never on a
    row no editions search was grouped with (no ``members``: the automatic transcriptions only,
    or a search saved before): an edition may have it."""
    from shared.editions_search import is_translation  # noqa: PLC0415 (it imports this module)
    reading = row_reading(row)
    return ("members" in row and reading.get("in") == "new"
            and (since is None or _month(reading["added"]) >= _month(since))
            and not any(m.get("edition") and not is_translation(m["edition"]) for m in row["members"] or ()))


def not_known_new(rows: Iterable[Dict[str, Any]]) -> None:
    """The editions were asked for and not searched to the end: no result is called new, but of a page that has
    no other text of the index (shared/new_pages.py)."""
    for row in rows:
        for r in (row, *(row.get("members") or ())):
            reading = r.get("reading") or {}
            if reading.get("in") == "new" and not reading.get("only"):
                r["reading"] = {**reading, "in": "unknown"}


def matched_texts(row: Dict[str, Any]) -> List[str]:
    """The automatic transcriptions an automatic row matched in, as readers know them."""
    from shared.transcription_credits import shown_source_name  # noqa: PLC0415 (it imports this module)
    reading = row.get("reading") or {}
    where = reading.get("in", "v08")
    older = reading.get("older") or (row.get("display") or {}).get("source") or row.get("source")
    older = shown_source_name(older if older in ("V0.7", "V0.8") else "V0.8")
    return ([name_of(reading)] if where != "v08" else []) + ([older] if where in ("v08", "both") else [])


def exported_name(row: Dict[str, Any]) -> str:
    """The automatic transcriptions an exported row (kept or whole) matched in, by name:
    "MiDRASH-Dicta, MiDRASH-v0.8"; '' for a row that is not one, or does not say which."""
    if row.get("edition"):
        return ""
    source = (row.get("display") or {}).get("source") or row.get("source")
    return ", ".join(matched_texts(row)) if row.get("reading") or source in ("V0.7", "V0.8") else ""


def named_months(rows: Iterable[Dict[str, Any]]) -> Dict[str, List[str]]:
    """The names of the readings that *rows* name as matched, each with the months they were added in, the
    earliest first; {} when they name none. What an export's credits go by."""
    found = {(name_of(m["reading"]), m["reading"]["added"]) for r in rows if isinstance(r, dict)
             for m in (r, *(r.get("members") or ()))
             if (m.get("reading") or {}).get("in", "v08") != "v08"}
    months = {name: sorted((added for n, added in found if n == name), key=_month) for name in SOURCES}
    return {name: some for name, some in months.items() if some}


def _month(added: str):
    year, month = str(added).split("-")[:2]
    if not 1 <= int(month) <= 12:
        raise ValueError(f"not a month: {added!r}")
    return int(year), int(month)


def month_name(added: str, lang: str) -> str:
    """'2026-12' as "December 2026" / "דצמבר 2026"."""
    year, month = _month(added)
    return f"{_MONTHS['he' if str(lang).startswith('he') else 'en'][month - 1]} {year}"


def row_months(rows: Iterable[Dict[str, Any]]) -> set:
    """When the readings of *rows* were added, matched there or not."""
    return {row_reading(r)["added"] for r in rows if isinstance(r, dict) and row_reading(r)}


def filter_values(more: Iterable[str] = ()) -> tuple:
    """The result filter's values: every new result, then those since each month a batch was added
    in, the latest first. *more*: months known without the generation (a restored search's rows)."""
    readings = open_readings()
    added = {month for some in readings.served().values() for month in some} if readings is not None else set()
    months = sorted({_month(a) for a in added | set(more)}, reverse=True)
    if not months:
        return ()
    return (FILTER_NEW, *(f"{FILTER_NEW}:{year:04d}-{month:02d}" for year, month in months))


def filter_since(value: str) -> Optional[str]:
    """The month a filter value counts from; None for every new result."""
    return value.partition(":")[2] or None


def phrase_pattern(phrase: Optional[str], whole: bool = False) -> Optional[re.Pattern]:
    """*phrase* (words as the search text has them) in a shown reading: across any line break
    between its words, and past the points and marks inside them. *whole*: not inside a longer
    word."""
    words = (phrase or "").replace("‖", " ").split()
    if not words:
        return None
    source = _BETWEEN_WORDS.join(_IN_WORD.join(re.escape(c) for c in spell_alef_lamed(w)) + _IN_WORD for w in words)
    two = _IN_WORD.join(ALEF_LAMED_LETTERS)
    source = source.replace(two, f"(?:{two}|{ALEF_LAMED})")
    if whole:
        source = rf"(?<![\w{_IN_WORD_CHARS}]){source}(?![\w{_IN_WORD_CHARS}])"
    return re.compile(source)


def merge_spans(spans) -> list:
    """*spans* in order, the overlapping and touching ones made one."""
    merged = []
    for start, end in sorted(s for s in spans or () if s and s[1] > s[0]):
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    return merged


def pointed_spans(text: str, phrases: Iterable[str]) -> list:
    """(start, end) of every *phrase* in a text that has the points and marks the search looked
    past (a reading). For a text where nothing was found as typed."""
    spans = []
    for phrase in phrases or ():
        for whole in (True, False):     # inside longer words only where it is no word of its own
            rx = phrase_pattern(phrase, whole)
            found = [m.span() for m in rx.finditer(text or '')] if rx else []
            if found:
                spans += found
                break
    return merge_spans(spans)


def with_pointed(text: str, spans, phrases: Iterable[str]) -> list:
    """*spans* (what the search's own pattern or phrase marks) with the *phrases* as they stand in a
    text with points, which that pattern does not see. A plain word it passed over stays unmarked."""
    spans = list(spans or ())
    phrases = list(phrases or ())
    if spans and not has_points(text):
        return spans
    pointed = pointed_spans(text, phrases)
    return merge_spans(spans + ([s for s in pointed if has_points(text[s[0]:s[1]])] if spans else pointed))


def contains(text: Optional[str], phrase: Optional[str], whole: bool = False) -> bool:
    rx = phrase_pattern(phrase, whole)
    return bool(rx and text and rx.search(text))


def is_default(reading: Optional[Dict[str, Any]], original: str, *, edition_leads: bool,
               edition_has_phrase: bool = False, phrase: Optional[str] = None) -> bool:
    """Does the page open on its reading? A scholarly edition that would lead it still does; the
    reading comes before V0.8. A search's *phrase* decides first: the text the search found it in
    (``reading['found']``: ``found_in``), else the one that has it, as whole words before inside
    others."""
    if not reading or not reading.get("text"):
        return False
    if phrase:
        if edition_leads and edition_has_phrase:
            return False
        if reading.get("found"):
            return reading["found"] != "v08"
        for whole in (True, False):
            if contains(reading["text"], phrase, whole):
                return True
            if contains(original, phrase, whole):
                return False
    return not edition_leads


def only_inside_words(edition_text: Optional[str], reading: Optional[Dict[str, Any]], phrase: Optional[str]) -> bool:
    """Does an edition have the search's *phrase* only inside longer words, where the reading has it as
    words of its own? Then it is the reading that the search found, not the edition. The edition is
    read as ``choose_default_source`` reads it, without points and with quotation marks folded, and
    as its search reads it, without brackets: ``[ו]אמר`` is one word."""
    from shared.fgp_service import _normalize_for_contains  # noqa: PLC0415
    if not contains((reading or {}).get("text"), phrase, whole=True):
        return False
    words, text = (re.sub(r"[\[\]]", "", _normalize_for_contains(t)) for t in (phrase, edition_text))
    return bool(words) and words in text and not re.search(rf"(?<!\w){re.escape(words)}(?!\w)", text)


def found_in(reading: Optional[Dict[str, Any]], row: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """A page's *reading* with which automatic text the search's *row* was found in."""
    where = row_reading(row).get("in")
    return {**reading, "found": where} if reading and where else reading


def version_info(reading: Dict[str, Any], default: bool = False) -> Dict[str, Any]:
    """The version chooser's description of a reading (its ``on_version_change``)."""
    return {"source": name_of(reading), "added": reading["added"], **({"is_default": True} if default else {})}
