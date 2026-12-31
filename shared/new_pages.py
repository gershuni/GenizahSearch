# -*- coding: utf-8 -*-
"""Pages of which MiDRASH has no transcription, read since: ``new_pages.db``.

Browse, the lists and the filters know a manuscript by the pages of the search index (its page map). A
photograph without a transcription there is not among them, so a reading of it could be found and not opened.
This file holds such readings, in the tables of ``readings.db`` (shared/readings_data.py) with two more columns.
It is part of the readings' generation: indexed with them and opened with them, and without them it does nothing.

The page map gets the pages in memory (``NewPages.added_to``); ``browse_map.pkl`` is never written. A page is
added only to a manuscript and a volume that have pages, and only in a free place: it never stands for a page
that is there. Its reading is the only text it has, which ``reading['only']`` says (shared/new_readings.py).

These readings are Dicta's own, made from the photograph and Kraken's reading of it, without a transcription of
MiDRASH's: they are called ``NAME`` and have a credit of their own (shared/transcription_credits.py). The file says
so (``meta.made_from``), and a file that says nothing, or something else, is not used: its readings would be shown
under a credit that is not theirs.

An index built with the older transcriptions (V0.7) can have the photograph itself: its page stays as it is, and the
reading is one more version of it.

``region`` and ``ord`` are for several texts on one photograph, which this app has no address for: a row that
uses them is left out.
"""
from __future__ import annotations

import logging
import os
import re
import sqlite3
from typing import Any, Dict, FrozenSet, Iterable, List, Optional, Tuple

from shared.misbound_volumes import misbound_header
from shared.thread_local_db import sqlite_file_uri

LOGGER = logging.getLogger("genizah." + __name__)

SWITCH_ENV = "NEW_PAGES_ENABLED"
ARTIFACT = "new_pages.db"
KIND = "new-pages"
#: What these readings are called: ``version_info['source']``, a result's ``display['source']``, ``reading['source']``.
NAME = "Dicta"
#: ``meta.made_from``: what the readings were made from, the one way this app has a credit for.
MADE_FROM = "photograph, Kraken"
#: Where the desktop's downloaded file is, under the data folder (shared/data_catalog.py): with the readings.
SIDECAR_DIR, SIDECAR_FILENAME = "readings_data", ARTIFACT
_HEADER_RE = re.compile(r"(\d+)_((IE\d+)_P(\d{6})_FL\d+)")


def page_of(uid: Any, header: Any) -> Optional[Tuple[str, Dict[str, Any]]]:
    """``(sys_id, the page as the page map holds it)``; None where this app has no address for it."""
    match = _HEADER_RE.fullmatch(header or "")
    if not match or match.group(2) != uid or misbound_header(header):
        return None
    return match.group(1), {"uid": uid, "full_header": header, "p_num": int(match.group(4)), "ie_id": match.group(3)}


def _validate(con) -> Tuple[str, Dict[str, str]]:
    """``(why this app cannot use the file or '', its meta)`` (the data catalogue's check)."""
    from shared import readings_data  # noqa: PLC0415
    reason, meta = readings_data._validate(con)
    if reason:
        return reason, meta
    if meta.get("kind") != KIND:
        return "not a file of new pages", meta
    if meta.get("made_from") != MADE_FROM:
        return f"its readings were made from {meta.get('made_from')!r}, this app has the credit of {MADE_FROM!r}", meta
    if not {"region", "ord"} <= {row[1] for row in con.execute("PRAGMA table_info(readings)")}:
        return "table readings is not as this app reads it", meta
    return "", meta


def write_file(path: str, *, made_from: str, version: str, batches: Dict[str, str],
               rows: Iterable[Tuple[str, str, str, str, str]]) -> int:
    """Write the file (``readings_data.write_file``). *made_from*: what every one of *rows* was made from, which the
    caller has checked. ValueError where it is not ``MADE_FROM``, and for a row this app would not show."""
    from shared import readings_data  # noqa: PLC0415
    if made_from != MADE_FROM:
        raise ValueError(f"made from {made_from!r}, not {MADE_FROM!r}")
    rows = list(rows)
    for uid, header, *_rest in rows:
        if page_of(uid, header) is None:
            raise ValueError(f"no page of a manuscript: {header}")
    return readings_data.write_file(path, version=version, batches=batches, rows=rows,
                                    about={"kind": KIND, "made_from": made_from})


class NewPages:
    """The open file: its pages, read once, and their texts, read as they are asked for."""

    def __init__(self, path: str):
        self._db = path
        con = self._connect()
        try:
            reason, meta = _validate(con)
            if reason:
                raise ValueError(reason)
            self.build_id = meta["build_id"]
            self.batches = {str(i): {"added": a} for i, a in con.execute("SELECT id, added FROM batches")}
            self._pages: Dict[str, List[Dict[str, Any]]] = {}
            self._months: Dict[str, str] = {}
            left = 0
            for uid, header, region, order, batch in con.execute(
                    "SELECT uid, header, region, ord, batch FROM readings ORDER BY header"):
                found = None if region or order else page_of(uid, header)
                if found is None:
                    left += 1
                else:
                    self._pages.setdefault(found[0], []).append(found[1])
                    self._months[uid] = self.batches[str(batch)]["added"]
        finally:
            con.close()
        if left:
            LOGGER.warning("%d rows of %s are of a kind this version does not show", left, path)
        self._known = frozenset(self._months)
        #: When its readings were added, each month once.
        self.months = sorted(set(self._months.values()))
        #: ``(the index's page map, that map with these pages, those added, those the index had)``.
        self._placed: Optional[Tuple[Any, Dict[str, Any], FrozenSet[str], FrozenSet[str]]] = None

    def _connect(self):
        return sqlite3.connect(sqlite_file_uri(self._db), uri=True)

    def added_to(self, base: Dict[str, Any]) -> Dict[str, Any]:
        """The page map *base* with these pages in their places; *base* itself is left as it is."""
        placed = self._placed
        if placed is None or placed[0] is not base:
            placed = self._placed = (base, *self._place(base))
        return placed[1]

    def _place(self, base: Dict[str, Any]) -> Tuple[Dict[str, Any], FrozenSet[str], FrozenSet[str]]:
        out, added, had = dict(base), set(), set()
        for sys_id, pages in self._pages.items():
            there = list(base.get(sys_id) or ())
            had.update({p.get("uid") for p in there}.intersection(p["uid"] for p in pages))
            for page in pages:
                own = [(i, p.get("p_num")) for i, p in enumerate(there) if p.get("ie_id") == page["ie_id"]]
                if not own or any(n == page["p_num"] for _i, n in own):
                    continue            # no such volume, or its place is taken
                at = next((i for i, n in own if n > page["p_num"]), own[-1][0] + 1)
                there.insert(at, dict(page))
                added.add(page["uid"])
            if added.intersection(p["uid"] for p in pages):
                out[sys_id] = there
        LOGGER.info("%d pages without a transcription of MiDRASH's have a place; the index has %d itself; %d have none",
                    len(added), len(had), len(self._known) - len(added) - len(had))
        return out, frozenset(added), frozenset(had)

    def uids(self) -> FrozenSet[str]:
        """Those added; where the page map was not asked for yet (a search process), all."""
        return self._placed[2] if self._placed is not None else self._known

    def placed(self) -> FrozenSet[str]:
        """Those that have a place in a manuscript, the ones the index has a text of too."""
        return self._placed[2] | self._placed[3] if self._placed is not None else self._known

    def month_of(self, uid: Optional[str]) -> Optional[str]:
        """When the reading of a page that has no other text was added; None for any other page."""
        return self._months.get(uid) if uid in self.uids() else None

    def get_many(self, uids: Iterable[str]) -> Dict[str, Dict[str, Any]]:
        """``Readings.get_many`` for these pages."""
        added, mine = self.uids(), self.placed()
        wanted, out = [u for u in dict.fromkeys(uids) if u in mine], {}
        if not wanted:
            return out
        con = self._connect()
        try:
            for i in range(0, len(wanted), 500):
                part = wanted[i:i + 500]
                for uid, batch, text in con.execute(
                        "SELECT uid, batch, text FROM readings WHERE uid IN (%s)" % ",".join("?" * len(part)), part):
                    out[uid] = {"text": text, "batch": str(batch), "added": self.batches[str(batch)]["added"],
                                "source": NAME, **({"only": True} if uid in added else {})}
        finally:
            con.close()
        return out


def switched_on() -> bool:
    from shared.dictionary_switch import OFF, ON, read_switch  # noqa: PLC0415
    return read_switch(SWITCH_ENV, ON) != OFF


def open_pages(path: Optional[str], build_id: Optional[str]) -> Optional[NewPages]:
    """The file at *path*, where it is the build *build_id* the readings' index was made with; else None (said
    in the log: the readings go on without it)."""
    if not (path and build_id and switched_on() and os.path.isfile(path)):
        return None
    try:
        pages = NewPages(path)
        if pages.build_id != build_id:
            raise ValueError("the search index was made from another build of it")
        return pages
    except (sqlite3.Error, OSError, ValueError, KeyError) as e:
        LOGGER.warning("The pages in %s cannot be used: %s", path, e)
        return None


def usable_build(path: Optional[str]) -> Optional[str]:
    """The ``build_id`` of the file at *path*; None where there is none this app can use."""
    if not path or not os.path.isfile(path):
        return None
    try:
        con = sqlite3.connect(sqlite_file_uri(path), uri=True)
        try:
            reason, meta = _validate(con)
        finally:
            con.close()
        if reason:
            raise ValueError(reason)
        return meta["build_id"]
    except (sqlite3.Error, OSError, ValueError) as e:
        LOGGER.warning("The pages in %s cannot be used: %s", path, e)
        return None


def opened() -> Optional[NewPages]:
    """Those of the readings now open."""
    from shared.new_readings import open_readings  # noqa: PLC0415
    readings = open_readings()
    return readings.new_pages if readings is not None else None


def close_installed() -> None:
    """The file is being replaced or removed (the data catalogue's ``reset``): the readings close with it."""
    from shared import new_readings  # noqa: PLC0415
    new_readings.close_installed()


def added_to(base: Dict[str, Any]) -> Dict[str, Any]:
    """The page map *base* with the pages now open, else *base*."""
    pages = opened() if base else None
    return pages.added_to(base) if pages is not None else base


def added() -> FrozenSet[str]:
    """The pages in the page map that the index has no text of."""
    pages = opened()
    return pages.uids() if pages is not None else frozenset()


def month_of(uid: Optional[str]) -> Optional[str]:
    """``NewPages.month_of`` of the pages now open."""
    pages = opened() if uid else None
    return pages.month_of(uid) if pages is not None else None


def only_text(uid: Optional[str]) -> Optional[Dict[str, Any]]:
    """The reading of a page that has no other text of the index (``reading_for``); None for any other page."""
    pages = opened() if uid else None
    if pages is None or uid not in pages.uids():
        return None
    try:
        return pages.get_many([uid]).get(uid)
    except sqlite3.Error:
        LOGGER.exception("The reading of %s could not be read", uid)
        return None
