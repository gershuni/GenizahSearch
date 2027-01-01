# -*- coding: utf-8 -*-
"""The readings' data file (MiDRASH-Dicta), and the search index the desktop builds from it.

``readings.db`` is one download, like the other databases (``shared/data_catalog.py``):

* ``meta(key, value)``: ``schema_version``, ``version``, ``build_id`` (new with every build);
* ``batches(id, added)``: when each batch was released, ``2026-12``;
* ``readings(uid, header, batch, text, search_text)``: a page's V0.8 uid and header, the text a
  reader sees, and the text that is searched (its points folded away, ``xbreakx`` where it breaks
  off: ``shared/new_readings.py``).

``build_generation`` makes a generation folder from it: ``tantivy_db/`` as the main index is built,
and ``readings.json``, written last, which names the batches and the ``build_id`` of the file it was
made from. The texts stay in the one file: an index is opened only beside the build it was made
from (``open_generation``). The pages MiDRASH has no transcription of (``shared/new_pages.py``) are a second
file beside it, indexed with the readings; ``readings.json`` names its build too.
"""
from __future__ import annotations

import heapq
import json
import os
import sqlite3
import uuid
from typing import Any, Callable, Dict, Iterable, Optional, Tuple

from shared import new_pages
from shared.misbound_volumes import misbound_header
from shared.new_readings import DB_DIRNAME, META_FILENAME, TEXTS_FILENAME, Readings, _month
from shared.thread_local_db import sqlite_file_uri

SCHEMA_VERSION = "1"
ARTIFACT = TEXTS_FILENAME
_TABLES = {"readings": {"uid", "header", "batch", "text", "search_text"}, "batches": {"id", "added"}}


def write_file(path: str, *, version: str, batches: Dict[str, str],
               rows: Iterable[Tuple[str, str, str, str, str]], about: Optional[Dict[str, str]] = None) -> int:
    """Write the data file: *batches* ``{'1': '2026-11'}``, *rows* ``(uid, header, batch, text,
    search_text)``. It takes *path*'s place when it is whole. Returns the number of readings.
    *about*: what ``new_pages.write_file`` says of its own file."""
    for added in batches.values():
        _month(added)
    part = path + ".part"
    if os.path.exists(part):
        os.remove(part)
    con = sqlite3.connect(part)
    try:
        con.executescript(
            "CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT);"
            "CREATE TABLE batches(id TEXT PRIMARY KEY, added TEXT NOT NULL);"
            "CREATE TABLE readings(uid TEXT PRIMARY KEY, header TEXT NOT NULL, batch TEXT NOT NULL "
            "REFERENCES batches(id), text TEXT NOT NULL, search_text TEXT NOT NULL) WITHOUT ROWID;")
        con.executemany("INSERT INTO batches VALUES(?, ?)", [(str(k), v) for k, v in batches.items()])
        if about:
            con.execute("ALTER TABLE readings ADD COLUMN region TEXT NOT NULL DEFAULT ''")
            con.execute("ALTER TABLE readings ADD COLUMN ord INTEGER NOT NULL DEFAULT 0")
            con.executemany("INSERT INTO meta VALUES(?, ?)", list(about.items()))
        con.executemany("INSERT INTO readings(uid, header, batch, text, search_text) VALUES(?, ?, ?, ?, ?)", rows)
        con.executemany("INSERT INTO meta VALUES(?, ?)", [
            ("schema_version", SCHEMA_VERSION), ("version", version), ("build_id", uuid.uuid4().hex)])
        reason, _meta = _validate(con)
        if reason:
            raise ValueError(reason)
        n = count_dated(con)
        con.commit()
    finally:
        con.close()
    os.replace(part, path)
    return n


def count_dated(con) -> int:
    """How many readings the file has; ValueError when one is of a batch without a date. Reads the file through."""
    dated = {str(i) for (i,) in con.execute("SELECT id FROM batches")}
    used = {str(b): n for b, n in con.execute("SELECT batch, count(*) FROM readings GROUP BY batch")}
    if not used.keys() <= dated:
        raise ValueError(f"readings of a batch without a date: {sorted(used.keys() - dated)}")
    return sum(used.values())


def _validate(con) -> Tuple[str, Dict[str, str]]:
    """``(why this app cannot use the file or '', its meta)`` (the data catalogue's check). It does not read the
    file through, which is gigabytes and is checked at each start: ``count_dated`` does, as it is written and as its index is made."""
    try:
        meta = {str(k): str(v) for k, v in con.execute("SELECT key, value FROM meta")}
        if meta.get("schema_version") != SCHEMA_VERSION:
            return f"schema {meta.get('schema_version')!r}, this app reads {SCHEMA_VERSION}", meta
        if not meta.get("build_id") or not meta.get("version"):
            return "no version or build id", meta
        for table, columns in _TABLES.items():
            if not columns <= {r[1] for r in con.execute(f"PRAGMA table_info({table})")}:
                return f"table {table} is not as this app reads it", meta
        for _id, added in con.execute("SELECT id, added FROM batches"):
            _month(added)
        # (A file of new pages may be empty: that is how the last of them is withdrawn.)
        if not meta.get("kind") and con.execute("SELECT 1 FROM readings LIMIT 1").fetchone() is None:
            return "no readings", meta
    except (sqlite3.Error, ValueError) as e:
        return f"cannot be read: {e}", {}
    return "", meta


def installed_file(data_dir: Optional[str] = None, name: str = ARTIFACT) -> Optional[str]:
    """The file this computer has (the downloaded one, else one beside the program), or None."""
    from shared import data_catalog  # noqa: PLC0415
    spec = data_catalog.spec(name)
    return next((p for p in data_catalog.paths(spec, data_dir) if os.path.isfile(p)), None)


def _connect(path: str):
    return sqlite3.connect(sqlite_file_uri(path), uri=True)


def file_facts(path: str) -> Dict[str, Any]:
    """The file's meta and batches; ValueError with the reason when this app cannot use it."""
    con = _connect(path)
    try:
        reason, meta = _validate(con)
        if reason:
            raise ValueError(reason)
        batches = {str(i): {"added": a} for i, a in con.execute("SELECT id, added FROM batches")}
    finally:
        con.close()
    return {"meta": meta, "batches": batches}


def build_of(path: str, pages: Optional[str] = None) -> str:
    """What a generation made from the readings at *path*, and the new pages at *pages*, is named by."""
    return _build_name(file_facts(path)["meta"]["build_id"], new_pages.usable_build(pages))


def _build_name(readings: str, pages: Optional[str]) -> str:
    return f"{readings}+{pages}" if pages else readings


def build_generation(path: str, out_dir: str, meta_mgr, should_stop: Optional[Callable[[], bool]] = None,
                     pages: Optional[str] = None, tick: Optional[Callable[[str, int, int], None]] = None) -> None:
    """Build the search index of the readings in *path*, and of the new pages in *pages* where this app can
    use that file, at *out_dir*. ``IndexBuildCancelled`` when *should_stop* answers True on the way.
    *tick(phase, done, total)*: how far it is (shared/index_build_progress.py, ``READINGS_WEIGHTS``)."""
    from shared.indexer import Indexer  # noqa: PLC0415

    class ReadingsIndexer(Indexer):
        def corpus_files(self):
            return files

        def iter_corpus_pages(self, progress_callback=None):
            opened = [_connect(f) for f in files]
            try:
                total = sum(con.execute("SELECT count(*) FROM readings").fetchone()[0] for con in opened)
                rows = heapq.merge(*(con.execute("SELECT uid, header, search_text FROM readings ORDER BY header")
                                     for con in opened), key=lambda row: row[1])
                last = None
                for n, (uid, header, text) in enumerate(rows):      # a manuscript's pages together, whichever file
                    if progress_callback and n % 1000 == 0:         # has them
                        progress_callback(n, total)
                    if header != last and not misbound_header(header):      # (the readings' file first)
                        yield uid, header, "V0.8", text
                    last = header
            finally:
                for con in opened:
                    con.close()

    facts, pages_build = file_facts(path), new_pages.usable_build(pages)
    files = [path, pages] if pages_build else [path]
    os.makedirs(out_dir)
    db = os.path.join(out_dir, DB_DIRNAME)
    con = _connect(path)
    try:
        count = count_dated(con)
    finally:
        con.close()
    ReadingsIndexer(meta_mgr).create_index_at(
        db, os.path.join(out_dir, "browse_map.pkl"), cancel=should_stop, phase_callback=tick,
        progress_callback=tick and (lambda done, total: tick('pages', done, total)))
    with open(os.path.join(out_dir, META_FILENAME), "w", encoding="utf-8", newline="\n") as f:
        json.dump({"build_id": facts["meta"]["build_id"], "version": facts["meta"]["version"],
                   "batches": facts["batches"], "new_pages": pages_build, "pages": count}, f, indent=1)


def generation_build(folder: str) -> Optional[str]:
    """What the generation at *folder* was made from (``build_of``); None when there is no finished
    generation there."""
    from shared.tantivy_commit import index_ready  # noqa: PLC0415
    try:
        with open(os.path.join(folder, META_FILENAME), encoding="utf-8") as f:
            made = json.load(f)
        build = _build_name(made["build_id"], made.get("new_pages")) if made.get("build_id") else None
    except (OSError, ValueError, AttributeError):
        return None
    return build if build and index_ready(os.path.join(folder, DB_DIRNAME)) else None


def open_generation(folder: str, path: str, meta_mgr, var_mgr, pages: Optional[str] = None):
    """``(the readings, the search engine on their index)`` of the generation at *folder* made from
    the file at *path*, and the new pages at *pages*. ValueError when they are not one build."""
    if generation_build(folder) != build_of(path, pages):
        raise ValueError("the search index was made from another build of the readings")
    from shared.search_engine import SearchEngine  # noqa: PLC0415
    readings = Readings(folder, path, pages)
    engine = SearchEngine(meta_mgr, var_mgr, worker_mode=True, open_local=False,
                          index_path=os.path.join(folder, DB_DIRNAME))
    if engine.searcher is None:
        raise RuntimeError("the search index of the readings did not open")
    return readings, engine
