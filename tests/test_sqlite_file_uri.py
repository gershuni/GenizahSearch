# -*- coding: utf-8 -*-
"""A sidecar under a folder whose name holds ``#``, ``%`` or ``?`` opens.

Every run-time site built its read-only URI as ``f"file:{path}?mode=ro"``. In a URI ``?`` starts
the query, ``#`` the fragment and ``%HH`` is decoded, so a folder named ``a#b`` was cut at ``#``
(and with the query gone SQLite created an empty database at the cut path: "no such table"),
and ``c%41d`` was read as ``cAd`` ("unable to open database file"). A desktop user whose
profile or data folder holds one of them lost every sidecar.

``shared/thread_local_db.py::sqlite_file_uri`` now builds them all; the lint below keeps a
hand-built ``file:`` URI from coming back in shared/, web/, desktop/ or genizah_app.py.
(``scripts/`` is build and maintenance tooling, run by hand, and is not linted.)
"""
from __future__ import annotations

import io
import re
import sqlite3
import subprocess
from pathlib import Path

import pytest

from shared.thread_local_db import ThreadLocalConnection, sqlite_file_uri

REPO_ROOT = Path(__file__).resolve().parent.parent


class TestTheUri:
    def test_an_ordinary_path_is_unchanged(self):
        assert sqlite_file_uri("/data/nli_data/nli.db") == "file:/data/nli_data/nli.db?mode=ro"

    def test_a_windows_path_string_is_unchanged_apart_from_the_escapes(self):
        assert sqlite_file_uri("C:/Users/x/AppData/fgp.db") == "file:C:/Users/x/AppData/fgp.db?mode=ro"
        assert (sqlite_file_uri(r"C:\Users\a#b\x.db")
                == "file:C:\\Users\\a%23b\\x.db?mode=ro")

    @pytest.mark.parametrize("raw, escaped", [
        ("/d/a#b/x.db", "/d/a%23b/x.db"),
        ("/d/50%/x.db", "/d/50%25/x.db"),
        ("/d/c%41d/x.db", "/d/c%2541d/x.db"),
        ("/d/why?/x.db", "/d/why%3F/x.db"),
        ("/d/a%23b/x.db", "/d/a%2523b/x.db"),
        ("/d/with space/x.db", "/d/with space/x.db"),
        ("/d/גניזה/x.db", "/d/גניזה/x.db"),
    ])
    def test_only_percent_hash_and_question_mark_are_escaped(self, raw, escaped):
        assert sqlite_file_uri(raw) == f"file:{escaped}?mode=ro"

    def test_a_path_object_and_other_query_parameters(self):
        p = Path("/d/a#b/x.db")
        # As the caller prepared it: str(p) has backslashes on Windows.
        assert sqlite_file_uri(p, "mode=ro&immutable=1") == f"file:{str(p).replace('#', '%23')}?mode=ro&immutable=1"
        assert sqlite_file_uri("/d/x.db", "") == "file:/d/x.db"


def _make_db(folder: Path) -> Path:
    folder.mkdir(parents=True)
    path = folder / "side.db"
    con = sqlite3.connect(str(path))
    con.execute("CREATE TABLE t (x)")
    con.execute("INSERT INTO t VALUES (7)")
    con.commit()
    con.close()
    return path


@pytest.mark.parametrize("name", ["a#b", "c%41d", "why?", "50% off", "גניזה #2"])
def test_a_real_database_opens_read_only_under_the_folder(tmp_path, name):
    if "?" in name:
        try:
            (tmp_path / "probe?").mkdir()
        except OSError:
            pytest.skip("this file system does not allow '?' in a name")
    path = _make_db(tmp_path / name)
    before = sorted(p.name for p in tmp_path.iterdir())
    con = sqlite3.connect(sqlite_file_uri(str(path)), uri=True)
    try:
        assert con.execute("SELECT x FROM t").fetchall() == [(7,)]
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            con.execute("INSERT INTO t VALUES (8)")
    finally:
        con.close()
    pool = ThreadLocalConnection(sqlite_file_uri(path.resolve().as_posix()))
    try:
        assert pool.execute("SELECT x FROM t").fetchall() == [(7,)]
    finally:
        pool.close()
    # Nothing was created beside the folder at a cut path.
    assert sorted(p.name for p in tmp_path.iterdir()) == before


# --- the lint -------------------------------------------------------------------------------

#: The one file allowed to spell a ``file:`` URI out, and this test (it names what it forbids).
_DEFINING_FILES = {"shared/thread_local_db.py", "tests/test_sqlite_file_uri.py"}

#: A string literal that begins with ``file:`` -- ``f"file:{p}?mode=ro"``, ``'file:' + p``.
_HAND_BUILT = re.compile(r"""(?<![\w])[rRbBfFuU]{0,2}(['"])file:""")

#: Opt-out marker, on the line or within the 3 lines above, WITH a reason.
_EXEMPT = "sqlite-uri-exempt"


def _linted_files():
    out = subprocess.run(
        ["git", "ls-files", "*.py"], cwd=REPO_ROOT,
        capture_output=True, text=True, check=True).stdout
    return [p for p in out.splitlines()
            if p == "genizah_app.py" or p.split("/", 1)[0] in ("shared", "web", "desktop")]


def hand_built_uris(rel: str, text: str) -> list[str]:
    lines = text.splitlines()
    found = []
    for i, line in enumerate(lines):
        if line.lstrip().startswith("#") or not _HAND_BUILT.search(line):
            continue
        if any(_EXEMPT in w for w in lines[max(0, i - 3): i + 1]):
            continue
        found.append(f"{rel}:{i + 1}: {line.strip()}")
    return found


class TestNoHandBuiltUri:
    def test_the_lint_sees_each_way_one_was_built(self):
        sample = "\n".join([
            'uri = f"file:{db_path}?mode=ro"',
            "c = sqlite3.connect(f'file:{path}?mode=ro', uri=True)",
            "uri = 'file:' + os.path.abspath(p) + '?mode=ro'",
            "# a comment about f\"file:{x}\" is fine",
            'log.error("Failed to load history file: %s", e)',
        ])
        assert len(hand_built_uris("x.py", sample)) == 3

    def test_no_site_builds_a_file_uri_by_hand(self):
        offenders = []
        for rel in _linted_files():
            if rel in _DEFINING_FILES:
                continue
            try:
                text = io.open(REPO_ROOT / rel, encoding="utf-8").read()
            except (OSError, UnicodeDecodeError):
                continue
            offenders += hand_built_uris(rel, text)
        assert not offenders, (
            "A SQLite file: URI is built by hand. A path holding '#', '%' or '?' then opens the "
            "wrong file or none. Use shared.thread_local_db.sqlite_file_uri(path, query); if a "
            "site truly needs its own, add a 'sqlite-uri-exempt: <reason>' comment.\n  "
            + "\n  ".join(offenders))
