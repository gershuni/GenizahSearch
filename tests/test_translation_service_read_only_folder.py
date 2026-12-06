# -*- coding: utf-8 -*-
"""TranslationService opens its three databases in a folder it cannot write to.

The installed desktop app keeps ``libraries_translations.db``, ``pgp.db`` and
``fjms_enrichment.db`` under Program Files, where the user cannot create files.
``libraries_translations.db`` ships in WAL mode, and SQLite opens a WAL database read-only only
where it can create the ``-shm`` file beside it, or when the file is opened immutable. Opened
with ``mode=ro`` alone it failed there ("unable to open database file"), so the installed app
showed every title as catalogued, never translated. The service now opens all three with
``mode=ro&immutable=1``; a data update closes the service before it replaces them
(``desktop/data_update.py``).

The folder here is made read-only for the test: ``icacls /deny`` on Windows (create files and
folders), ``chmod 0o555`` elsewhere. The first test proves the folder reproduces the failure.
"""
from __future__ import annotations

import getpass
import os
import sqlite3
import subprocess
from contextlib import contextmanager
from pathlib import Path

import pytest

from shared.thread_local_db import sqlite_file_uri
from shared.translation_service import TranslationService

PGPID = 1001
ALMA_ID = "990000000000205171"
SYS_ID = "990001966920205171"


def _make_wal_db(path: Path, script: str) -> None:
    con = sqlite3.connect(path)
    try:
        assert con.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        con.executescript(script)
        con.commit()
    finally:
        con.close()
    # Closing the last connection folds the WAL in and removes -wal and -shm: only the
    # database is left, with WAL mode recorded in its header (bytes 18-19 = 2).
    assert path.read_bytes()[18:20] == b"\x02\x02"


@pytest.fixture
def folder(tmp_path: Path) -> Path:
    d = tmp_path / "Genizah Search Pro" / "_internal"
    d.mkdir(parents=True)
    _make_wal_db(d / "pgp.db",
                 "CREATE TABLE pgp_translations (pgpid INTEGER PRIMARY KEY, description_he TEXT);"
                 f"INSERT INTO pgp_translations VALUES ({PGPID}, 'pgp description he');")
    _make_wal_db(d / "fjms_enrichment.db",
                 "CREATE TABLE fjms_translations (alma_id TEXT, field_name TEXT, "
                 "signature_id TEXT, direction TEXT, translated_text TEXT);"
                 f"INSERT INTO fjms_translations VALUES ('{ALMA_ID}', 'Title', '', 'he2en', "
                 "'fjms title en');")
    _make_wal_db(d / "libraries_translations.db",
                 "CREATE TABLE title_translations (system_number TEXT PRIMARY KEY, "
                 "original_title TEXT, english_title TEXT, hebrew_title TEXT, source TEXT, "
                 "english_title_he TEXT);"
                 f"INSERT INTO title_translations VALUES ('{SYS_ID}', 'Torah.', 'Torah', "
                 "'title he', 'dicta', 'english title he');")
    return d


@contextmanager
def _read_only(d: Path):
    if os.name == "nt":
        user = os.environ.get("USERNAME") or getpass.getuser()
        # WD = create files, AD = create folders, on this folder only (not inherited).
        denied = subprocess.run(["icacls", str(d), "/deny", f"{user}:(WD,AD)"],
                                capture_output=True, text=True, timeout=60)
        if denied.returncode != 0:
            pytest.skip("icacls could not deny writing here: " + denied.stdout + denied.stderr)

        def restore() -> None:
            assert subprocess.run(["icacls", str(d), "/remove:d", user],
                                  capture_output=True, timeout=60).returncode == 0
    else:
        if hasattr(os, "geteuid") and os.geteuid() == 0:
            pytest.skip("root can write to any folder")
        d.chmod(0o555)

        def restore() -> None:
            d.chmod(0o755)
    try:
        try:
            (d / "probe").write_bytes(b"")
        except OSError:
            pass
        else:
            pytest.skip("the folder could not be made read-only here")
        yield
    finally:
        restore()


@pytest.fixture
def titles_db(folder: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    path = folder / "libraries_translations.db"
    monkeypatch.setattr(TranslationService, "_find_titles_db", staticmethod(lambda: str(path)))
    return path


def test_the_folder_refuses_a_plain_read_only_open(folder: Path) -> None:
    """The failure this guards against: ``mode=ro`` alone cannot open a WAL database here."""
    with _read_only(folder):
        con = None
        with pytest.raises(sqlite3.OperationalError):
            con = sqlite3.connect(sqlite_file_uri(folder / "libraries_translations.db"), uri=True)
            con.execute("SELECT count(*) FROM title_translations").fetchone()
        if con is not None:
            con.close()


@pytest.mark.parametrize("thread_safe", [False, True], ids=["desktop", "per-thread"])
def test_all_three_databases_open_in_a_read_only_folder(folder: Path, titles_db: Path,
                                                        thread_safe: bool) -> None:
    with _read_only(folder):
        svc = TranslationService(pgp_db_path=str(folder / "pgp.db"),
                                 fjms_db_path=str(folder / "fjms_enrichment.db"),
                                 thread_safe=thread_safe)
        try:
            assert svc.titles_available()
            assert svc.get_title_translation(SYS_ID)["hebrew_title"] == "title he"
            assert svc.get_title_translations_batch([SYS_ID])[SYS_ID]["english_title_he"] == \
                "english title he"
            assert svc.pgp_available()
            assert svc.get_pgp_description_he(PGPID) == "pgp description he"
            assert svc.fjms_available()
            assert svc.get_fjms_translation(ALMA_ID, "Title") == "fjms title en"
        finally:
            svc.close()


def test_opening_leaves_nothing_beside_the_databases(folder: Path, titles_db: Path) -> None:
    """Immutable: in a writable folder too, no -shm or -wal file is made beside them."""
    before = sorted(p.name for p in folder.iterdir())
    svc = TranslationService(pgp_db_path=str(folder / "pgp.db"),
                             fjms_db_path=str(folder / "fjms_enrichment.db"))
    try:
        assert svc.titles_available() and svc.pgp_available() and svc.fjms_available()
        assert svc.get_title_translation(SYS_ID) is not None
        assert sorted(p.name for p in folder.iterdir()) == before
    finally:
        svc.close()
