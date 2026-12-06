# -*- coding: utf-8 -*-
"""The publisher's data scripts run as documented: ``python scripts/<name>.py`` from the
repository root (and from any other folder), with no PYTHONPATH set; and the list's build runs the
gates a database passes before it is published, and gives each entry its app range."""
import json
import os
import sqlite3
import subprocess
import sys

import pytest

from scripts import build_data_manifest as bdm

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPTS = ('data_signing_keygen', 'sign_data_manifest', 'build_data_manifest', 'build_index_package',
           'publish_data_release', 'verify_data_release', 'check_thin_bundle', 'build_offline_pack')


def run(script, cwd):
    env = {k: v for k, v in os.environ.items() if k != 'PYTHONPATH'}
    return subprocess.run([sys.executable, os.path.join(REPO, 'scripts', f'{script}.py'), '--help'],
                          cwd=cwd, env=env, capture_output=True, text=True, timeout=120)


@pytest.mark.parametrize('script', SCRIPTS)
def test_the_script_runs_from_the_repository_root(script):
    out = run(script, REPO)
    assert out.returncode == 0, out.stderr[-2000:]
    assert 'usage' in out.stdout.lower()


@pytest.mark.parametrize('script', SCRIPTS)
def test_the_script_runs_from_another_folder(script, tmp_path):
    out = run(script, str(tmp_path))
    assert out.returncode == 0, out.stderr[-2000:]


# ── The gates build_data_manifest runs before it compresses a file ──
#
# The installer no longer carries the databases (decision 0013): they reach users only through the
# data list, so the gates the installer build ran (the WAL checkpoint, the pgp shipping check, the
# catalogue and shelf tree verifiers, the FGP check) run where the list is built.


def _build(src, out, **kw):
    kw.setdefault('app', '')
    return bdm.build(str(src), str(out), level=3, log=lambda *a: None, **kw)


def _pgp(path, *, translations=False, view=False, doc_relation=True):
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)")
    conn.execute("INSERT INTO meta VALUES ('version', '1.0.0')")
    conn.execute("CREATE TABLE documents (pgpid INTEGER PRIMARY KEY%s)" % (", doc_relation TEXT" if doc_relation else ""))
    for table in ("document_sources", "document_footnotes", "document_fragments"):
        conn.execute(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY)")
    if translations:
        conn.execute("CREATE TABLE pgp_translations (pgpid INTEGER PRIMARY KEY, description_he TEXT)")
    if view:
        conn.execute("CREATE VIEW pgp_translations AS SELECT 1 AS pgpid, 'x' AS description_he")
    conn.commit()
    conn.close()
    return path


def _assets(out):
    return sorted(p.name for p in out.glob('*')) if out.exists() else []


@pytest.mark.parametrize('kw, reason', [
    ({'translations': True}, 'pgp_translations'),
    ({'view': True}, 'pgp_translations'),
    ({'doc_relation': False}, 'doc_relation'),
], ids=['withheld-table', 'withheld-view', 'no-doc_relation'])
def test_publishing_refuses_a_pgp_db_the_shipping_check_refuses(tmp_path, kw, reason):
    _pgp(tmp_path / 'src' / 'pgp_data' / 'pgp.db', **kw)
    with pytest.raises(ValueError, match=reason):
        _build(tmp_path / 'src', tmp_path / 'out')
    assert _assets(tmp_path / 'out') == [], "refused before anything was compressed"


def _catalogue_the_reader_opens(path):
    from shared.catalog_text_normalize import NORMALIZER_VERSION
    from shared.catalog_text_service import SCHEMA_VERSION
    conn = sqlite3.connect(str(path))
    conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)")
    conn.executemany("INSERT INTO meta VALUES (?, ?)", [('version', SCHEMA_VERSION), ('rows_total', '2'),
                                                        ('normalizer_version', str(NORMALIZER_VERSION))])
    conn.execute("CREATE TABLE records (id INTEGER PRIMARY KEY)")
    conn.executemany("INSERT INTO records VALUES (?)", [(1,), (2,)])
    conn.execute("CREATE TABLE catalog_fts (x)")
    conn.commit()
    conn.close()


def _shelf_tree_the_reader_opens(path):
    from shared.shelfmark_tree_service import SCHEMA_VERSION
    conn = sqlite3.connect(str(path))
    conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)")
    conn.executemany("INSERT INTO meta VALUES (?, ?)", [('version', SCHEMA_VERSION), ('leaves_total', '2')])
    for table in ('node', 'library_code', 'node_alias', 'shortcut'):
        conn.execute(f"CREATE TABLE {table} (id INTEGER)")
    conn.execute("CREATE TABLE leaf (id INTEGER)")
    conn.executemany("INSERT INTO leaf VALUES (?)", [(1,), (2,)])
    conn.commit()
    conn.close()


@pytest.mark.parametrize('name, subdir, make, gate', [
    ('catalog_text.db', 'catalog_data', _catalogue_the_reader_opens, 'verify_catalog_text_sidecar.py --rows-from-meta'),
    ('shelfmark_tree.db', 'shelfmark_tree_data', _shelf_tree_the_reader_opens,
     'verify_shelfmark_tree_sidecar.py --leaves-from-meta'),
], ids=['catalogue', 'shelf-tree'])
def test_publishing_refuses_a_file_its_verifier_refuses(tmp_path, name, subdir, make, gate):
    from shared import data_catalog as dc
    folder = tmp_path / 'src' / subdir
    folder.mkdir(parents=True)
    make(folder / name)
    # The app's reader opens it, so only the verifier stands between it and every user.
    assert dc.check_sqlite_file(str(folder / name), dc.spec(name))[0] == dc.INSTALLED
    with pytest.raises(ValueError, match=gate):
        _build(tmp_path / 'src', tmp_path / 'out', versions={name: '1.0.0'})
    assert _assets(tmp_path / 'out') == []


def _fgp(path, version='2.0.0', rows=3, recorded=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    conn.execute("CREATE TABLE fgp_meta (key TEXT PRIMARY KEY, value TEXT)")
    conn.executemany("INSERT INTO fgp_meta VALUES (?, ?)",
                     [('version', version), ('rows', str(rows if recorded is None else recorded))])
    conn.execute("CREATE TABLE fgp_transcriptions (sys_id TEXT, content TEXT)")
    conn.executemany("INSERT INTO fgp_transcriptions VALUES (?, ?)",
                     [(f"99{i:016d}", f"text {i}") for i in range(rows)])
    conn.commit()
    conn.close()


def test_publishing_runs_the_fgp_check_at_the_version_published(tmp_path):
    db = tmp_path / 'src' / 'fgp_data' / 'fgp_transcriptions.db'
    _fgp(db)
    with pytest.raises(ValueError, match='check_fgp_sidecar.py --version 2.0.1 --rows-from-meta'):
        _build(tmp_path / 'src', tmp_path / 'out', versions={'fgp_transcriptions.db': '2.0.1'})
    db.unlink()
    _fgp(db, recorded=4)                                   # fgp_meta says 4 rows, the file holds 3
    with pytest.raises(ValueError, match='check_fgp_sidecar'):
        _build(tmp_path / 'src', tmp_path / 'out')
    db.unlink()
    _fgp(db)
    path = _build(tmp_path / 'src', tmp_path / 'out')
    assert json.load(open(path))['artifacts']['fgp_transcriptions.db']['version'] == '2.0.0'


def _wal_writer(path):
    """A connection that has written into the WAL and is kept open (closing it would checkpoint)."""
    writer = sqlite3.connect(str(path), isolation_level=None)
    writer.execute('PRAGMA journal_mode=WAL')
    writer.execute("INSERT INTO documents VALUES (7, 'transcription')")
    return writer


def test_publishing_refuses_a_non_empty_wal(tmp_path):
    db = _pgp(tmp_path / 'src' / 'pgp_data' / 'pgp.db')
    writer = _wal_writer(db)
    reader = sqlite3.connect(str(db), isolation_level=None)
    reader.execute('BEGIN')
    reader.execute('SELECT * FROM documents').fetchall()     # an open snapshot: the WAL cannot drain
    writer.execute("INSERT INTO documents VALUES (8, 'transcription')")
    try:
        with pytest.raises(ValueError, match='WAL journal is not empty'):
            _build(tmp_path / 'src', tmp_path / 'out')
    finally:
        reader.close()
        writer.close()
    assert _assets(tmp_path / 'out') == []


def test_publishing_folds_the_wal_into_the_file_before_it_is_hashed(tmp_path):
    db = _pgp(tmp_path / 'src' / 'pgp_data' / 'pgp.db')
    writer = _wal_writer(db)
    try:
        assert os.path.getsize(str(db) + '-wal') > 0
        path = _build(tmp_path / 'src', tmp_path / 'out')
        assert os.path.getsize(str(db) + '-wal') == 0
        entry = json.load(open(path))['artifacts']['pgp.db']
        assert entry['sha256'] == bdm.sha256_file(str(db))
        conn = sqlite3.connect(f"file:{db}?mode=ro&immutable=1", uri=True)      # the file alone
        assert conn.execute("SELECT pgpid FROM documents").fetchall() == [(7,)]
        conn.close()
    finally:
        writer.close()


def test_an_entry_keeps_the_previous_lists_app_range_and_a_new_one_needs_app(tmp_path, capsys):
    _pgp(tmp_path / 'src' / 'pgp_data' / 'pgp.db')
    first = _build(tmp_path / 'src', tmp_path / 'out1', app='>=11.7.0')
    assert json.load(open(first))['artifacts']['pgp.db']['app'] == '>=11.7.0'
    # Not this checkout's version: the range the previous list gave the artifact.
    second = _build(tmp_path / 'src', tmp_path / 'out2', previous=first, app=None)
    assert json.load(open(second))['artifacts']['pgp.db']['app'] == '>=11.7.0'
    # --app given: every entry built now takes it.
    third = _build(tmp_path / 'src', tmp_path / 'out3', previous=second, app='>=11.8')
    assert json.load(open(third))['artifacts']['pgp.db']['app'] == '>=11.8'
    # A new artifact has no previous range: --app is required, and nothing is written.
    _fgp(tmp_path / 'src' / 'fgp_data' / 'fgp_transcriptions.db')
    with pytest.raises(ValueError, match='fgp_transcriptions.db.*--app'):
        _build(tmp_path / 'src', tmp_path / 'out4', previous=third, app=None)
    assert not (tmp_path / 'out4').exists()
    code = bdm.main(['--sidecars', str(tmp_path / 'src'), '--out', str(tmp_path / 'out5'), '--level', '3',
                     '--previous', third])
    assert code == 2 and '--app' in capsys.readouterr().out
    assert bdm.main(['--sidecars', str(tmp_path / 'src'), '--out', str(tmp_path / 'out6'), '--level', '3',
                     '--previous', third, '--app=']) == 0
