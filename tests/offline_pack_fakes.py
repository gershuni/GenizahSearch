# -*- coding: utf-8 -*-
"""Test helpers for offline data packs: small real databases, their list entries cut into parts,
a signed list, and pack files written by the builder's own writer.

Not a test module (no ``test_`` prefix). Keys are generated per run, in memory only.
"""
from __future__ import annotations

import os
import sqlite3
import tempfile

from shared import data_signing
from shared import offline_pack as op
from tests.data_release_fakes import DOWNLOAD, manifest_bytes, new_key, sha

KEY_ID, KEY, KEYS = new_key('gs-pack-1')
INDEX_DOWNLOAD = "https://github.com/gershuni/GenizahSearch/releases/download/index-1.0/"


def db_bytes(version: str, rows: int = 40, tag: str = '', reader: str = '') -> bytes:
    """A small SQLite database whose ``meta`` table says ``version`` (and, with ``reader``, the
    tables that artifact's reader asks for)."""
    fd, path = tempfile.mkstemp(suffix='.db')
    os.close(fd)
    os.remove(path)
    try:
        conn = sqlite3.connect(path)
        conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)")
        conn.execute("INSERT INTO meta VALUES ('version', ?)", (version,))
        conn.execute("CREATE TABLE rows (body TEXT)")
        conn.executemany("INSERT INTO rows VALUES (?)", [(f"{tag}{version} row {i}",) for i in range(rows)])
        _readable(reader, conn)
        conn.commit()
        conn.close()
        with open(path, 'rb') as f:
            return f.read()
    finally:
        os.remove(path)


def _readable(name: str, conn) -> None:
    """The tables and keys this build's reader asks of ``name`` (catalogue text, shelf tree, the
    new transcriptions, word places)."""
    if name == 'catalog_text.db':
        from shared.catalog_text_normalize import NORMALIZER_VERSION
        from shared.catalog_text_service import SCHEMA_VERSION
        conn.execute("DELETE FROM meta")
        conn.executemany("INSERT INTO meta VALUES (?, ?)", [('version', SCHEMA_VERSION), ('rows_total', '2'),
                                                            ('normalizer_version', str(NORMALIZER_VERSION))])
        conn.execute("CREATE TABLE records (id INTEGER PRIMARY KEY)")
        conn.executemany("INSERT INTO records VALUES (?)", [(1,), (2,)])
        conn.execute("CREATE TABLE catalog_fts (x)")
    elif name == 'shelfmark_tree.db':
        from shared.shelfmark_tree_service import SCHEMA_VERSION
        conn.execute("DELETE FROM meta")
        conn.executemany("INSERT INTO meta VALUES (?, ?)", [('version', SCHEMA_VERSION), ('leaves_total', '2')])
        for table in ('node', 'library_code', 'node_alias', 'shortcut'):
            conn.execute(f"CREATE TABLE {table} (id INTEGER)")
        conn.execute("CREATE TABLE leaf (id INTEGER)")
        conn.executemany("INSERT INTO leaf VALUES (?)", [(1,), (2,)])
    elif name == 'readings.db':
        from shared.readings_data import SCHEMA_VERSION
        conn.executemany("INSERT INTO meta VALUES (?, ?)", [('schema_version', SCHEMA_VERSION), ('build_id', 'b1')])
        conn.execute("CREATE TABLE batches (id TEXT, added TEXT)")
        conn.execute("INSERT INTO batches VALUES ('1', '2026-12')")
        conn.execute("CREATE TABLE readings (uid TEXT, header TEXT, batch TEXT, text TEXT, search_text TEXT)")
        conn.execute("INSERT INTO readings VALUES ('u1', 'h1', '1', 'text', 'text')")
    elif name == 'word_positions.db':
        from shared.word_positions_service import _TABLES, SCHEMA_VERSION
        conn.execute("INSERT INTO meta VALUES ('schema_version', ?)", (SCHEMA_VERSION,))
        for table, columns in _TABLES.items():
            conn.execute(f"CREATE TABLE {table} ({', '.join(sorted(columns))})")
            conn.execute(f"INSERT INTO {table} VALUES ({', '.join('1' for _ in columns)})")


def artifact_bytes(name: str, version: str, tag: str = '') -> bytes:
    """A database for the artifact ``name`` that this build's reader accepts."""
    return db_bytes(version, tag=tag or name, reader=name)


def split(data: bytes, parts: int):
    size = -(-len(data) // parts)
    return [data[i:i + size] for i in range(0, len(data), size)]


def db_entry(name: str, data: bytes, version: str, parts: int = 1, subdir: str = ''):
    """``(list entry, {part name: bytes})`` for a database served uncompressed in ``parts``."""
    chunks = split(data, parts)
    names = [f"{name}-{version}.part{n:03d}" if parts > 1 else f"{name}-{version}" for n in range(1, len(chunks) + 1)]
    entry = {'kind': 'sqlite', 'version': version, 'compression': 'none', 'bytes': len(data), 'sha256': sha(data),
             'app': '', 'dir': subdir,
             'parts': [{'url': DOWNLOAD + n, 'bytes': len(c), 'sha256': sha(c)} for n, c in zip(names, chunks)]}
    return entry, dict(zip(names, chunks))


def envelope(sequence: int, artifacts: dict, key=(KEY_ID, KEY)):
    """``(envelope name, envelope bytes)`` of a list signed by ``key``."""
    return (data_signing.envelope_name(sequence),
            data_signing.make_envelope(manifest_bytes(sequence, artifacts), [key]))


def write_pack(path, env, members: dict, readme: str = None) -> str:
    """A pack file at ``path`` with the envelope ``(name, bytes)``, ``members`` and a README."""
    items = [(env[0], env[1])] + list(members.items())
    if readme is not None:
        items.append((op.README_NAME, readme.encode('utf-8')))
    op.write_zip(str(path), items)
    return str(path)


def write_folder(folder, env, members: dict) -> str:
    """An IT department's copy of the release: the envelope and the assets in one folder."""
    os.makedirs(folder, exist_ok=True)
    for name, data in [(env[0], env[1])] + list(members.items()):
        with open(os.path.join(folder, name), 'wb') as f:
            f.write(data)
    return os.path.join(str(folder), env[0])
