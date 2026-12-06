# -*- coding: utf-8 -*-
"""desktop/data_update.py: a database offered in parts, compressed, by the signed list.

Parts streamed in order, each checked for its size and SHA-256; zstd decompressed on the way;
the result checked for the installed size and SHA-256 and by this build's reader; a run that
installs records the version as the next floor. No network: a fake source serves the parts.
"""
import json
import os
import sqlite3
import sys

import pytest
import requests
import zstandard

pytestmark = pytest.mark.gui  # imports PyQt6: gui bucket only

from PyQt6.QtWidgets import QApplication  # noqa: E402

APP = QApplication.instance() or QApplication(sys.argv)

import genizah_core  # noqa: E402
from desktop import data_update as du  # noqa: E402
from tests.data_release_fakes import DOWNLOAD, sha  # noqa: E402


@pytest.fixture(autouse=True)
def _english(monkeypatch):
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'en')


def make_db(path, version='2.0.0'):
    conn = sqlite3.connect(str(path))
    conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)")
    conn.execute("INSERT INTO meta VALUES ('version', ?)", (version,))
    conn.execute("CREATE TABLE rows (id INTEGER PRIMARY KEY, body TEXT)")
    conn.executemany("INSERT INTO rows (body) VALUES (?)", [(f"row {i} " * 30,) for i in range(400)])
    conn.commit()
    conn.close()
    return path.read_bytes()


class Resp:
    def __init__(self, data, fail=None, status=200):
        self.data, self.fail, self.status_code = data, fail, status
        self.headers = {'content-length': str(len(data))}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"{self.status_code}")

    def iter_content(self, chunk_size=None):
        if self.fail:
            raise self.fail
        for i in range(0, len(self.data), 4096):
            yield self.data[i:i + 4096]

    def close(self):
        pass


def split(blob, n):
    size = -(-len(blob) // n)
    return [blob[i:i + size] for i in range(0, len(blob), size)]


def offer(name, installed, chunks, compression='zstd', sequence=3, **kw):
    parts = [{'url': DOWNLOAD + f"{name}.part{i:03d}", 'bytes': len(c), 'sha256': sha(c)} for i, c in enumerate(chunks)]
    d = {'name': name, 'subdir': 'pgp_data', 'url': parts[0]['url'], 'current': '1.0.0', 'available': '2.0.0',
         'size_mb': 1, 'sha256': sha(installed), 'bytes': len(installed), 'compression': compression,
         'parts': parts, 'sequence': sequence}
    d.update(kw)
    return du.UpdateItem.from_dict(d), {p['url']: Resp(c) for p, c in zip(parts, chunks)}


def fetch(it, responses, tmp):
    du.fetch_verified(it, tmp, get=lambda url, **k: responses[url])


def test_compressed_parts_are_joined_decompressed_and_verified(tmp_path):
    data = make_db(tmp_path / 'src.db')
    it, responses = offer('pgp.db', data, split(zstandard.ZstdCompressor(level=3).compress(data), 3))
    tmp = str(tmp_path / 'pgp.db.tmp')
    fetch(it, responses, tmp)
    assert open(tmp, 'rb').read() == data and it.file_version == '2.0.0'


def test_uncompressed_parts_are_joined(tmp_path):
    data = make_db(tmp_path / 'src.db')
    it, responses = offer('pgp.db', data, split(data, 4), compression='none')
    tmp = str(tmp_path / 'pgp.db.tmp')
    fetch(it, responses, tmp)
    assert open(tmp, 'rb').read() == data


def _bad(tmp_path, case):
    data = make_db(tmp_path / 'src.db')
    comp = zstandard.ZstdCompressor(level=3).compress(data)
    if case == 'part_hash':
        it, responses = offer('pgp.db', data, split(comp, 2))
        it.parts[1]['sha256'] = '0' * 64
    elif case == 'damaged_stream':
        bad = bytearray(comp)
        bad[len(bad) // 2:len(bad) // 2 + 64] = os.urandom(64)
        it, responses = offer('pgp.db', data, split(bytes(bad), 2))
    elif case == 'stream_ends_early':
        it, responses = offer('pgp.db', data, split(comp[:-40], 2))
    elif case == 'larger':
        it, responses = offer('pgp.db', data, split(comp, 2), bytes=len(data) // 2)
    elif case == 'final_hash':
        it, responses = offer('pgp.db', data, split(comp, 2), sha256='1' * 64)
    return it, responses


@pytest.mark.parametrize('case, words', [
    ('part_hash', 'checksum'),
    ('damaged_stream', 'decompress'),
    ('stream_ends_early', 'ends early'),
    ('larger', 'larger than the update list'),
    ('final_hash', 'checksum'),
])
def test_a_bad_part_or_stream_fails_with_its_reason_and_leaves_nothing(tmp_path, case, words):
    it, responses = _bad(tmp_path, case)
    tmp = str(tmp_path / 'pgp.db.tmp')
    with pytest.raises(du.UpdateError) as exc:
        fetch(it, responses, tmp)
    assert words in str(exc.value) and not exc.value.retryable
    assert not os.path.exists(tmp)


def test_network_and_disk_failures_are_retryable(tmp_path, monkeypatch):
    data = make_db(tmp_path / 'src.db')
    it, responses = offer('pgp.db', data, [data], compression='none')
    responses[it.parts[0]['url']] = Resp(data, fail=requests.ConnectionError("reset"))
    with pytest.raises(du.UpdateError) as exc:
        fetch(it, responses, str(tmp_path / 'a.tmp'))
    assert exc.value.retryable
    it, responses = offer('pgp.db', data, [data], compression='none')
    monkeypatch.setattr(du.shutil, 'disk_usage', lambda p: type('U', (), {'free': 10})())
    with pytest.raises(du.UpdateError) as exc:
        fetch(it, responses, str(tmp_path / 'b.tmp'))
    assert exc.value.retryable and 'disk space' in str(exc.value)


def test_a_file_this_builds_reader_refuses_is_not_installed(tmp_path):
    conn = sqlite3.connect(str(tmp_path / 'tree.db'))
    conn.execute("CREATE TABLE meta (key TEXT, value TEXT)")
    conn.commit()
    conn.close()
    data = (tmp_path / 'tree.db').read_bytes()
    it, responses = offer('shelfmark_tree.db', data, [data], compression='none', subdir='shelfmark_tree_data')
    with pytest.raises(du.UpdateError) as exc:
        fetch(it, responses, str(tmp_path / 'shelf.tmp'))
    assert 'cannot read the downloaded file' in str(exc.value)


class SyncDownload(du.SidecarDownloadThread):
    responses = {}

    def __init__(self, it, tmp):
        super().__init__(it, tmp, get=lambda url, **k: SyncDownload.responses[url])

    def start(self):
        self.run()


def test_a_run_records_the_installed_version_as_the_next_floor_and_a_failure_records_nothing(tmp_path):
    data = make_db(tmp_path / 'src.db')
    good, r1 = offer('pgp.db', data, [data], compression='none')
    bad, r2 = offer('nli_crossref.db', data, [data], compression='none', subdir='nli_data', sha256='2' * 64)
    SyncDownload.responses = {**r1, **r2}
    updates = []
    for it in (good, bad):
        d = {k: getattr(it, k) for k in ('name', 'subdir', 'url', 'current', 'available', 'size_mb', 'sha256',
                                          'bytes', 'parts', 'compression', 'sequence')}
        updates.append(d)
    state = tmp_path / 'data' / 'state.json'
    run = du.DataUpdateRun(None, updates, str(tmp_path / 'data'), thread_factory=SyncDownload,
                           release=lambda on_reset=None: None, inspect=lambda n, d: du.InstalledFile(),
                           dialog=False, state_file=str(state))
    changed = []
    run.item_changed.connect(lambda item: changed.append((item.name, item.state)))
    run.start()
    assert [i.state for i in run.items] == [du.REPLACED, du.FAILED]
    saved = json.loads(state.read_text())
    assert saved['installed'] == {'pgp.db': {'version': '2.0.0', 'sha256': sha(data), 'sequence': 3}}
    assert ('pgp.db', du.DOWNLOADING) in changed and ('pgp.db', du.REPLACED) in changed


def test_the_corpus_is_a_plain_file_checked_by_its_size_and_checksum(tmp_path):
    text = ("==> 990000000110205171_IE1_P000001_FL11 <==\nשלום\n" * 200).encode('utf-8')
    it, responses = offer('Transcriptions.txt', text, split(zstandard.ZstdCompressor().compress(text), 2),
                          subdir='corpus', kind='file')
    tmp = str(tmp_path / 'Transcriptions.txt.tmp')
    fetch(it, responses, tmp)
    assert open(tmp, 'rb').read() == text and it.kind == 'file'


def test_the_startup_check_offers_the_corpus_only_once_it_is_installed(tmp_path):
    from tests.data_release_fakes import FakeRelease, manifest_bytes, new_key
    from shared import data_signing
    key_id, key, keys = new_key()
    text = b'corpus' * 100
    entry = {'kind': 'file', 'version': '2.0', 'compression': 'none', 'bytes': len(text), 'sha256': sha(text),
             'parts': [{'url': DOWNLOAD + 'Transcriptions-2.0.txt', 'bytes': len(text), 'sha256': sha(text)}]}
    rel = FakeRelease()
    rel.put(data_signing.envelope_name(1),
            data_signing.make_envelope(manifest_bytes(1, {'Transcriptions.txt': entry}), [(key_id, key)]))
    absent = du.check_manifest(get=rel.get, versions=lambda n: None, state_file=str(tmp_path / 'a.json'),
                               keys=keys, revoked=(), shipped_floor=0)
    assert absent.status == 'none'
    installed = du.check_manifest(get=rel.get, versions=lambda n: '1.0', state_file=str(tmp_path / 'b.json'),
                                  keys=keys, revoked=(), shipped_floor=0)
    assert [u['name'] for u in installed.updates] == ['Transcriptions.txt'] and installed.updates[0]['kind'] == 'file'
