# -*- coding: utf-8 -*-
"""Publishing a signed generation of the research data, and reading it as the app does.

A fake GitHub (several releases, asset states, digests, delete-then-upload) stands in for the
real one. The client picks the highest fully uploaded list and re-reads the asset list once on a
404. The publish procedure is interrupted after every operation and in the middle of uploads:
at every point the app reads the old generation, the new one, or "unavailable", never a list
that fails verification. A re-run finishes the publication without uploading anything twice; a
published name with other content (another size, or the same size and another hash) stops it;
pruning keeps everything the newest two lists and the legacy file name.
"""
import copy
import datetime
import hashlib
import json
import os
import sqlite3
from pathlib import Path

import pytest

from scripts import (
    build_data_manifest,
    export_pgp_sidecar,
    publish_data_release,
    sign_data_manifest,
    verify_data_release,
)
from scripts.data_release_client import asset_url
from shared import data_catalog, data_manifest, data_signing
from tests.data_release_fakes import manifest_bytes, new_key

KEY_ID, KEY, KEYS = new_key('gs-test-1')
API = data_manifest.RELEASE_API


class Interrupted(Exception):
    pass


class FakeGitHub:
    """Releases by tag; an asset is {state, content, digest}. ``budget``: how many write
    operations may run before the next one raises Interrupted (None: no limit). A write that is
    an upload is cut after it lists the asset as 'open' when the budget runs out mid-upload."""

    def __init__(self, digests=True):
        self.releases = {}
        self.notes = {}
        self.digests = digests
        self.budget = None
        self.uploads = []

    def _spend(self):
        if self.budget is not None:
            if self.budget <= 0:
                raise Interrupted()
            self.budget -= 1

    # the publishing client's interface
    def release_exists(self, tag):
        return tag in self.releases

    def ensure_release(self, tag, title='', notes=None):
        if tag not in self.releases:
            self._spend()
            self.releases[tag] = {}
        self.notes[tag] = notes

    def list_assets(self, tag):
        return [{'name': n, 'state': a['state'], 'size': len(a['content']),
                 'digest': ('sha256:' + hashlib.sha256(a['content']).hexdigest()) if self.digests else None,
                 'url': asset_url(tag, n)} for n, a in sorted(self.releases.get(tag, {}).items())]

    def list_tags(self):
        return list(self.releases)

    def upload(self, tag, path, name, clobber=False):
        with open(path, 'rb') as f:
            content = f.read()
        if self.budget is not None and self.budget <= 0:
            raise Interrupted()
        if self.budget == 1:              # cut in the middle: listed, never finished
            self.releases[tag][name] = {'state': 'open', 'content': content}
            self.budget = 0
            raise Interrupted()
        self._spend()
        self.releases[tag][name] = {'state': 'uploaded', 'content': content}
        self.uploads.append((tag, name))

    def delete(self, tag, name):
        self._spend()
        self.releases.get(tag, {}).pop(name, None)

    def delete_release(self, tag):
        self._spend()
        self.releases.pop(tag, None)

    def download(self, url):
        return self._content(url)

    def sha256_of(self, url):
        return hashlib.sha256(self._content(url)).hexdigest()

    def _content(self, url):
        tag, name = url.split('/releases/download/')[1].split('/')
        return self.releases[tag][name]['content']

    # what the app sees
    def get(self, url, **kw):
        if url == API:
            assets = [{'name': a['name'], 'state': a['state'], 'browser_download_url': a['url']}
                      for a in self.list_assets('data-latest')]
            return Resp(200, json_data={'assets': assets}) if 'data-latest' in self.releases else Resp(404)
        try:
            tag, name = url.split('/releases/download/')[1].split('/')
            a = self.releases[tag][name]
        except (IndexError, KeyError, ValueError):
            return Resp(404)
        return Resp(200, a['content']) if a['state'] == 'uploaded' else Resp(404)


class Resp:
    def __init__(self, status, content=b'', json_data=None):
        self.status_code, self.content, self._json, self.headers = status, content, json_data, {}

    def json(self):
        return self._json


def make_db(path, version):
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        path.unlink()
    conn = sqlite3.connect(str(path))
    conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)")
    conn.execute("INSERT INTO meta VALUES ('version', ?)", (version,))
    # The tables a published pgp.db must have (scripts/check_shipping_sidecar.py, run by the build).
    conn.execute("CREATE TABLE documents (pgpid INTEGER PRIMARY KEY, doc_relation TEXT)")
    for table in ("document_sources", "document_footnotes", "document_fragments"):
        conn.execute(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY)")
    conn.execute("CREATE TABLE rows (body TEXT)")
    conn.executemany("INSERT INTO rows VALUES (?)", [(f"{version} row {i}",) for i in range(50)])
    conn.commit()
    conn.close()


def generation(tmp_path, name, version, previous=None):
    """Build and sign one generation (a pgp.db of ``version``) into its own folder."""
    src = tmp_path / f"src-{name}"
    make_db(src / 'pgp_data' / 'pgp.db', version)
    out = tmp_path / f"out-{name}"
    path = build_data_manifest.build(str(src), str(out), previous=previous, level=3, app='', log=lambda *a: None)
    env = sign_data_manifest.sign(path, [KEY], keys=KEYS, revoked=())
    return str(out), env


def read(gh, tmp_path, label='reader'):
    return data_manifest.read_manifest(gh.get, state_file=str(tmp_path / f"{label}.json"), keys=KEYS,
                                       revoked=(), shipped_floor=0)


def publish(gh, folder):
    return publish_data_release.publish(gh, folder, keys=KEYS, revoked=(), log=lambda *a: None)


# ── Reading ─────────────────────────────────────────────────────────


def test_the_app_reads_the_highest_fully_uploaded_generation(tmp_path):
    gh = FakeGitHub()
    out1, _ = generation(tmp_path, 'g1', '1.0.0')
    publish(gh, out1)
    r = read(gh, tmp_path)
    assert r.status == data_manifest.VERIFIED and r.sequence == 1
    gh.releases['data-latest'][data_signing.envelope_name(2)] = {
        'state': 'open', 'content': data_signing.make_envelope(manifest_bytes(2), [(KEY_ID, KEY)])}
    assert read(gh, tmp_path, 'other').sequence == 1          # an upload still open is not read


def test_a_list_pruned_between_the_listing_and_the_download_is_unavailable_not_a_failure(tmp_path):
    gh = FakeGitHub()
    out1, _ = generation(tmp_path, 'g1', '1.0.0')
    publish(gh, out1)
    real_get = gh.get

    def vanishing(url, **kw):
        if url.endswith('.signed.json'):
            return Resp(404)
        return real_get(url, **kw)
    gh.get = vanishing
    r = read(gh, tmp_path)
    assert r.status == data_manifest.UNAVAILABLE


def test_a_list_whose_name_and_sequence_differ_is_refused(tmp_path):
    gh = FakeGitHub()
    gh.releases['data-latest'] = {data_signing.envelope_name(5): {
        'state': 'uploaded', 'content': data_signing.make_envelope(manifest_bytes(4), [(KEY_ID, KEY)])}}
    r = read(gh, tmp_path)
    assert r.status == data_manifest.UNVERIFIED and 'named 5' in r.detail


def test_a_tampered_newest_list_is_reported_with_no_fall_back_to_an_older_one(tmp_path):
    gh = FakeGitHub()
    out1, _ = generation(tmp_path, 'g1', '1.0.0')
    publish(gh, out1)
    env = json.loads(data_signing.make_envelope(manifest_bytes(2), [(KEY_ID, KEY)]))
    env['manifest_b64'] = data_signing.base64.b64encode(manifest_bytes(2, {'x': {}})).decode()
    gh.releases['data-latest'][data_signing.envelope_name(2)] = {'state': 'uploaded',
                                                                 'content': json.dumps(env).encode()}
    r = read(gh, tmp_path)
    assert r.status == data_manifest.UNVERIFIED and r.sequence == 2


# ── One read serves for ten minutes ─────────────────────────────────


@pytest.fixture
def network(monkeypatch):
    """The default reader (no ``get`` passed: the app's own) goes to a fake GitHub that counts the
    releases-API calls; the clock is in the test's hands; nothing is kept before or after."""
    import threading
    from shared import data_http
    gh = FakeGitHub()
    calls = []
    gate = {'open': threading.Event(), 'entered': threading.Event(), 'hold': False}
    gate['open'].set()

    def get(url, **kw):
        if url == API:
            calls.append(url)
            gate['entered'].set()
            assert gate['open'].wait(5)
        return gh.get(url, **kw)
    monkeypatch.setattr(data_http, 'get', get)
    now = [1000.0]
    monkeypatch.setattr(data_manifest, '_clock', lambda: now[0])
    data_manifest.forget_memo()
    yield gh, calls, now, gate
    data_manifest.forget_memo()


def read_app(tmp_path, label='reader', fresh=False):
    return data_manifest.read_manifest(state_file=str(tmp_path / f"{label}.json"), keys=KEYS, revoked=(),
                                       shipped_floor=0, fresh=fresh)


def test_two_reads_within_ten_minutes_make_one_releases_api_call(tmp_path, network):
    gh, calls, now, _ = network
    publish(gh, generation(tmp_path, 'g1', '1.0.0')[0])
    assert read_app(tmp_path).sequence == 1 and len(calls) == 1
    now[0] += data_manifest.MEMO_SECONDS - 1
    second = read_app(tmp_path, 'another')
    assert second.status == data_manifest.VERIFIED and second.sequence == 1 and len(calls) == 1
    now[0] += 2                                               # past ten minutes: asked again
    assert read_app(tmp_path).sequence == 1 and len(calls) == 2


def test_a_kept_read_is_still_verified_against_this_computer(tmp_path, network):
    """The memo keeps the bytes, not the verdict: the signature and the floor are checked again."""
    gh, calls, now, _ = network
    publish(gh, generation(tmp_path, 'g1', '1.0.0')[0])
    assert read_app(tmp_path).status == data_manifest.VERIFIED
    _, other, other_keys = new_key('someone-else')
    refused = data_manifest.read_manifest(state_file=str(tmp_path / 'x.json'), keys=other_keys, revoked=(),
                                          shipped_floor=0)
    assert refused.status == data_manifest.UNVERIFIED and len(calls) == 1
    above = data_manifest.read_manifest(state_file=str(tmp_path / 'y.json'), keys=KEYS, revoked=(),
                                        shipped_floor=5)
    assert above.status == data_manifest.UNVERIFIED and 'older' in above.detail and len(calls) == 1


def test_check_for_updates_reads_anew_and_finds_the_new_generation(tmp_path, network):
    gh, calls, now, _ = network
    out1, env1 = generation(tmp_path, 'g1', '1.0.0')
    publish(gh, out1)
    assert read_app(tmp_path).sequence == 1
    out2, _ = generation(tmp_path, 'g2', '2.0.0', previous=env1)
    publish(gh, out2)
    assert read_app(tmp_path).sequence == 1 and len(calls) == 1          # kept
    assert read_app(tmp_path, fresh=True).sequence == 2 and len(calls) == 2
    assert read_app(tmp_path).sequence == 2 and len(calls) == 2          # the new read is kept


def test_concurrent_reads_share_one_call(tmp_path, network):
    import threading
    import time
    gh, calls, now, gate = network
    publish(gh, generation(tmp_path, 'g1', '1.0.0')[0])
    gate['open'].clear()
    results = []
    first = threading.Thread(target=lambda: results.append(read_app(tmp_path, 'first')))
    first.start()
    assert gate['entered'].wait(5)                            # the first is asking GitHub...
    second = threading.Thread(target=lambda: results.append(read_app(tmp_path, 'second')))
    second.start()
    time.sleep(0.2)                                           # ...and the second has come in meanwhile
    gate['open'].set()
    first.join(5)
    second.join(5)
    assert [r.sequence for r in results] == [1, 1] and len(calls) == 1


def test_a_failed_lookup_is_not_kept_and_a_get_passed_in_is_always_asked(tmp_path, network):
    gh, calls, now, _ = network
    assert read_app(tmp_path).status == data_manifest.UNAVAILABLE        # no release yet
    publish(gh, generation(tmp_path, 'g1', '1.0.0')[0])
    assert read_app(tmp_path).sequence == 1 and len(calls) == 2
    asked = []

    def own(url, **kw):
        asked.append(url)
        return gh.get(url, **kw)
    for _ in range(2):
        data_manifest.read_manifest(own, state_file=str(tmp_path / 'own.json'), keys=KEYS, revoked=(),
                                    shipped_floor=0)
    assert asked.count(API) == 2 and len(calls) == 2


# ── Publishing ──────────────────────────────────────────────────────


def count_writes(tmp_path):
    gh = FakeGitHub()
    out1, env1 = generation(tmp_path, 'g1', '1.0.0')
    publish(gh, out1)
    out2, _ = generation(tmp_path, 'g2', '2.0.0', previous=env1)
    probe = FakeGitHub()
    probe.releases = copy.deepcopy(gh.releases)
    probe.budget = 10 ** 6
    publish(probe, out2)
    return gh, out2, 10 ** 6 - probe.budget


def test_an_interrupted_publication_never_shows_a_list_that_fails_and_a_rerun_completes(tmp_path):
    _gh, out2, writes = count_writes(tmp_path)
    assert writes >= 3
    for cut in range(writes + 1):
        gh = FakeGitHub()
        out1, env1 = generation(tmp_path, f'g1-{cut}', '1.0.0')
        publish(gh, out1)
        gh.budget = cut
        try:
            publish(gh, out2)
        except Interrupted:
            pass
        gh.budget = None
        r = read(gh, tmp_path, f'cut-{cut}')
        assert r.status in (data_manifest.VERIFIED, data_manifest.UNAVAILABLE), (cut, r)
        if r.status == data_manifest.VERIFIED:
            assert r.sequence in (1, 2)
            for entry in r.manifest['artifacts'].values():       # every part it names is there
                for p in entry['parts']:
                    assert gh.get(p['url']).status_code == 200, (cut, p['url'])
        before = list(gh.uploads)
        publish(gh, out2)                                         # the re-run finishes it
        after = gh.uploads[len(before):]
        assert len(after) == len(set(after))
        assert read(gh, tmp_path, f'done-{cut}').sequence == 2
        assert publish_data_release.publish(gh, out2, keys=KEYS, revoked=(), log=lambda *a: None)['uploaded'] == []


@pytest.mark.parametrize('digests', [True, False])
def test_a_published_name_with_other_content_stops_the_script_even_at_the_same_size(tmp_path, digests):
    gh = FakeGitHub(digests=digests)
    out1, _ = generation(tmp_path, 'g1', '1.0.0')
    publish(gh, out1)
    name = next(n for n in gh.releases['data-latest'] if n.endswith('.zst'))
    content = bytearray(gh.releases['data-latest'][name]['content'])
    content[-1] ^= 0xFF                                           # same size, other bytes
    gh.releases['data-latest'][name]['content'] = bytes(content)
    with pytest.raises(publish_data_release.PublishRefused, match='another SHA-256 at the same size'):
        publish(gh, out1)
    gh.releases['data-latest'][name]['content'] = bytes(content) + b'x'
    with pytest.raises(publish_data_release.PublishRefused, match='bytes, not'):
        publish(gh, out1)


def test_pruning_keeps_what_the_newest_two_lists_and_the_legacy_file_name(tmp_path):
    gh = FakeGitHub()
    out1, env1 = generation(tmp_path, 'g1', '1.0.0')
    publish(gh, out1)
    out2, env2 = generation(tmp_path, 'g2', '2.0.0', previous=env1)
    publish(gh, out2)
    out3, _ = generation(tmp_path, 'g3', '3.0.0', previous=env2)
    publish(gh, out3)
    removed = publish_data_release.prune(gh, keys=KEYS, revoked=(), shipped_floor=0, log=lambda *a: None)
    names = set(gh.releases['data-latest'])
    assert data_signing.envelope_name(1) not in names
    assert {data_signing.envelope_name(2), data_signing.envelope_name(3), 'sidecar-versions.json'} <= names
    assert any(n.startswith('pgp-2.0.0') for n in names) and any(n.startswith('pgp-3.0.0') for n in names)
    assert not any(n.startswith('pgp-1.0.0') for n in names)
    legacy = json.loads(gh.releases['data-latest']['sidecar-versions.json']['content'])
    assert legacy['pgp.db']['url'].rsplit('/', 1)[1] in names          # the raw copy older apps fetch
    assert removed and verify_data_release.verify(gh, keys=KEYS, revoked=(), shipped_floor=0) == []


def test_pruning_refuses_when_the_release_does_not_verify(tmp_path):
    gh = FakeGitHub()
    out1, _ = generation(tmp_path, 'g1', '1.0.0')
    publish(gh, out1)
    gh.releases['data-latest'].pop(next(n for n in gh.releases['data-latest'] if n.endswith('.zst')))
    with pytest.raises(publish_data_release.PublishRefused, match='does not verify'):
        publish_data_release.prune(gh, keys=KEYS, revoked=(), shipped_floor=0, log=lambda *a: None)


def test_verify_reports_a_missing_or_different_asset_and_a_legacy_asset(tmp_path):
    gh = FakeGitHub()
    out1, _ = generation(tmp_path, 'g1', '1.0.0')
    publish(gh, out1)
    assert verify_data_release.verify(gh, keys=KEYS, revoked=(), shipped_floor=0) == []
    raw = next(n for n in gh.releases['data-latest'] if n.endswith('.db'))
    gh.releases['data-latest'][raw]['content'] += b'!'
    problems = verify_data_release.verify(gh, keys=KEYS, revoked=(), shipped_floor=0)
    assert any(raw in p for p in problems)
    nodigest = FakeGitHub(digests=False)
    nodigest.releases = gh.releases
    assert any('--deep' in p for p in verify_data_release.verify(nodigest, keys=KEYS, revoked=(), shipped_floor=0))


def test_the_list_carries_unchanged_entries_over_and_the_app_installs_from_it(tmp_path):
    out1, env1 = generation(tmp_path, 'g1', '1.0.0')
    src = tmp_path / 'src-more'
    make_db(src / 'nli_data' / 'nli_crossref.db', '5.0.0')
    path = build_data_manifest.build(str(src), str(tmp_path / 'out-more'), previous=env1, level=3, app='',
                                     log=lambda *a: None)
    manifest = json.load(open(path))
    assert manifest['sequence'] == 2 and set(manifest['artifacts']) == {'pgp.db', 'nli_crossref.db'}
    offer = data_manifest.parse_offer('pgp.db', manifest['artifacts']['pgp.db'])
    assert offer.compression == 'zstd' and offer.version == '1.0.0'


def test_another_file_under_the_last_lists_version_is_refused(tmp_path):
    """An app takes only a newer version, so the readers of the last list would never get the file."""
    _out, env = generation(tmp_path, 'g1', '1.1.0')
    again = tmp_path / 'src-g1'
    build_data_manifest.build(str(again), str(tmp_path / 'same'), previous=env, level=3, app='', log=lambda *a: None)
    path = again / 'pgp_data' / 'pgp.db'
    conn = sqlite3.connect(str(path))
    conn.execute("CREATE TABLE more (x)")
    conn.commit()
    conn.close()
    with pytest.raises(ValueError, match='its version 1.1.0 is not above 1.1.0'):
        build_data_manifest.build(str(again), str(tmp_path / 'other'), previous=env, level=3, app='',
                                  log=lambda *a: None)
    dated = export_pgp_sidecar.file_version(datetime.datetime(2026, 12, 27))
    _out, env2 = generation(tmp_path, 'g2', dated, previous=env)
    assert build_data_manifest.read_previous(env2)['artifacts']['pgp.db']['version'] == '2026.12.27'


def test_the_new_transcriptions_and_the_word_places_carry_their_credit(tmp_path, monkeypatch):
    """The list names whose work the two files are, and the offline pack's README takes it from there."""
    from shared import readings_data
    src = tmp_path / 'src'
    (src / 'readings_data').mkdir(parents=True)
    readings_data.write_file(str(src / 'readings_data' / 'readings.db'), version='1.0.0', batches={'1': '2026-12'},
                             rows=[('u1', 'h1', '1', 'text', 'text')])
    (src / 'word_positions_data').mkdir()
    (src / 'word_positions_data' / 'word_positions.db').write_bytes(b'x')
    checked = data_catalog.check_sqlite_file
    monkeypatch.setattr(data_catalog, 'check_sqlite_file', lambda path, spec, **kw: (
        (data_catalog.INSTALLED, '1.0.0', '') if spec.name == 'word_positions.db' else checked(path, spec, **kw)))
    monkeypatch.setattr(build_data_manifest, 'checkpoint', lambda spec, path: None)
    path = build_data_manifest.build(str(src), str(tmp_path / 'out'), level=3, app='', log=lambda *a: None)
    artifacts = json.loads(Path(path).read_text(encoding='utf-8'))['artifacts']
    readings, places = (artifacts[n]['attribution'] for n in ('readings.db', 'word_positions.db'))
    assert 'improved by Dicta' in readings['text'] and 'zenodo.17734473' in readings['text']
    assert readings['license'] == 'CC BY 4.0' and 'Kraken' in places['text']


def test_a_database_the_reader_refuses_is_not_put_in_a_list(tmp_path):
    src = tmp_path / 'src'
    (src / 'shelfmark_tree_data').mkdir(parents=True)
    conn = sqlite3.connect(str(src / 'shelfmark_tree_data' / 'shelfmark_tree.db'))
    conn.execute("CREATE TABLE meta (key TEXT, value TEXT)")
    conn.commit()
    conn.close()
    with pytest.raises(ValueError, match='incompatible'):
        build_data_manifest.build(str(src), str(tmp_path / 'out'), versions={'shelfmark_tree.db': '1.0.0'},
                                  app='', level=3, log=lambda *a: None)


def test_splitting_keeps_every_part_within_the_limit(tmp_path):
    f = tmp_path / 'blob.zst'
    f.write_bytes(os.urandom(2500))
    parts = build_data_manifest.split_file(str(f), 1000)
    assert [os.path.getsize(p) for p in parts] == [1000, 1000, 500]
    assert len(b''.join(open(p, 'rb').read() for p in parts)) == 2500 and not f.exists()


def test_signing_refuses_a_key_that_is_not_pinned(tmp_path):
    _, other, _ = new_key('other')
    out1, _ = generation(tmp_path, 'g1', '1.0.0')
    manifest = next(p for p in os.listdir(out1) if p.startswith('manifest-'))
    with pytest.raises(ValueError, match='matches no key pinned'):
        sign_data_manifest.sign(os.path.join(out1, manifest), [other], keys=KEYS, revoked=())


def test_the_keygen_refuses_a_path_inside_a_git_work_tree(tmp_path):
    from scripts import data_signing_keygen
    repo_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'never.pem')
    with pytest.raises(ValueError, match='inside a git work tree'):
        data_signing_keygen.write_key(repo_path, 'gs-data-1', b'pw')
    assert not os.path.exists(repo_path)
    outside = tmp_path / 'keys' / 'k.pem'
    line = data_signing_keygen.write_key(str(outside), 'gs-data-1', b'pw')
    assert "'gs-data-1':" in line and b'ENCRYPTED' in outside.read_bytes()
    with pytest.raises(ValueError, match='never overwritten'):
        data_signing_keygen.write_key(str(outside), 'gs-data-1', b'pw')


def test_the_corpus_goes_into_the_list_as_a_compressed_file(tmp_path):
    corpus = tmp_path / 'Transcriptions.txt'
    corpus.write_text('==> x <==\nשלום\n' * 100, encoding='utf-8')
    path = build_data_manifest.build(str(tmp_path / 'none'), str(tmp_path / 'out'), corpus=str(corpus),
                                     corpus_version='1.0', app='', level=3, log=lambda *a: None)
    entry = json.load(open(path))['artifacts']['Transcriptions.txt']
    offer = data_manifest.parse_offer('Transcriptions.txt', entry)
    assert offer.kind == 'file' and offer.compression == 'zstd' and offer.bytes == corpus.stat().st_size
    # The CC BY credit travels with it (into the offline pack's README too): the full citation,
    # the licence with its link, and that the file is unchanged.
    from shared.export_utils import MIDRASH_CORPUS_ATTRIBUTION, MIDRASH_INLINE_CITATION, MIDRASH_LICENCE_URL
    assert entry['attribution']['text'] == MIDRASH_CORPUS_ATTRIBUTION.strip()
    assert MIDRASH_INLINE_CITATION in entry['attribution']['text']
    assert MIDRASH_LICENCE_URL in entry['attribution']['text'] and entry['attribution']['license'] == 'CC BY 4.0'
    with pytest.raises(ValueError, match='corpus-version'):
        build_data_manifest.build(str(tmp_path / 'none'), str(tmp_path / 'out2'), corpus=str(corpus),
                                  app='', log=lambda *a: None)
