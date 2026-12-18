# -*- coding: utf-8 -*-
"""shared/index_package.py: the prebuilt index packed, unpacked, checked, staged and swapped in.

A tiny index built by the real Indexer is packed into several parts, unpacked into a fresh index
folder, checked and swapped in through shared/index_swap.py. Every package a publisher never
makes (an absolute path, ``..``, a link, an unknown name, more bytes than listed, a damaged
stream) is refused with the staging removed; a file that differs from FILES.json, a list entry
that differs from the package, or a build record that does not fit this build is refused; an
interrupted unpack leaves the live index as it was and the next start clears the leftovers.
"""
import io
import json
import os
import shutil
import tarfile

import pytest
import tantivy
import zstandard

from shared import index_package as ip
from shared import index_provenance as prov
from shared import indexer
from shared import index_swap
from tests.index_build_fixture import build_index


@pytest.fixture(scope='module')
def package(tmp_path_factory):
    base = tmp_path_factory.mktemp('pkg')
    index_dir, corpus, libs = build_index(base / 'built')
    out = base / 'out'
    entry = ip.pack(index_dir, str(out), corpus=corpus, libraries_csv=libs, version='2026.12.6',
                    tag='index-2026.12.6', level=3, limit=4096, log=lambda *a: None)
    parts = [str(out / p['url'].rsplit('/', 1)[1]) for p in entry['parts']]
    return {'index_dir': index_dir, 'libs': libs, 'entry': entry, 'parts': parts, 'corpus': corpus}


def fresh(tmp_path, with_live=False, package=None):
    target = tmp_path / 'target'
    target.mkdir()
    if with_live:
        shutil.copytree(os.path.join(package['index_dir'], 'tantivy_db'), target / 'tantivy_db')
        (target / 'browse_map.pkl').write_bytes(b'old map')
        (target / 'tantivy_db' / 'live-marker').write_text('the index you had')
    return str(target)


def test_the_package_is_split_carries_the_record_and_names_every_part(package):
    entry = package['entry']
    assert len(entry['parts']) > 1 and all(p['bytes'] <= 4096 for p in entry['parts'])
    assert entry['parts'][0]['url'].startswith('https://github.com/gershuni/GenizahSearch/releases/download/index-2026.12.6/')
    record, raw = prov.read_provenance(os.path.join(package['index_dir'], 'tantivy_db'))
    assert entry['provenance'] == record and entry['provenance_sha256'] == prov.sha256_bytes(raw)
    assert 'CC BY 4.0' in entry['attribution']['license']
    # The full citation, never "et al.", and the licence's link (shared/export_utils.py).
    from shared.export_utils import MIDRASH_INLINE_CITATION, MIDRASH_LICENCE_URL
    assert MIDRASH_INLINE_CITATION in entry['attribution']['text']
    assert MIDRASH_LICENCE_URL in entry['attribution']['text']


def test_unpacked_checked_staged_and_swapped_in_it_is_the_index_that_was_built(package, tmp_path):
    target = fresh(tmp_path, with_live=True, package=package)
    ip.extract(package['parts'], target, max_bytes=package['entry']['unpacked_bytes'])
    assert ip.verify_staged(target, package['entry'], package['libs']) == ''
    ip.write_source(target, package['entry'], sequence=7)
    ip.promote_download(target)
    old = index_swap.swap_in_staged_index(target, os.path.join(target, 'browse_map.pkl'))
    db = os.path.join(target, 'tantivy_db')
    assert old and not os.path.exists(os.path.join(db, 'live-marker'))
    assert prov.num_docs_of(db) == package['entry']['provenance']['num_docs']
    source = json.load(open(os.path.join(db, ip.SOURCE_FILE)))
    assert source['source'] == 'downloaded' and source['sequence'] == 7
    assert 'MiDRASH' in open(os.path.join(db, ip.ATTRIBUTION_NAME), encoding='utf-8').read()
    assert open(os.path.join(target, 'browse_map.pkl'), 'rb').read() == \
        open(os.path.join(package['index_dir'], 'browse_map.pkl'), 'rb').read()


def test_another_catalogue_installs_with_a_note(package, tmp_path):
    target = fresh(tmp_path)
    ip.extract(package['parts'], target, max_bytes=package['entry']['unpacked_bytes'])
    other = tmp_path / 'libraries.csv'
    other.write_text('system_number\n1\n')
    assert 'another version of the catalogue' in ip.verify_staged(target, package['entry'], str(other))


def evil_package(tmp_path, members):
    """A one-part package holding ``members``: (TarInfo-maker, data) pairs."""
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode='w') as tar:
        for make, data in members:
            info = make()
            if data is not None:
                info.size = len(data)
                tar.addfile(info, io.BytesIO(data))
            else:
                tar.addfile(info)
    path = tmp_path / 'evil.tar.zst'
    path.write_bytes(zstandard.ZstdCompressor().compress(raw.getvalue()))
    return [str(path)]


def _file(name):
    return lambda: tarfile.TarInfo(name)


def _link(name, target):
    def make():
        info = tarfile.TarInfo(name)
        info.type = tarfile.SYMTYPE
        info.linkname = target
        return info
    return make


@pytest.mark.parametrize('members, words', [
    ([(_file('/etc/passwd'), b'x')], 'absolute path'),
    ([(_file('tantivy_db/../../escape'), b'x')], 'should not'),
    ([(_file('somewhere/else'), b'x')], 'should not'),
    ([(_link('tantivy_db/meta.json', '/etc/passwd'), None)], 'link'),
    ([(_file('tantivy_db/big'), b'x' * 5000)], 'more than the update list'),
    ([(_file('tantivy_db/a'), b'1'), (_file('tantivy_db/a'), b'2')], 'twice'),
])
def test_a_package_a_publisher_never_makes_is_refused_and_leaves_nothing(tmp_path, members, words):
    target = fresh(tmp_path)
    with pytest.raises(ip.PackageError, match=words):
        ip.extract(evil_package(tmp_path, members), target, max_bytes=1000)
    assert os.listdir(target) == []
    assert not os.path.exists(os.path.join(os.path.dirname(target), 'escape'))


def test_a_damaged_stream_is_refused(package, tmp_path):
    target = fresh(tmp_path)
    bad = tmp_path / 'bad.part'
    data = bytearray(open(package['parts'][0], 'rb').read())
    data[40:80] = os.urandom(40)
    bad.write_bytes(bytes(data))
    with pytest.raises(ip.PackageError, match='damaged'):
        ip.extract([str(bad)] + package['parts'][1:], target, max_bytes=package['entry']['unpacked_bytes'])
    assert os.listdir(target) == []


@pytest.mark.parametrize('damage, words', [
    ('file', 'does not match the package'),
    ('extra', 'not the ones the package lists'),
    ('files_sha', 'file list does not match the update list'),
    ('provenance_entry', 'build record does not match the update list'),
])
def test_a_staged_index_that_differs_from_its_lists_is_refused(package, tmp_path, damage, words):
    target = fresh(tmp_path)
    ip.extract(package['parts'], target, max_bytes=package['entry']['unpacked_bytes'])
    entry = json.loads(json.dumps(package['entry']))
    db, _bmap = ip.staging_paths(target)
    if damage == 'file':
        name = next(n for n in os.listdir(db) if n.endswith('.store'))
        with open(os.path.join(db, name), 'r+b') as f:
            f.seek(10)
            f.write(b'\x00\x01\x02')
    elif damage == 'extra':
        open(os.path.join(db, 'planted.py'), 'w').write('print(1)')
    elif damage == 'files_sha':
        entry['files_sha256'] = '0' * 64
    elif damage == 'provenance_entry':
        entry['provenance']['num_docs'] += 1
    with pytest.raises(ip.PackageError, match=words):
        ip.verify_staged(target, entry)


def test_an_index_built_by_another_builder_is_refused_before_the_swap(package, tmp_path, monkeypatch):
    import shared.indexer as indexer
    target = fresh(tmp_path)
    ip.extract(package['parts'], target, max_bytes=package['entry']['unpacked_bytes'])
    monkeypatch.setattr(indexer, 'INDEX_BUILDER_VERSION', indexer.INDEX_BUILDER_VERSION + 1)
    with pytest.raises(ip.PackageError, match='does not fit this version'):
        ip.verify_staged(target, package['entry'])


def test_an_interrupted_unpack_leaves_the_live_index_and_the_next_start_clears_it(package, tmp_path):
    target = fresh(tmp_path, with_live=True, package=package)
    calls = []

    def cancelled():
        calls.append(1)
        return len(calls) > 5
    with pytest.raises(ip.ExtractCancelled):
        ip.extract(package['parts'], target, max_bytes=package['entry']['unpacked_bytes'], cancelled=cancelled)
    assert os.path.exists(os.path.join(target, 'tantivy_db', 'live-marker'))
    # a crash (no cleanup) leaves the staging: the next start moves it aside
    os.makedirs(os.path.join(target, 'tantivy_db.download', 'x'))
    open(os.path.join(target, 'browse_map.pkl.download'), 'w').write('half')
    actions = index_swap.recover_index_dirs(target, os.path.join(target, 'browse_map.pkl'))
    assert 'discarded-download' in actions and 'discarded-download-file' in actions
    assert not os.path.exists(os.path.join(target, 'tantivy_db.download'))
    assert os.path.exists(os.path.join(target, 'tantivy_db', 'live-marker'))


def test_an_index_without_its_record_is_not_packed(tmp_path, monkeypatch):
    import shared.indexer as indexer
    monkeypatch.setattr(indexer, 'write_provenance', lambda *a, **k: None)
    index_dir, corpus, libs = build_index(tmp_path / 'old')
    with pytest.raises(ip.PackageError, match='no build provenance'):
        ip.pack(index_dir, str(tmp_path / 'out'), corpus=corpus, libraries_csv=libs, version='1.0',
                tag='index-1.0', log=lambda *a: None)


def test_the_packaging_script_self_checks_and_writes_the_next_list(package, tmp_path):
    from scripts import build_index_package
    prev = tmp_path / 'prev.json'
    prev.write_text(json.dumps({'format': 2, 'sequence': 3, 'artifacts': {'pgp.db': {'kind': 'sqlite'}}}))
    out = tmp_path / 'out'
    entry = build_index_package.build(package['index_dir'], str(out), corpus=package['corpus'],
                                      libraries_csv=package['libs'], version='2026.12.7', level=3,
                                      previous=str(prev), log=lambda *a: None)
    assert json.load(open(out / 'index-entry.json'))['files_sha256'] == entry['files_sha256']
    manifest = json.load(open(out / 'manifest-00000004.json'))
    assert set(manifest['artifacts']) == {'pgp.db', 'main-index'}
    sizes = build_index_package.measure(package['index_dir'], levels=(1,), log=lambda *a: None)
    assert sizes['raw'] > 0 and sizes[1]['parts'] == 1


# ── Exactly the files the index uses ────────────────────────────────


def _copy(package, tmp_path):
    index_dir = tmp_path / 'idx'
    shutil.copytree(package['index_dir'], index_dir)
    return index_dir


def _all_files(db):
    out = set()
    for root, _dirs, files in os.walk(db):
        for name in files:
            out.add('tantivy_db/' + os.path.relpath(os.path.join(root, name), db).replace(os.sep, '/'))
    return out


def test_a_clean_build_packs_every_file_but_the_locks(package):
    """No file of a real build is taken for a stray, and none is dropped: a new kind of file
    Tantivy writes stops the packaging here instead of leaving it out of every user's index."""
    db = os.path.join(package['index_dir'], 'tantivy_db')
    assert ip.stray_files(package['index_dir']) == []
    names = {name for name, _path in ip.index_files(package['index_dir'])}
    locks = {n for n in _all_files(db) if n.rsplit('/', 1)[1] in ip.LOCK_FILES}
    assert names == (_all_files(db) - locks) | {'browse_map.pkl'}
    assert {'tantivy_db/meta.json', 'tantivy_db/index_format.json', 'tantivy_db/index_provenance.json',
            'tantivy_db/seams/meta.json', 'tantivy_db/seams/seam_format.json'} <= names


def test_a_file_that_is_not_part_of_the_index_stops_the_packaging(package, tmp_path):
    index_dir = _copy(package, tmp_path)
    db = index_dir / 'tantivy_db'
    (db / 'notes.txt').write_text('private notes')
    (db / 'seams' / 'old.bak').write_text('a backup')
    (db / '0123456789abcdef0123456789abcdef.idx').write_bytes(b'a segment meta.json does not name')
    (db / 'index_provenance.json.tmp').write_text('{}')
    (db / 'backup').mkdir()
    (db / 'backup' / 'meta.json').write_text('{}')
    strays = ['tantivy_db/0123456789abcdef0123456789abcdef.idx', 'tantivy_db/backup/meta.json',
              'tantivy_db/index_provenance.json.tmp', 'tantivy_db/notes.txt', 'tantivy_db/seams/old.bak']
    assert sorted(ip.stray_files(str(index_dir))) == strays
    assert not set(strays) & {name for name, _p in ip.index_files(str(index_dir))}
    out = tmp_path / 'out'
    with pytest.raises(ip.PackageError, match='not part of the index') as e:
        ip.pack(str(index_dir), str(out), corpus=package['corpus'], libraries_csv=package['libs'],
                version='2026.12.8', tag='index-2026.12.8', level=3, log=lambda *a: None)
    assert all(s in str(e.value) for s in strays)
    assert not out.exists() or not os.listdir(out)


def test_a_long_list_of_strays_is_shortened(package, tmp_path):
    index_dir = _copy(package, tmp_path)
    for i in range(12):
        (index_dir / 'tantivy_db' / f'stray{i:02d}.txt').write_text('x')
    problems = ip.packing_problems(str(index_dir), package['corpus'], package['libs'])
    assert len(problems) == 1 and 'and 2 more' in problems[0] and 'stray11.txt' not in problems[0]


def test_an_installed_index_packs_without_the_apps_own_files_and_installs_again(package, tmp_path):
    """ATTRIBUTION.txt and index_source.json, which the install writes into the index, are left
    out: packed, ATTRIBUTION.txt would be in the package twice and the install would refuse it."""
    index_dir = _copy(package, tmp_path)
    db = index_dir / 'tantivy_db'
    (db / 'ATTRIBUTION.txt').write_text('written by the install')
    (db / 'index_source.json').write_text('{"source": "downloaded"}')
    assert ip.stray_files(str(index_dir)) == []
    out = tmp_path / 'out'
    entry = ip.pack(str(index_dir), str(out), corpus=package['corpus'], libraries_csv=package['libs'],
                    version='2026.12.8', tag='index-2026.12.8', level=3, log=lambda *a: None)
    assert entry['files_sha256'] == package['entry']['files_sha256']
    parts = [str(out / p['url'].rsplit('/', 1)[1]) for p in entry['parts']]
    target = tmp_path / 'target'
    target.mkdir()
    ip.extract(parts, str(target), max_bytes=entry['unpacked_bytes'])
    assert ip.verify_staged(str(target), entry, package['libs']) == ''


def test_a_segment_with_deletes_keeps_only_its_current_deletes_file(package, tmp_path):
    index_dir = _copy(package, tmp_path)
    db = index_dir / 'tantivy_db'
    meta = json.loads((db / 'meta.json').read_text())
    segment = meta['segments'][0]
    segment['deletes'] = {'num_deleted_docs': 0, 'opstamp': 12}
    (db / 'meta.json').write_text(json.dumps(meta))
    sid = segment['segment_id'].replace('-', '')
    (db / f'{sid}.12.del').write_bytes(b'')
    (db / f'{sid}.11.del').write_bytes(b'')
    assert f'tantivy_db/{sid}.12.del' in {name for name, _p in ip.index_files(str(index_dir))}
    assert ip.stray_files(str(index_dir)) == [f'tantivy_db/{sid}.11.del']


def _plant_unrecorded_merge(folder, sid='f' * 32):
    """What a merge Tantivy could not record leaves (measured 2026-12-18, its ``meta.json``
    refused with "Access is denied"): a segment's files, listed in ``.managed.json``, named by no
    segment of ``meta.json``. Made here from a copy of the index's first segment."""
    with open(os.path.join(folder, 'meta.json'), encoding='utf-8') as f:
        first = json.load(f)['segments'][0]['segment_id'].replace('-', '')
    managed_path = os.path.join(folder, '.managed.json')
    with open(managed_path, encoding='utf-8') as f:
        managed = json.load(f)
    for part in ip.SEGMENT_PARTS:
        shutil.copyfile(os.path.join(folder, f'{first}.{part}'), os.path.join(folder, f'{sid}.{part}'))
        managed.append(f'{sid}.{part}')
    with open(managed_path, 'w', encoding='utf-8') as f:
        json.dump(managed, f)
    return [f'{sid}.{part}' for part in sorted(ip.SEGMENT_PARTS)]


def test_the_build_removes_the_files_of_a_merge_tantivy_could_not_record(tmp_path, monkeypatch):
    """Such files stopped the packaging of a fresh build. The build collects them from the main
    index and from its seams, once each writer is gone; the index keeps its documents."""
    real = indexer.collect_merge_leftovers
    planted = []

    def plant_then_collect(path, **kw):
        planted.append((path, _plant_unrecorded_merge(path)))
        return real(path, **kw)
    monkeypatch.setattr(indexer, 'collect_merge_leftovers', plant_then_collect)
    index_dir, corpus, libs = build_index(tmp_path / 'built')
    db = os.path.join(index_dir, 'tantivy_db')
    assert [path for path, _files in planted] == [db, os.path.join(db, 'seams')]
    assert all(files for _path, files in planted)
    assert ip.stray_files(index_dir) == []
    assert ip.packing_problems(index_dir, corpus, libs) == []
    assert tantivy.Index.open(db).searcher().num_docs > 0


def test_a_file_tantivy_does_not_manage_is_left_and_named(package, tmp_path):
    """The collection deletes only what Tantivy manages: a segment-named file it never wrote
    stays, and is returned (the packaging then refuses it, named)."""
    db = _copy(package, tmp_path) / 'tantivy_db'
    planted = _plant_unrecorded_merge(str(db))
    (db / ('e' * 32 + '.idx')).write_bytes(b'not written by Tantivy')
    assert ip.unused_segment_files(str(db)) == sorted(planted + ['e' * 32 + '.idx'])
    assert indexer.collect_merge_leftovers(str(db), attempts=2, pause=0) == ['e' * 32 + '.idx']
    assert indexer.collect_merge_leftovers(str(_copy(package, tmp_path / 'clean') / 'tantivy_db')) == []


def test_without_a_readable_meta_json_every_segment_file_is_a_stray(package, tmp_path):
    index_dir = _copy(package, tmp_path)
    (index_dir / 'tantivy_db' / 'seams' / 'meta.json').write_text('not json')
    strays = ip.stray_files(str(index_dir))
    assert strays and all(s.startswith('tantivy_db/seams/') for s in strays)
    assert 'tantivy_db/seams/seam_format.json' not in strays
