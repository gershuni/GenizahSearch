# -*- coding: utf-8 -*-
"""shared/passage_package.py: the letter-level index packed, unpacked and checked.

A tiny index built by the real builder is packed into several parts and unpacked into a fresh
root, where it opens and holds the files that were built. A package a publisher never makes (an
unknown name, a link, more bytes than listed, a damaged stream) is refused with the staging
removed; a file that differs from FILES.json, a list entry that differs from the package, or
another layout is refused; an index built from another transcriptions file is not packed.
"""
import io
import json
import os
import tarfile

import pytest
import zstandard

from shared import data_manifest as dm
from shared import index_package as ip
from shared import passage_package as pp
from shared.passage_index import open_index
from tests import passage_package_fixture as fx


@pytest.fixture(scope='module')
def package(tmp_path_factory):
    return fx.package(str(tmp_path_factory.mktemp('passage-pkg')))


def test_the_package_is_split_and_its_entry_is_a_valid_offer(package):
    entry = package['entry']
    assert len(entry['parts']) > 1 and all(p['bytes'] <= 4000 for p in entry['parts'])
    assert entry['parts'][0]['url'].startswith(ip.DOWNLOAD_URL + 'index-2026.12.7/letter-level-index-2026.12.7')
    assert entry['corpus'][0]['path'] == 'Transcriptions.txt' and entry['counts']['n_records'] == 20
    assert 'MiDRASH' in entry['attribution']['text'] and entry['attribution']['license'] == 'CC BY 4.0'
    offer = dm.parse_offer(pp.NAME, entry, app_version='11.7.0')
    assert offer.kind == pp.KIND and offer.download_bytes == sum(p['bytes'] for p in entry['parts'])


@pytest.mark.parametrize('change, words', [
    ({'files_sha256': ''}, 'file-list or manifest SHA-256'),
    ({'manifest_sha256': 'x'}, 'file-list or manifest SHA-256'),
    ({'unpacked_bytes': 0}, 'unpacked size'),
    ({'format': 'zip'}, 'zstd-compressed tar'),
])
def test_an_entry_the_app_cannot_check_is_refused(package, change, words):
    entry = dict(package['entry'], **change)
    with pytest.raises(ValueError, match=words):
        dm.parse_offer(pp.NAME, entry)


def test_unpacked_and_checked_it_is_the_index_that_was_built(package, tmp_path):
    root = str(tmp_path / 'passage_index')
    pp.extract(package['parts'], root, max_bytes=package['entry']['unpacked_bytes'])
    pp.verify_staged(root, package['entry'])
    pp.write_source(root, package['entry'], sequence=9)
    staged = pp.staging_path(root)
    for name in pp.FILES:
        assert open(os.path.join(staged, name), 'rb').read() == \
            open(os.path.join(package['index_dir'], name), 'rb').read()
    assert 'MiDRASH' in open(os.path.join(staged, ip.ATTRIBUTION_NAME), encoding='utf-8').read()
    source = pp.source_record(staged)
    assert source['source'] == 'downloaded' and source['version'] == '2026.12.7' and source['sequence'] == 9
    idx = open_index(staged)
    assert idx is not None
    idx.close()
    assert sorted(os.listdir(root)) == [pp.DOWNLOAD_DIRNAME]          # the file list is gone


def evil_package(tmp_path, members):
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


def _folder(name):
    def make():
        info = tarfile.TarInfo(name)
        info.type = tarfile.DIRTYPE
        return info
    return make


@pytest.mark.parametrize('members, words', [
    ([(_file('/etc/passwd'), b'x')], 'should not'),
    ([(_file('passage_index/../../escape'), b'x')], 'should not'),
    ([(_file('passage_index/planted.py'), b'x')], 'should not'),
    ([(_file('tantivy_db/meta.json'), b'x')], 'should not'),
    ([(_link('passage_index/manifest.json', '/etc/passwd'), None)], 'link'),
    ([(_folder('passage_index/postings.bin'), None)], 'folder'),
    ([(_file('passage_index/postings.bin'), b'x' * 5000)], 'more than the update list'),
    ([(_file('passage_index/postings.bin'), b'1'), (_file('passage_index/postings.bin'), b'2')], 'twice'),
])
def test_a_package_a_publisher_never_makes_is_refused_and_leaves_nothing(tmp_path, members, words):
    root = str(tmp_path / 'passage_index')
    os.makedirs(root)
    with pytest.raises(ip.PackageError, match=words):
        pp.extract(evil_package(tmp_path, members), root, max_bytes=1000)
    assert os.listdir(root) == []
    assert not os.path.exists(os.path.join(str(tmp_path), 'escape'))


def test_a_damaged_stream_is_refused(package, tmp_path):
    root = str(tmp_path / 'passage_index')
    bad = tmp_path / 'bad.part'
    data = bytearray(open(package['parts'][0], 'rb').read())
    data[40:80] = os.urandom(40)
    bad.write_bytes(bytes(data))
    with pytest.raises(ip.PackageError, match='damaged'):
        pp.extract([str(bad)] + package['parts'][1:], root, max_bytes=package['entry']['unpacked_bytes'])
    assert os.listdir(root) == []


def test_a_cancelled_unpack_leaves_nothing(package, tmp_path):
    root = str(tmp_path / 'passage_index')
    with pytest.raises(ip.ExtractCancelled):
        pp.extract(package['parts'], root, max_bytes=package['entry']['unpacked_bytes'], cancelled=lambda: True)
    assert os.listdir(root) == []


@pytest.mark.parametrize('damage, words', [
    ('file', 'does not match the package'),
    ('extra', 'not the ones the package lists'),
    ('files_sha', 'file list does not match the update list'),
    ('manifest_entry', 'manifest does not match the update list'),
    ('layout', 'another layout'),
])
def test_a_staged_index_that_differs_from_its_lists_is_refused(package, tmp_path, monkeypatch, damage, words):
    root = str(tmp_path / 'passage_index')
    pp.extract(package['parts'], root, max_bytes=package['entry']['unpacked_bytes'])
    entry = json.loads(json.dumps(package['entry']))
    staged = pp.staging_path(root)
    if damage == 'file':
        with open(os.path.join(staged, 'postings.bin'), 'r+b') as f:
            f.seek(3)
            f.write(b'\x00\x01\x02')
    elif damage == 'extra':
        open(os.path.join(staged, 'planted.py'), 'w').write('print(1)')
    elif damage == 'files_sha':
        entry['files_sha256'] = '0' * 64
    elif damage == 'manifest_entry':
        entry['manifest_sha256'] = '0' * 64
    elif damage == 'layout':
        real = pp.layout_fingerprint()
        monkeypatch.setattr(pp, 'layout_fingerprint', lambda: dict(real, layout_version=real['layout_version'] + 1))
    with pytest.raises(ip.PackageError, match=words):
        pp.verify_staged(root, entry)


def test_an_index_built_from_another_transcriptions_file_is_not_packed(package, tmp_path):
    other = fx.write_corpus(tmp_path / 'Transcriptions.txt', n_records=21)
    with pytest.raises(ip.PackageError, match='not built from'):
        pp.pack(package['index_dir'], str(tmp_path / 'out'), corpus=[other], version='2026.12.7', tag='index-x')
    assert pp.packing_problems(package['index_dir'], [package['corpus']]) == []
    assert 'lacks manifest.json' in pp.packing_problems(str(tmp_path), [package['corpus']])[0]


def test_the_lifecycle_and_the_package_name_the_live_folder_alike():
    from desktop import passage_lifecycle
    assert pp.LIVE_DIRNAME == passage_lifecycle.LIVE_DIRNAME
    assert pp.DOWNLOAD_DIRNAME not in (passage_lifecycle.STAGING_DIRNAME, passage_lifecycle.LIVE_DIRNAME)


def test_the_packaging_script_self_checks_and_writes_the_next_list(package, tmp_path):
    from scripts import build_passage_package as script
    prev = tmp_path / 'prev.json'
    prev.write_text(json.dumps({'format': 2, 'sequence': 3, 'artifacts': {'main-index': {'kind': 'tantivy-index'}}}))
    out = tmp_path / 'out'
    root = os.path.dirname(package['index_dir'])            # the lifecycle's root, holding current/
    logged = []
    entry = script.build(root, str(out), corpus=[package['corpus']], version='2026.12.7', level=3, limit=4000,
                         previous=str(prev), log=logged.append)
    assert 'self-check passed' in logged
    assert json.load(open(out / script.ENTRY_FILE))['files_sha256'] == entry['files_sha256']
    manifest = json.load(open(out / 'manifest-00000004.json'))
    assert set(manifest['artifacts']) == {'main-index', pp.NAME}
    sizes = script.measure(package['index_dir'], levels=(1,), log=lambda *a: None)
    assert sizes['raw'] > 0 and sizes[1]['parts'] == 1
    assert script.main(['--passage-dir', root, '--corpus', str(prev), '--version', '1.0',
                        '--out', str(tmp_path / 'refused')]) == 2


def test_the_download_lives_under_the_folder_the_uninstaller_removes(tmp_path):
    from desktop import passage_download
    from shared import data_catalog as dc
    from shared.config import Config
    root = dc.passage_root()
    assert root == Config.PASSAGE_INDEX_DIR == dc.passage_root(Config.INDEX_DIR)
    for path in (passage_download.parts_dir(root, '1.0'), pp.staging_path(root)):
        assert os.path.commonpath([path, root]) == root
