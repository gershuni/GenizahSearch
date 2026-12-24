# -*- coding: utf-8 -*-
"""Offline data packs: the signed update list and its parts in zip files, installed with the same
verification as a download (shared/offline_pack.py, desktop/offline_pack.py; decision 0013).

The first half needs no Qt: opening files, verifying the list with the network path's own
function, the floor checked and not written, what the files hold against what is installed, and
which members may ever be opened. The second half (``gui``) installs through the download code's
own runs with the pack's ``get`` (threads run on the caller's thread, the network refused), and
covers the first start with pack files beside the program: verified, tampered and partial.
"""
import json
import os
import sys
import zipfile

import pytest

from shared import data_catalog as dc
from shared import data_manifest as dm
from shared import data_state
from shared import offline_pack as op
from tests.data_release_fakes import DOWNLOAD, new_key, sha
from tests.offline_pack_fakes import (KEY, KEY_ID, KEYS, artifact_bytes, db_bytes, db_entry, envelope,
                                      write_folder, write_pack)

PGP = db_bytes('2.0.0', tag='pgp ')
NLI = db_bytes('1.5.0', tag='nli ')


def pgp_nli(parts_pgp=1):
    pgp, pgp_members = db_entry('pgp.db', PGP, '2.0.0', parts=parts_pgp, subdir='pgp_data')
    nli, nli_members = db_entry('nli_crossref.db', NLI, '1.5.0', subdir='nli_data')
    return {'pgp.db': pgp, 'nli_crossref.db': nli}, {**pgp_members, **nli_members}


@pytest.fixture
def dirs(tmp_path, monkeypatch):
    """An empty data folder and program folder; nothing installed."""
    data, bundle = tmp_path / 'data', tmp_path / 'program'
    monkeypatch.setattr(dc, 'user_data_dir', lambda: str(data))
    monkeypatch.setattr(dc, 'bundle_dir', lambda root='internal': str(bundle))
    monkeypatch.setenv('LOCALAPPDATA', str(tmp_path / 'local'))
    return data


def look(paths, data, **kw):
    kw.setdefault('keys', KEYS)
    kw.setdefault('revoked', ())
    kw.setdefault('shipped_floor', 0)
    kw.setdefault('app_version', '11.7.0')
    kw.setdefault('index_dir', str(data.parent / 'Index'))
    return op.look([str(p) for p in paths], data_dir=str(data), **kw)


def by_name(result):
    return {r.name: r for r in result.rows}


# ── Opening and verifying ───────────────────────────────────────────


def test_a_pack_carries_the_published_list_byte_for_byte_and_verifies(tmp_path, dirs):
    artifacts, members = pgp_nli()
    env = envelope(7, artifacts)
    path = write_pack(tmp_path / 'GenizahSearch-data-7-databases.zip', env, members)
    with zipfile.ZipFile(path) as zf:
        assert zf.read(env[0]) == env[1]
        assert all(i.compress_type == zipfile.ZIP_STORED for i in zf.infolist())
    result = look([path], dirs)
    assert result.ok and result.pack.sequence == 7
    rows = by_name(result)
    assert rows['pgp.db'].status == op.COMPLETE and rows['pgp.db'].action == dc.DOWNLOAD and rows['pgp.db'].checked


@pytest.mark.parametrize('case', ['tampered', 'unknown key', 'revoked key', 'below the floor'])
def test_a_list_that_does_not_verify_refuses_everything_and_touches_nothing(tmp_path, dirs, case):
    artifacts, members = pgp_nli()
    name, body = envelope(7, artifacts)
    keys, revoked, floor = KEYS, (), 0
    if case == 'tampered':
        doc = json.loads(body)
        doc['manifest_b64'] = doc['manifest_b64'][:-8] + 'AAAAAAA='
        body = json.dumps(doc).encode()
    elif case == 'unknown key':
        _id, other, _ = new_key(KEY_ID)
        name, body = envelope(7, artifacts, key=(KEY_ID, other))
    elif case == 'revoked key':
        revoked = {KEY_ID}
    else:
        floor = 9
    path = write_pack(tmp_path / 'GenizahSearch-data-7-databases.zip', (name, body), members)
    result = look([path], dirs, keys=keys, revoked=revoked, shipped_floor=floor)
    assert not result.ok and result.status == dm.UNVERIFIED and result.rows == []
    assert not dirs.exists(), "nothing written: no state file, no database"


def test_the_network_path_and_the_pack_share_one_verification(tmp_path, dirs, monkeypatch):
    from tests.data_release_fakes import FakeRelease
    artifacts, members = pgp_nli()
    env = envelope(7, artifacts)
    calls = []
    real = dm.accept_envelope
    monkeypatch.setattr(dm, 'accept_envelope', lambda *a, **kw: calls.append(kw.get('write_floor', True)) or
                        real(*a, **kw))
    path = write_pack(tmp_path / 'GenizahSearch-data-7-databases.zip', env, members)
    assert look([path], dirs).ok
    release = FakeRelease()
    release.put(*env)
    online = dm.read_manifest(release.get, state_file=str(tmp_path / 'online.json'), keys=KEYS, revoked=(),
                              shipped_floor=0)
    assert online.status == dm.VERIFIED and online.manifest == look([path], dirs).pack.manifest
    assert calls == [False, True, False]                  # the pack checks the floor; the network writes it


def test_looking_at_a_newer_pack_does_not_raise_the_floor_until_install(tmp_path, dirs):
    state = data_state.state_path(str(dirs))
    data_state.accept_sequence(state, 5, 0)
    artifacts, members = pgp_nli()
    path = write_pack(tmp_path / 'GenizahSearch-data-9-databases.zip', envelope(9, artifacts), members)
    result = look([path], dirs)
    assert result.ok
    assert data_state.load_state(state)[0]['max_sequence'] == 5      # a cancelled look locks nothing out
    result.pack.accept(state, 0)                                       # Install
    assert data_state.load_state(state)[0]['max_sequence'] == 9


def test_two_files_of_different_lists_are_refused(tmp_path, dirs):
    artifacts, members = pgp_nli()
    a = write_pack(tmp_path / 'GenizahSearch-data-7-databases.zip', envelope(7, artifacts), members)
    b = write_pack(tmp_path / 'GenizahSearch-data-8-index.zip', envelope(8, artifacts), {})
    result = look([a, b], dirs)
    assert not result.ok and result.error.key == op.DIFFERENT_LISTS
    assert 'data-manifest-00000007' in result.detail and 'data-manifest-00000008' in result.detail


def test_a_file_that_is_not_a_zip_or_a_zip_without_a_list_is_not_a_pack(tmp_path, dirs):
    other = tmp_path / 'notes.zip'
    other.write_bytes(b'not a zip at all')
    result = look([other], dirs)
    assert not result.ok and result.error.key == op.NOT_A_PACK and 'notes.zip' in result.detail
    empty = tmp_path / 'empty.zip'
    op.write_zip(str(empty), [('README.txt', b'hello')])
    result = look([empty], dirs)
    assert not result.ok and result.error.key == op.NOT_A_PACK
    assert not look([], dirs).ok


def test_a_folder_with_a_list_works_as_a_zip_does(tmp_path, dirs):
    artifacts, members = pgp_nli()
    env = envelope(7, artifacts)
    picked = write_folder(tmp_path / 'release-copy', env, members)
    as_folder = look([picked], dirs)
    as_zip = look([write_pack(tmp_path / 'GenizahSearch-data-7-databases.zip', env, members)], dirs)
    assert as_folder.ok and as_zip.ok
    assert [(r.name, r.status, r.action) for r in as_folder.rows] == [(r.name, r.status, r.action) for r in as_zip.rows]
    assert by_name(as_folder)['pgp.db'].status == op.COMPLETE
    assert look([tmp_path / 'release-copy'], dirs).ok                   # the folder itself


# ── What the user chose: a folder of the pack files, or a zip of it ──


def two_packs(tmp_path):
    """The databases in two pack files of one list, in a folder of their own."""
    artifacts, members = pgp_nli()
    env = envelope(7, artifacts)
    folder = tmp_path / 'research data'
    folder.mkdir()
    names = sorted(members)
    first = write_pack(folder / 'GenizahSearch-data-7-databases-1of2.zip', env, {names[0]: members[names[0]]})
    second = write_pack(folder / 'GenizahSearch-data-7-databases-2of2.zip', env,
                        {n: members[n] for n in names[1:]})
    return folder, [first, second]


def test_a_folder_gives_its_pack_files_and_reads_as_they_do(tmp_path, dirs):
    folder, files = two_packs(tmp_path)
    (folder / 'notes.txt').write_text('not a pack')
    assert op.expand([str(folder)], str(tmp_path / 'scratch')) == [str(p) for p in files]
    assert look(op.expand([str(folder)], str(tmp_path / 'scratch')), dirs).ok
    # One level down too: the folder a USB drive holds them in.
    outer = tmp_path / 'usb'
    outer.mkdir()
    (folder).rename(outer / 'research data')
    assert [os.path.basename(p) for p in op.expand([str(outer)], str(tmp_path / 'scratch'))] == [
        'GenizahSearch-data-7-databases-1of2.zip', 'GenizahSearch-data-7-databases-2of2.zip']


def test_a_folder_without_pack_files_is_refused_by_name_and_a_release_folder_is_kept(tmp_path, dirs):
    empty = tmp_path / 'holiday photos'
    empty.mkdir()
    with pytest.raises(op.PackError) as e:
        op.expand([str(empty)], str(tmp_path / 'scratch'))
    assert e.value.key == op.NO_PACK_FILES and 'holiday photos' in str(e.value)
    artifacts, members = pgp_nli()
    release = write_folder(tmp_path / 'release-copy', envelope(7, artifacts), members)
    folder = os.path.dirname(release)
    assert op.expand([folder], str(tmp_path / 'scratch')) == [folder]     # read as published


def test_a_zip_of_the_folder_is_unpacked_beside_the_data_and_reads_as_the_files_do(tmp_path, dirs):
    folder, files = two_packs(tmp_path)
    zipped = tmp_path / 'research data.zip'
    with zipfile.ZipFile(zipped, 'w', zipfile.ZIP_DEFLATED) as zf:     # as Windows' "Compressed folder"
        for f in files:
            zf.write(f, 'research data/' + os.path.basename(f))
    scratch = tmp_path / 'data' / op.UNPACK_DIRNAME
    scratch.mkdir(parents=True)
    (scratch / 'left from before.zip').write_bytes(b'x')
    told = []
    got = op.expand([str(zipped)], str(scratch), on_unpack=told.append)
    assert told == ['research data.zip']
    assert not (scratch / 'left from before.zip').exists()                              # emptied first
    assert sorted(os.path.basename(p) for p in got) == ['GenizahSearch-data-7-databases-1of2.zip',
                                                        'GenizahSearch-data-7-databases-2of2.zip']
    assert [open(p, 'rb').read() for p in got] == [open(f, 'rb').read() for f in files]
    assert look(got, dirs).ok
    # A pack file itself is read as it is, never unpacked; so is anything else, for look to judge.
    assert op.expand([str(files[0])], str(scratch)) == [str(files[0])]
    other = tmp_path / 'notes.zip'
    other.write_bytes(b'not a zip at all')
    assert op.expand([str(other)], str(scratch)) == [str(other)]


def test_two_zips_chosen_together_both_stay_readable(tmp_path, dirs):
    """Codex on #260: the second zip's unpacking emptied the folder the first had been unpacked
    into, and the whole choice was refused."""
    folder, files = two_packs(tmp_path)
    zips = []
    for n, f in enumerate(files, 1):
        z = tmp_path / f'part {n}.zip'
        with zipfile.ZipFile(z, 'w') as zf:
            zf.write(f, os.path.basename(f))
        zips.append(str(z))
    got = op.expand(zips, str(tmp_path / 'scratch'))
    assert len(got) == 2 and all(os.path.isfile(p) for p in got)
    assert look(got, dirs).ok


def test_a_zip_too_big_for_the_disk_is_refused_before_anything_is_written(tmp_path, dirs):
    folder, files = two_packs(tmp_path)
    zipped = tmp_path / 'research data.zip'
    with zipfile.ZipFile(zipped, 'w') as zf:
        for f in files:
            zf.write(f, os.path.basename(f))
    scratch = tmp_path / 'scratch'
    with pytest.raises(op.PackError) as e:
        op.expand([str(zipped)], str(scratch), free=lambda folder: 10)
    assert e.value.key == op.UNPACK_SPACE and 'research data.zip' in str(e.value)
    assert not scratch.exists()


# ── What the files hold, against what is installed ──────────────────


def put(data, name, body):
    s = dc.spec(name)
    path = data / s.subdir / s.name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(body)
    return path


def test_each_artifact_reads_complete_incomplete_newer_or_not_in_these_files(tmp_path, dirs):
    pgp, pgp_members = db_entry('pgp.db', PGP, '2.0.0', parts=2, subdir='pgp_data')
    nli, nli_members = db_entry('nli_crossref.db', NLI, '1.5.0', subdir='nli_data')
    fgp, fgp_members = db_entry('fgp_transcriptions.db', db_bytes('3.0.0'), '3.0.0', subdir='fgp_data')
    fjms, fjms_members = db_entry('fjms_enrichment.db', db_bytes('5.0.0'), '5.0.0', subdir='fist_data')
    cat, cat_members = db_entry('catalog_text.db', db_bytes('1'), '1.0', subdir='catalog_data')
    cat['app'] = '>=99'
    vs, _vs_members = db_entry('visual_similarity.db', db_bytes('1.0'), '1.0', subdir='fist_data')
    artifacts = {'pgp.db': pgp, 'nli_crossref.db': nli, 'fgp_transcriptions.db': fgp,
                 'fjms_enrichment.db': fjms, 'catalog_text.db': cat, 'visual_similarity.db': vs}
    put(dirs, 'nli_crossref.db', db_bytes('1.4.0'))                    # older: update
    put(dirs, 'fgp_transcriptions.db', db_bytes('3.0.0'))              # the same: repair, unticked
    put(dirs, 'fjms_enrichment.db', db_bytes('6.0.0'))                 # newer installed
    first, second = sorted(pgp_members)
    readme = op.readme_text(7, 'databases', [('GenizahSearch-data-7-databases-1of2.zip', [first]),
                                             ('GenizahSearch-data-7-databases-2of2.zip', [second])])
    path = write_pack(tmp_path / 'GenizahSearch-data-7-databases-1of2.zip', envelope(7, artifacts),
                      {first: pgp_members[first], **nli_members, **fgp_members, **fjms_members, **cat_members},
                      readme=readme)
    rows = by_name(look([path], dirs))
    assert rows['pgp.db'].status == op.INCOMPLETE and rows['pgp.db'].missing_part == 2
    assert rows['pgp.db'].holder == 'GenizahSearch-data-7-databases-2of2.zip' and not rows['pgp.db'].checked
    assert (rows['nli_crossref.db'].status, rows['nli_crossref.db'].action) == (op.COMPLETE, dc.UPDATE)
    assert rows['nli_crossref.db'].checked
    assert (rows['fgp_transcriptions.db'].status, rows['fgp_transcriptions.db'].action) == (op.COMPLETE, dc.REPAIR)
    assert not rows['fgp_transcriptions.db'].checked
    assert rows['fjms_enrichment.db'].status == op.NEWER_INSTALLED
    assert rows['catalog_text.db'].status == op.NOT_FOR_APP and '>=99' in rows['catalog_text.db'].detail
    assert rows['visual_similarity.db'].status == op.NOT_IN_FILES
    assert 'main-index' not in rows                                     # not in the list: not listed


# ── Which members are ever opened ───────────────────────────────────


def test_a_dotdot_or_absolute_member_is_never_opened(tmp_path, dirs, monkeypatch):
    artifacts, members = pgp_nli()
    evil = {'../evil.db': b'x' * 10, '/abs/evil.db': b'y' * 10, 'C:\\evil.db': b'z' * 10}
    # A list naming a part whose asset name is not a plain file name gets no part at all.
    artifacts['visual_similarity.db'] = dict(artifacts['nli_crossref.db'], parts=[
        {'url': DOWNLOAD + '..', 'bytes': 10, 'sha256': sha(b'x' * 10)}])
    path = write_pack(tmp_path / 'GenizahSearch-data-7-databases.zip', envelope(7, artifacts), {**members, **evil})
    opened = []
    real_open = zipfile.ZipFile.open
    monkeypatch.setattr(zipfile.ZipFile, 'open', lambda self, name, *a, **kw: opened.append(
        name if isinstance(name, str) else name.filename) or real_open(self, name, *a, **kw))
    result = look([path], dirs)
    assert result.ok and by_name(result)['visual_similarity.db'].status == op.NOT_IN_FILES
    for url in (DOWNLOAD + '..', DOWNLOAD + '%2e%2e', 'https://github.com/gershuni/GenizahSearch/releases/download/x/evil.db',
                DOWNLOAD + 'evil.db'):
        with pytest.raises(op.PackReadError):
            result.pack.get(url)
    resp = result.pack.get(artifacts['pgp.db']['parts'][0]['url'])
    assert b''.join(resp.iter_content(1000)) == PGP
    resp.close()
    assert set(opened) <= {'data-manifest-00000007.signed.json', *members}
    assert not any('evil' in name for name in opened)
    assert not any('evil' in f for _root, _dirs, files in os.walk(tmp_path) for f in files)


def corrupt_member(path, name):
    """Flip one byte of ``name``'s stored data inside the zip: its CRC no longer matches."""
    with zipfile.ZipFile(path) as zf:
        info = zf.getinfo(name)
    with open(path, 'r+b') as f:
        f.seek(info.header_offset + 26)
        n, m = int.from_bytes(f.read(2), 'little'), int.from_bytes(f.read(2), 'little')
        at = info.header_offset + 30 + n + m + info.file_size // 2
        f.seek(at)
        byte = f.read(1)
        f.seek(at)
        f.write(bytes([byte[0] ^ 0xFF]))


def test_a_crc_error_is_a_read_error_not_a_network_one(tmp_path, dirs):
    artifacts, members = pgp_nli()
    path = write_pack(tmp_path / 'GenizahSearch-data-7-databases.zip', envelope(7, artifacts), members)
    corrupt_member(path, 'pgp.db-2.0.0')
    result = look([path], dirs)
    resp = result.pack.get(artifacts['pgp.db']['parts'][0]['url'])
    with pytest.raises(op.PackReadError, match='CRC'):
        b''.join(resp.iter_content(4096))
    import requests
    assert not issubclass(op.PackReadError, (requests.RequestException, OSError))


def test_the_readme_prints_a_credit_of_several_lines_whole_and_once():
    from shared.export_utils import MIDRASH_CORPUS_ATTRIBUTION, MIDRASH_INLINE_CITATION
    att = {'text': MIDRASH_CORPUS_ATTRIBUTION.strip(), 'license': 'CC BY 4.0',
           'url': 'https://doi.org/10.5281/zenodo.17734473'}
    text = op.readme_text(7, 'corpus', [('GenizahSearch-data-7-corpus.zip', ['t.part001'])],
                          [('Transcriptions (MiDRASH)', att)])
    assert "  Transcriptions (MiDRASH):" in text
    assert f"    Citation: {MIDRASH_INLINE_CITATION}" in text
    assert "    Licence: CC BY 4.0 (https://creativecommons.org/licenses/by/4.0/)" in text
    assert text.count('zenodo.17734473') == 1                # in the citation, not again after it
    assert '(CC BY 4.0)' not in text                         # the licence is in the text already
    assert op.readme_holders(text) == {'t.part001': 'GenizahSearch-data-7-corpus.zip'}


def test_the_readme_names_the_files_and_the_attribution_in_both_languages():
    text = op.readme_text(7, 'index', [('GenizahSearch-data-7-index-1of2.zip', ['a.part001']),
                                       ('GenizahSearch-data-7-index-2of2.zip', ['a.part002', 'a.part003'])],
                          [('Search index', {'text': 'MiDRASH Automatic Transcriptions', 'license': 'CC BY 4.0',
                                             'url': 'https://doi.org/10.5281/zenodo.17734473'})])
    assert 'From a folder or zip file...' in text and 'מתיקייה או מקובץ zip...' in text
    assert 'שמרו את כל הקבצים' in text and 'שימו את הקבצים' in text       # plural, as the app's page
    assert 'CC BY 4.0' in text and 'zenodo.17734473' in text
    assert op.readme_holders(text) == {'a.part001': 'GenizahSearch-data-7-index-1of2.zip',
                                       'a.part002': 'GenizahSearch-data-7-index-2of2.zip',
                                       'a.part003': 'GenizahSearch-data-7-index-2of2.zip'}


def test_the_names_and_the_folder_beside_the_program(tmp_path):
    assert op.pack_name(17, 'index') == 'GenizahSearch-data-17-index.zip'
    assert op.pack_name(17, 'databases', 2, 3) == 'GenizahSearch-data-17-databases-2of3.zip'
    assert all(op.PACK_RE.match(op.pack_name(3, s, 1, 2)) for s in op.SETS)
    assert {op.set_of(s) for s in dc.SPECS} == set(op.SETS)
    assert op.set_of(dc.spec('visual_similarity.db')) == 'visual' and op.set_of(dc.spec('pgp.db')) == 'databases'
    (tmp_path / 'GenizahSearch-data-3-index.zip').write_bytes(b'x')
    (tmp_path / 'other.zip').write_bytes(b'x')
    assert op.beside_packs(str(tmp_path)) == [str(tmp_path / 'GenizahSearch-data-3-index.zip')]
    assert op.beside_packs(str(tmp_path / 'none')) == []
    from shared.config import Config
    assert op.beside_dir() == os.path.join(Config.BASE_DIR, 'data-packs')
    assert op.PACK_LIMIT < 2 * 1024 ** 3 and dm.PART_LIMIT < op.PACK_LIMIT


# ── Installing (gui: the download code's own runs) ──────────────────


@pytest.fixture
def qt(tmp_path, monkeypatch, dirs):
    """Qt, English, threads on the caller's thread, the network refused, the program's index
    folder and catalogue in the temporary folder."""
    import requests
    from PyQt6.QtWidgets import QApplication
    QApplication.instance() or QApplication(sys.argv)
    import genizah_core
    from desktop import data_update as du
    from desktop import first_run_data as fr
    from desktop import index_download as idl
    from desktop import offline_pack as dop
    from shared import data_http, data_signing_keys
    from shared.config import Config
    monkeypatch.setattr(genizah_core, 'CURRENT_LANG', 'en')
    monkeypatch.setattr(data_signing_keys, 'KEYS', KEYS)          # this build pins the test key
    monkeypatch.setattr(data_signing_keys, 'REVOKED', frozenset())
    monkeypatch.setattr(data_signing_keys, 'MIN_MANIFEST_SEQUENCE', 0)
    errors = []
    monkeypatch.setattr(sys, 'excepthook', lambda *a: errors.append(a))
    from desktop import passage_download as pd
    for cls in (du.SidecarDownloadThread, idl.IndexDownloadThread, dop.LookThread, pd.PassageDownloadThread):
        monkeypatch.setattr(cls, 'start', lambda self: self.run())
    network = []

    def refused(*a, **kw):
        network.append(a)
        raise AssertionError(f"the network was asked: {a}")
    monkeypatch.setattr(data_http, 'get', refused)
    monkeypatch.setattr(requests.Session, 'request', refused)
    monkeypatch.setattr(du, 'release_sidecar_handles', lambda on_reset=None: None)

    def inspect(name, data_dir):
        s = dc.spec(name)
        path = os.path.join(data_dir, s.subdir, s.name)
        if os.path.isfile(path):
            return du.InstalledFile(present=True, version=du.file_version(path), source=du.DOWNLOADED, path=path)
        return du.InstalledFile()
    monkeypatch.setattr(du, 'inspect_installed', inspect)
    index = tmp_path / 'Index'
    monkeypatch.setattr(Config, 'INDEX_DIR', str(index))
    monkeypatch.setattr(Config, 'BROWSE_MAP', str(index / 'browse_map.pkl'))
    monkeypatch.setattr(Config, 'FILE_V8', str(tmp_path / 'no' / 'Transcriptions.txt'))
    restarts = []
    monkeypatch.setattr(fr, 'offer_restart', lambda win, parent=None, ask=None: restarts.append(parent) or False)

    class Q:
        pass
    q = Q()
    q.du, q.fr, q.idl, q.dop, q.network, q.restarts, q.index = du, fr, idl, dop, network, restarts, index
    yield q
    assert not errors, errors
    assert not network, network


def window():
    from PyQt6.QtCore import pyqtSignal
    from PyQt6.QtWidgets import QPushButton, QWidget

    from desktop import passage_lifecycle as pl
    from desktop.index_rebuild_bar import IndexRebuildBar

    class Searcher:
        def __init__(self):
            self.calls = []

        def close_index(self):
            self.calls.append('close')

        def reload_index(self):
            self.calls.append('reload')

        def browse_map_replaced(self):
            self.calls.append('browse_map')

    from tests.passing_messages import SaysInPassing

    class Window(SaysInPassing, QWidget):
        _passage_release_requested = pyqtSignal(int)

        def __init__(self):
            super().__init__()
            self.searcher = Searcher()
            self.btn_search, self.btn_comp_run = QPushButton(), QPushButton()
            self.index_rebuild_bar = IndexRebuildBar()
            self.available = []
            self.built = []

        def _index_readers_busy(self):
            return []

        def _index_build_running(self):
            return False

        def _set_search_available(self, on):
            self.available.append(on)

        def _show_index_format(self):
            pass

        def run_indexing(self):
            self.built.append(1)

        # The letter-level release seam; the thread runs on this thread here, so it closes in place.
        def _passage_release_seam(self, generation):
            return self._on_passage_release_requested(generation)

        def _on_passage_release_requested(self, generation):
            return pl.close_passage_state(int(generation))
    return Window()


def installed(data, name):
    s = dc.spec(name)
    path = data / s.subdir / s.name
    return path.read_bytes() if path.exists() else None


@pytest.mark.gui
def test_a_pack_installs_the_bytes_the_online_path_installs_and_records_the_sequence(tmp_path, dirs, qt):
    artifacts, members = pgp_nli(parts_pgp=3)
    path = write_pack(tmp_path / 'GenizahSearch-data-7-databases.zip', envelope(7, artifacts), members)
    dlg = qt.dop.PackDialog(None, [path], data_dir=str(dirs))
    dlg.look_now()
    assert dlg.btn_install.isEnabled()
    dlg.btn_install.click()
    assert dlg.install.done and dlg.install.states == {'pgp.db': qt.du.REPLACED, 'nli_crossref.db': qt.du.REPLACED}
    from_pack = {n: installed(dirs, n) for n in ('pgp.db', 'nli_crossref.db')}
    assert from_pack == {'pgp.db': PGP, 'nli_crossref.db': NLI}
    state = data_state.load_state(data_state.state_path(str(dirs)))[0]
    assert state['max_sequence'] == 7 and state['installed']['pgp.db'] == {'version': '2.0.0', 'sha256': sha(PGP),
                                                                           'sequence': 7}
    # The same entry downloaded: the same bytes.
    online = tmp_path / 'online'
    files = {p['url']: members[op.part_name(p['url'])] for e in artifacts.values() for p in e['parts']}

    class Resp:
        def __init__(self, body):
            self.body, self.status_code, self.headers = body, 200, {'content-length': str(len(body))}

        def raise_for_status(self):
            pass

        def iter_content(self, chunk_size=None):
            yield self.body

        def close(self):
            pass
    item = qt.du.UpdateItem.from_dict(dm.parse_offer('pgp.db', artifacts['pgp.db'], sequence=7).as_update('pgp_data', ''))
    qt.du.fetch_verified(item, str(online), get=lambda url, **kw: Resp(files[url]))
    assert online.read_bytes() == from_pack['pgp.db']
    assert dlg.status.text() == "The research data from the files is installed."
    assert qt.restarts == [dlg]                                   # missing databases went in: restart?


@pytest.mark.gui
def test_a_zip_of_the_folder_installs_as_the_files_do_and_what_it_unpacked_goes_when_the_window_closes(
        tmp_path, dirs, qt):
    """"Choose a zip file..." with a zip of the folder the pack files were saved in: unpacked beside
    the data in the window's reading thread (it says so), read, installed, and the unpacked copies
    removed when the window closes."""
    folder, files = two_packs(tmp_path)
    zipped = tmp_path / 'research data.zip'
    with zipfile.ZipFile(zipped, 'w', zipfile.ZIP_DEFLATED) as zf:
        for f in files:
            zf.write(f, 'research data/' + os.path.basename(f))
    win = window()
    dlg = qt.dop.install_from_file(win, pick=lambda parent: [str(zipped)], data_dir=str(dirs))
    root = dirs / op.UNPACK_DIRNAME
    assert dlg.result_look is not None and dlg.result_look.ok, dlg.refusal
    assert {r.name for r in dlg.selected()} == {'pgp.db', 'nli_crossref.db'}
    assert os.path.dirname(dlg.scratch) == str(root)          # the window's own folder
    assert len([f for _d, _s, fs in os.walk(dlg.scratch) for f in fs]) == 2
    dlg.start_install()
    assert installed(dirs, 'pgp.db') and installed(dirs, 'nli_crossref.db')
    dlg.close()
    assert not os.path.exists(dlg.scratch) and not root.exists()


@pytest.mark.gui
def test_two_pack_windows_open_together_never_remove_each_others_files(tmp_path, dirs, qt):
    """Codex on #260: one unpack folder for every window, so closing one removed what the other
    was reading. Each window has its own; a folder a crash left goes when it is days old."""
    folder, files = two_packs(tmp_path)
    zipped = tmp_path / 'research data.zip'
    with zipfile.ZipFile(zipped, 'w') as zf:
        for f in files:
            zf.write(f, os.path.basename(f))
    root = dirs / op.UNPACK_DIRNAME
    stale = root / 'left by a crash'
    stale.mkdir(parents=True)
    old = __import__('time').time() - qt.dop.UNPACK_STALE_S - 60
    os.utime(stale, (old, old))
    win = window()
    first = qt.dop.install_from_file(win, pick=lambda parent: [str(zipped)], data_dir=str(dirs))
    assert not stale.exists()
    second = qt.dop.install_from_file(win, pick=lambda parent: [str(zipped)], data_dir=str(dirs))
    assert first.scratch != second.scratch and first.result_look.ok and second.result_look.ok
    second.close()
    assert not os.path.exists(second.scratch) and os.path.isdir(first.scratch)
    first.start_install()
    assert installed(dirs, 'pgp.db') and installed(dirs, 'nli_crossref.db')
    first.close()
    assert not root.exists()


@pytest.mark.gui
def test_a_member_with_other_bytes_fails_that_artifact_only_and_the_installed_file_stays(tmp_path, dirs, qt):
    artifacts, members = pgp_nli()
    before = db_bytes('1.0.0', tag='before ')
    put(dirs, 'pgp.db', before)
    other = bytearray(members['pgp.db-2.0.0'])
    other[-1] ^= 0xFF                                            # the same size, other bytes
    members['pgp.db-2.0.0'] = bytes(other)
    path = write_pack(tmp_path / 'GenizahSearch-data-7-databases.zip', envelope(7, artifacts), members)
    dlg = qt.dop.PackDialog(None, [path], data_dir=str(dirs))
    dlg.look_now()
    dlg.btn_install.click()
    assert dlg.install.states == {'pgp.db': qt.du.FAILED, 'nli_crossref.db': qt.du.REPLACED}
    assert 'checksum' in dlg.install.reasons['pgp.db']
    assert installed(dirs, 'pgp.db') == before and installed(dirs, 'nli_crossref.db') == NLI
    assert not (dirs / 'pgp_data' / 'pgp.db.tmp').exists()
    assert dlg.status.text() == "Some of the research data could not be installed from the files."
    assert dlg.states['pgp.db'].text().startswith("Failed — ")


@pytest.mark.gui
def test_a_crc_error_in_the_run_reads_could_not_be_read(tmp_path, dirs, qt):
    artifacts, members = pgp_nli()
    path = write_pack(tmp_path / 'GenizahSearch-data-7-databases.zip', envelope(7, artifacts), members)
    corrupt_member(path, 'pgp.db-2.0.0')
    dlg = qt.dop.PackDialog(None, [path], data_dir=str(dirs))
    dlg.look_now()
    dlg.btn_install.click()
    reason = dlg.install.reasons['pgp.db']
    assert reason.startswith("The file could not be read: GenizahSearch-data-7-databases.zip") and 'CRC' in reason
    assert 'Network' not in reason and 'download' not in reason.lower()
    assert dlg.install.states['nli_crossref.db'] == qt.du.REPLACED


@pytest.mark.gui
def test_the_run_says_installing_from_the_file():
    from PyQt6.QtWidgets import QApplication
    QApplication.instance() or QApplication(sys.argv)
    import genizah_core
    from desktop import data_update as du
    genizah_core.CURRENT_LANG = 'en'
    item = du.UpdateItem(name='pgp.db', subdir='pgp_data', url='', state=du.DOWNLOADING)
    dlg = du.DataUpdateDialog(None, [item], from_file=True)
    dlg.show_current(item)
    assert dlg.current.text() == "Installing PGP documents from the file (1 of 1)..."
    assert du.DataUpdateDialog(None, [item]).current.text() == "Preparing..."
    assert du.current_text(item, 1, 1) == "Downloading PGP documents (1 of 1)..."


# ── The index ───────────────────────────────────────────────────────


@pytest.fixture(scope='module')
def index_package(tmp_path_factory):
    from shared import index_package as ip
    from tests.index_build_fixture import build_index
    base = tmp_path_factory.mktemp('pack-index')
    index_dir, corpus, libs = build_index(base / 'built')
    out = base / 'out'
    entry = ip.pack(index_dir, str(out), corpus=corpus, libraries_csv=libs, version='1.0', tag='index-1.0',
                    level=3, limit=3000, log=lambda *a: None)
    files = {op.part_name(p['url']): (out / op.part_name(p['url'])).read_bytes() for p in entry['parts']}
    return {'entry': entry, 'files': files, 'libs': libs}


@pytest.fixture
def libraries(index_package, monkeypatch):
    from shared.config import Config
    monkeypatch.setattr(Config, 'LIBRARIES_CSV', index_package['libs'])


@pytest.mark.gui
def test_an_index_part_from_a_pack_is_hashed_by_fetch_part_before_anything_is_unpacked(
        tmp_path, dirs, qt, index_package, libraries, monkeypatch):
    from shared import index_package as ip
    files = dict(index_package['files'])
    first = sorted(files)[0]
    other = bytearray(files[first])
    other[0] ^= 0xFF                                             # the same size, other bytes
    files[first] = bytes(other)
    artifacts = {'main-index': index_package['entry']}
    path = write_pack(tmp_path / 'GenizahSearch-data-7-index.zip', envelope(7, artifacts), files)
    unpacked = []
    monkeypatch.setattr(ip, 'extract', lambda *a, **kw: unpacked.append(a))
    win = window()
    dlg = qt.dop.PackDialog(win, [path], data_dir=str(dirs), index_dir=str(qt.index))
    dlg.look_now()
    assert by_name(dlg.result_look)['main-index'].action == dc.DOWNLOAD
    dlg.btn_install.click()
    assert dlg.install.states['main-index'] == qt.du.FAILED
    assert 'does not match' in dlg.install.reasons['main-index'] and unpacked == []
    assert not (qt.index / 'tantivy_db').exists()


@pytest.mark.gui
def test_the_index_installs_from_a_pack_and_is_swapped_in(tmp_path, dirs, qt, index_package, libraries):
    from shared import index_package as ip
    artifacts = {'main-index': index_package['entry']}
    path = write_pack(tmp_path / 'GenizahSearch-data-7-index.zip', envelope(7, artifacts), index_package['files'])
    win = window()
    dlg = qt.dop.PackDialog(win, [path], data_dir=str(dirs), index_dir=str(qt.index))
    dlg.look_now()
    dlg.btn_install.click()
    assert dlg.install.states == {'main-index': qt.du.REPLACED}, dlg.install.reasons
    source = json.loads((qt.index / 'tantivy_db' / ip.SOURCE_FILE).read_text())
    assert source['source'] == 'downloaded' and source['version'] == '1.0' and source['sequence'] == 7
    assert win.searcher.calls == ['close', 'reload', 'browse_map'] and win.available == [True]
    assert qt.restarts == []                                      # the index needs no restart


@pytest.fixture(scope='module')
def letter_package(tmp_path_factory):
    from tests import passage_package_fixture as fx
    return fx.package(str(tmp_path_factory.mktemp('pack-letter')))


@pytest.fixture
def passage_slot():
    from desktop import passage_lifecycle as pl
    pl.close_passage_state()
    yield pl
    pl.close_passage_state()


@pytest.mark.gui
def test_the_letter_level_index_installs_from_its_own_pack_and_is_swapped_in(tmp_path, dirs, qt, letter_package,
                                                                            passage_slot):
    from shared import passage_package as pp
    artifacts = {pp.NAME: letter_package['entry']}
    path = write_pack(tmp_path / 'GenizahSearch-data-7-letter-level.zip', envelope(7, artifacts),
                      letter_package['files'])
    dlg = qt.dop.PackDialog(window(), [path], data_dir=str(dirs), index_dir=str(qt.index))
    dlg.look_now()
    assert by_name(dlg.result_look)[pp.NAME].action == dc.DOWNLOAD and dlg.checks[pp.NAME].isChecked()
    dlg.btn_install.click()
    assert dlg.install.states == {pp.NAME: qt.du.REPLACED}, dlg.install.reasons
    live = qt.index / 'passage_index' / pp.LIVE_DIRNAME
    assert pp.source_record(str(live))['sequence'] == 7 and passage_slot.passage_available()
    disk = dc.inspect_artifact(dc.spec(pp.NAME), index_dir=str(qt.index))
    assert (disk.status, disk.source, disk.version) == (dc.INSTALLED, dc.DOWNLOADED, '2026.12.7')
    assert qt.restarts == []                                      # the index needs no restart


@pytest.mark.gui
def test_a_letter_level_index_of_another_layout_is_not_for_this_version(tmp_path, dirs, qt, letter_package):
    from shared import passage_package as pp
    entry = dict(letter_package['entry'], layout=dict(letter_package['entry']['layout'], layout_version=99))
    path = write_pack(tmp_path / 'GenizahSearch-data-7-letter-level.zip', envelope(7, {pp.NAME: entry}),
                      letter_package['files'])
    row = by_name(look([path], dirs))[pp.NAME]
    assert row.status == op.NOT_FOR_APP and 'another layout' in row.detail


@pytest.mark.gui
def test_replacing_an_index_built_here_asks_first_and_keeping_it_installs_nothing(
        tmp_path, dirs, qt, index_package, libraries, monkeypatch):
    """An index built here may hold the V0.7 pages the packed one lacks: Repair is not ticked,
    and ticking it asks before anything is replaced."""
    db = qt.index / 'tantivy_db'
    db.mkdir(parents=True)
    (db / 'meta.json').write_text('{}')
    (db / 'index_provenance.json').write_text(json.dumps(
        {'corpus': [{'name': 'Transcriptions.txt'}, {'name': dc.V07_CORPUS_NAME}]}))
    artifacts = {'main-index': index_package['entry']}
    path = write_pack(tmp_path / 'GenizahSearch-data-7-index.zip', envelope(7, artifacts), index_package['files'])
    asked, answer = [], [False]
    monkeypatch.setattr(qt.dop.data_manager, 'confirm_replace_index',
                        lambda parent, disk: asked.append(dc.replacing_built_index(disk)) or answer[0])
    dlg = qt.dop.PackDialog(window(), [path], data_dir=str(dirs), index_dir=str(qt.index))
    dlg.look_now()
    assert by_name(dlg.result_look)['main-index'].action == dc.REPAIR
    assert not dlg.checks['main-index'].isChecked()
    dlg.checks['main-index'].setChecked(True)
    dlg.btn_install.click()
    assert asked == [dc.REPLACE_BUILT_V07]
    assert dlg.install is None and not dlg.checks['main-index'].isChecked()     # kept, and unticked
    assert not (db / 'index_source.json').exists()
    dlg.checks['main-index'].setChecked(True)
    answer[0] = True
    dlg.btn_install.click()
    assert len(asked) == 2 and dlg.install.states == {'main-index': qt.du.REPLACED}, dlg.install.reasons
    assert json.loads((db / 'index_source.json').read_text())['source'] == 'downloaded'


# ── The first start, with pack files beside the program ─────────────


def full_pack(tmp_path, folder, index_package, key=(KEY_ID, KEY), drop=()):
    """Every recommended artifact, as Setup copies it beside the program: an index set and a
    databases set, minus the parts named in ``drop``."""
    artifacts, members = {'main-index': index_package['entry']}, {}
    for s in dc.recommended_specs(kind=dc.SQLITE):
        entry, parts = db_entry(s.name, artifact_bytes(s.name, '1.0.0'), '1.0.0', subdir=s.subdir)
        artifacts[s.name], members = entry, {**members, **parts}
    env = envelope(7, artifacts, key=key)
    os.makedirs(folder, exist_ok=True)
    index_files = {n: b for n, b in index_package['files'].items() if n not in drop}
    write_pack(os.path.join(folder, 'GenizahSearch-data-7-index.zip'), env, index_files)
    write_pack(os.path.join(folder, 'GenizahSearch-data-7-databases.zip'), env,
               {n: b for n, b in members.items() if n not in drop})
    return artifacts


@pytest.fixture
def first_run(tmp_path, qt, monkeypatch, libraries):
    boxes = []

    def box(b):
        boxes.append(b)
        b.btn_later.click()
    return boxes, box


@pytest.mark.gui
def test_pack_files_beside_the_program_install_without_a_click_or_the_network(tmp_path, dirs, qt, first_run,
                                                                              index_package):
    boxes, box = first_run
    packs = tmp_path / 'app' / 'data-packs'
    full_pack(tmp_path, packs, index_package)
    win = window()
    shown = []
    answer = qt.fr.offer_setup(win, run_box=box, packs_dir=str(packs),
                               run_packs=lambda dlg: (shown.append(dlg), dlg.look_now()))
    assert answer == qt.fr.PACKS and boxes == []                  # no first-run box, no question
    dlg = shown[0]
    assert dlg.auto and dlg.result() == dlg.DialogCode.Accepted and not dlg.btn_install.isVisible()
    for s in dc.recommended_specs(kind=dc.SQLITE):
        assert installed(dirs, s.name) == artifact_bytes(s.name, '1.0.0')
    assert (qt.index / 'tantivy_db').is_dir() and win.available[-1] is True
    assert len(qt.restarts) == 1                                  # databases went in: the restart question
    assert not packs.exists(), "everything went in: the copies Setup made are deleted"


def test_only_the_newest_generation_beside_the_program_is_used():
    names = ['GenizahSearch-data-6-databases.zip', 'GenizahSearch-data-7-index-1of2.zip',
             'GenizahSearch-data-7-index-2of2.zip', 'GenizahSearch-data-7-databases.zip', 'notes.txt']
    paths = [os.path.join('packs', n) for n in names]
    assert op.newest_generation(paths) == sorted(p for p in paths if "-7-" in p)
    assert op.newest_generation([]) == []


@pytest.mark.gui
def test_an_earlier_releases_packs_beside_the_program_do_not_block_the_new_ones(tmp_path, dirs, qt, first_run,
                                                                                index_package):
    """Setup copies each release's packs beside the program, and a standard user may not delete
    an earlier release's from Program Files: with both generations there, the newest installs
    (together they held different lists, and every file was refused)."""
    boxes, box = first_run
    packs = tmp_path / 'app' / 'data-packs'
    artifacts = full_pack(tmp_path, packs, index_package)
    older = {n: e for n, e in artifacts.items() if n != 'main-index'}
    write_pack(os.path.join(packs, 'GenizahSearch-data-6-databases.zip'), envelope(6, older), {})
    shown = []
    win = window()
    answer = qt.fr.offer_setup(win, run_box=box, packs_dir=str(packs),
                               run_packs=lambda dlg: (shown.append(dlg), dlg.look_now()))
    assert answer == qt.fr.PACKS and boxes == []
    assert [os.path.basename(p) for p in shown[0].paths] == ['GenizahSearch-data-7-databases.zip',
                                                             'GenizahSearch-data-7-index.zip']
    for s in dc.recommended_specs(kind=dc.SQLITE):
        assert installed(dirs, s.name) == artifact_bytes(s.name, '1.0.0')


@pytest.mark.gui
def test_pack_files_that_do_not_verify_say_so_and_the_first_run_box_follows(tmp_path, dirs, qt, first_run,
                                                                           index_package):
    boxes, box = first_run
    packs = tmp_path / 'app' / 'data-packs'
    _id, other, _ = new_key(KEY_ID)
    full_pack(tmp_path, packs, index_package, key=(KEY_ID, other))
    shown = []

    def run_packs(dlg):
        shown.append(dlg)
        dlg.look_now()
        assert dlg.isVisible() is False and dlg.btn_close.text() == "Close"
    win = window()
    assert qt.fr.offer_setup(win, run_box=box, packs_dir=str(packs), run_packs=run_packs) == qt.fr.LATER
    assert "could not be verified" in shown[0].status.text() and shown[0].install is None
    assert len(boxes) == 1 and boxes[0].index_absent                # the normal box, for everything
    assert sorted(os.listdir(packs)) == ['GenizahSearch-data-7-databases.zip', 'GenizahSearch-data-7-index.zip']
    assert not dirs.exists() or not any(dirs.rglob('*.db'))
    assert qt.restarts == []


@pytest.mark.gui
def test_a_partial_pack_installs_what_is_complete_and_the_box_offers_the_rest(tmp_path, dirs, qt, first_run,
                                                                              index_package):
    boxes, box = first_run
    packs = tmp_path / 'app' / 'data-packs'
    second_part = sorted(index_package['files'])[1]
    full_pack(tmp_path, packs, index_package, drop={second_part})
    shown = []
    win = window()
    answer = qt.fr.offer_setup(win, run_box=box, packs_dir=str(packs),
                               run_packs=lambda dlg: (shown.append(dlg), dlg.look_now()))
    rows = by_name(shown[0].result_look)
    assert rows['main-index'].status == op.INCOMPLETE and rows['main-index'].missing_part == 2
    for s in dc.recommended_specs(kind=dc.SQLITE):
        assert installed(dirs, s.name) is not None
    assert not (qt.index / 'tantivy_db').exists()
    assert answer == qt.fr.LATER and len(boxes) == 1 and boxes[0].index_absent and boxes[0].absent == []
    assert len(qt.restarts) == 1
    assert len(os.listdir(packs)) == 2, "not everything went in: the files stay for another try"
    assert "incomplete: part 2 is in another file of this pack" in shown[0].states['main-index'].text()


# ── Not enough room to unpack: the window can move the data (data location, board 9) ──

def _zipped_packs(tmp_path):
    _folder, files = two_packs(tmp_path)
    zipped = tmp_path / 'research data.zip'
    with zipfile.ZipFile(zipped, 'w') as zf:
        for f in files:
            zf.write(f, os.path.basename(f))
    return str(zipped)


def _move_seams(monkeypatch, offer=True):
    from desktop import data_move_ask
    seen = {'offered': [], 'asked': [], 'restarts': []}
    monkeypatch.setattr(data_move_ask, 'can_offer', lambda folder: seen['offered'].append(folder) or offer)
    monkeypatch.setattr(data_move_ask, 'ask', lambda parent, **kw: seen['asked'].append((parent, kw)) or 'cancelled')
    monkeypatch.setattr(data_move_ask, 'restart_program',
                        lambda dialog, window: seen['restarts'].append((dialog, window)) or True)
    return seen


@pytest.mark.gui
def test_a_zip_without_room_to_unpack_offers_to_move_the_data(tmp_path, dirs, qt, monkeypatch):
    monkeypatch.setattr(op, '_free_bytes', lambda folder: 10)
    seen = _move_seams(monkeypatch)
    dlg = qt.dop.PackDialog(None, [_zipped_packs(tmp_path)], data_dir=str(dirs))
    assert dlg.btn_move_data.isHidden() and dlg.move_line.isHidden()
    dlg.look_now()
    assert dlg.status.text().startswith("Not enough disk space to unpack")
    assert seen['offered'] == [dlg.scratch]
    assert not dlg.btn_move_data.isHidden() and dlg.btn_move_data.text() == "Move the data to another drive..."
    assert dlg.move_line.text().startswith("Or move the research data to a drive with more room.")
    dlg.btn_move_data.click()
    assert len(seen['asked']) == 1 and seen['asked'][0][0] is dlg
    assert seen['asked'][0][1]['restart']() is True and seen['restarts'] == [(dlg, None)]


@pytest.mark.gui
def test_without_a_move_to_offer_the_refusal_is_as_it_was(tmp_path, dirs, qt, monkeypatch):
    monkeypatch.setattr(op, '_free_bytes', lambda folder: 10)
    seen = _move_seams(monkeypatch, offer=False)
    dlg = qt.dop.PackDialog(None, [_zipped_packs(tmp_path)], data_dir=str(dirs))
    dlg.look_now()
    assert dlg.status.text().startswith("Not enough disk space to unpack") and seen['offered']
    assert dlg.btn_move_data.isHidden() and dlg.move_line.isHidden()


@pytest.mark.gui
def test_another_refusal_offers_no_move(tmp_path, dirs, qt, monkeypatch):
    seen = _move_seams(monkeypatch)
    other = tmp_path / 'notes.txt'
    other.write_text('not a pack', encoding='utf-8')
    dlg = qt.dop.PackDialog(None, [str(other)], data_dir=str(dirs))
    dlg.look_now()
    assert dlg.refusal and seen['offered'] == []
    assert dlg.btn_move_data.isHidden() and dlg.move_line.isHidden()
