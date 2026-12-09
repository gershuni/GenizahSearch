# -*- coding: utf-8 -*-
"""scripts/build_offline_pack.py, publish_data_release.py --offline and verify_data_release.py
--offline: the offline data pack of a published list, built, published and checked.

The builder refuses a list this checkout's keys do not verify, a part of the wrong size or hash,
and a part it cannot find (naming the command that fetches it); it packs whole parts into files of
at most PACK_LIMIT, first-fit decreasing; every set it writes opens with the importer's own
functions with every artifact complete; and a second build gives the same bytes. Publishing goes
to the prerelease offline-<seq> only once the list is live, with the data assets' rule (skip the
same content, refuse other content), and --prune keeps the newest two. No network: the release is
the fake GitHub of tests/test_data_generations.py.
"""
import os
import zipfile

import pytest

from scripts import build_offline_pack as bop
from scripts import publish_data_release as pub
from scripts import verify_data_release as ver
from scripts.data_release_client import asset_url
from shared import data_catalog as dc
from shared import offline_pack as op
from tests.data_release_fakes import new_key
from tests.offline_pack_fakes import KEY, KEY_ID, KEYS, db_bytes, db_entry, envelope
from tests.test_data_generations import FakeGitHub

INDEX_URL = "https://github.com/gershuni/GenizahSearch/releases/download/index-1.0/"


def published(tmp_path, *, carried=(), key=(KEY_ID, KEY), sequence=7):
    """A publish folder for list ``sequence``: pgp.db in 3 parts, nli_crossref.db, visual
    similarity and an index of 2 parts. Parts of the artifacts in ``carried`` (carried over from
    an earlier list) are in an assets folder instead."""
    folder, assets = tmp_path / 'publish', tmp_path / 'assets'
    folder.mkdir()
    assets.mkdir()
    artifacts, files = {}, {}
    for name, version, parts in (('pgp.db', '2.0.0', 3), ('nli_crossref.db', '1.5.0', 1),
                                 ('visual_similarity.db', '1.0', 1)):
        entry, members = db_entry(name, db_bytes(version, rows=300, tag=name), version, parts=parts,
                                  subdir=dc.spec(name).subdir)
        artifacts[name] = entry
        files[name] = members
    index_parts = {'main-index-1.0.tar.zst.part001': os.urandom(9000), 'main-index-1.0.tar.zst.part002': os.urandom(4000)}
    from tests.data_release_fakes import sha
    artifacts['main-index'] = {
        'kind': 'tantivy-index', 'version': '1.0', 'compression': 'zstd', 'format': 'tar', 'app': '',
        'files_sha256': '0' * 64, 'provenance_sha256': '0' * 64, 'provenance': {}, 'unpacked_bytes': 99999,
        'attribution': {'text': 'MiDRASH Automatic Transcriptions', 'url': 'https://doi.org/10.5281/zenodo.17734473',
                        'license': 'CC BY 4.0'},
        'parts': [{'url': INDEX_URL + n, 'bytes': len(b), 'sha256': sha(b)} for n, b in index_parts.items()]}
    files['main-index'] = index_parts
    env = envelope(sequence, artifacts, key=key)
    (folder / env[0]).write_bytes(env[1])
    for name, members in files.items():
        for part, body in members.items():
            ((assets if name in carried else folder) / part).write_bytes(body)
    return folder, assets, artifacts, env


def build(folder, out, **kw):
    kw.setdefault('keys', KEYS)
    kw.setdefault('revoked', ())
    return bop.build(str(folder), str(out), log=lambda *a: None, **kw)


# ── Refusals ────────────────────────────────────────────────────────


def test_it_refuses_a_list_this_checkouts_keys_do_not_verify(tmp_path):
    _id, other, _ = new_key(KEY_ID)
    folder, _assets, _arts, _env = published(tmp_path, key=(KEY_ID, other))
    with pytest.raises(bop.PackRefused, match="does not verify against this checkout's pinned keys"):
        build(folder, tmp_path / 'out')
    assert not (tmp_path / 'out').exists()


def test_it_refuses_a_folder_without_exactly_one_list(tmp_path):
    folder, _assets, _arts, env = published(tmp_path)
    (folder / 'data-manifest-00000006.signed.json').write_bytes(env[1])
    with pytest.raises(bop.PackRefused, match='exactly one signed list'):
        build(folder, tmp_path / 'out')


@pytest.mark.parametrize('change', ['size', 'hash'])
def test_it_refuses_a_part_of_the_wrong_size_or_hash(tmp_path, change):
    folder, _assets, artifacts, _env = published(tmp_path)
    part = folder / 'nli_crossref.db-1.5.0'
    body = bytearray(part.read_bytes())
    if change == 'size':
        body += b'x'
    else:
        body[-1] ^= 0xFF
    part.write_bytes(bytes(body))
    with pytest.raises(bop.PackRefused, match='has .* bytes; the list says' if change == 'size' else 'SHA-256 differs'):
        build(folder, tmp_path / 'out')
    assert not any((tmp_path / 'out').glob('*.zip')) if (tmp_path / 'out').exists() else True


def test_a_missing_carried_over_part_is_named_with_the_command_that_fetches_it(tmp_path):
    folder, assets, _arts, _env = published(tmp_path, carried=('nli_crossref.db', 'main-index'))
    with pytest.raises(bop.PackRefused) as e:
        build(folder, tmp_path / 'out')
    text = str(e.value)
    assert ("gh release download data-latest --repo gershuni/GenizahSearch --pattern nli_crossref.db-1.5.0 "
            f"--dir {folder}") in text
    assert "gh release download index-1.0 --repo gershuni/GenizahSearch --pattern main-index-1.0.tar.zst.part001" in text
    written = build(folder, tmp_path / 'out', assets=[str(assets)])          # with the assets folder: built
    assert set(written) == set(op.SETS) - {'corpus', 'letter-level'}      # the sets this list carries


# ── What it writes ──────────────────────────────────────────────────


@pytest.fixture
def small(monkeypatch, tmp_path):
    """Pack files a few parts big, so a set needs several."""
    folder, _assets, artifacts, env = published(tmp_path)
    biggest = max(os.path.getsize(folder / n) for n in os.listdir(folder) if not n.startswith('data-manifest'))
    monkeypatch.setattr(bop, 'README_RESERVE', 8192)
    monkeypatch.setattr(op, 'PACK_LIMIT', len(env[1]) + 8192 + biggest + 1000)
    return folder, artifacts, env


def test_every_file_is_within_the_limit_and_every_set_is_complete(tmp_path, small):
    folder, artifacts, env = small
    written = build(folder, tmp_path / 'out')
    assert len(written['databases']) > 1, "the small limit splits the databases"
    for set_name, paths in written.items():
        names = [os.path.basename(p) for p in paths]
        n = len(paths)
        assert names == [op.pack_name(7, set_name, k, n) for k in range(1, n + 1)]
        for path in paths:
            assert os.path.getsize(path) <= op.PACK_LIMIT
            with zipfile.ZipFile(path) as zf:
                members = zf.namelist()
                assert members == sorted(members) and env[0] in members and op.README_NAME in members
                assert zf.read(env[0]) == env[1]
                assert all(i.date_time == op.ZIP_DATE and i.compress_type == zipfile.ZIP_STORED
                           for i in zf.infolist())
        pack = op.open_pack(paths)
        assert pack.verify(keys=KEYS, revoked=()).status == 'verified'
        presence = pack.presence()
        for name in {'index': ['main-index'], 'databases': ['pgp.db', 'nli_crossref.db'],
                     'visual': ['visual_similarity.db']}[set_name]:
            assert presence[name].status == op.COMPLETE
    readme = zipfile.ZipFile(written['index'][0]).read(op.README_NAME).decode('utf-8')
    assert 'CC BY 4.0' in readme and 'zenodo.17734473' in readme and 'מתיקייה או מקובץ zip' in readme
    holders = op.readme_holders(zipfile.ZipFile(written['databases'][0]).read(op.README_NAME).decode('utf-8'))
    assert set(holders) == {p for n in ('pgp.db', 'nli_crossref.db') for p in
                            (op.part_name(x['url']) for x in artifacts[n]['parts'])}


def test_a_second_build_is_byte_identical(tmp_path, small):
    folder, _artifacts, _env = small
    first = build(folder, tmp_path / 'one')
    second = build(folder, tmp_path / 'two')
    for set_name in first:
        assert [open(p, 'rb').read() for p in first[set_name]] == [open(p, 'rb').read() for p in second[set_name]]


def test_one_set_is_built_on_its_own(tmp_path):
    folder, _assets, _arts, _env = published(tmp_path)
    written = build(folder, tmp_path / 'out', sets=['index'])
    assert list(written) == ['index'] and os.listdir(tmp_path / 'out') == ['GenizahSearch-data-7-index.zip']


def test_first_fit_decreasing_packs_the_largest_first_and_fills_the_gaps():
    head = bop.MEMBER_HEADERS + 2                       # each part's own headers (one-letter names)
    parts = [{'name': n, 'bytes': b} for n, b in (('e', 10), ('c', 40), ('a', 60), ('d', 30), ('b', 50))]
    bins = bop.first_fit_decreasing(parts, 100 + 2 * head)
    assert [[p['name'] for p in held] for held in bins] == [['a', 'c'], ['b', 'd'], ['e']]
    bins = bop.first_fit_decreasing(parts, 110 + 2 * head)
    assert [[p['name'] for p in held] for held in bins] == [['a', 'b'], ['c', 'd'], ['e']]
    bins = bop.first_fit_decreasing(parts, 120 + 3 * head)
    assert [[p['name'] for p in held] for held in bins] == [['a', 'b', 'e'], ['c', 'd']]
    with pytest.raises(bop.PackRefused, match='does not fit'):
        bop.first_fit_decreasing([{'name': 'huge', 'bytes': 10 ** 6}], 1000)


def test_measure_counts_from_the_list_and_writes_nothing(tmp_path, capsys):
    folder, _assets, _arts, _env = published(tmp_path, carried=('pgp.db',))   # a part not here: still measured
    before = sorted(os.listdir(folder))
    sizes = bop.measure(str(folder), keys=KEYS, revoked=(), log=print)
    assert set(sizes) == {'index', 'databases', 'visual'} and all(n == 1 for _b, n in sizes.values())
    assert sorted(os.listdir(folder)) == before and not (tmp_path / 'out').exists()
    assert 'databases: about' in capsys.readouterr().out


def test_the_command_line(tmp_path, monkeypatch):
    from shared import data_signing_keys
    folder, _assets, _arts, _env = published(tmp_path)
    monkeypatch.setattr(data_signing_keys, 'KEYS', KEYS)
    monkeypatch.setattr(data_signing_keys, 'REVOKED', frozenset())
    assert bop.main(['--dir', str(folder), '--out', str(tmp_path / 'out'), '--sets', 'visual']) == 0
    assert os.listdir(tmp_path / 'out') == ['GenizahSearch-data-7-visual.zip']
    monkeypatch.setattr(data_signing_keys, 'KEYS', {})
    assert bop.main(['--dir', str(folder), '--out', str(tmp_path / 'out2')]) == 2
    with pytest.raises(SystemExit):
        bop.main(['--dir', str(folder), '--out', str(tmp_path / 'out3'), '--sets', 'everything'])


# ── Publishing and checking ─────────────────────────────────────────


def live(gh, env, sequence=7):
    gh.releases.setdefault('data-latest', {})[env[0]] = {'state': 'uploaded', 'content': env[1]}


def test_the_pack_goes_to_its_prerelease_once_the_list_is_live_and_twice_is_once(tmp_path):
    folder, _assets, _arts, env = published(tmp_path)
    build(folder, tmp_path / 'out')
    gh = FakeGitHub()
    with pytest.raises(pub.PublishRefused, match='is not published'):
        pub.publish_offline(gh, str(tmp_path / 'out'), log=lambda *a: None)
    assert 'offline-7' not in gh.releases
    live(gh, env)
    done = pub.publish_offline(gh, str(tmp_path / 'out'), log=lambda *a: None)
    assert sorted(n for _t, n in done['uploaded']) == sorted(os.listdir(tmp_path / 'out'))
    assert sorted(gh.releases['offline-7']) == sorted(os.listdir(tmp_path / 'out'))
    again = pub.publish_offline(gh, str(tmp_path / 'out'), log=lambda *a: None)
    assert again['uploaded'] == [] and len(again['skipped']) == len(done['uploaded'])
    assert ver.verify_offline(gh, out=str(tmp_path / 'out')) == []


def test_a_pack_of_another_list_or_other_content_is_refused(tmp_path):
    folder, _assets, _arts, env = published(tmp_path)
    build(folder, tmp_path / 'out')
    gh = FakeGitHub()
    gh.releases['data-latest'] = {env[0]: {'state': 'uploaded', 'content': env[1] + b' '}}
    with pytest.raises(pub.PublishRefused, match='does not carry the list published'):
        pub.publish_offline(gh, str(tmp_path / 'out'), log=lambda *a: None)
    live(gh, env)
    gh.releases['offline-7'] = {'GenizahSearch-data-7-visual.zip': {'state': 'uploaded', 'content': b'other'}}
    with pytest.raises(pub.PublishRefused, match='never changes content'):
        pub.publish_offline(gh, str(tmp_path / 'out'), log=lambda *a: None)


def test_prune_keeps_the_newest_two_offline_releases():
    gh = FakeGitHub()
    for tag in ('offline-3', 'offline-5', 'offline-4', 'index-1.0', 'data-latest', 'offline-x'):
        gh.releases[tag] = {}
    assert pub.prune_offline(gh, log=lambda *a: None) == ['offline-3']
    assert sorted(gh.releases) == ['data-latest', 'index-1.0', 'offline-4', 'offline-5', 'offline-x']


def test_verify_names_a_missing_release_a_missing_file_and_a_different_one(tmp_path, small):
    folder, _artifacts, env = small
    out = tmp_path / 'out'
    written = build(folder, out)
    gh = FakeGitHub()
    live(gh, env)
    [problem] = ver.verify_offline(gh)
    assert problem.startswith('offline-7: missing')
    pub.publish_offline(gh, str(out), log=lambda *a: None)
    second = os.path.basename(written['databases'][1])
    del gh.releases['offline-7'][second]
    (out / os.path.basename(written['index'][0])).write_bytes(b'changed')
    problems = ver.verify_offline(gh, out=str(out))
    n = len(written['databases'])
    assert any(f"lacks file(s) 2of{n}" in p for p in problems)
    assert any(p.startswith(f"offline-7/{os.path.basename(written['index'][0])}") for p in problems)
    assert ver.pack_series_problems(['GenizahSearch-data-7-index.zip'], 7) == ['no databases set for list 7']


def test_the_installer_goes_beside_the_pack_only_as_its_program_release_publishes_it(tmp_path):
    """--installer puts on offline-<seq> only the file the program release v<version> publishes,
    byte for byte; a newer one replaces it there; the notes name it, also when the pack alone is
    published again; and the checks read it as the installer, not as a stray pack file."""
    folder, _assets, _arts, env = published(tmp_path)
    build(folder, tmp_path / 'out')
    out = str(tmp_path / 'out')
    gh = FakeGitHub()
    live(gh, env)
    setup = tmp_path / 'GenizahSearchPro_V12.0.0_Setup.exe'
    setup.write_bytes(b'the 12.0.0 installer')
    quiet = dict(log=lambda *a: None)
    with pytest.raises(pub.PublishRefused, match='v12.0.0 is not released'):
        pub.publish_offline(gh, out, installer=str(setup), **quiet)
    gh.releases['v12.0.0'] = {setup.name: {'state': 'uploaded', 'content': b'another 12.0.0 build'}}
    with pytest.raises(pub.PublishRefused, match='is not the installer v12.0.0 publishes'):
        pub.publish_offline(gh, out, installer=str(setup), **quiet)
    assert 'offline-7' not in gh.releases                  # refused before anything was written
    stray = tmp_path / 'setup.exe'
    stray.write_bytes(b'the 12.0.0 installer')
    with pytest.raises(pub.PublishRefused, match='not an installer name'):
        pub.publish_offline(gh, out, installer=str(stray), **quiet)

    gh.releases['v12.0.0'][setup.name]['content'] = b'the 12.0.0 installer'
    done = pub.publish_offline(gh, out, installer=str(setup), **quiet)
    assert ('offline-7', setup.name) in done['uploaded']
    assert gh.releases['offline-7'][setup.name]['content'] == b'the 12.0.0 installer'
    assert setup.name in gh.notes['offline-7'] and 'without internet' in gh.notes['offline-7']
    assert ver.verify_offline(gh, out=out) == []
    assert ver.pack_series_problems(sorted(gh.releases['offline-7']), 7) == []

    newer = tmp_path / 'GenizahSearchPro_V12.0.1_Setup.exe'
    newer.write_bytes(b'the 12.0.1 installer')
    gh.releases['v12.0.1'] = {newer.name: {'state': 'uploaded', 'content': b'the 12.0.1 installer'}}
    pub.publish_offline(gh, out, installer=str(newer), **quiet)
    assert [n for n in gh.releases['offline-7'] if n.endswith('_Setup.exe')] == [newer.name]
    pub.publish_offline(gh, out, **quiet)                  # the pack alone: the notes keep the installer
    assert newer.name in gh.notes['offline-7']

    gh.releases['offline-7'][newer.name]['content'] = b'tampered'
    [problem] = ver.verify_offline(gh, out=out)
    assert problem == f"offline-7/{newer.name}: not the installer v12.0.1 publishes"
    del gh.releases['v12.0.1']
    [problem] = ver.verify_offline(gh, out=out)
    assert problem == f"offline-7/{newer.name}: v12.0.1 does not publish this installer"


def test_installer_goes_with_offline_on_the_command_line(tmp_path, capsys):
    with pytest.raises(SystemExit):
        pub.main(['--dir', str(tmp_path), '--installer', str(tmp_path / 'GenizahSearchPro_V12.0.0_Setup.exe')])
    assert '--installer goes with --offline' in capsys.readouterr().err


def test_the_asset_links_are_this_projects(tmp_path):
    folder, _assets, artifacts, _env = published(tmp_path)
    for entry in artifacts.values():
        for p in bop.parts_of(entry):
            assert asset_url(p['tag'], p['name']) == p['url']
