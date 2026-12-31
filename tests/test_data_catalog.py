# -*- coding: utf-8 -*-
"""shared/data_catalog.py and the list's entries (shared/data_manifest.py::parse_offer).

Every listed database matches the place its service reads it from; what is on disk is told
apart (absent, bundled, downloaded, corrupt, incompatible) without the services; the row's
status and actions follow from the disk and the verified offer; an entry the app cannot use
safely is refused with its reason.
"""
import importlib
import sqlite3

import pytest

from shared import data_catalog as dc
from shared import data_manifest as dm
from tests.data_release_fakes import DOWNLOAD, sha, sqlite_entry


def make_db(path, version=None, table='meta', extra_sql=()):
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path))
    conn.execute(f"CREATE TABLE {table} (key TEXT PRIMARY KEY, value TEXT)")
    if version:
        conn.execute(f"INSERT INTO {table} VALUES ('version', ?)", (version,))
    for sql in extra_sql:
        conn.execute(sql)
    conn.commit()
    conn.close()
    return path.read_bytes()


SQLITE_SPECS = [s for s in dc.SPECS if s.kind == dc.SQLITE]


@pytest.mark.parametrize('spec', [s for s in SQLITE_SPECS if s.reset], ids=lambda s: s.name)
def test_every_listed_database_is_where_its_service_reads_it(spec):
    mod = importlib.import_module(spec.reset.split(':')[0])
    folder = getattr(mod, 'SIDECAR_DIR', None) or getattr(mod, '_SIDECAR_DIR')
    name = getattr(mod, 'SIDECAR_FILENAME', None) or getattr(mod, '_SIDECAR_FILENAME')
    assert (folder, name) == (spec.subdir, spec.name)
    reset = getattr(mod, spec.reset.split(':')[1])
    assert callable(reset)


def test_the_title_translations_file_is_read_from_the_data_folder_first(tmp_path, monkeypatch):
    from shared.translation_service import TranslationService
    monkeypatch.setenv('LOCALAPPDATA', str(tmp_path))
    s = dc.spec('libraries_translations.db')
    downloaded, _ = dc.paths(s, data_dir=str(tmp_path / 'GenizahSearchPro' / 'data'))
    make_db(__import__('pathlib').Path(downloaded))
    assert TranslationService._find_titles_db() == downloaded


def test_the_dictionaries_and_user_data_are_not_listed():
    names = {s.name for s in dc.SPECS}
    for absent in ('blau.db', 'arabic.db', 'friedman.db', 'joins.db', 'vs_cache.db'):
        assert absent not in names
    assert dc.spec('main-index').kind == dc.INDEX and not dc.spec('main-index').optional


# ── On disk ─────────────────────────────────────────────────────────


@pytest.fixture
def dirs(tmp_path):
    return str(tmp_path / 'data'), str(tmp_path / 'bundle')


def at(base, spec):
    return __import__('pathlib').Path(base) / spec.subdir / spec.name


def test_absent_bundled_and_downloaded_are_told_apart(dirs):
    data, bundle = dirs
    s = dc.spec('pgp.db')
    assert dc.inspect_artifact(s, data, bundle).status == dc.ABSENT
    make_db(at(bundle, s), '1.0.0')
    d = dc.inspect_artifact(s, data, bundle)
    assert (d.status, d.source, d.version) == (dc.INSTALLED, dc.BUNDLED, '1.0.0')
    make_db(at(data, s), '2.0.0')
    d = dc.inspect_artifact(s, data, bundle)
    assert (d.source, d.version, d.bundled_exists, d.bundled_version) == (dc.DOWNLOADED, '2.0.0', True, '1.0.0')


def test_a_file_that_is_not_a_database_is_corrupt(dirs):
    data, bundle = dirs
    s = dc.spec('nli_crossref.db')
    at(bundle, s).parent.mkdir(parents=True)
    at(bundle, s).write_bytes(b'garbage' * 100)
    d = dc.inspect_artifact(s, data, bundle)
    assert d.status == dc.CORRUPT and 'not a database' in d.detail


def test_a_damaged_database_is_found_by_the_deep_check(dirs):
    data, bundle = dirs
    s = dc.spec('pgp.db')
    raw = bytearray(make_db(at(bundle, s), '1.0.0',
                            extra_sql=["CREATE TABLE t (x TEXT)"] +
                                      [f"INSERT INTO t VALUES ('{'y' * 500}')" for _ in range(50)]))
    for page in range(4096, len(raw), 4096):              # break every page header after the first
        raw[page:page + 12] = b'\x42' * 12
    at(bundle, s).write_bytes(bytes(raw))
    assert dc.inspect_artifact(s, data, bundle, deep=True).status == dc.CORRUPT


def test_a_database_this_build_cannot_read_is_incompatible(dirs):
    data, bundle = dirs
    s = dc.spec('shelfmark_tree.db')
    make_db(at(bundle, s), '0')                            # no tree tables, an old schema
    d = dc.inspect_artifact(s, data, bundle)
    assert d.status == dc.INCOMPATIBLE and 'missing table' in d.detail


def test_a_downloaded_file_with_no_version_of_its_own_takes_the_version_it_was_installed_as(dirs):
    data, bundle = dirs
    s = dc.spec('libraries_translations.db')
    make_db(at(data, s))
    state = {'installed': {s.name: {'version': '3.1.0', 'sha256': 'x', 'sequence': 4}}}
    assert dc.inspect_artifact(s, data, bundle, state=state).version == '3.1.0'


# ── The row ─────────────────────────────────────────────────────────


def offer(version='2.0.0', data=b'x' * 100, name='pgp.db'):
    return dm.parse_offer(name, sqlite_entry(data, name=name, version=version))


def test_a_missing_optional_database_offers_a_download():
    row = dc.decide(dc.spec('pgp.db'), dc.DiskState(), offer())
    assert row.status == dc.ABSENT and row.actions == (dc.DOWNLOAD,)


def test_an_older_installed_copy_offers_an_update_and_a_newer_one_offers_nothing():
    s = dc.spec('pgp.db')
    older = dc.DiskState(status=dc.INSTALLED, source=dc.BUNDLED, version='1.0.0')
    assert dc.UPDATE in dc.decide(s, older, offer('2.0.0')).actions
    newer = dc.DiskState(status=dc.INSTALLED, source=dc.BUNDLED, version='3.0.0')
    row = dc.decide(s, newer, offer('2.0.0'))
    assert not {dc.UPDATE, dc.REPAIR, dc.DOWNLOAD} & set(row.actions)
    assert 'newer than the update list' in row.detail


def test_a_corrupt_or_incompatible_copy_offers_a_repair_never_to_an_older_version():
    s = dc.spec('pgp.db')
    for status in (dc.CORRUPT, dc.INCOMPATIBLE):
        bad = dc.DiskState(status=status, source=dc.DOWNLOADED, version=None)
        assert dc.REPAIR in dc.decide(s, bad, offer('2.0.0')).actions
    bad = dc.DiskState(status=dc.INCOMPATIBLE, source=dc.DOWNLOADED, version='3.0.0')
    assert dc.REPAIR not in dc.decide(s, bad, offer('2.0.0')).actions


def test_only_a_downloaded_copy_can_be_removed_and_the_confirmation_names_both_versions():
    s = dc.spec('pgp.db')
    bundled = dc.DiskState(status=dc.INSTALLED, source=dc.BUNDLED, version='1.0.0')
    assert dc.REMOVE not in dc.decide(s, bundled, None).actions
    downloaded = dc.DiskState(status=dc.INSTALLED, source=dc.DOWNLOADED, version='2.3.0',
                              bundled_exists=True, bundled_version='2.1.0')
    row = dc.decide(s, downloaded, None)
    assert dc.REMOVE in row.actions and row.status == dc.REMOVABLE
    text = dc.remove_confirmation(s, downloaded)
    assert '2.3.0' in text and '2.1.0' in text
    alone = dc.DiskState(status=dc.INSTALLED, source=dc.DOWNLOADED, version='2.3.0')
    assert 'none until it is downloaded again' in dc.remove_confirmation(s, alone)


def test_the_index_row_offers_a_local_build_when_the_transcriptions_file_is_there():
    s = dc.spec('main-index')
    assert dc.decide(s, dc.DiskState(), None, corpus_available=True).actions == (dc.BUILD,)
    assert dc.decide(s, dc.DiskState(), None).actions == ()


def test_the_index_with_no_build_record_still_reads_as_installed(tmp_path):
    db = tmp_path / 'tantivy_db'
    db.mkdir()
    (db / 'meta.json').write_text('{}')
    d = dc.inspect_artifact(dc.spec('main-index'), index_dir=str(tmp_path))
    assert d.status == dc.INSTALLED and d.source == dc.BUILT_HERE and 'no build record' in d.detail
    assert dc.inspect_artifact(dc.spec('main-index'), index_dir=str(tmp_path / 'none')).status == dc.ABSENT


def built_index(tmp_path, corpus=None, downloaded=False):
    """A search index in ``tmp_path``: built here (with a build record naming ``corpus``, or none
    when it is None), or downloaded."""
    import json
    db = tmp_path / 'tantivy_db'
    db.mkdir()
    (db / 'meta.json').write_text('{}')
    if corpus is not None:
        (db / 'index_provenance.json').write_text(json.dumps(
            {'corpus': [{'name': n, 'bytes': 1, 'sha256': 'a' * 64} for n in corpus]}))
    if downloaded:
        (db / 'index_source.json').write_text(json.dumps({'source': dc.DOWNLOADED, 'version': '2026.12.6'}))
    return dc.inspect_artifact(dc.spec('main-index'), index_dir=str(tmp_path))


def test_the_older_transcriptions_file_is_the_one_the_indexer_reads_after_the_v08_file():
    import os

    from shared.config import Config
    assert os.path.basename(Config.FILE_V7) == dc.V07_CORPUS_NAME


@pytest.mark.parametrize('corpus, downloaded, detail, warning', [
    (['Transcriptions.txt', 'AllGenizah_OLD.txt'], False,
     "built on this computer, with the V0.7 transcriptions", dc.REPLACE_BUILT_V07),
    (None, False, "built on this computer (no build record)", dc.REPLACE_BUILT_UNKNOWN),
    (['Transcriptions.txt'], False, "built on this computer", dc.REPLACE_BUILT_V08),
    (None, True, "downloaded, built ?", ''),
], ids=['with V0.7', 'no build record', 'V0.8 only', 'downloaded'])
def test_replacing_an_index_built_here_is_warned_about_with_what_it_would_lose(tmp_path, corpus, downloaded,
                                                                               detail, warning):
    d = built_index(tmp_path, corpus, downloaded)
    assert d.detail == detail
    assert dc.replacing_built_index(d) == warning
    # the Data Manager still offers Repair on it: the warning comes when it is clicked
    offer = type('Offer', (), {'version': '2026.12.6'})()
    if not downloaded:
        assert dc.REPAIR in dc.decide(dc.spec('main-index'), d, offer).actions
    assert dc.replacing_built_index(dc.DiskState()) == ''


# ── The list's entries ──────────────────────────────────────────────


def test_a_good_entry_is_read_with_its_parts():
    o = offer()
    assert o.version == '2.0.0' and len(o.parts) == 1 and o.bytes == 100 and o.download_bytes == 100
    upd = o.as_update('pgp_data', '1.0.0')
    assert upd['parts'][0]['sha256'] == sha(b'x' * 100) and upd['compression'] == 'none'


@pytest.mark.parametrize('change, words', [
    ({'parts': [{'url': 'https://example.com/pgp.db', 'bytes': 100, 'sha256': 'a' * 64}]}, 'not a GenizahSearch'),
    ({'parts': [{'url': DOWNLOAD + 'x', 'bytes': dm.PART_LIMIT + 1, 'sha256': 'a' * 64}]}, 'limit'),
    ({'parts': [{'url': DOWNLOAD + 'x', 'bytes': 100, 'sha256': ''}]}, 'no SHA-256'),
    ({'parts': []}, 'no parts'),
    ({'compression': 'rar'}, 'unknown compression'),
    ({'bytes': 99}, 'do not add up'),
    ({'sha256': ''}, 'no installed size'),
    ({'version': 'latest'}, 'not a version'),
    ({'app': '>=99'}, 'for app versions'),
])
def test_an_entry_the_app_cannot_use_safely_is_refused(change, words):
    entry = sqlite_entry(b'x' * 100)
    entry.update(change)
    with pytest.raises(ValueError, match=words):
        dm.parse_offer('pgp.db', entry, app_version='11.7.0')


def test_app_ranges():
    assert dm.app_fits('', '11.7.0')
    assert dm.app_fits('>=11.7.0,<12', '11.7.0')
    assert not dm.app_fits('>=11.7.0,<12', '12.0.0')
    assert not dm.app_fits('not a range', '11.7.0')


# ── The corpus ──────────────────────────────────────────────────────


def test_the_corpus_comes_beside_the_program_or_downloaded(tmp_path):
    s = dc.spec(dc.CORPUS_NAME)
    assert s.kind == dc.FILE and s.bundle_root == 'base' and 'CC BY' in s.powers
    data, base = tmp_path / 'data', tmp_path / 'base'
    assert dc.inspect_artifact(s, str(data), str(base)).status == dc.ABSENT
    (data / 'corpus').mkdir(parents=True)
    (data / 'corpus' / dc.CORPUS_NAME).write_text('==> x <==\ntext\n', encoding='utf-8')
    state = {'installed': {dc.CORPUS_NAME: {'version': '1.2', 'sha256': 'x', 'sequence': 2}}}
    d = dc.inspect_artifact(s, str(data), str(base), state=state)
    assert (d.status, d.source, d.version) == (dc.INSTALLED, dc.DOWNLOADED, '1.2')


def test_a_downloaded_corpus_is_used_only_when_none_is_beside_the_program(tmp_path, monkeypatch):
    from shared.config import Config
    beside = tmp_path / 'Transcriptions.txt'
    monkeypatch.setattr(Config, 'FILE_V8', str(beside))
    dc.use_downloaded_corpus('/downloaded/Transcriptions.txt')
    assert Config.FILE_V8 == '/downloaded/Transcriptions.txt'
    beside.write_text('x')
    monkeypatch.setattr(Config, 'FILE_V8', str(beside))
    dc.use_downloaded_corpus('/downloaded/Transcriptions.txt')
    assert Config.FILE_V8 == str(beside)


# ── A new installation, and copies an earlier version left ──────────


def test_the_recommended_set_is_the_index_and_every_database_but_visual_similarity():
    assert {s.name for s in dc.recommended_specs()} == {
        'main-index', dc.LETTER_LEVEL_NAME, 'pgp.db', 'fjms_enrichment.db', 'nli_crossref.db', 'fgp_transcriptions.db',
        'readings.db', 'word_positions.db', 'catalog_text.db', 'shelfmark_tree.db', 'libraries_translations.db'}
    assert not dc.spec('visual_similarity.db').recommended and not dc.spec(dc.CORPUS_NAME).recommended
    assert [s.name for s in dc.recommended_specs(kind=dc.INDEX)] == ['main-index']
    assert 'main-index' not in {s.name for s in dc.recommended_specs(kind=dc.SQLITE)}


def test_missing_asks_the_disk_for_either_copy(tmp_path, monkeypatch):
    data, bundle = tmp_path / 'data', tmp_path / 'bundle'
    monkeypatch.setattr(dc, 'user_data_dir', lambda: str(data))
    monkeypatch.setattr(dc, 'bundle_dir', lambda root='internal': str(bundle))
    s = dc.spec('catalog_text.db')
    assert dc.missing('catalog_text.db')
    make_db(at(bundle, s))
    assert not dc.missing('catalog_text.db')                  # a copy an earlier version left
    at(bundle, s).unlink()
    make_db(at(data, s))
    assert not dc.missing('catalog_text.db')                  # a downloaded copy
    assert dc.missing('catalog_text.db', data_dir=str(tmp_path / 'elsewhere'))
    assert not dc.missing('main-index') and not dc.missing('no-such.db')


def test_missing_opens_no_file(tmp_path, monkeypatch):
    monkeypatch.setattr(dc, 'bundle_dir', lambda root='internal': str(tmp_path / 'bundle'))
    s = dc.spec('pgp.db')
    at(tmp_path / 'data', s).parent.mkdir(parents=True)
    at(tmp_path / 'data', s).write_bytes(b'not even a database')
    monkeypatch.setattr(dc.sqlite3, 'connect', lambda *a, **k: pytest.fail("opened"))
    assert not dc.missing('pgp.db', data_dir=str(tmp_path / 'data'))


def test_the_corpus_beside_the_program_is_not_missing(tmp_path, monkeypatch):
    from shared.config import Config
    monkeypatch.setattr(dc, 'bundle_dir', lambda root='internal': str(tmp_path / 'program'))
    beside = tmp_path / 'program' / 'Transcriptions.txt'
    monkeypatch.setattr(Config, 'FILE_V8', str(beside))
    assert dc.missing(dc.CORPUS_NAME, data_dir=str(tmp_path / 'data'))
    beside.parent.mkdir(parents=True)
    beside.write_text('x')
    assert not dc.missing(dc.CORPUS_NAME, data_dir=str(tmp_path / 'data'))


def test_the_source_word_says_where_a_copy_in_the_program_folder_came_from():
    assert dc.bundled_word(frozen=True) == "from an earlier version of the app"
    assert dc.bundled_word(frozen=False) == "in the program folder"


@pytest.mark.parametrize('version', ['2.3.0', None])
@pytest.mark.parametrize('bundled_version', ['2.1.0', None])
def test_the_remove_confirmation_names_the_copy_an_earlier_version_left(version, bundled_version):
    s = dc.spec('pgp.db')
    disk = dc.DiskState(status=dc.INSTALLED, source=dc.DOWNLOADED, version=version, bundled_exists=True,
                        bundled_version=bundled_version)
    installed = dc.remove_confirmation(s, disk, frozen=True)
    checkout = dc.remove_confirmation(s, disk, frozen=False)
    assert "the copy an earlier version of the app left" in installed and "came with" not in installed
    assert "the copy in the program folder" in checkout and "came with" not in checkout
    for text in (installed, checkout):
        assert (version or 'copy') in text
        assert bundled_version is None or f"version {bundled_version}" in text
    alone = dc.DiskState(status=dc.INSTALLED, source=dc.DOWNLOADED, version=version)
    assert dc.remove_confirmation(s, alone, frozen=True) == dc.remove_confirmation(s, alone, frozen=False)
    assert "none until it is downloaded again" in dc.remove_confirmation(s, alone, frozen=True)


def test_the_installed_app_is_told_from_a_checkout(monkeypatch):
    monkeypatch.delattr(dc.sys, 'frozen', raising=False)
    assert not dc.frozen_build() and dc.bundled_word() == "in the program folder"
    monkeypatch.setattr(dc.sys, 'frozen', True, raising=False)
    assert dc.frozen_build() and dc.bundled_word() == "from an earlier version of the app"


def test_what_completes_an_artifact_waits_for_it_and_is_never_missing_by_itself(tmp_path, monkeypatch):
    """A database the list may gain later (``follows``): never recommended, so nothing opens for it; offered
    once what it completes is on the computer."""
    later = [s for s in dc.SPECS if s.follows]
    assert 'text_corrections.db' in {s.name for s in later}
    assert all(s.kind == dc.SQLITE and s.check and s.follows in dc.BY_NAME and not s.recommended
               and s.with_the_databases for s in later)
    there = set()
    monkeypatch.setattr(dc, 'inspect_artifact',
                        lambda s, *a, **k: dc.DiskState(status=dc.INSTALLED if s.name in there else dc.ABSENT))
    monkeypatch.setattr(dc, 'missing', lambda name, data_dir=None: name not in there)
    assert not any(dc.completes_installed(s.name) for s in dc.SPECS)
    there.update({'main-index', 'readings.db'})
    assert {s.name for s in dc.SPECS if dc.completes_installed(s.name)} == {s.name for s in later}
    assert not dc.completes_installed('pgp.db') and not dc.completes_installed('nothing.db')
