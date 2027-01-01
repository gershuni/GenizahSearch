# -*- coding: utf-8 -*-
"""shared/index_provenance.py: the build record the index build writes, and every refusal.

A tiny corpus and catalogue are indexed by the real Indexer. The record is written before the
completion marker, with one build id across the record, the marker and the seams, the corpus and
catalogue hashes and the document count. The packager's checks and the app's checks each refuse
what they must; the builder's source is pinned to INDEX_BUILDER_VERSION.
"""
import hashlib
import inspect
import json
import os
import shutil

import pytest

from shared import index_provenance as prov
from shared import indexer
from shared.index_format import INDEX_FORMAT_FILE, SEAM_FORMAT_FILE
from tests.index_build_fixture import build_index


@pytest.fixture(scope='module')
def built(tmp_path_factory):
    return build_index(tmp_path_factory.mktemp('prov') / 'idx')


def db_of(index_dir):
    return os.path.join(index_dir, 'tantivy_db')


def copy_of(built, tmp_path):
    index_dir, corpus, libs = built
    dst = tmp_path / 'copy'
    shutil.copytree(index_dir, dst)
    return str(dst), [str(dst / os.path.basename(c)) for c in corpus], str(dst / 'libraries.csv')


def test_the_build_writes_its_record_before_the_marker_with_one_build_id(built):
    index_dir, corpus, libs = built
    db = db_of(index_dir)
    record, raw = prov.read_provenance(db)
    marker = json.load(open(os.path.join(db, INDEX_FORMAT_FILE)))
    seam = json.load(open(os.path.join(db, 'seams', SEAM_FORMAT_FILE)))
    assert record['build_id'] == marker['build_id'] == seam['build_id']
    assert marker['provenance_sha256'] == hashlib.sha256(raw).hexdigest()
    assert os.path.getmtime(os.path.join(db, prov.PROVENANCE_FILE)) <= os.path.getmtime(os.path.join(db, INDEX_FORMAT_FILE))
    assert [c['name'] for c in record['corpus']] == ['v8.txt', 'v7.txt']
    assert record['corpus'][0]['sha256'] == prov.sha256_file(corpus[0])
    assert record['libraries_csv']['sha256'] == prov.sha256_file(libs)
    assert record['num_docs'] == prov.num_docs_of(db) and record['num_docs'] > 0
    assert record['builder_version'] == indexer.INDEX_BUILDER_VERSION
    assert record['analyzer_hash'] == prov.analyzer_hash()
    assert record['schema_hash'] == prov.schema_hash_of(db) == prov.expected_schema_hash()
    assert prov.check_against_index(db) == [] and prov.compat_problems(record) == []
    assert prov.check_inputs(record, corpus, libs) == []


def test_a_build_beside_the_live_index_writes_its_record_too(tmp_path):
    index_dir, _corpus, _libs = build_index(tmp_path / 'idx')
    from unittest.mock import patch

    from shared.config import Config
    from shared.indexer import Indexer
    from tests.test_index_format import FakeMeta
    with patch.object(Config, 'INDEX_DIR', index_dir), \
            patch.object(Config, 'BROWSE_MAP', os.path.join(index_dir, 'browse_map.pkl')), \
            patch.object(Config, 'FILE_V8', os.path.join(index_dir, 'v8.txt')), \
            patch.object(Config, 'FILE_V7', os.path.join(index_dir, 'v7.txt')), \
            patch.object(Config, 'LIBRARIES_CSV', os.path.join(index_dir, 'libraries.csv')):
        Indexer(FakeMeta()).create_index(beside=True)
    staged = os.path.join(index_dir, 'tantivy_db.new')
    assert prov.check_against_index(staged) == []


def test_an_index_built_without_the_record_cannot_be_packaged(tmp_path, monkeypatch):
    """An index built before the record existed stands in: the writer is switched off."""
    monkeypatch.setattr(indexer, 'write_provenance', lambda *a, **k: None)
    index_dir, _c, _l = build_index(tmp_path / 'old')
    problems = prov.check_against_index(db_of(index_dir))
    assert problems == ["this index has no build provenance; rebuild it with this version"]


@pytest.mark.parametrize('damage, words', [
    ('marker_build_id', 'build_id differs between the provenance and index_format.json'),
    ('seam_build_id', 'seams/seam_format.json'),
    ('marker_sha', 'provenance_sha256'),
    ('schema', 'schema_hash differs'),
    ('num_docs', 'num_docs'),
])
def test_the_packager_refuses_a_record_the_index_contradicts(built, tmp_path, damage, words):
    index_dir, _c, _l = copy_of(built, tmp_path)
    db = db_of(index_dir)
    record, raw = prov.read_provenance(db)
    if damage == 'marker_build_id':
        m = json.load(open(os.path.join(db, INDEX_FORMAT_FILE)))
        m['build_id'] = 'x' * 32
        json.dump(m, open(os.path.join(db, INDEX_FORMAT_FILE), 'w'))
    elif damage == 'seam_build_id':
        p = os.path.join(db, 'seams', SEAM_FORMAT_FILE)
        m = json.load(open(p))
        m['build_id'] = 'y' * 32
        json.dump(m, open(p, 'w'))
    elif damage == 'marker_sha':
        open(os.path.join(db, prov.PROVENANCE_FILE), 'ab').write(b' ')
    elif damage == 'schema':
        meta = json.load(open(os.path.join(db, 'meta.json')))
        meta['schema'][0]['options']['stored'] = not meta['schema'][0]['options']['stored']
        json.dump(meta, open(os.path.join(db, 'meta.json'), 'w'))
    elif damage == 'num_docs':
        record['num_docs'] += 1
        data = (json.dumps(record, indent=1, sort_keys=True, ensure_ascii=False) + '\n').encode()
        open(os.path.join(db, prov.PROVENANCE_FILE), 'wb').write(data)
        m = json.load(open(os.path.join(db, INDEX_FORMAT_FILE)))
        m['provenance_sha256'] = hashlib.sha256(data).hexdigest()
        json.dump(m, open(os.path.join(db, INDEX_FORMAT_FILE), 'w'))
    assert any(words in p for p in prov.check_against_index(db)), prov.check_against_index(db)


def test_the_packager_refuses_other_corpus_files_or_another_catalogue(built, tmp_path):
    index_dir, corpus, libs = copy_of(built, tmp_path)
    record, _ = prov.read_provenance(db_of(index_dir))
    open(corpus[0], 'a', encoding='utf-8').write('more\n')
    assert any('corpus files' in p for p in prov.check_inputs(record, corpus, libs))
    assert any('corpus files' in p for p in prov.check_inputs(record, corpus[1:], libs))   # the set differs
    index_dir, corpus, libs = copy_of(built, tmp_path / 'b')
    open(libs, 'a', encoding='utf-8').write('990000000220205171,b\n')
    assert prov.check_inputs(record, corpus, libs) == ['the libraries.csv given is not the one the index was built from']


@pytest.mark.parametrize('field, value', [('builder_version', 999), ('analyzer_hash', '0' * 64),
                                          ('tantivy_version', '0.1.0'), ('index_format', 1),
                                          ('schema_hash', '1' * 64)])
def test_the_app_refuses_a_record_that_does_not_fit_this_build(built, field, value):
    record, _ = prov.read_provenance(db_of(built[0]))
    other = dict(record, **{field: value})
    assert any(p.startswith(field) for p in prov.compat_problems(other))


def test_another_analyzer_changes_the_analyzer_hash(monkeypatch):
    before = prov.analyzer_hash()
    import shared.search_tokenizer as st
    monkeypatch.setattr(st, 'HEBWORD_TOKENIZER_PATTERN', "[\\w]+")
    assert prov.analyzer_hash() != before


# The source the builder version covers: everything that decides what a document of the main
# index or of its seams holds. When it changes, raise INDEX_BUILDER_VERSION in shared/indexer.py
# and pin the new hash in PINNED_HASHES in the same change.
COVERED = ('build_main_schema', '_add_reversed_words_field', 'build_seam_schema', '_strip_brackets')
COVERED_METHODS = ('_extract_position_fields', '_search_fields', 'iter_corpus_pages', 'system_page',
                   '_write_documents', '_build_seam_index', '_add_continuous_document',
                   '_add_chunked_continuous_documents')
#
# Version 1 kept its number, and only its hash changed, when the builder began to leave out the pages of
# shared/misbound_volumes.py: the apps leave them out of an index that holds them too, so a prebuilt index of
# either kind fits either app (tests/test_misbound_volumes.py).
# Counting pages instead of manuscripts for the progress bar also leaves version 1 compatible.
# Only the progress totals in _write_documents changed. The same documents are indexed.
PINNED_HASHES = {1: '3397c29152125ce95b105b98a81afb45323714dc276697f94bf94358e3a4d82b'}


def builder_source_hash():
    parts = [inspect.getsource(getattr(indexer, name)) for name in COVERED]
    parts += [inspect.getsource(getattr(indexer.Indexer, name)) for name in COVERED_METHODS]
    return hashlib.sha256('\n'.join(parts).encode('utf-8')).hexdigest()


def test_the_builder_source_is_pinned_to_its_version():
    pinned = PINNED_HASHES.get(indexer.INDEX_BUILDER_VERSION)
    assert pinned == builder_source_hash(), (
        "The code that writes the index documents changed. Raise INDEX_BUILDER_VERSION in "
        "shared/indexer.py and pin the new hash in PINNED_HASHES "
        f"({indexer.INDEX_BUILDER_VERSION + 1}: {builder_source_hash()!r}), so a prebuilt index made by "
        "the old code is refused by this build.")


def test_the_pin_notices_a_change_to_the_builder(monkeypatch):
    before = builder_source_hash()
    real = inspect.getsource

    def changed(obj):
        text = real(obj)
        return text + '\n# changed' if getattr(obj, '__name__', '') == '_write_documents' else text
    monkeypatch.setattr(inspect, 'getsource', changed)
    assert builder_source_hash() != before



def test_a_cancelled_build_leaves_no_record(tmp_path):
    from shared.indexer import IndexBuildCancelled
    calls = []

    def cancel():
        calls.append(1)
        return len(calls) > 3
    with pytest.raises(IndexBuildCancelled):
        build_index(tmp_path / 'cancelled', cancel=cancel)
    assert prov.read_provenance(os.path.join(str(tmp_path / 'cancelled'), 'tantivy_db')) == (None, None)
