# -*- coding: utf-8 -*-
"""My Library's pending_dir_cleanup rows are resolved by name, beside the current folders.

A rebuild records ``<LocalIndex>.old-<ts>-<run id>``, a reset ``<LocalIndex>.reset-quarantine-<ts>``
and the same for LocalLabIndex, each as an absolute path. Cleanup deletes the folder of that name
beside the indexer's current LocalIndex or LocalLabIndex, never the stored path itself: a data
folder copied to another drive then cleans its own quarantines and never reaches back. A row of
any other form deletes nothing. Without a move, the same folders are deleted as before.
"""
import os

import pytest

from shared.local_indexer import LocalIndexer, pending_cleanup_target


@pytest.fixture
def indexer(tmp_path):
    root = tmp_path / 'D' / 'Index'
    index_dir, lab_dir = root / 'LocalIndex', root / 'LocalLabIndex'
    index_dir.mkdir(parents=True)
    lab_dir.mkdir()
    idx = LocalIndexer(index_dir=str(index_dir), lab_index_dir=str(lab_dir),
                       db_path=str(root / 'local_index.sqlite3'))
    try:
        yield idx
    finally:
        idx.close()


def _folder(path):
    os.makedirs(path)
    with open(os.path.join(path, 'segment'), 'w') as f:
        f.write('quarantined')
    return path


def _row(idx, path, kind):
    idx._conn.execute("INSERT OR REPLACE INTO pending_dir_cleanup (path, kind, created_at) "
                      "VALUES (?, ?, strftime('%s','now'))", (path, kind))
    idx._conn.commit()


def _rows(idx):
    return idx._conn.execute("SELECT COUNT(*) FROM pending_dir_cleanup").fetchone()[0]


def test_a_row_from_the_old_drive_deletes_the_folder_beside_the_current_one(indexer, tmp_path):
    """The copy on the new drive is cleaned; the old drive's folder of the same name is untouched."""
    here = os.path.dirname(indexer._index_dir)
    name = 'LocalIndex.old-1700000000-0123abcd'
    old_drive = _folder(str(tmp_path / 'C' / 'Index' / name))
    copied = _folder(os.path.join(here, name))
    _row(indexer, old_drive, 'rebuild_old')
    indexer.clean_pending_rebuild_dirs()
    assert not os.path.exists(copied)
    assert os.path.isdir(old_drive)
    assert _rows(indexer) == 0


def test_without_a_move_both_reset_quarantines_are_deleted_as_before(indexer):
    here = os.path.dirname(indexer._index_dir)
    main = _folder(os.path.join(here, 'LocalIndex.reset-quarantine-1700000000-89abcdef'))
    lab = _folder(os.path.join(here, 'LocalLabIndex.reset-quarantine-1700000000-89abcdef'))
    rebuilt = _folder(os.path.join(here, 'LocalIndex.old-1700000001-fedcba98'))
    _row(indexer, main, 'reset_quarantine')
    _row(indexer, lab, 'reset_quarantine')
    _row(indexer, rebuilt, 'rebuild_old')
    indexer.clean_pending_rebuild_dirs()
    assert not any(os.path.exists(p) for p in (main, lab, rebuilt))
    assert _rows(indexer) == 0


def test_a_real_reset_records_rows_that_cleanup_deletes(indexer):
    here = os.path.dirname(indexer._index_dir)
    with open(os.path.join(indexer._index_dir, 'marker'), 'w') as f:
        f.write('before the reset')
    indexer.reset_my_library(close_searcher_cb=lambda: None, reload_searcher_cb=lambda: None)
    quarantined = [p for p in os.listdir(here) if '.reset-quarantine-' in p]
    assert sorted(p.split('.reset-quarantine-')[0] for p in quarantined) == ['LocalIndex', 'LocalLabIndex']
    indexer.clean_pending_rebuild_dirs()
    assert not [p for p in os.listdir(here) if '.reset-quarantine-' in p]
    assert os.path.isdir(indexer._index_dir) and os.path.isdir(indexer._lab_index_dir)


@pytest.mark.parametrize('stored, kind', [
    ('old_idx_to_delete', 'rebuild_old'),                              # not a quarantine name
    ('Documents.old-1700000000-0123abcd', 'rebuild_old'),             # not one of our folders
    ('LocalIndex.reset-quarantine-1700000000-0123abcd', 'rebuild_old'),  # the other kind's name
    ('LocalIndex.old-1700000000-0123abcd', 'reset_quarantine'),
    ('LocalIndex.old-', 'rebuild_old'),                                # no tail
    ('LocalIndex.old-1:stream', 'rebuild_old'),                        # not a plain name
])
def test_a_row_of_any_other_form_deletes_nothing_and_is_dropped(indexer, stored, kind):
    here = os.path.dirname(indexer._index_dir)
    victim = _folder(os.path.join(here, stored.replace(':', '_')))
    beside_it = os.path.join(here, stored)
    _row(indexer, beside_it, kind)
    indexer.clean_pending_rebuild_dirs()
    assert os.path.isdir(victim)
    assert os.path.isdir(indexer._index_dir) and os.path.isdir(indexer._lab_index_dir)
    assert _rows(indexer) == 0


def test_the_target_is_resolved_from_either_separator(tmp_path):
    live = (str(tmp_path / 'E' / 'LocalIndex'), str(tmp_path / 'E' / 'LocalLabIndex'))
    for stored in (r'C:\Users\someone\AppData\Local\GenizahSearchPro\Index\LocalLabIndex.reset-quarantine-1-ab',
                   '/home/someone/GenizahSearchPro/Index/LocalLabIndex.reset-quarantine-1-ab/'):
        assert pending_cleanup_target(stored, 'reset_quarantine', live) == \
            str(tmp_path / 'E' / 'LocalLabIndex.reset-quarantine-1-ab')
    assert pending_cleanup_target('', 'rebuild_old', live) is None
    assert pending_cleanup_target('LocalIndex.old-1-ab', 'something_else', live) is None
