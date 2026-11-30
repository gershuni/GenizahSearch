# -*- coding: utf-8 -*-
"""Schema-marker absence triggers atomic rebuild.

An older-schema install (meta.json present, .schema_version ABSENT) must trip
rebuild at LocalIndexer.__init__, not crash with 'Schema error' or open a stale
older-schema index that later crashes with 'Field scan_run_id is not defined'.
"""
import gc
import os
import tantivy
from shared.local_indexer import (
    LocalIndexer,
    build_local_schema,
)


def test_phase_95_install_no_schema_marker_triggers_rebuild(tmp_path):
    """A missing schema marker triggers an atomic rebuild."""
    idx_dir = str(tmp_path / "idx")
    lab_dir = str(tmp_path / "lab")
    db_path = str(tmp_path / "db.sqlite3")
    os.makedirs(idx_dir)
    os.makedirs(lab_dir)

    # Simulate an older-schema install: Tantivy index present, NO .schema_version marker.
    pre_schema = build_local_schema()
    pre_index = tantivy.Index(pre_schema, path=idx_dir)
    pre_writer = pre_index.writer(heap_size=15_000_000)
    pre_writer.commit()
    pre_writer = None
    pre_index = None
    gc.collect()

    assert os.path.isfile(os.path.join(idx_dir, "meta.json"))
    assert not os.path.isfile(os.path.join(idx_dir, ".schema_version"))

    indexer = LocalIndexer(idx_dir, lab_dir, db_path)
    try:
        # POST-FIX assertions: __init__ detected (None != expected) and rebuilt.
        assert indexer._writer is not None, "writer must be acquired after rebuild"
        assert os.path.isfile(os.path.join(idx_dir, ".schema_version")), (
            "rebuild must write .schema_version marker"
        )
    finally:
        indexer._close_internal_writer_index()
