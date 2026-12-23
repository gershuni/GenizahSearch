# -*- coding: utf-8 -*-
"""An index whose build did not finish where the program opens it is not opened.

The main build in place of the live index (Re-index without the room to build beside it, the
first build on a computer, the publisher's ``build_index.py``) and the Lab rebuild write where
the program opens its index. One that stopped part way -- Cancel, an error, the program closed,
the machine switched off -- left part of an index there, and the program opened whatever Tantivy
found at its next start: an empty index found nothing, a half-built one missed manuscripts, with
nothing to say so; and the desktop took the folder for an installed index, so it offered neither
the download nor a build. Now each build writes a marker into the folder before it removes or
writes anything, and removes it only once it has finished (``shared/tantivy_commit.py``:
``start_build``, ``finish_build``). A folder holding the marker, or without the ``meta.json``
Tantivy needs, is no index to the readers (``SearchEngine.reload_index``,
``LabEngine._reload_lab_index``) nor to the desktop's checks (``index_download.index_present``,
``data_catalog``), which then offer the download or a build.
"""

from __future__ import annotations

import gc
import os
from unittest.mock import patch

import pytest

from shared import data_catalog as dc
from shared.config import Config
from shared.index_swap import live_index_path, staged_index_path
from shared.indexer import Indexer, IndexBuildCancelled

pytest.importorskip("tantivy")

MARKER = "build_in_progress.txt"


@pytest.fixture(autouse=True)
def _quiet(monkeypatch):
    from tests.test_tantivy_commit import quiet_program_logs
    quiet_program_logs(monkeypatch)


def _build(root, **kwargs):
    from tests.index_build_fixture import build_index
    return build_index(root, **kwargs)


def _seen(root):
    """What the program makes of the main index under ``root``: whether the engine opens it,
    whether the desktop takes it for an installed index, and the data catalogue's status."""
    from desktop import index_download
    from tests.test_index_format import engine
    eng = engine(str(root))
    try:
        with patch.object(Config, "INDEX_DIR", str(root)):
            opened = eng.reload_index()
    finally:
        eng.close_index()
        eng = None
        gc.collect()
    return opened, index_download.index_present(str(root)), dc._inspect_index(str(root)).status


NO_INDEX = (False, False, dc.ABSENT)
AN_INDEX = (True, True, dc.INSTALLED)


@pytest.mark.parametrize("earlier", [True, False], ids=["rebuild", "first build"])
def test_a_build_in_place_cancelled_part_way_leaves_no_index_the_program_opens(tmp_path, earlier):
    """Cancelled once the earlier index has gone and the new one is part written: the folder
    holds an empty Tantivy index, which the program opened and searched (no results), and which
    the desktop counted as installed."""
    root = tmp_path / "built"
    if earlier:
        _build(root)
        assert _seen(root) == AN_INDEX
    with pytest.raises(IndexBuildCancelled):
        _build(root, cancel=lambda: True)
    assert os.path.isfile(os.path.join(live_index_path(str(root)), "meta.json"))   # Tantivy's
    assert _seen(root) == NO_INDEX


def test_a_build_in_place_that_fails_after_its_commit_leaves_no_index_the_program_opens(tmp_path):
    """The main index committed, the seams not built, no build record: a half-built index that
    the program opened at its next start."""
    root = tmp_path / "built"
    _build(root)
    with patch.object(Indexer, "_build_seams_retried", side_effect=RuntimeError("the disk is full")), \
            pytest.raises(RuntimeError, match="the disk is full"):
        _build(root)
    assert _seen(root) == NO_INDEX


def test_an_earlier_index_that_cannot_be_removed_leaves_a_folder_that_is_no_index(tmp_path):
    """A file of the earlier index held open (a scanner, a backup): the build fails before it
    writes anything, as before, but what is left of the earlier index is no index either."""
    root = tmp_path / "built"
    _build(root)
    db = live_index_path(str(root))
    held = next(os.path.join(db, n) for n in sorted(os.listdir(db)) if n.endswith(".store"))
    real_remove = os.remove

    def remove(path, *args, **kwargs):
        if os.path.basename(os.fspath(path)) == os.path.basename(held):   # rmtree may give the name
            raise PermissionError(13, "The process cannot access the file", held)
        return real_remove(path, *args, **kwargs)

    with patch.object(os, "remove", remove), patch.object(os, "unlink", remove), \
            pytest.raises(PermissionError):
        _build(root)
    assert os.path.exists(held)
    assert _seen(root) == NO_INDEX


@pytest.mark.parametrize("beside", [False, True], ids=["in place", "beside"])
def test_a_finished_build_leaves_no_marker_and_opens(tmp_path, beside):
    root = tmp_path / "built"
    _build(root)
    if beside:
        _build(root, beside=True)
        assert not os.path.exists(os.path.join(staged_index_path(str(root)), MARKER))
        from shared.index_swap import swap_in_staged_index
        swap_in_staged_index(str(root), os.path.join(str(root), "browse_map.pkl"))
    assert not os.path.exists(os.path.join(live_index_path(str(root)), MARKER))
    assert _seen(root) == AN_INDEX


def test_a_marker_that_cannot_be_looked_for_keeps_the_index_shut(tmp_path):
    """Access to the marker refused, a disk error: the index is not opened on a guess."""
    root = tmp_path / "built"
    _build(root)
    real_lstat = os.lstat

    def lstat(path, *args, **kwargs):
        if os.path.basename(os.fspath(path)) == MARKER:
            raise PermissionError(13, "Access is denied", path)
        return real_lstat(path, *args, **kwargs)

    with patch.object(os, "lstat", lstat):
        assert _seen(root) == NO_INDEX


def test_a_marker_that_cannot_be_removed_fails_the_build(tmp_path):
    """The build's last step: an index whose marker stays would not be opened, so the build is not
    reported finished; it fails with the folder named."""
    from shared import tantivy_commit
    root = tmp_path / "built"
    real_remove = os.remove

    def remove(path, *args, **kwargs):
        if os.path.basename(os.fspath(path)) == MARKER and os.path.exists(path):   # once written
            raise PermissionError(13, "The process cannot access the file", path)
        return real_remove(path, *args, **kwargs)

    with patch.object(tantivy_commit, "PAUSES", (0.0, 0.0)), patch.object(os, "remove", remove), \
            pytest.raises(tantivy_commit.BuildNotFinished, match="tantivy_db"):
        _build(root)
    assert _seen(root) == NO_INDEX


def test_a_marker_held_for_a_moment_is_removed_once_it_is_let_go(tmp_path):
    from shared import tantivy_commit
    folder = tmp_path / "db"
    tantivy_commit.start_build(str(folder))
    refusals = [PermissionError(13, "held")] * 2
    real_remove = os.remove
    slept = []

    def remove(path):
        if refusals:
            raise refusals.pop()
        real_remove(path)

    with patch.object(os, "remove", remove):
        tantivy_commit.finish_build(str(folder), pauses=(0.1, 0.2, 0.3), sleep=slept.append)
    assert slept == [0.1, 0.2] and not (folder / MARKER).exists()
    assert not tantivy_commit.build_unfinished(str(folder))


def test_a_short_index_whose_meta_json_stays_held_keeps_its_marker(tmp_path):
    """After a retried commit came out short, in place: while its ``meta.json`` cannot be removed
    nothing else is, so the marker stays with it and the folder is no index, whatever of it the
    removal could have taken."""
    from shared import tantivy_commit
    folder = tmp_path / "short"
    tantivy_commit.start_build(str(folder))
    _saved_index_into(folder)
    real_remove = os.remove

    def remove(path, *args, **kwargs):
        if os.path.basename(os.fspath(path)) == "meta.json":
            raise PermissionError(13, "held", path)
        return real_remove(path, *args, **kwargs)

    with patch.object(os, "remove", remove), patch.object(os, "unlink", remove):
        assert tantivy_commit.discard_incomplete(str(folder), pauses=(0.0,), sleep=lambda _s: None) is False
    assert (folder / MARKER).exists() and tantivy_commit.build_unfinished(str(folder))
    assert not tantivy_commit.index_ready(str(folder))


def _saved_index_into(folder, docs=3):
    """A committed index of ``docs`` documents written into the existing ``folder``."""
    import tantivy
    from shared.tantivy_commit import commit
    builder = tantivy.SchemaBuilder()
    builder.add_text_field("unique_id", stored=True)
    index = tantivy.Index(builder.build(), path=str(folder))
    writer = index.writer(heap_size=15_000_000, num_threads=1)
    for n in range(docs):
        writer.add_document(tantivy.Document(unique_id=str(n)))
    commit(writer, "test fixture", index=index, written=docs)
    writer.wait_merging_threads()
    writer = index = None
    gc.collect()


def test_a_folder_without_meta_json_is_no_index_to_the_desktop(tmp_path):
    """What a short index's removal leaves when a file of it stays held open: its ``meta.json``
    went first, so Tantivy opens nothing there, and the desktop offers the download or a build."""
    from desktop import index_download
    db = live_index_path(str(tmp_path))
    os.makedirs(db)
    with open(os.path.join(db, "0123.store"), "wb") as f:
        f.write(b"x")
    assert not index_download.index_present(str(tmp_path))
    assert dc._inspect_index(str(tmp_path)).status == dc.ABSENT


def _lab_opens(tmp_path):
    from shared.lab_engine import LabEngine
    engine = LabEngine.__new__(LabEngine)
    try:
        with patch.object(Config, "LAB_INDEX_DIR", str(tmp_path / "lab_index")):
            return engine._reload_lab_index()
    finally:
        engine._close_index()


def test_a_lab_rebuild_that_fails_part_way_leaves_no_lab_index_the_program_opens(tmp_path):
    """The Lab index is written where it is opened: a rebuild that failed after the earlier Lab
    index had gone left an empty one, which the Lab opened and searched."""
    from shared.tantivy_commit import commit
    from tests.test_tantivy_commit import _rebuild_lab
    assert _rebuild_lab(tmp_path, commit) == 5
    assert _lab_opens(tmp_path)

    def disk_full(writer, where, *, index, written, check_cancel=None):
        raise ValueError("An IO error occurred: 'There is not enough space on the disk. (os error 112)'")

    with pytest.raises(ValueError, match="os error 112"):
        _rebuild_lab(tmp_path, disk_full)
    gc.collect()
    assert not _lab_opens(tmp_path)


def test_a_lab_rebuild_that_finishes_leaves_no_marker(tmp_path):
    """The marker goes before the rebuilding Lab reopens its index: that Lab opens it too."""
    from shared.lab_engine import LabEngine
    from shared.tantivy_commit import commit
    from tests.test_tantivy_commit import _rebuild_lab
    opened, real_reload = [], LabEngine._reload_lab_index

    def reload(self):
        opened.append(real_reload(self))
        return opened[-1]

    with patch.object(LabEngine, "_reload_lab_index", reload):
        assert _rebuild_lab(tmp_path, commit) == 5
    assert opened[-1] is True
    assert not (tmp_path / "lab_index" / MARKER).exists()
    assert _lab_opens(tmp_path)


def test_the_marker_goes_only_after_everything_the_readers_rely_on(tmp_path):
    """The browse map, the seams' record, the build record and ``index_format.json`` are all
    written when the marker goes: an index opened is a whole one."""
    from shared import indexer as indexer_mod
    from shared.index_format import INDEX_FORMAT_FILE, SEAM_FORMAT_FILE
    from shared.index_provenance import PROVENANCE_FILE
    from shared.index_seams import SEAMS_SUBDIR
    root = tmp_path / "built"
    written, real_finish = [], indexer_mod.finish_build

    def finish(path, **kwargs):
        wanted = {"browse map": os.path.join(str(root), "browse_map.pkl"),
                  "seams": os.path.join(path, SEAMS_SUBDIR, SEAM_FORMAT_FILE),
                  "build record": os.path.join(path, PROVENANCE_FILE),
                  "format": os.path.join(path, INDEX_FORMAT_FILE)}
        written.append(sorted(name for name, f in wanted.items() if os.path.isfile(f)))
        real_finish(path, **kwargs)

    with patch.object(indexer_mod, "finish_build", finish):
        _build(root)
    assert written == [["browse map", "build record", "format", "seams"]]
    assert _seen(root) == AN_INDEX


def _link(target, link):
    """``link``: a folder that is a link to ``target`` -- a junction on Windows (made without
    any privilege), a symbolic link elsewhere."""
    if os.name == "nt":
        import _winapi
        _winapi.CreateJunction(str(target), str(link))
    else:
        os.symlink(target, link, target_is_directory=True)


@pytest.mark.parametrize("ignore_errors", [False, True], ids=["main build", "Lab rebuild"])
def test_an_index_folder_that_is_a_link_is_never_emptied(tmp_path, ignore_errors):
    """The folder removal the marker replaced (``shutil.rmtree``) refused a link: the main build
    failed, the Lab rebuild went on over what was there. The marker keeps both: what the link
    leads to is never removed."""
    from shared import tantivy_commit
    elsewhere = tmp_path / "research"
    elsewhere.mkdir()
    (elsewhere / "notes.txt").write_text("kept", encoding="utf-8")
    link = tmp_path / "tantivy_db"
    _link(elsewhere, link)
    try:
        if ignore_errors:
            tantivy_commit.start_build(str(link), ignore_errors=True)
            assert tantivy_commit.build_unfinished(str(link))
        else:
            with pytest.raises(OSError, match="is a link"):
                tantivy_commit.start_build(str(link))
            assert not (elsewhere / MARKER).exists()
        assert (elsewhere / "notes.txt").read_text(encoding="utf-8") == "kept"
    finally:
        if os.name == "nt":
            os.rmdir(link)        # the junction alone
        else:
            os.unlink(link)
    assert (elsewhere / "notes.txt").exists()


def test_a_meta_json_that_cannot_be_looked_at_keeps_the_marker(tmp_path):
    """Its removal refused, and a look at it failing as well (a disk error): that is no proof it
    went, so nothing else goes, and the marker stays with what would open."""
    from shared import tantivy_commit
    folder = tmp_path / "short"
    tantivy_commit.start_build(str(folder))
    _saved_index_into(folder)
    real = {name: getattr(os, name) for name in ("remove", "unlink", "stat", "lstat")}

    def refusing(name):
        def call(path, *args, **kwargs):
            if os.path.basename(os.fspath(path)) == "meta.json":
                raise OSError(5, "Access is denied", path)
            return real[name](path, *args, **kwargs)
        return call

    with patch.multiple(os, **{name: refusing(name) for name in real}):
        assert tantivy_commit.discard_incomplete(str(folder), pauses=(0.0,), sleep=lambda _s: None) is False
    assert (folder / MARKER).exists() and (folder / "meta.json").exists()
    assert not tantivy_commit.index_ready(str(folder))


def test_a_folder_that_cannot_be_looked_at_is_not_emptied(tmp_path):
    """Whether the folder is a link cannot be told (a disk error): that is no proof it is not one,
    so the build fails before it writes or removes anything, the Lab rebuild as well."""
    from shared import tantivy_commit
    folder = tmp_path / "tantivy_db"
    folder.mkdir()
    (folder / "notes.txt").write_text("kept", encoding="utf-8")
    real_lstat = os.lstat

    def lstat(path, *args, **kwargs):
        if os.fspath(path) == str(folder):
            raise OSError(5, "Access is denied", path)
        return real_lstat(path, *args, **kwargs)

    for ignore_errors in (False, True):
        with patch.object(os, "lstat", lstat), pytest.raises(OSError, match="Access is denied"):
            tantivy_commit.start_build(str(folder), ignore_errors=ignore_errors)
    assert sorted(os.listdir(folder)) == ["notes.txt"]


def test_a_marker_left_as_a_link_to_another_file_is_not_written_through(tmp_path):
    """A marker left by a build that did not finish is kept, never written into: were it a link
    to another file (a hard link here, which needs no privilege; a symbolic link alike), that file
    would be emptied."""
    from shared import tantivy_commit
    folder = tmp_path / "tantivy_db"
    folder.mkdir()
    other = tmp_path / "notes.txt"
    other.write_text("kept", encoding="utf-8")
    os.link(other, folder / MARKER)
    tantivy_commit.start_build(str(folder))
    assert other.read_text(encoding="utf-8") == "kept"
    assert tantivy_commit.build_unfinished(str(folder))


def test_a_marker_left_by_a_build_that_did_not_finish_stays_through_the_next_start(tmp_path):
    """The folder holds a whole-looking index and the marker of the build that did not finish. The
    next build keeps that marker from its first step: stopped there (its own marker not written,
    the disk full), the folder is still no index."""
    from shared import tantivy_commit
    folder = tmp_path / "tantivy_db"
    tantivy_commit.start_build(str(folder))
    _saved_index_into(folder)
    with patch("shared.tantivy_commit.open", side_effect=OSError(28, "No space left on device"),
               create=True), pytest.raises(OSError, match="No space"):
        tantivy_commit.start_build(str(folder))
    assert tantivy_commit.build_unfinished(str(folder))
    assert not tantivy_commit.index_ready(str(folder))


@pytest.mark.parametrize("ignore_errors", [False, True], ids=["main build", "Lab rebuild"])
def test_a_marker_left_and_held_open_does_not_stop_the_next_build(tmp_path, ignore_errors):
    """A scanner holding the marker a build that did not finish left: the next build goes on, as
    the Lab rebuild went on over leftovers it could not remove."""
    from shared import tantivy_commit
    folder = tmp_path / "tantivy_db"
    tantivy_commit.start_build(str(folder))
    _saved_index_into(folder)
    real_remove = os.remove

    def remove(path, *args, **kwargs):
        if os.path.basename(os.fspath(path)) == MARKER:
            raise PermissionError(13, "The process cannot access the file", path)
        return real_remove(path, *args, **kwargs)

    with patch.object(os, "remove", remove):
        tantivy_commit.start_build(str(folder), ignore_errors=ignore_errors)
    assert os.listdir(folder) == [MARKER]
