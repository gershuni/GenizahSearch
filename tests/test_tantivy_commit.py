# -*- coding: utf-8 -*-
"""An index commit Windows refused ("Access is denied") is tried again, and a retry that lost
documents fails.

Tantivy saves ``meta.json`` by renaming a temporary file over it, and Windows refuses that rename
while anything else has the file open. A build that met it failed at its last step: Re-index in
the desktop app, or the publisher's build of the downloadable index, had to start again
(``shared/tantivy_commit.py`` has the measurement). The same refusal in a writer thread drops that
thread's documents, so a retried commit is checked against the documents written. Pinned here:
which errors are tried again (on Windows only), how often, that a retried commit short of
documents (or cannot be counted) fails, that the build commits go through the helper with their
true count, that a build written where the program opens it leaves no short index behind (also
when its folder stays held), that Cancel stops a refused commit and a seam retry (also while its
folder is held), and -- on Windows, against real Tantivy with a second handle on
``meta.json`` -- that the fault is reproduced and that every document is recorded once the commits
are tried again.
"""

from __future__ import annotations

import functools
import gc
import os
import pathlib
import sys
import threading
import time
import weakref
from unittest.mock import patch

import pytest

from shared import tantivy_commit
from shared.tantivy_commit import PAUSES, IncompleteCommit, commit, is_access_denied

REFUSED = "An IO error occurred: 'Access is denied. (os error 5)'"
ROOT = pathlib.Path(__file__).resolve().parent.parent


@pytest.fixture(autouse=True)
def windows(monkeypatch):
    """The refusal is Windows' own: the tests of what follows it run as on Windows everywhere (the
    Linux CI too). The tests of the platform check undo this."""
    monkeypatch.setattr(tantivy_commit, "_on_windows", lambda: True)


#: The program's two loggers with a file in its data folder (``genizah.log``, the Lab's log).
PROGRAM_LOGS = ("genizah", "GenizahLab")


def quiet_program_logs(monkeypatch):
    """The program's two file logs (``genizah.log`` and the Lab's) are opened in its data folder
    when ``genizah_core`` is imported: their handlers are set aside for the test, so that it writes
    nothing outside its ``tmp_path``. Each logger gets one stream handler instead (a warning still
    reaches stderr), not none: a first import of ``genizah_core`` during the test (the Lab rebuild
    imports it) adds the file handlers to a logger with none (``configure_logger``), or with only a
    ``NullHandler`` (``configure_lab_logger``), and leaves one with a handler of its own alone."""
    import logging
    for name in PROGRAM_LOGS:
        log = logging.getLogger(name)
        stderr = logging.StreamHandler()
        stderr.setLevel(logging.WARNING)
        monkeypatch.setattr(log, "handlers", [stderr])
        monkeypatch.setattr(log, "propagate", False)


def program_log_files():
    """The files the program's loggers write now (their handlers' ``baseFilename``)."""
    import logging
    return [h.baseFilename for name in PROGRAM_LOGS for h in logging.getLogger(name).handlers
            if getattr(h, "baseFilename", None)]


@pytest.fixture(autouse=True)
def _quiet(monkeypatch):
    quiet_program_logs(monkeypatch)


class _Writer:
    def __init__(self, outcomes):
        self.outcomes = list(outcomes)
        self.calls = 0

    def commit(self):
        self.calls += 1
        outcome = self.outcomes.pop(0)
        if outcome is not None:
            raise outcome


class _Index:
    """An index holding ``docs`` documents once committed; counts how often it was asked."""

    def __init__(self, docs=0):
        self.docs = docs
        self.asked = 0

    def reload(self):
        self.asked += 1

    def searcher(self):
        return type("Searcher", (), {"num_docs": self.docs})()


def _commit(writer, *, index=None, written=0, **kwargs):
    return commit(writer, "test", index=index if index is not None else _Index(written),
                  written=written, **kwargs)


def test_the_windows_refusal_is_recognised_and_nothing_else():
    assert is_access_denied(ValueError(REFUSED))
    assert is_access_denied(ValueError("ACCESS IS DENIED"))
    assert is_access_denied(ValueError("rename failed (os error 5)"))
    for other in (ValueError("Bad query syntax"), ValueError("An IO error occurred: (os error 50)"),
                  ValueError("(os error 2)"), OSError("disk full"), RuntimeError("unrelated")):
        assert not is_access_denied(other)


@pytest.mark.parametrize("system, recognised", [("nt", True), ("posix", False)])
def test_error_5_is_a_refusal_on_windows_only(monkeypatch, system, recognised):
    """On Linux error 5 is EIO, a disk's input/output error: raised at once, never tried again
    (the publisher's build runs there)."""
    monkeypatch.undo()                               # the real platform check
    with monkeypatch.context() as system_is:         # os.name put back before any assert reports
        system_is.setattr(tantivy_commit.os, "name", system)
        answers = (is_access_denied(ValueError(REFUSED)),
                   is_access_denied(ValueError("An IO error occurred: 'Input/output error (os error 5)'")))
    assert answers == (recognised, recognised)


def test_on_linux_an_input_output_error_is_raised_at_once(monkeypatch):
    monkeypatch.setattr(tantivy_commit, "_on_windows", lambda: False)
    slept = []
    writer = _Writer([ValueError("An IO error occurred: 'Input/output error (os error 5)'"), None])
    with pytest.raises(ValueError, match="Input/output error"):
        _commit(writer, sleep=slept.append)
    assert writer.calls == 1 and slept == []


def test_a_refused_commit_is_tried_again_after_growing_pauses():
    slept = []
    writer = _Writer([ValueError(REFUSED), ValueError(REFUSED), None])
    assert _commit(writer, written=5, sleep=slept.append) == 3
    assert writer.calls == 3
    assert slept == list(PAUSES[:2])


def test_a_commit_that_goes_through_waits_for_nothing_and_counts_nothing():
    slept = []
    index = _Index(docs=0)                   # a count would not match: it is not asked for
    assert _commit(_Writer([None]), index=index, written=5, sleep=slept.append) == 1
    assert slept == [] and index.asked == 0


@pytest.mark.parametrize("found", [9, 11], ids=["documents lost", "documents doubled"])
def test_a_retried_commit_that_does_not_hold_what_was_written_fails(found):
    """A refusal in a writer thread drops its documents and the retry commits the rest: the build
    must fail, as the refusal made it fail before, not install an index short of documents."""
    index = _Index(docs=found)
    with pytest.raises(IncompleteCommit, match=f"holds {found} of the 10 documents"):
        _commit(_Writer([ValueError(REFUSED), None]), index=index, written=10, sleep=lambda _s: None)
    assert index.asked == 1


def test_a_retried_commit_that_holds_every_document_goes_through():
    index = _Index(docs=10)
    assert _commit(_Writer([ValueError(REFUSED), None]), index=index, written=10,
                   sleep=lambda _s: None) == 2
    assert index.asked == 1


def test_the_failure_is_not_taken_for_another_refusal():
    """A caller that tries a refused step again (the seam build, the local library) must not try
    again over a commit that lost documents."""
    with pytest.raises(IncompleteCommit) as raised:
        _commit(_Writer([ValueError(REFUSED), None]), index=_Index(docs=1), written=2,
                sleep=lambda _s: None)
    assert not isinstance(raised.value, ValueError)
    assert not is_access_denied(raised.value)


def test_any_other_error_is_raised_at_once():
    slept = []
    writer = _Writer([ValueError("Schema error"), None])
    with pytest.raises(ValueError, match="Schema error"):
        _commit(writer, sleep=slept.append)
    assert writer.calls == 1 and slept == []


def test_after_every_try_the_refusal_is_raised_with_tantivys_message():
    slept = []
    writer = _Writer([ValueError(REFUSED)] * (len(PAUSES) + 1))
    with pytest.raises(ValueError, match=r"os error 5"):
        _commit(writer, sleep=slept.append)
    assert writer.calls == len(PAUSES) + 1
    assert slept == list(PAUSES)


def _raise(error):
    raise error


@pytest.mark.parametrize("outcomes, error, counted", [
    ((ValueError(REFUSED),), ValueError, True), ((ValueError("Schema error"),), ValueError, True),
    ((ValueError(REFUSED), None), IncompleteCommit, True),
    ((ValueError(REFUSED), None), IncompleteCommit, False)],
    ids=["refused every time", "another error", "short after a retry", "uncounted after a retry"])
def test_a_raised_error_keeps_no_hold_on_the_writer_or_its_index(outcomes, error, counted):
    """The caller drops its writer and index so that a failed build's folder can be removed
    (Windows): the traceback of what the helper raised must not keep them alive through the
    helper's frame, nor through the frames of a count that failed (chained as the cause). The
    fake's commit is a C partial, so no frame of its own holds the writer, as with Tantivy's."""

    class Writer:
        pass

    class Index(_Index if counted else _Uncountable):
        pass

    pending = list(outcomes)

    def outcome():
        if pending.pop(0) is not None:
            raise outcomes[0]

    writer = Writer()
    writer.commit = functools.partial(outcome)
    index = Index(docs=0)
    alive, index_alive = weakref.ref(writer), weakref.ref(index)
    try:
        commit(writer, "test", index=index, written=1, pauses=(0.0,) * (len(outcomes) - 1),
               sleep=lambda _s: None)
    except error as exc:
        raised = exc
    else:
        pytest.fail("the commit should have raised")
    del writer, index
    gc.collect()
    assert raised.__traceback__ is not None
    assert alive() is None and index_alive() is None


def test_the_pauses_give_a_passing_holder_about_ten_seconds():
    """The longest refusal run measured was 18 tries 0.1 s apart (1.8 s) under a constant
    second handle; the pauses cover several times that, and a build waits no more than ~10 s
    before it reports the error."""
    assert 5.0 <= sum(PAUSES) <= 12.0
    assert list(PAUSES) == sorted(PAUSES)


@pytest.mark.parametrize("goes_through_on", [10, 11], ids=["tenth try", "eleventh try"])
def test_a_build_commit_is_given_ten_tries(goes_through_on):
    """The builds' allowance as a number, with the helper's own pauses (no ``pauses`` given): a
    commit refused nine times goes through on the tenth try; one that would need an eleventh fails
    with the refusal, the eleventh never tried. The tests above follow ``PAUSES``; this one fails
    when its length changes."""
    slept = []
    writer = _Writer([ValueError(REFUSED)] * (goes_through_on - 1) + [None])
    index = _Index(docs=3)
    if goes_through_on == 10:
        assert commit(writer, "test", index=index, written=3, sleep=slept.append) == 10
        assert index.asked == 1
    else:
        with pytest.raises(ValueError, match="os error 5"):
            commit(writer, "test", index=index, written=3, sleep=slept.append)
        assert writer.outcomes == [None]            # the eleventh try was not made
    assert writer.calls == 10
    assert len(slept) == 9 and slept == list(PAUSES)


class _Uncountable(_Index):
    """An index the retried commit has saved but that cannot be read back to count it (Windows
    refusing the reopen, say)."""

    def reload(self):
        self.asked += 1
        raise ValueError(REFUSED)


def test_a_retried_commit_that_cannot_be_counted_fails_as_a_short_one():
    """No count is no check: the build fails with :class:`IncompleteCommit`, which the callers that
    write where the program opens its index answer by removing it, not with the reload's error."""
    index = _Uncountable(docs=10)
    with pytest.raises(IncompleteCommit, match="could not be counted") as raised:
        _commit(_Writer([ValueError(REFUSED), None]), index=index, written=10, sleep=lambda _s: None)
    assert index.asked == 1
    assert isinstance(raised.value.__cause__, ValueError)


class _Cancelled(Exception):
    """Stands in for a build's own cancellation (``IndexBuildCancelled``, ``BuildCancelled``)."""


@pytest.mark.parametrize("pressed_after", [1, 3, len(PAUSES) + 1],
                         ids=["the first refusal", "the third", "the last"])
def test_cancel_pressed_while_a_commit_is_refused_is_a_cancellation(pressed_after):
    """A build waiting out a held ``meta.json`` (about ten seconds of pauses) asks its Cancel after
    each refusal: pressed by then, the build stops as cancelled, without the pause that follows nor
    the remaining ones, and not with the refusal (which the desktop app shows as an indexing error)
    -- also when it was pressed during the last pause."""
    slept = []
    writer = _Writer([ValueError(REFUSED)] * (len(PAUSES) + 1))

    def check_cancel():
        if writer.calls >= pressed_after:
            raise _Cancelled()

    with pytest.raises(_Cancelled):
        _commit(writer, sleep=slept.append, pauses=PAUSES, check_cancel=check_cancel)
    assert writer.calls == pressed_after
    assert slept == list(PAUSES[:pressed_after - 1])


def _cancel_once(pressed):
    """A build's Cancel: raises its cancellation once ``pressed`` holds anything."""
    def check_cancel():
        if pressed:
            raise _Cancelled()
    return check_cancel


@pytest.mark.parametrize("next_try", ["short", "uncountable", "whole"],
                         ids=["would go through short", "could not be counted", "would go through whole"])
def test_cancel_pressed_during_a_pause_stops_before_the_next_try(next_try):
    """Pressed during the pause after a refusal: the next try is not made, and the build ends as
    cancelled. Not with :class:`IncompleteCommit`, which the desktop app shows as an indexing error,
    when that try would have gone through short or uncountable; and not as a success either, when
    it would have gone through whole: the build was cancelled."""
    pressed = []
    index = {"short": _Index(docs=9), "uncountable": _Uncountable(docs=10),
             "whole": _Index(docs=10)}[next_try]
    writer = _Writer([ValueError(REFUSED), None])
    with pytest.raises(_Cancelled):
        _commit(writer, index=index, written=10, sleep=lambda _s: pressed.append(True),
                check_cancel=_cancel_once(pressed))
    assert writer.calls == 1                 # the second try was never made
    assert index.asked == 0


@pytest.mark.parametrize("saved", ["short", "uncountable", "whole"])
def test_a_retried_commit_is_counted_before_cancel_is_taken(saved):
    """Pressed after the pause, while the retried commit runs (the check before it passed): the
    commit is counted first. Short, or not countable, it raises :class:`IncompleteCommit`, so the
    caller removes its index (a build in place would leave it to be opened at the next start) and
    then reports the cancellation; whole, the build ends as cancelled."""
    pressed = []

    class Writer(_Writer):
        def commit(self):
            if self.calls == 1:
                pressed.append(True)         # pressed while the second try runs
            return super().commit()

    writer = Writer([ValueError(REFUSED), None])
    index = {"short": _Index(docs=9), "uncountable": _Uncountable(docs=10),
             "whole": _Index(docs=10)}[saved]
    with pytest.raises(_Cancelled if saved == "whole" else IncompleteCommit):
        _commit(writer, index=index, written=10, sleep=lambda _s: None,
                check_cancel=_cancel_once(pressed))
    assert writer.calls == 2
    assert index.asked == 1                  # counted before Cancel was taken


def test_a_commit_that_goes_through_asks_no_cancel():
    asked = []
    assert _commit(_Writer([None]), check_cancel=lambda: asked.append(True)) == 1
    assert asked == []


@pytest.mark.parametrize("rel, where", [
    ("shared/indexer.py", "commit_index(writer, db_path, index=index, written=counted.added,\n"
                          "                         check_cancel=lambda: self._check_cancel(cancel))"),
    ("shared/editions_indexer.py", "commit_index(writer, db_path, index=index, written=len(docs),\n"
                                   "                 check_cancel=lambda: _check_stop(should_stop))"),
    ("shared/lab_engine.py", 'commit_index(writer, "the lab index", index=index, written=total_docs)'),
])
def test_the_build_commits_go_through_the_helper(rel, where):
    """With their true count, and the build's Cancel where it has one (the Lab rebuild has none)."""
    source = (ROOT / rel).read_text(encoding="utf-8")
    assert where in source
    assert "commit as commit_index" in source


class _RefusedOnce:
    """A real writer whose first commit Windows refuses, committing nothing."""

    def __init__(self, writer):
        self._writer = writer
        self.refused = False

    def commit(self):
        if not self.refused:
            self.refused = True
            raise ValueError(REFUSED)
        return self._writer.commit()


def _refused_once(seen):
    """Stands in for a build's ``commit_index``: its first commit is refused, so the real helper
    counts the index after the retry -- which passes only if the build said how many documents it
    really wrote."""
    def commit_index(writer, where, *, index, written, check_cancel=None):
        seen.append(written)
        return commit(_RefusedOnce(writer), where, index=index, written=written, pauses=(0.0,),
                      sleep=lambda _s: None, check_cancel=check_cancel)
    return commit_index


def test_a_real_index_short_of_the_documents_written_fails_after_a_retry(tmp_path):
    tantivy = pytest.importorskip("tantivy")
    builder = tantivy.SchemaBuilder()
    builder.add_text_field("unique_id", stored=True)
    schema = builder.build()
    for name, written, outcome in (("whole", 3, None), ("short", 4, IncompleteCommit)):
        folder = tmp_path / name
        folder.mkdir()
        index = tantivy.Index(schema, path=str(folder))
        writer = index.writer(heap_size=15_000_000, num_threads=1)
        for n in range(3):
            writer.add_document(tantivy.Document(unique_id=str(n)))
        if outcome is None:
            assert commit(_RefusedOnce(writer), name, index=index, written=written, pauses=(0.0,),
                          sleep=lambda _s: None) == 2
        else:
            with pytest.raises(outcome, match="holds 3 of the 4 documents"):
                commit(_RefusedOnce(writer), name, index=index, written=written, pauses=(0.0,),
                       sleep=lambda _s: None)
        writer = index = None
        gc.collect()


def test_the_main_build_counts_every_document_it_writes(tmp_path):
    """Pages, manuscripts and parts: the count the commit is checked against is every document
    written (the pages alone, the build's ``total_docs``, would fail every retried commit)."""
    from shared import indexer
    from tests.index_build_fixture import build_index
    seen = []
    with patch.object(indexer, "commit_index", _refused_once(seen)):
        build_index(tmp_path / "built")
    assert len(seen) == 1 and seen[0] > 0


class _UnreadableIndex:
    """A real index whose reload Windows refuses: the retried commit saved it, and it cannot be
    counted."""

    def __init__(self, index):
        self._index = index

    def reload(self):
        raise ValueError(REFUSED)


def _short_after_a_retry(saved_at=None, uncountable=False):
    """Stands in for a build's ``commit_index`` as Windows can make it go: the first commit is
    refused, the real helper tries again and that commit saves the index, but a writer thread's
    documents were lost (one short of those written here), so the helper raises
    :class:`IncompleteCommit`; ``uncountable``: the saved index cannot be read back to count it,
    which fails the same way. ``saved_at(where)`` gives the folder to check: whether the saved
    index opened at that moment is appended to the list it returns."""
    opened = []

    def commit_index(writer, where, *, index, written, check_cancel=None):
        try:
            return commit(_RefusedOnce(writer), where,
                          index=_UnreadableIndex(index) if uncountable else index,
                          written=written + 1, pauses=(0.0,), sleep=lambda _s: None,
                          check_cancel=check_cancel)
        except IncompleteCommit:
            opened.append(_opens(saved_at(where) if saved_at else where))
            raise
        finally:
            writer = index = None    # as the helper does: the traceback holds no file of the build

    return commit_index, opened


def _opens(path):
    """What the program does with the folder at its next start (``SearchEngine.reload_index``,
    ``LabEngine._reload_lab_index``): any index there that Tantivy opens is used."""
    tantivy = pytest.importorskip("tantivy")
    if not os.path.exists(path):
        return False
    try:
        tantivy.Index.open(str(path))
    except Exception:
        return False
    return True


SHORT_OR_UNCOUNTED = pytest.mark.parametrize("uncountable", [False, True],
                                             ids=["short of documents", "not countable"])


@SHORT_OR_UNCOUNTED
def test_an_in_place_build_short_of_documents_leaves_no_index_to_open(tmp_path, uncountable):
    """Built in place of the live index (the build without ``beside``), a retried commit that came
    out short (or that could not be counted) has saved an index the program would open at its next
    start, missing manuscripts with nothing to say so: the build removes it, and the error is still
    raised."""
    from shared import indexer
    from shared.index_swap import live_index_path
    from tests.index_build_fixture import build_index
    root = tmp_path / "built"
    short, opened = _short_after_a_retry(uncountable=uncountable)
    with patch.object(indexer, "commit_index", short), \
            pytest.raises(IncompleteCommit, match="Build the index again"):
        build_index(root)
    assert opened == [True]                  # the short index had been saved, and opened
    assert not _opens(live_index_path(str(root)))
    assert not os.path.exists(live_index_path(str(root)))


class _OutOfMemoryIndex:
    """A real index whose reload runs out of memory: the retried commit saved it, unchecked."""

    def __init__(self, index):
        self._index = index

    def reload(self):
        raise MemoryError()


def _out_of_memory_counting_a_retry(writer, where, *, index, written, check_cancel=None):
    """Stands in for a build's ``commit_index``: the first commit is refused, the retried one saves
    the index, and counting it runs out of memory (raised as it is, never as another error)."""
    try:
        return commit(_RefusedOnce(writer), where, index=_OutOfMemoryIndex(index), written=written,
                      pauses=(0.0,), sleep=lambda _s: None, check_cancel=check_cancel)
    finally:
        writer = index = None


def test_an_in_place_build_out_of_memory_counting_a_retry_leaves_no_index_to_open(tmp_path):
    """The retried commit has saved the index, and whether it holds every document is unknown:
    the memory error is raised, and the in-place index removed as a short one is."""
    from shared import indexer
    from shared.index_swap import live_index_path
    from tests.index_build_fixture import build_index
    root = tmp_path / "built"
    with patch.object(indexer, "commit_index", _out_of_memory_counting_a_retry), \
            pytest.raises(MemoryError):
        build_index(root)
    assert not _opens(live_index_path(str(root)))


def test_a_lab_rebuild_out_of_memory_counting_a_retry_leaves_no_index_to_open(tmp_path):
    lab_dir = tmp_path / "lab_index"
    with pytest.raises(MemoryError):
        _rebuild_lab(tmp_path, _out_of_memory_counting_a_retry)
    assert not _opens(lab_dir)


def test_a_count_out_of_memory_is_raised_as_a_memory_error():
    from shared.tantivy_commit import CountOutOfMemory
    with pytest.raises(MemoryError) as raised:
        _commit(_Writer([ValueError(REFUSED), None]), index=_OutOfMemoryIndex(None), written=10,
                sleep=lambda _s: None)
    assert isinstance(raised.value, CountOutOfMemory)


def test_memory_running_out_after_a_whole_in_place_commit_leaves_its_index(tmp_path):
    """Only a retried commit's count that ran out of memory leaves an unchecked index: memory
    running out later in the build (the commit went through and was whole) leaves the index the
    program opens, as before."""
    from shared import indexer
    from shared.index_swap import live_index_path
    from tests.index_build_fixture import build_index
    root = tmp_path / "built"

    def out_of_memory(_browse_map):
        raise MemoryError()

    with patch.object(indexer, "dedupe_browse_map", out_of_memory), pytest.raises(MemoryError):
        build_index(root)
    assert _opens(live_index_path(str(root)))


def test_cancel_pressed_while_a_short_retry_ran_removes_its_index_and_cancels(tmp_path):
    """Built in place, a retried commit comes out short while Cancel is pressed: the short index
    is removed, as without Cancel, and the build ends as cancelled, not with an indexing error."""
    from shared import indexer
    from shared.index_swap import live_index_path
    from shared.indexer import IndexBuildCancelled
    from tests.index_build_fixture import build_index
    root = tmp_path / "built"
    short, opened = _short_after_a_retry()
    pressed = threading.Event()

    def commit_index(*args, **kwargs):
        try:
            return short(*args, **kwargs)
        finally:
            pressed.set()                    # pressed while the retried commit ran

    with patch.object(indexer, "commit_index", commit_index), pytest.raises(IndexBuildCancelled):
        build_index(root, cancel=pressed.is_set)
    assert opened == [True]                  # the short index had been saved
    assert not _opens(live_index_path(str(root)))
    assert not os.path.exists(live_index_path(str(root)))


class _RefusedThroughout:
    """A real writer whose every commit Windows refuses (a file of it held open throughout)."""

    def __init__(self, writer):
        self._writer = writer

    def commit(self):
        raise ValueError(REFUSED)


def _refused_throughout(pressed):
    """Stands in for a build's ``commit_index``: the real helper with a writer that is refused at
    every try, and quick pauses, at each of which Cancel is pressed (``pressed`` set)."""
    def commit_index(writer, where, *, index, written, check_cancel=None):
        try:
            return commit(_RefusedThroughout(writer), where, index=index, written=written,
                          pauses=(0.5,) * 3, sleep=lambda _s: pressed.set(), check_cancel=check_cancel)
        finally:
            writer = index = None
    return commit_index


def test_cancel_pressed_while_the_main_commit_is_refused_ends_the_build_as_cancelled(tmp_path):
    """The main build's commit waits out a held ``meta.json``; Cancel pressed meanwhile ends the
    build as cancelled (the desktop app closes, or says it stopped), not with the refusal it would
    show as an indexing error."""
    from shared import indexer
    from shared.indexer import IndexBuildCancelled
    from tests.index_build_fixture import build_index
    pressed = threading.Event()
    with patch.object(indexer, "commit_index", _refused_throughout(pressed)), \
            pytest.raises(IndexBuildCancelled):
        build_index(tmp_path / "built", cancel=pressed.is_set)
    assert pressed.is_set()


class _RefusedFirst:
    """A real writer whose first commit Windows refuses; the next one goes through. Each try is
    recorded in ``tries``."""

    def __init__(self, writer, tries):
        self._writer = writer
        self._tries = tries

    def commit(self):
        self._tries.append(True)
        if len(self._tries) == 1:
            raise ValueError(REFUSED)
        return self._writer.commit()


def test_cancel_pressed_during_the_main_commits_pause_is_a_cancellation(tmp_path):
    """The main build's commit is refused once, and Cancel is pressed during the pause: the build
    ends as cancelled at once. The next try, which would go through (whole, short or not
    countable), is not made, so no indexing error can follow a cancelled build."""
    from shared import indexer
    from shared.indexer import IndexBuildCancelled
    from tests.index_build_fixture import build_index
    pressed, tries = threading.Event(), []

    def commit_index(writer, where, *, index, written, check_cancel=None):
        try:
            return commit(_RefusedFirst(writer, tries), where, index=index, written=written,
                          pauses=(0.5,), sleep=lambda _s: pressed.set(), check_cancel=check_cancel)
        finally:
            writer = index = None

    with patch.object(indexer, "commit_index", commit_index), pytest.raises(IndexBuildCancelled):
        build_index(tmp_path / "built", cancel=pressed.is_set)
    assert pressed.is_set() and len(tries) == 1


def _lab_corpus(tmp_path):
    from tests.test_lab_stop_reports_cut_off import COMPOSITION, FILLER
    corpus = tmp_path / "Transcriptions.txt"
    with corpus.open("w", encoding="utf-8") as f:
        for n in range(5):
            f.write(f"==> 99{n:016d}_IE{n}_P{n}_FL{n} <==\n{COMPOSITION}\n{FILLER} {n}\n")
    return corpus


def _report_stamp(folder):
    try:
        return os.stat(os.path.join(folder, "HTR_Frequency_Analysis.csv")).st_mtime_ns
    except OSError:
        return None


def _rebuild_lab(tmp_path, commit_index):
    """The Lab rebuild over five documents, with every path it writes under ``tmp_path``: its
    index, and the letter-frequency report ``calculate_smart_weights`` writes on the way (left to
    the program's own place, it replaced the user's report in Documents). The report is checked to
    land here, and the program's own report folder to be left as it was. The program's logs too: the
    rebuild can be the first to import ``genizah_core``, which opens them; their paths are moved
    here, and no log file is opened at all (``quiet_program_logs``). Returns what the rebuild
    returned, or the error it raised."""
    from shared import lab_engine
    from shared.config import Config
    from shared.lab_engine import LabEngine
    from shared.lab_settings import LabSettings
    from tests.test_lab_stop_reports_cut_off import _Meta
    programs_reports = Config.REPORTS_DIR
    before = _report_stamp(programs_reports)
    patches = {"LAB_INDEX_DIR": str(tmp_path / "lab_index"), "FILE_V8": str(_lab_corpus(tmp_path)),
               "FILE_V7": str(tmp_path / "none.txt"), "LAB_WEIGHTS_FILE": str(tmp_path / "none.json"),
               "LOCAL_LAB_INDEX_DIR": str(tmp_path / "no_local_lab"),
               "REPORTS_DIR": str(tmp_path / "reports"),
               "LOG_FILE": str(tmp_path / "genizah.log"), "LAB_DIR": str(tmp_path / "lab"),
               "LAB_LOG_FILE": str(tmp_path / "lab" / "lab_genizah.log")}
    outcome = None
    with patch.multiple(Config, **patches), patch.object(LabSettings, "load", lambda self: None), \
            patch.object(lab_engine, "commit_index", commit_index):
        for name in patches:
            assert pathlib.Path(getattr(Config, name)).is_relative_to(tmp_path), name
        engine = LabEngine(_Meta(), None, settings=LabSettings())
        try:
            outcome = engine.rebuild_lab_index()
        except IncompleteCommit as exc:
            outcome = exc
        finally:
            engine = None
            gc.collect()
        assert "genizah_core" in sys.modules
        assert program_log_files() == []     # no log file opened, the paths above notwithstanding
    assert _report_stamp(tmp_path / "reports") is not None       # the report was written here
    assert _report_stamp(programs_reports) == before             # and not in the program's folder
    return outcome


def test_the_lab_rebuild_counts_every_document_it_writes(tmp_path):
    seen = []
    assert _rebuild_lab(tmp_path, _refused_once(seen)) == 5
    assert seen == [5]


def test_a_lab_rebuild_over_an_old_lab_index_holds_only_the_new_documents(tmp_path):
    """The retried commit is counted against the documents written: an earlier Lab index's would be
    counted with them."""
    _saved_index(tmp_path / "lab_index", docs=3)
    seen = []
    assert _rebuild_lab(tmp_path, _refused_once(seen)) == 5
    assert seen == [5]


def test_a_lab_rebuild_whose_old_index_cannot_be_removed_counts_only_the_new_documents(tmp_path):
    """An earlier Lab index that stays (a file of it held open) is not built on: the rebuild's
    index starts empty, and its retried commit counts the 5 documents written, not 8."""
    lab_dir = _saved_index(tmp_path / "lab_index", docs=3)
    seen, refused = [], []
    with _held(os.listdir(lab_dir), refused):
        assert _rebuild_lab(tmp_path, _refused_once(seen)) == 5
    assert seen == [5]
    assert refused                           # the earlier index's files did stay


def _held(names, refused):
    """The files named are held open (by a scanner, a backup): removing one is refused, as
    Windows refuses it. Each refusal is added to ``refused``."""
    names, real_remove = set(names), os.remove

    def remove(path, *args, **kwargs):
        if os.path.basename(os.fspath(path)) in names:
            refused.append(os.path.basename(os.fspath(path)))
            raise PermissionError(13, "The process cannot access the file", path)
        return real_remove(path, *args, **kwargs)

    return patch.object(os, "remove", remove)


def test_documents_a_lab_retry_lost_are_not_made_up_by_an_old_index_left_behind(tmp_path):
    """The earlier Lab index (3 documents) could not be removed, and the retried commit lost 3 of
    the documents written: the rebuild fails, as it does over an empty folder, and is not passed on
    the old index's documents."""
    from shared import lab_engine
    lab_dir = _saved_index(tmp_path / "lab_index", docs=3)
    old_files, real_start_build, refused = os.listdir(lab_dir), lab_engine.start_build, []

    def held_at_first(path, **kwargs):
        with _held(old_files, refused):      # held for the rebuild's removal, let go after
            real_start_build(path, **kwargs)

    def lost_three(writer, where, *, index, written, check_cancel=None):
        try:
            return commit(_RefusedOnce(writer), where, index=index, written=written + 3,
                          pauses=(0.0,), sleep=lambda _s: None, check_cancel=check_cancel)
        finally:
            writer = index = None

    with patch.object(lab_engine, "start_build", held_at_first):
        assert isinstance(_rebuild_lab(tmp_path, lost_three), IncompleteCommit)
    assert refused                           # the earlier index's files did stay
    assert not _opens(lab_dir)               # and the short index is removed, as over an empty folder


@SHORT_OR_UNCOUNTED
def test_a_lab_rebuild_short_of_documents_leaves_no_index_to_open(tmp_path, uncountable):
    """The Lab index is rebuilt where it is opened (``Config.LAB_INDEX_DIR``), and
    ``_reload_lab_index`` takes any index that opens: a short (or uncounted) retried commit's index
    goes."""
    lab_dir = tmp_path / "lab_index"
    short, opened = _short_after_a_retry(saved_at=lambda _where: lab_dir, uncountable=uncountable)
    raised = _rebuild_lab(tmp_path, short)
    assert isinstance(raised, IncompleteCommit)
    assert opened == [True]
    assert not _opens(lab_dir)
    assert not lab_dir.exists()


def _saved_index(folder, docs=3):
    """A real index of ``docs`` documents in ``folder``, committed and let go."""
    tantivy = pytest.importorskip("tantivy")
    builder = tantivy.SchemaBuilder()
    builder.add_text_field("unique_id", stored=True)
    folder.mkdir()
    index = tantivy.Index(builder.build(), path=str(folder))
    writer = index.writer(heap_size=15_000_000, num_threads=1)
    for n in range(docs):
        writer.add_document(tantivy.Document(unique_id=str(n)))
    commit(writer, "test fixture", index=index, written=docs)   # a refused meta.json tried again
    writer.wait_merging_threads()
    writer = index = None
    gc.collect()
    assert _opens(folder)
    return folder


def test_an_incomplete_index_whose_folder_stays_held_opens_no_more(tmp_path):
    """The short index's folder cannot be removed (a file of it held open throughout: here its
    removal does nothing): its ``meta.json`` goes first, at each try, and without it Tantivy opens
    no index there, so the program finds none at its next start."""
    import shutil
    folder = _saved_index(tmp_path / "short")
    slept = []
    with patch.object(shutil, "rmtree", lambda path, ignore_errors=False: None):
        assert tantivy_commit.discard_incomplete(str(folder), pauses=(0.0, 0.0), sleep=slept.append)
    assert folder.exists() and not (folder / "meta.json").exists()
    assert not _opens(folder)
    assert slept == [0.0, 0.0]               # the folder was tried for, through every pause


def test_an_incomplete_index_with_a_segment_file_held_open_opens_no_more(tmp_path):
    """Real files: a file of the saved index held open by another handle, as a scanner holds one
    (on Windows it cannot be deleted, and the folder stays; elsewhere it can)."""
    folder = _saved_index(tmp_path / "short")
    segment = next(p for p in folder.iterdir() if p.suffix == ".store")
    with open(segment, "rb"):
        assert tantivy_commit.discard_incomplete(str(folder), pauses=(0.0,), sleep=lambda _s: None)
        assert not _opens(folder)
        assert folder.exists() is (sys.platform == "win32")


@pytest.mark.skipif(sys.platform != "win32", reason="an open file blocks its deletion on Windows only")
def test_an_incomplete_index_whose_meta_json_stays_held_is_reported(tmp_path, monkeypatch):
    folder = _saved_index(tmp_path / "short")
    errors = []
    monkeypatch.setattr(tantivy_commit.LOGGER, "error", lambda message, *args: errors.append(message % args))
    with open(folder / "meta.json", "rb"):
        assert tantivy_commit.discard_incomplete(str(folder), pauses=(0.0,), sleep=lambda _s: None) is False
    assert (folder / "meta.json").exists()
    assert len(errors) == 1 and "could not be removed" in errors[0]    # said, with the folder


def test_no_build_commits_the_writer_by_hand():
    """Except the seam build, whose source is pinned to the builder version: it is built again
    whole instead (``Indexer._build_seams_retried``)."""
    import inspect

    from shared.indexer import Indexer
    for rel in ("shared/editions_indexer.py", "shared/lab_engine.py"):
        assert "writer.commit()" not in (ROOT / rel).read_text(encoding="utf-8"), rel
    assert "writer.commit()" not in inspect.getsource(Indexer._build)
    source = (ROOT / "shared/indexer.py").read_text(encoding="utf-8")
    assert source.count("writer.commit()") == 1
    assert "writer.commit()" in inspect.getsource(Indexer._build_seam_index)
    assert "self._build_seams_retried(seam_path" in inspect.getsource(Indexer._build)
    assert "self._build_seam_index(seam_path" not in inspect.getsource(Indexer._build)


class _SeamBuilder:
    """Stands in for an Indexer: ``_build_seam_index`` refuses its commit ``refusals`` times,
    leaving a part-built folder each time, then returns its counts."""
    SEAM_BUILD_PAUSES = (0.0, 0.0)

    @staticmethod
    def _check_cancel(cancel):
        from shared.indexer import Indexer
        Indexer._check_cancel(cancel)

    def __init__(self, refusals, error=REFUSED):
        self.refusals = refusals
        self.error = error
        self.calls = 0
        self.folders_seen = []

    def _build_seam_index(self, seam_path, system_pages, seam_words, *, phase_callback=None, cancel=None):
        self.calls += 1
        self.folders_seen.append(sorted(os.listdir(seam_path)) if os.path.isdir(seam_path) else None)
        os.makedirs(seam_path, exist_ok=True)
        with open(os.path.join(seam_path, f"attempt{self.calls}.idx"), "w", encoding="utf-8") as fh:
            fh.write("part")
        if self.calls <= self.refusals:
            raise ValueError(self.error)
        return {"count": 7}


def _retried(builder, tmp_path, cancel=None):
    from shared.indexer import Indexer
    return Indexer._build_seams_retried(builder, str(tmp_path / "seams"), {}, 2, cancel=cancel)


@pytest.mark.parametrize("pressed_at", [1, 2], ids=["before the pause", "during the pause or removal"])
def test_cancel_stops_a_seam_retry(tmp_path, pressed_at):
    """Cancel pressed while a refused seam build waits: no second build of the seams (the next
    check inside it comes only after every chain is built)."""
    from shared.indexer import IndexBuildCancelled
    asked = []

    def cancel():
        asked.append(True)
        return len(asked) >= pressed_at

    builder = _SeamBuilder(refusals=2)
    with pytest.raises(IndexBuildCancelled):
        _retried(builder, tmp_path, cancel=cancel)
    assert builder.calls == 1
    assert len(asked) == pressed_at
    # Pressed before the pause: the refused attempt's folder is not even removed (the caller
    # discards a cancelled build's folder).
    assert (tmp_path / "seams").exists() is (pressed_at == 1)


def test_cancel_pressed_while_the_seam_folder_is_held_is_a_cancellation(tmp_path, monkeypatch):
    """The refused attempt's folder stays held (a scanner keeps a file of it open), so its removal
    keeps trying, for about ten seconds: Cancel pressed meanwhile stops the removal at its next
    try and ends the build as cancelled, not with the refusal (which the desktop app would show
    as an indexing error)."""
    import shutil

    from shared.indexer import IndexBuildCancelled
    removals = []
    monkeypatch.setattr(shutil, "rmtree", lambda path, ignore_errors=False: removals.append(path))
    asked = []

    def cancel():
        asked.append(True)
        return len(asked) >= 2          # not before the pause; pressed during the removal

    builder = _SeamBuilder(refusals=1)
    started = time.monotonic()
    with pytest.raises(IndexBuildCancelled):
        _retried(builder, tmp_path, cancel=cancel)
    assert time.monotonic() - started < 2.0     # not the removal's ten seconds of pauses
    assert builder.calls == 1
    assert len(removals) == 1                   # its first try; Cancel was then seen
    assert (tmp_path / "seams").exists()        # still held: the caller discards a cancelled build


def test_a_removal_asks_stop_between_its_tries(tmp_path):
    import shutil
    held = tmp_path / "held"
    held.mkdir()
    slept, removals, asked = [], [], []
    with patch.object(shutil, "rmtree", lambda path, ignore_errors=False: removals.append(path)):
        assert tantivy_commit.remove_folder(str(held), pauses=(5.0, 5.0), sleep=slept.append,
                                            stop=lambda: asked.append(True) or len(asked) >= 2) is False
    assert removals == [str(held)] * 2          # the first try, then one after a pause
    assert slept == [5.0] and len(asked) == 2   # stopped before the second pause


def test_a_refused_seam_build_is_built_again_from_an_empty_folder(tmp_path):
    builder = _SeamBuilder(refusals=2)
    assert _retried(builder, tmp_path) == {"count": 7}
    assert builder.calls == 3
    assert builder.folders_seen == [None, None, None]     # nothing of a refused attempt kept
    assert os.listdir(tmp_path / "seams") == ["attempt3.idx"]


def test_the_seam_build_gives_up_with_the_refusal(tmp_path):
    builder = _SeamBuilder(refusals=3)
    with pytest.raises(ValueError, match="os error 5"):
        _retried(builder, tmp_path)
    assert builder.calls == 3


def test_cancel_pressed_while_the_last_seam_build_runs_is_a_cancellation(tmp_path):
    """Windows refuses every seam build; Cancel is pressed while the last one runs: the build ends
    as cancelled (the desktop app closes, or says it stopped), not with the refusal, which it would
    show as an indexing error."""
    from shared.indexer import IndexBuildCancelled
    builder = _SeamBuilder(refusals=3)
    with pytest.raises(IndexBuildCancelled):
        _retried(builder, tmp_path, cancel=lambda: builder.calls >= 3)
    assert builder.calls == 3


def test_another_seam_error_is_raised_at_once(tmp_path):
    builder = _SeamBuilder(refusals=1, error="Schema error")
    with pytest.raises(ValueError, match="Schema error"):
        _retried(builder, tmp_path)
    assert builder.calls == 1


def test_the_local_library_shares_the_test_of_the_error():
    from shared.local_indexer import LocalIndexer
    assert LocalIndexer._is_windows_access_denied(ValueError(REFUSED))
    assert not LocalIndexer._is_windows_access_denied(ValueError("Bad query syntax"))


@pytest.mark.skipif(sys.platform != "win32", reason="the refusal is Windows' own")
def test_on_windows_a_second_handle_refuses_commits_and_retrying_records_every_document(tmp_path):
    """The fault itself, against real Tantivy: a thread keeps opening ``meta.json`` (a scanner's
    part). Plain commits are refused (measured 55 % of them; none refused in 24 is about 5e-9),
    and commits through the helper all go through with every document found, each once.

    The helper is given 60 short pauses here, not the build's ten tries: this holder opens the
    file in a tight loop, harder than a scanner, and ten refusals in a row (about 0.55 ** 10 a
    commit if they fall independently) would fail one of these 24 commits now and then. What
    this pins is that retrying records every document; ``PAUSES`` is pinned above."""
    tantivy = pytest.importorskip("tantivy")
    builder = tantivy.SchemaBuilder()
    builder.add_text_field("unique_id", stored=True)
    schema = builder.build()
    stop = threading.Event()
    target = {"path": None}

    def hold():
        while not stop.is_set():
            path = target["path"]
            if path:
                try:
                    with open(os.path.join(path, "meta.json"), "rb") as fh:
                        fh.read()
                        time.sleep(0.002)
                except OSError:
                    pass
            time.sleep(0.001)

    holder = threading.Thread(target=hold, daemon=True)
    holder.start()
    try:
        def build(name, do_commit):
            path = tmp_path / name
            path.mkdir()
            index = tantivy.Index(schema, path=str(path))
            target["path"] = str(path)
            writer = index.writer(heap_size=15_000_000, num_threads=1)
            refused = 0
            for n in range(24):
                writer.add_document(tantivy.Document(unique_id=str(n)))
                try:
                    do_commit(writer, index, n + 1)
                except ValueError as exc:
                    assert is_access_denied(exc), exc
                    refused += 1
            writer.wait_merging_threads()
            target["path"] = None
            writer = None
            index.reload()
            searcher = index.searcher()
            ids = [searcher.doc(address)["unique_id"][0]
                   for _score, address in searcher.search(tantivy.Query.all_query(), limit=100).hits]
            return refused, sorted(ids, key=int)

        plain_refused, _ = build("plain", lambda w, _index, _written: w.commit())
        assert plain_refused > 0, "the second handle no longer reproduces the refusal"
        tries = []
        helped_refused, ids = build("helped", lambda w, index, written: tries.append(
            commit(w, "test", index=index, written=written, pauses=(0.05,) * 60)))
        assert helped_refused == 0
        assert ids == [str(n) for n in range(24)]     # every document, each once
        assert max(tries) > 1          # the helper did meet refusals, and got past them
    finally:
        stop.set()
        holder.join(timeout=2)


def test_a_folder_held_open_for_a_moment_is_removed_once_it_is_let_go(tmp_path):
    """The refused seam attempt's folder: the handle that refused the commit can refuse its
    removal too (on Windows an open file cannot be deleted); it is tried again."""
    from shared.tantivy_commit import remove_folder
    folder = tmp_path / "seams"
    folder.mkdir()
    held = open(folder / "meta.json", "w", encoding="utf-8")   # noqa: SIM115 -- held on purpose
    slept = []

    def let_go(pause):
        slept.append(pause)
        held.close()

    try:
        assert remove_folder(str(folder), sleep=let_go)
        assert not folder.exists()
        if sys.platform == "win32":
            assert slept == [PAUSES[0]]          # refused once while held, then removed
    finally:
        held.close()


@pytest.mark.skipif(sys.platform != "win32", reason="an open file blocks its deletion on Windows only")
def test_a_folder_held_open_throughout_is_reported_not_removed(tmp_path):
    from shared.tantivy_commit import remove_folder
    folder = tmp_path / "seams"
    folder.mkdir()
    with open(folder / "meta.json", "w", encoding="utf-8"):
        assert remove_folder(str(folder), pauses=(0.0, 0.0), sleep=lambda p: None) is False
        assert folder.exists()


def test_the_module_logs_under_the_programs_logger():
    assert tantivy_commit.LOGGER.name.startswith("genizah.")
