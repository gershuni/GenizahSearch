# -*- coding: utf-8 -*-
"""A Tantivy commit that Windows refused is tried again, and a retry that lost documents fails.

Tantivy saves ``meta.json`` by writing a temporary file and renaming it over the old one. Windows
refuses that rename ("An IO error occurred: 'Access is denied. (os error 5)'") while anything else
has ``meta.json`` open, whatever sharing that handle allows: a virus scanner, a search indexer, a
backup. Measured 2026-12-21 on Windows 11 (``tests/test_tantivy_commit.py`` pins the logic; the
measurement script is kept in the private repository): with a second thread opening ``meta.json``
in a loop, 55 % of 320 one-document commits were refused at the first try, and 61 % when that
handle allowed ``FILE_SHARE_DELETE``; every refused commit went through when tried again (at most
18 tries 0.1 s apart under that constant load), and every document was found afterwards. Tantivy
alone: no refusal in 2,240 commits.

A refused ``meta.json`` loses nothing: Tantivy has recorded the new segments before it saves the
file, so the next commit saves them. So a build tries again after a pause, a growing one, for about
ten seconds, and fails with Tantivy's own message only after that; a build's Cancel is asked after
each refusal and each pause (``check_cancel``), so Cancel meanwhile ends it as cancelled, whatever a
later try would save. Any other error is raised
at once, and so is an error 5 on any other system (on Linux it is EIO, a disk's input/output error).

The same refusal can also come from a writer thread, and that one loses documents. Every file a
thread creates for a new segment is first recorded in ``.managed.json``, which Tantivy rewrites by
the same rename; if Windows refuses it, the thread stops, its documents are dropped, and the commit
raises the refusal (Tantivy 0.25: ``ManagedDirectory::open_write`` and
``IndexWriter::prepare_commit``). Tried again, the commit then goes through without them. So after
a commit that needed more than one try, the index must hold every document the build wrote, or
:class:`IncompleteCommit` ends the build as the refusal did before (and so does a count that cannot
be taken). Each caller says how many it wrote (``written``) and gives its index to count them. By
then the short index is saved: a build that writes where the program opens its index (the main
build in place, the Lab rebuild) removes its folder, ``meta.json`` first (:func:`discard_incomplete`);
one built beside the live index discards it as it discards any failed build; and an editions
generation stops before its meta and format marker are written, so it never passes
``editions_search.check_generation`` and is never used.

The seam index's commit is the exception: ``Indexer._build_seam_index`` writes the seam documents,
its source is pinned to the builder version, so the build tries that whole step again instead
(``Indexer._build_seams_retried``), in an emptied folder and with one commit per attempt: an attempt
that lost a thread's documents is thrown away with its folder. The local library's indexer has its
own retry (``shared/local_indexer.py::_commit_writer_with_retry``), with its own envelope and
message; it shares the test of the error.

A build that stops part way is not opened either. The main build and the Lab rebuild write
:data:`BUILD_MARKER` into their folder before they remove or write anything there
(:func:`start_build`), and remove it only once they have finished (:func:`finish_build`). A
build that stopped -- Cancel, an error, the program closed, the machine switched off -- leaves
it, and a folder holding it is no index (:func:`build_unfinished`, :func:`index_ready`): the
program does not open it (``SearchEngine.reload_index``, ``LabEngine._reload_lab_index``), and
the desktop offers the download or a build (``index_download.index_present``,
``data_catalog``). Before, the program opened whatever Tantivy found there: an empty index after
a build cancelled in place, a half-built one after a failure. An index without the marker (built
before it, downloaded) opens as before.
"""

from __future__ import annotations

import logging
import os
import re
import stat
import time

LOGGER = logging.getLogger("genizah.tantivy_commit")

#: The pauses between tries, in seconds: ten tries in all, about 9.4 s of pauses.
PAUSES = (0.1, 0.2, 0.3, 0.5, 0.75, 1.0, 1.5, 2.0, 3.0)


class IncompleteCommit(RuntimeError):
    """A commit went through after a refusal with fewer (or more) documents than were written."""


class CountOutOfMemory(MemoryError):
    """A commit went through after a refusal, and counting its documents ran out of memory: the
    index is saved and unchecked. Still a memory error, raised as one; the builds that write where
    the program opens the index remove it, as they remove a short one, on this one alone (a memory
    error elsewhere in a build leaves a checked index as it was)."""


def _on_windows() -> bool:
    return os.name == "nt"


def is_access_denied(exc: BaseException) -> bool:
    """Windows' ERROR_ACCESS_DENIED as the Tantivy binding raises it: a ValueError whose message
    carries the OS's words (the binding turns every IO error into one). Only on Windows: elsewhere
    error 5 is another error (EIO on Linux), and it is raised at once."""
    if not _on_windows():
        return False
    message = str(exc) or ""
    return bool(_OS_ERROR_5.search(message)) or "access is denied" in message.lower()


_OS_ERROR_5 = re.compile(r"os error 5(?!\d)")   # not 50 (not supported), 53, ...


class CountingWriter:
    """A writer that counts the documents given to it (``added``), for a build whose documents
    are written in several places; everything else goes to the writer."""

    def __init__(self, writer):
        self._writer = writer
        self.added = 0

    def add_document(self, doc):
        self.added += 1
        return self._writer.add_document(doc)

    def __getattr__(self, name):
        return getattr(self._writer, name)


def committed_docs(index) -> int:
    """How many documents the index holds as last committed."""
    index.reload()
    return index.searcher().num_docs


def commit(writer, where: str, *, index, written: int, pauses=PAUSES, sleep=time.sleep,
           check_cancel=None) -> int:
    """``writer.commit()``, tried again after each of ``pauses`` while Windows refuses it.

    ``where`` names the index in the log. ``index`` is the writer's index and ``written`` the number
    of documents it holds once committed (every document the build wrote, into an empty index):
    checked after a commit that needed more than one try, since a refusal in a writer thread loses
    its documents; a count that cannot be taken then is no check, and fails as a short one does.
    ``check_cancel``, a callable (a build's Cancel), raises the build's own cancellation when Cancel
    was pressed. It is called after each refusal (before the pause, and before the last refusal is
    raised), after each pause (before the next try), and after a retried commit went through and was
    counted whole: a build waiting out a held ``meta.json`` stops as cancelled, not with the refusal,
    which the desktop app would show as an indexing error. A retried commit is counted before Cancel
    is taken, so one that came out short (or not countable) raises :class:`IncompleteCommit` and its
    index is removed by the caller, which then reports the cancellation (``Indexer.create_index``).
    A commit that goes through at the first try never asks. Returns how many
    tries it took (1: the usual case). Raises the last refusal when every try was refused,
    :class:`IncompleteCommit` when a retried commit went through short (or could not be counted),
    and any other error at once."""
    tries = 0
    try:
        for pause in (0.0, *pauses):
            if pause:
                sleep(pause)
            if tries and check_cancel is not None:
                check_cancel()          # pressed during the pause: no further try
            tries += 1
            try:
                writer.commit()
            except ValueError as exc:
                if not is_access_denied(exc):
                    raise
                if check_cancel is not None:
                    check_cancel()      # Cancel pressed meanwhile: the build's cancellation
                if tries > len(pauses):
                    raise
                LOGGER.warning("Index commit refused by Windows (%s, try %d of %d), trying again: %s",
                               where, tries, len(pauses) + 1, exc)
                continue
            if tries > 1:
                # Counted before Cancel is taken: a short index raises IncompleteCommit, which the
                # callers remove (a build in place would otherwise leave it to be opened).
                try:
                    found = committed_docs(index)
                except MemoryError as exc:
                    raise CountOutOfMemory(
                        f"The index commit went through on try {tries} ({where}), but counting its "
                        "documents ran out of memory. Build the index again."
                    ) from exc.with_traceback(None)
                except Exception as exc:
                    # The retried commit has saved the index, but whether it lost a thread's
                    # documents is unknown: the callers remove it as they remove a short one. The
                    # reload's traceback would keep the index (and its files) alive through its
                    # frames, and the folder from being removed: chained without it.
                    raise IncompleteCommit(
                        f"The index commit went through on try {tries} ({where}), but its documents "
                        f"could not be counted ({exc}): Windows refused a file of the build, and "
                        "some of its documents may have been lost. Build the index again."
                    ) from exc.with_traceback(None)
                if found != written:
                    raise IncompleteCommit(
                        f"The index commit went through on try {tries} ({where}), but the index holds "
                        f"{found:,} of the {written:,} documents written: Windows refused a file of "
                        "the build, and its documents were lost. Build the index again.")
                LOGGER.info("Index commit went through on try %d (%s), all %d documents recorded",
                            tries, where, found)
                if check_cancel is not None:
                    check_cancel()      # pressed while it ran: cancelled, the index whole
            return tries
        raise AssertionError("unreachable")  # the last try returns or raises
    finally:
        # A raised error's traceback keeps this frame, and the frame its writer and index: dropped
        # here, so that the caller dropping its own references closes the index's files (on Windows
        # they would keep a failed build's folder from being removed).
        writer = None
        index = None


def remove_folder(path: str, *, pauses=PAUSES, sleep=time.sleep, stop=None) -> bool:
    """Remove the folder at ``path``, trying again after each of ``pauses`` while a file in it is
    held open (the same handles that refuse a commit refuse a delete). True once it is gone.

    ``stop``, a callable (a build's Cancel), is asked before each pause: when it answers True the
    removal gives up at once and returns False, and the caller reports the cancellation."""
    import shutil  # noqa: PLC0415 -- only after a refusal

    for pause in (None, *pauses):
        if pause is not None:
            if stop is not None and stop():
                return False
            sleep(pause)
        shutil.rmtree(path, ignore_errors=True)
        if not os.path.exists(path):
            return True
    LOGGER.warning("Could not remove %s: a file in it is still held open", path)
    return False


def discard_incomplete(path: str, *, pauses=PAUSES, sleep=time.sleep) -> bool:
    """After :class:`IncompleteCommit`, in a build that writes its index where the program opens
    it (the main build in place of the live index, the Lab rebuild): remove the build's folder.
    The retried commit has already saved the index short of documents, and the program opens any
    index it finds there (``SearchEngine.reload_index``, ``LabEngine._reload_lab_index``): no index
    is better than one that silently misses manuscripts. The caller has dropped its writer and
    index first.

    ``meta.json`` goes first, at each try: without it Tantivy opens no index there (``Index.open``:
    ``FileDoesNotExist("meta.json")``), so a folder that a file held open elsewhere keeps from going
    is no index either. Until ``meta.json`` is known to be gone nothing else goes, so the build's
    marker (:func:`start_build`) stays with it. True once no index opens there (the folder gone, or its
    ``meta.json``); logged as an error otherwise, when ``meta.json`` itself stayed held through
    every try."""
    import contextlib  # noqa: PLC0415 -- only after a failed build
    import gc  # noqa: PLC0415
    import shutil  # noqa: PLC0415

    gc.collect()   # the writer's and the index's last references: their files close
    meta = os.path.join(path, "meta.json")
    for pause in (None, *pauses):
        if pause is not None:
            sleep(pause)
        with contextlib.suppress(OSError):
            os.remove(meta)
        if not _gone(meta):
            continue      # held, or not known gone: nothing else goes, the build marker stays
        shutil.rmtree(path, ignore_errors=True)
        if not os.path.exists(path):
            LOGGER.warning("Removed the incomplete index at %s", path)
            return True
    if _gone(meta):
        LOGGER.warning("The incomplete index at %s opens no more (its meta.json is removed), but a "
                       "file in the folder is still held open: the folder stays until the next build",
                       path)
        return True
    LOGGER.error("The incomplete index at %s could not be removed: delete the folder before the "
                 "program opens it, or build the index again", path)
    return False


#: Written into an index's folder before a build there removes or writes anything, removed once it
#: has finished: a folder holding it is no index (:func:`start_build`).
BUILD_MARKER = "build_in_progress.txt"

_MARKER_TEXT = ("A build of this search index began and did not finish. The program does not open "
                "an index whose folder holds this file: build the index again, or download it.\n")


class BuildNotFinished(RuntimeError):
    """A build wrote its index, but its marker could not be removed: the index is not opened."""


def start_build(path: str, *, ignore_errors: bool = False) -> None:
    """Before a build writes its index into the folder at ``path``: the marker first (the folder
    made when missing), then everything else in the folder goes. However the build stops after
    this, the marker stays until :func:`finish_build`, and the folder is no index. A marker left by
    a build that did not finish is kept as it is, so the folder is never without one. An entry that
    cannot be removed (a file held open) raises its error, the marker in place; with
    ``ignore_errors`` it is left (the Lab rebuild, which creates its index anew over leftovers).
    A folder that is a link to another place (a symbolic link, a junction) is never emptied:
    that would remove what is there, and the folder removal this replaced (``shutil.rmtree``)
    refused it too. It raises before anything is written; with ``ignore_errors`` the marker
    is written and nothing removed, as that removal's refusal was ignored there. A folder that
    cannot be looked at raises, whatever ``ignore_errors``."""
    import shutil  # noqa: PLC0415

    linked = _is_link(path)
    if linked and not ignore_errors:
        raise OSError(f"The index folder {path} is a link to another folder: nothing is built or "
                      "removed through it. Put a folder in its place, then build again.")
    os.makedirs(path, exist_ok=True)
    try:
        with open(os.path.join(path, BUILD_MARKER), "x", encoding="utf-8", newline="\n") as f:
            f.write(_MARKER_TEXT)
    except FileExistsError:
        pass   # left by a build that did not finish: it stays as it is, never written into
    if linked:
        return
    for name in sorted(os.listdir(path)):
        if name == BUILD_MARKER:
            continue
        entry = os.path.join(path, name)
        try:
            if os.path.isdir(entry) and not os.path.islink(entry):
                shutil.rmtree(entry)
            else:
                os.remove(entry)
        except OSError:
            if not ignore_errors:
                raise


def finish_build(path: str, *, pauses=None, sleep=None) -> None:
    """The build's last step, once everything else is written: its marker goes, tried again after
    each of ``pauses`` while it is held open. Raises :class:`BuildNotFinished` when it stays: the
    index would not be opened, so the build is not reported finished."""
    pauses = PAUSES if pauses is None else pauses
    sleep = time.sleep if sleep is None else sleep
    marker = os.path.join(path, BUILD_MARKER)
    error = None
    for pause in (None, *pauses):
        if pause is not None:
            sleep(pause)
        try:
            os.remove(marker)
            return
        except FileNotFoundError:
            return
        except OSError as exc:
            error = exc
    raise BuildNotFinished(
        f"The index at {path} was built, but {BUILD_MARKER} could not be removed from its folder "
        f"({error}): the program does not open it. Build the index again.")


def _is_link(path: str) -> bool:
    """Whether ``path`` is a symbolic link or a junction (a Windows mount point): a folder of
    another place. As ``shutil.rmtree`` tells them. Not there: False; a look that fails otherwise
    raises its error, as it is no proof."""
    try:
        st = os.lstat(path)
    except (FileNotFoundError, NotADirectoryError):
        return False
    return stat.S_ISLNK(st.st_mode) or (
        bool(getattr(st, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT)
        and getattr(st, "st_reparse_tag", None) == stat.IO_REPARSE_TAG_MOUNT_POINT)


def _gone(path: str) -> bool:
    """Whether ``path`` is known to be gone: a look that fails otherwise (access refused, a disk
    error) is no proof."""
    try:
        os.lstat(path)
    except (FileNotFoundError, NotADirectoryError):
        return True
    except OSError:
        return False
    return False


def build_unfinished(path: str) -> bool:
    """Whether the folder at ``path`` holds the marker of a build that did not finish. A marker
    that cannot be looked for (access refused, a disk error) counts as one: the index is not
    opened on a guess."""
    try:
        os.lstat(os.path.join(path, BUILD_MARKER))
    except (FileNotFoundError, NotADirectoryError):
        return False
    except OSError:
        LOGGER.warning("Could not look for the build marker in %s: its index is not opened", path,
                       exc_info=True)
    return True


def index_ready(path: str) -> bool:
    """Whether the folder at ``path`` holds an index the program opens: its ``meta.json`` (without
    it Tantivy opens no index there) and no build marker."""
    return os.path.isfile(os.path.join(path, "meta.json")) and not build_unfinished(path)
