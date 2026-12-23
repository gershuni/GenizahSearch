## [Unreleased] -- An index build no longer fails when Windows refuses its commit for a moment (desktop, branch `claude/index-commit-retry`)

### Fixed

- **"Access is denied" at an index build's commit** (`shared/tantivy_commit.py`). Tantivy saves an
  index's `meta.json` by renaming a temporary file over it, and Windows refuses that rename while
  anything else has the file open (a virus scanner, a search indexer, a backup), whatever sharing
  the other handle allows. The build then failed at its last step: Re-index in the desktop app, or
  the publisher's build of the downloadable index, had to start again.
  - Reproduced on Windows with a second thread that keeps opening `meta.json`: 55 % of 320
    one-document commits refused at the first try (61 % when that handle allowed delete sharing);
    real builds of the test index failed 4 times in 6 on `master-main`. A refused `meta.json`
    loses nothing: tried again, every commit went through and every document was found.
  - The main index's commit (`Indexer._build`), the editions index's (`editions_indexer.build_generation`) and
    the lab index's rebuild now try again after growing pauses, about ten seconds in all, and report
    Tantivy's own message only after that; any other error is raised at once, and so is error 5
    on any system but Windows (on Linux it is EIO, a disk's input/output error). Cancel (the
    editions build's Stop) is asked after each refusal, after each pause and before a retried
    commit is counted: pressed while a commit waits, the build ends as cancelled, not with the
    refusal nor with what a later try saved (which the desktop app showed as an indexing error).
  - **A retried commit must hold every document the build wrote**, or the build fails as the
    refusal made it fail before (`IncompleteCommit`). The same refusal can hit a writer thread:
    every file it creates for a segment is first recorded in `.managed.json`, which Tantivy
    rewrites by the same rename, and a refused one stops the thread and drops its documents; the
    commit raises the refusal, and tried again it would go through without them. Each build says
    how many documents it wrote (the main build counts its pages, manuscripts and parts as it
    writes them), and the index is counted after any commit that needed a second try. A count that
    cannot be taken then (the index's reload refused) is no check, and fails the same way.
  - **A short index is not left where the program opens it.** By the time the count is taken the
    retried commit has saved the index, and the program opens any index it finds in its place. A
    build written there -- Re-index in place of the current index, and the Lab rebuild -- removes
    that folder before reporting the error (`tantivy_commit.discard_incomplete`), so the next start
    finds no index rather than one that silently misses manuscripts. Its `meta.json` goes first, at
    each try: without it Tantivy opens no index there, so a folder that a file held open elsewhere
    keeps from being removed is no index either. A build beside the current
    index discards it as any failed build; the editions build stops before its meta and format
    marker are written, so the generation check refuses it.
  - The seam index is built again from the start instead (`Indexer._build_seams_retried`), its
    refused attempt's folder removed first: the function that writes the seam documents is pinned to
    the builder version, and changing it would make this build refuse every prebuilt index. An
    attempt that lost a thread's documents goes with its folder; Cancel is honoured between
    attempts, before the pause, between the tries of removing a folder something holds open (which
    could take about ten seconds), again before the next build, and before the last attempt's
    refusal is raised: the build ends as cancelled, not with the refusal.
  - Measured afterwards, same load: 28 real builds of 28 finished, past 102 refusals; the last 8
    were counted, each with every document of a build made without the second handle (8 pages,
    3 seams). The publisher's build of the downloadable index runs the same code.
  - The local library's indexer already tried again (`LocalIndexer._commit_writer_with_retry`); it
    now shares the test of the error, which no longer takes "os error 50" for "os error 5", and
    error 5 off Windows no longer for a refusal. Its retry is older than this change and checks no
    count (`docs/open_issues.d/2026-12-22-local-commit-retry-count.md`).
- Tests (`tests/test_tantivy_commit.py`, `tests/test_editions_indexer.py`,
  `tests/test_local_commit_retry.py`): a retried commit short of (or past) the documents written
  fails, on a fake and on a real index, and is not taken for another refusal, and one that cannot
  be counted fails the same way, its index let go; a first-try commit
  counts nothing; the main build, the editions build and the lab rebuild each go through a refused
  commit with their true count; after a short retried commit, neither the in-place main build nor
  the Lab rebuild leaves an index that opens (also when it could not be counted), a folder held
  open opens no index once its `meta.json` is gone, and the editions generation is refused; a commit
  goes through on its tenth try and never gets an eleventh; error 5 is a refusal on Windows only;
  Cancel stops a seam retry before and after its pause, while its folder is held and during its
  last attempt, and a refused commit of the main and the editions build, also during the last
  pause; Cancel pressed during a pause stops before the next try (the main build's too), and one
  pressed while a retried commit runs wins over its count; on Windows,
  the retried commits record every document by its id. The Lab rebuild tests
  (`tests/test_tantivy_commit.py`, `tests/test_lab_stop_reports_cut_off.py`) write the rebuild's
  letter-frequency report into their own folder: before, the rebuild wrote it over the user's
  own report in Documents. They open none of the program's log files either: the rebuild can be
  the first to import `genizah_core`, which opened `genizah.log` and the Lab's log in the user's
  data folder and wrote the tests' records there. A seam retry's progress estimate is recorded as an open issue
  (`docs/open_issues.d/2026-12-22-seam-retry-progress-estimate.md`). An index whose build did not
  finish in place, which the program still opened at its next start, has an entry of its own
  (`changelog.d/2026-12-23-index-build-unfinished.md`).
