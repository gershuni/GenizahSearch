## [Unreleased] -- A search index whose build did not finish is no longer opened (desktop, branch `claude/index-build-unfinished`)

### Fixed

- **An index built in place that stopped part way was opened at the next start**
  (`shared/tantivy_commit.py`: `start_build`, `finish_build`). The main index built in place of
  the current one -- Re-index when there is no room to build beside it, the first build on a
  computer, the publisher's `build_index.py` -- and the Lab rebuild empty their folder and write
  the new index there. When such a build stopped -- Cancel, an error, the program closed, the
  machine switched off -- the folder held part of an index, and the program opened whatever
  Tantivy found there: after a cancelled Re-index, an empty index, so every search said "No
  results found"; after a failure past the main commit, an index without its seams or build
  record. The desktop also took that folder for an installed index, so it offered neither the
  download nor a build, and the Data Manager listed it as installed.
  - Each build now writes `build_in_progress.txt` into its folder before it removes or writes
    anything there, and removes it as its last step, once everything else is written. A folder
    holding it is no index: `SearchEngine.reload_index` and `LabEngine._reload_lab_index` do not
    open it, and the desktop's checks (`index_download.index_present`,
    `data_catalog`'s view of the search index) take it for a missing index, so the start offers
    the download or a build. A marker that cannot be looked for (access refused, a disk error)
    counts as one.
  - The desktop's checks also want the index's `meta.json`, without which Tantivy opens no index:
    a folder left with only part of an index (a file held open while it was removed) is no longer
    called installed.
  - A marker that cannot be removed at the end (held open past about ten seconds of tries) fails
    the build, with its folder named, rather than reporting an index the program would not open.
  - The main build's emptying of its folder now goes file by file after the marker: a file of the
    earlier index held open still fails the build, as before, and what is left of that index is
    no index either. The Lab rebuild still builds over what it could not remove.
  - After a retried commit came out short (`IncompleteCommit`), the removal of the short index
    removes nothing while its `meta.json` stays held, so the marker stays with it.
  - An index without the marker -- built by an earlier version, or downloaded -- opens as before.
- Tests (`tests/test_index_build_unfinished.py`, on real Tantivy builds): a Re-index in place and a
  first build cancelled part way, a build failing after its main commit, an earlier index that
  could not be removed and a failed Lab rebuild each leave a folder the program does not open and
  the desktop calls missing (each failed on the code before this change); a finished build, in
  place and beside the current index, leaves no marker and opens, and so does a finished Lab
  rebuild; a marker that cannot be looked for keeps the index shut; one held for a moment is
  removed, one that stays fails the build; a short index whose `meta.json` stays held keeps its
  marker. Two Lab tests (`tests/test_tantivy_commit.py`) now hold the earlier index's files open
  rather than stubbing the folder's removal, which the rebuild no longer calls.
