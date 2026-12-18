## [Unreleased] -- An index build no longer leaves an unrecorded merge's files behind (desktop, branch `claude/deterministic-gui-tests`)

### Fixed
- **A fresh build could not be packaged.** On Windows the replace of `meta.json` at the end of a
  Tantivy merge is sometimes refused ("Access is denied": something else has the file open at that
  moment). Tantivy then drops the merge without raising: the index stays whole with its segments
  unmerged, but the merged segment's files stay in the folder, named by no segment, and
  `shared/index_package.py::pack` refuses the folder ("files that are not part of the index").
  Measured 2026-12-18 on the test build (`tests/index_build_fixture.py`, the real `Indexer`): 4 of
  60 builds with every core busy, and 1 of 30 eight-segment merges on an idle machine. The build
  now runs Tantivy's garbage collection on the main index and on its seams once each writer is
  gone, when a segment file no segment uses is there (`shared/indexer.py::collect_merge_leftovers`,
  `shared/index_package.py::unused_segment_files`); what is still left after four tries is logged,
  and the packaging still refuses it. A build with nothing left over does one folder listing more.
  The documents an index holds are unchanged (`INDEX_BUILDER_VERSION` stays 1).
