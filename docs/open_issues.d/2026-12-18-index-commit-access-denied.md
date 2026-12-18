## P3 desktop: An index build on Windows can fail at its commit with "Access is denied"
Where: `shared/indexer.py::Indexer._build`, `Indexer._build_seam_index` (`writer.commit()`)
Opened: 2026-12-18

Tantivy saves `meta.json` by writing a temporary file and renaming it over the old one. On
Windows that rename is sometimes refused ("An IO error occurred: 'Access is denied. (os error
5)'"), presumably while another handle has `meta.json` open for a moment (a virus scanner, or
Tantivy's own reader polling the file every 500 ms: not told apart). At a merge's end the error is
swallowed and leaves the merged segment's files behind (fixed 2026-12-18:
`collect_merge_leftovers`); at `writer.commit()` it is raised, and the build fails with that
message: Re-index in the desktop app, or the publisher's build of the downloadable index, has to
be started again. Measured 2026-12-18 on this machine with eight one-document commits per index,
same process: 7 refused commits in 240, then 1 in 480, then 0 in 480 (idle). The two commits of a
real build were not seen to fail (146 builds of the test index, 124 of them with every core
busy). Fix sketch:
retry a refused commit a few times after a short pause (a retry was seen to succeed and record
every document), or save through a rename that replaces an open file
(`FILE_RENAME_FLAG_POSIX_SEMANTICS`) upstream in Tantivy.
