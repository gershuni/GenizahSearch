## P3 desktop: My Library's commit retry can record a batch without a writer thread's pages
Where: `shared/local_indexer.py::LocalIndexer._commit_writer_with_retry`
Opened: 2026-12-22

The local library's indexer tries a commit again when Windows refuses it ("Access is denied",
os error 5), up to four tries. Tantivy 0.25 raises that refusal at the commit also when it
stopped a writer thread: every file a thread creates for a segment is first recorded in
`.managed.json`, rewritten by a rename Windows can refuse (`ManagedDirectory::open_write`), and
the thread's documents are then dropped (`IndexWriter::prepare_commit` returns at the first
failed worker). The retry then commits the rest, `_commit_batch` marks every pending file
committed, and that thread's pages are missing from My Library searches with nothing to say so.
Found by a review of the main builds' retry (`shared/tantivy_commit.py`), which now counts the
index after a retried commit; the local indexer cannot use that count as it stands, since its
commits add and delete pages in the same batch. Not reproduced. Fix sketch: track the uids added
since the last commit, and after a commit that needed a second try look each up in the index
(or recount the pages the database says are committed) and fail the batch, leaving its files
pending, when any is missing.
