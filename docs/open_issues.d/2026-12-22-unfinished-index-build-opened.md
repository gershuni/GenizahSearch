## P2 data: An index whose build did not finish in place is opened at the next start, missing manuscripts
Where: `shared/indexer.py::Indexer.create_index`, `shared/lab_engine.py::LabEngine.rebuild_lab_index`, `shared/search_engine.py::SearchEngine.reload_index`, `shared/lab_engine.py::LabEngine._reload_lab_index`
Opened: 2026-12-22

A main index built in place of the live one (Re-index without `beside`) or a Lab rebuild empties
its folder first and writes the new index there. When that build fails or is stopped half way --
an error, a crash, the program closed, the machine switched off -- the folder holds part of an
index, and nothing marks it as unfinished: at the next start `SearchEngine.reload_index` (or
`LabEngine._reload_lab_index`) opens whatever Tantivy finds there, and searches miss manuscripts
with nothing to say so. The commit retry (`shared/tantivy_commit.py`) narrows one way in: a
retried commit that came out short is removed (`discard_incomplete`, `meta.json` first). But when
that removal fails too -- the drive unavailable during the cleanup, a file held open through every
try -- the short index stays and is opened later in the same way. Found by a review of the commit
retry (its scenario: a retry saves an index missing documents, the data drive becomes unavailable
during verification and cleanup, and the next start opens it). Not reproduced. Fix sketch: a build-in-progress marker written in the folder before the build
empties it and removed only after its commit is verified, which both readers check before opening
(and the packaging, the data catalog and the download's check treat as no index); work on it,
with its own review findings, is on the branch `claude/index-build-marker`.
