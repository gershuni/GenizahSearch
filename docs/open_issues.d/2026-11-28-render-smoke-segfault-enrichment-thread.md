## P3 build-ci: render-smoke can crash with a segmentation fault from a leftover enrichment thread
Where: `web/pages/browse_enrichment.py` (PGP enrichment on a pool thread) -> `shared/document_service.py` -> `shared/thread_local_db.py::exec`
Opened: 2026-11-28

The labelled render-smoke job on Linux CI died with "Fatal Python error: Segmentation
fault" (exit 139) twice on 2026-11-28, on two unrelated pull requests whose commits
touched none of these files; on each, the same job passed on the neighbouring commits. The crashing thread was a
`concurrent.futures` worker still running Browse's PGP enrichment (`document_service.get`
-> `thread_local_db.exec`) while pytest's main thread was in its cache provider, after
`tests/render_smoke/test_reading_desk_document_render_smoke.py` and during
`test_reading_desk_phone_render_smoke.py`. It looks like a SQLite call on a connection
or interpreter being torn down: an enrichment submitted by a render-smoke page outlives
its test and its module's fixtures.

Fix sketch: have the render-smoke fixtures (or Browse's enrichment pool) wait for or
cancel outstanding enrichment futures before the test that started them ends, and close
the thread-local SQLite connections only after the pool has stopped. Measure by
re-running the render-smoke job a few times; on one pull request one run in three
failed, and the other pull request failed once the same way.
