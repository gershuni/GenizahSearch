## [Unreleased] -- The sidecar pool never closes a connection under a running query (web + desktop, branch `claude/pool-close-under-query`)

- `shared/thread_local_db.py::ThreadLocalConnection.close` closed every thread's SQLite connection
  from the calling thread. A thread still inside `execute()` on one of them then used freed memory,
  and the process died with a segmentation fault (an access violation on Windows); a thread still
  reading a cursor had its read aborted ("Cannot operate on a closed database"). Render-smoke CI
  met the crash three times on 2026-11-28: the Reading Desk tests closed their fixture PGP sidecar
  while Browse's PGP enrichment, started by the page, was still reading it. The website could meet
  it when the discovery artifact is swapped under a request.
- A connection is now in use from `execute()` / `executemany()` until the cursor they return is
  read with `fetchall()`, closed, or dropped (no cost per row). `close()` closes the idle
  connections at once, as before, and each one in use when its last cursor is done; it waits (at
  most `CLOSE_WAIT_SECONDS`, 5 s) for other threads' cursors, never for its own thread's.
- `tests/test_thread_local_db.py`: deterministic tests hold a thread inside `execute()`, or
  halfway through a cursor, while another closes the pool; a child-process stress run crashed the
  old pool 20 times out of 20 and now neither crashes nor aborts a read.
