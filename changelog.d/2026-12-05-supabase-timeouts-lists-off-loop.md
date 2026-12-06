## [Unreleased] -- Supabase timeouts, /lists off the event loop, two bounded caches (web, branch `claude/supabase-timeouts-lists-offloop`)

- **Every Supabase client now has a request timeout.** Only the public read client
  had one; `get_client()`, the per-user client and the sign-in / sign-up / refresh /
  sign-out / mail / OAuth throwaways waited up to 120 s (the PostgREST default), so
  a Supabase slowdown held a worker thread for two minutes per call and froze the
  site for a call made on the event loop. `web/supabase_client.py::_client_options`:
  PostgREST 15 s (`POSTGREST_TIMEOUT_S`; Supabase stops an authenticated statement
  after 8 s), Storage 20 s (`STORAGE_TIMEOUT_S`). GoTrue keeps httpx's 5 s, pinned
  by `tests/test_supabase_client_timeouts.py`.
- **/lists and the "Add from List" dialogs read off the event loop (GS-94).** The
  page made about 2N+8 Supabase reads on the loop for N lists (`_is_recent_list`
  fetched the lists again for every list in the sidebar); the search page's
  exclusion dialog and the Browse reading desk's read each list's items one by
  one. `web/lists_reads.py` makes each view's reads in one worker call: at most
  five per /lists render, one per list click, and for a dialog the lists plus one
  paged read of all their items (`get_items_for_lists`), whatever the number of
  lists. A failed read says "Your lists could not be loaded" with Retry, never
  "no lists"; when only the counts fail, the sidebar shows no numbers. A read
  answered after a newer one (Retry twice, two quick clicks) is dropped, and nothing
  renders after the tab is closed.
- **Two process-wide caches are bounded.** The Browse crossref cache (a dict
  with one entry per manuscript, never evicted) is a `_TTLMemoryCache` (LRU, 6 h,
  5000 entries, 16 MB); the joins cache drops expired entries and, past 2000
  entries, the oldest on every write. Both appear in
  `/_internal/memstat` (`runtime_caches.browse_crossref`, `.joins_panel`).
