## [Unreleased] -- The Community tab no longer freezes the window while Supabase answers (desktop, branch `claude/community-tab-freeze-supabase-405254`)

- **Opening the Community tab returns at once (GS-78).** Its first showing, signing in, and each
  panel's Refresh asked the server on the UI thread: the connectivity check, whether the session
  is still signed in, and up to nine reads. On 2026-12-09 the first click on the tab froze the
  window for about a minute. The panels now show what this computer has at once (the cached rows,
  the account it holds, "Offline - no cached data available" when no request will be made), and a
  worker makes every request (`desktop/community_refresh.py`, `CommunityRefreshWorker`); the
  window fills the panels from its answer and writes the cache. A refresh asked for while one
  runs replaces it with one fetch of both; a sign-out drops it, so the account that left never
  fills the lists. The header and the discoveries filter no longer ask the server who is signed
  in. Moved out of `GenizahGUI` (313 lines).
- **The desktop's Supabase client speaks HTTP/1.1.** One client serves the UI thread, the list
  sync, the joins sync and the auth refresh timer, and the library gave each part an HTTP/2
  connection that carried every thread's requests. httpcore's HTTP/2 connection is not safe for
  that: it encodes request headers outside its locks, so concurrent requests corrupt hpack's
  header table (the list upload's "deque mutated during iteration" at a start) and can lose a
  stream, leaving a thread waiting until the timeout (the freeze, then "Failed to fetch profiles
  for discoveries: 139", a bare stream id). `client_options()` gives every part one HTTP/1.1
  httpx client, each request keeping its part's own timeout (auth 5 s, storage 20 s, PostgREST
  120 s). A token refresh no longer leaves a new HTTP/2 client behind.
- Tests: `tests/test_community_tab_off_ui_thread.py` (the real tab switch with every request
  held: returns in under a second, the cache at once, the answer after; a refresh during a
  refresh; a sign-out during one; offline; a failed read; signed out; the window gone; `gui`
  job), `tests/test_supabase_http11.py` (no part built with HTTP/2, the timeouts, eight threads
  on one client against a local server). On the code before the change the tab switch held the
  UI thread until the test's held request gave up, and the client built four HTTP/2 pools.
