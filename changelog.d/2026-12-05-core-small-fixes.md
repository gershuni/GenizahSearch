## [Unreleased] -- Sidecars under a folder named with `#` or `%`; browse to a missing page; list notes and tags (web + desktop, branch `claude/core-small-fixes`)

- **A data folder whose path holds `#`, `%` or `?` no longer loses every sidecar.** Each read-only
  SQLite URI was built as `file:<path>?mode=ro`, so a folder `a#b` was cut at `#` (and SQLite
  created an empty database at the cut path) and `c%41d` was read as `cAd`; the services reported
  "unavailable". All of them now build it with `shared/thread_local_db.py::sqlite_file_uri`, which
  escapes only those three characters, so every path that opened before opens the same file;
  `tests/test_sqlite_file_uri.py` tests it and fails a `file:` URI built by hand in shared/, web/,
  desktop/ or genizah_app.py.
- **Previous / Next from a page number the manuscript lacks no longer skips a page.** With pages
  1, 2, 4, 5, Previous from 3 went to 1 and Next from before the first page went to 2
  (`SearchEngine.get_browse_page`, the `p_num` path: first loads, deep links, Go to page). A missing
  page now sits between its neighbours: Previous goes to the nearest lower page, Next to the nearest
  higher; the page itself still shows the page below it (the first page before the first, the last
  after the last), and both apps show the number of the page they show.
  `tests/test_browse_missing_page.py`.
- **Desktop lists: a note and tags reach a manuscript already in another list.** `ListsManager.add_item`
  took only the new list for an existing item, so importing a list file, or adding with a note to a
  second list, dropped the note and tags of every manuscript already listed, while the tag filter
  offered the dropped tags. A note and tags belong to the item, shared by its lists: an existing
  note is never replaced (the incoming one fills only an empty one), tags are merged as a union,
  and the sync sends the change as it sends any edit. `tests/test_lists_add_item_note_tags.py`.
