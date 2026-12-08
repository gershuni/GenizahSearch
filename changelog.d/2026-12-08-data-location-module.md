## [Unreleased] -- Desktop: every per-user data path comes from one module (desktop, branch `claude/loving-keller-rgidi1`)

The first step towards letting the user choose the drive the research data is kept on. Nothing
moves and no path changes: the desktop and the web app read and write the same folders as before.

- **One module for the per-user folder.** About twenty places wrote
  `%LOCALAPPDATA%\GenizahSearchPro\...` out by hand, each reading `LOCALAPPDATA` itself: `Config`,
  the Data Manager, eleven sidecar services, the puzzle cache and saved puzzles, the visual
  similarity cache. They now call `shared/data_location.py`. Where `LOCALAPPDATA` is not set (Linux,
  the web server) the callers disagreed, and each keeps its own behaviour, named in the module. A
  guard test fails on any new hand-written join (`tests/test_data_location.py`, which also pins
  every caller's path with `LOCALAPPDATA` set, unset and empty).
- **My Library's leftover folders are found by name.** A rebuild or a reset records the folder
  it set aside, `LocalIndex.old-…` or `LocalIndex.reset-quarantine-…` (and the same for
  `LocalLabIndex`), as an absolute path, and the cleanup deleted whatever path a row held. It now
  deletes the folder of that name beside the current `LocalIndex` or `LocalLabIndex`, and a row of
  any other form deletes nothing. On a computer whose data has not moved, the same folders are
  deleted (`shared/local_indexer.py::pending_cleanup_target`, `tests/test_local_cleanup_rows.py`).
- **The update list's floor is also kept outside the data folder**, in
  `%LOCALAPPDATA%\GenizahSearchPro\update-floor.json`. The highest list sequence this computer has
  accepted no longer goes down when the data folder's own record is deleted or a data folder is
  set up afresh. It is copied from the data folder's at the startup update check and raised with
  it (`shared/data_state.py`, `tests/test_data_state.py`).
