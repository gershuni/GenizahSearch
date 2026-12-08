## [Unreleased] -- At the first run, Change... only chooses the folder (desktop, branch `claude/first-run-change`)

- **Before anything is downloaded, Change... in the first-run window no longer asks to move the
  data.** It asked "Move 0.1 MB to drive C:?", restarted, said "The research data was moved" and
  only then showed the window again: what it moved was the settings, the log and the lists. Now
  the folder is chosen and checked (a refusal, a warning, or data found there are still asked
  about), the program restarts, and the window comes back showing the new folder. The move
  runs as before, the old copy deleted once the new one is checked; its window shows only if
  it takes a while, and only a move that did not end well is told. The same holds for **Keep it
  on another drive...** beside a lack of room, and for **Change...** before installing offline
  data packs copied beside the program. With an index or a database already in the data folder,
  Change... asks about the move as before (`desktop/first_run_data.py::nothing_downloaded`,
  `data_move_ask.ask(quiet=...)`, `Journal.quiet`).
- Tests: `tests/test_data_move_ask.py`, `tests/test_data_location_gate.py`,
  `tests/test_data_move_window.py`, `tests/test_first_run_data_qt.py`.
