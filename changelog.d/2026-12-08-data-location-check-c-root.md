## [Unreleased] -- Choosing C:\ for the research data no longer hangs (desktop, branch `claude/windows-data-location`)

- **"Checking the folder..." ended only when the program was closed** when the chosen folder
  takes no files from the user, as `C:\` does for a user who is not running as administrator.
  The write test tried again after "access denied", without end (`tempfile.mkstemp` on Windows).
  It now tries once: such a folder is refused at once with "The program cannot write to ...",
  and another folder can be chosen. This is the check behind the first-run window's
  **Change...**, Settings → Data → **Move to another drive...**, the move offered by "Not enough
  disk space" and the start's **Set up the data again somewhere else...**
  (`desktop/data_location_pick.py::System.can_write`).
- Tests: `tests/test_data_location_pick.py` (one try and nothing left; on Windows, `C:\` answered
  within 20 seconds).
- Tests: the data-location tests pass on Windows. A folder other accounts can change is made
  with an access entry for Everyone there (a mode changes only the read-only flag); the test's
  own folder is made private first, so an extra write entry on the computer's temporary folder
  no longer fails them; the "Not enough disk space" tests no longer pick up drive C:; two that
  make a link skip where the account cannot make one (`tests/test_data_location_gate.py`,
  `tests/test_data_move_ask.py`, `tests/test_first_run_data_qt.py`).
