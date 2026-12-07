## [Unreleased] -- Desktop: no "StartupWork has been deleted" error when the program closes early (desktop, branch `claude/startup-work-deleted-1796671035`)

- **Closing or restarting the program in its first seconds no longer prints a thread error.** The
  startup builds run in a thread of their own, which may still be working when the program ends.
  PyQt then deletes the Qt side of their object, and reading one of its signals raised
  "wrapped C/C++ object of type StartupWork has been deleted" in that thread: on the console, in
  the log as two builds that "failed", and to the crash reporting's thread hook as a crash. The
  signal is now read inside the guard that already let it go nowhere
  (`desktop/startup_work.py::StartupWork._emit`, by name; `tests/test_startup_work.py`).
