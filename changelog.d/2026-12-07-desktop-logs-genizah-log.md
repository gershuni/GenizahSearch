## [Unreleased] -- Desktop: the research-data, first-run and download windows write to genizah.log (desktop, branch `claude/desktop-logs-to-genizah-log`)

- **Their log lines reach genizah.log.** Only the `genizah` logger has the log file's handler
  (`genizah_core.configure_logger`, which also sets `propagate=False`), and 30 `desktop/` modules
  plus two sites in `genizah_app.py` asked for `logging.getLogger(__name__)`, a `desktop.*`
  logger with no handler: their warnings went to stderr, which the windowed program does not
  have, and their info lines were dropped. Among them the research-data update
  (`desktop/data_update.py`: which update list was read, including the
  `GENIZAH_DATA_RELEASE_URL` hand-test override, and "Data update check: FAILED" / "NOT checked"),
  the first-run window, the Data Manager, the search-index and letter-level downloads, the
  offline packs, My Library, telemetry failures and the startup builds. They now log under
  `genizah.desktop.*` (`logging.getLogger("genizah." + __name__)`, as `shared/data_*` already did).
- **A guard keeps it so:** `tests/test_desktop_logs_reach_genizah_log.py` fails on any
  `getLogger(...)` in a tracked `desktop/` file or `genizah_app.py` that names a logger outside
  `genizah`. Three test files that read these modules' records through caplog let the
  `genizah` logger propagate for the test (as the data-state tests already do) and name the new
  loggers.
