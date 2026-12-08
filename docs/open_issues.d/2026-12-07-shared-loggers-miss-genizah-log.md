## P3 desktop: 50 shared/ modules log to a logger with no handler, so their lines never reach genizah.log
Where: `shared/*.py` (`logging.getLogger(__name__)`); `genizah_core.py::configure_logger`
Opened: 2026-12-07

`configure_logger` puts the log file's handler (and the console's) on the `genizah` logger only and
sets `propagate=False`; nothing configures the root logger, in either app. Fifty `shared/` modules
ask for `logging.getLogger(__name__)`, a `shared.*` logger outside `genizah`: their warnings go to
Python's last-resort stderr handler and their info and debug lines are dropped. On the desktop
that is nowhere (a windowed program), so genizah.log holds nothing from, among others, the
FJMS, PGP, NLI cross-reference, visual-similarity, catalogue-text, shelf-tree and dictionary
services, the letter-level index (`shared/passage_index.py`), background work and My Library's
indexer. On the website the warnings reach the service's stderr; the info lines are lost.
`shared/data_*`, `shared/offline_pack.py`, `shared/search_engine.py` and `shared/metadata_manager.py`
already log under `genizah.` and do reach it. Measured 2026-12-07: after `configure_logger`,
`logging.getLogger('desktop.data_update').hasHandlers()` was False and the effective level
WARNING (the `desktop/` half is fixed on branch `claude/desktop-logs-to-genizah-log`).

Fix sketch: `logging.getLogger("genizah." + __name__)` in `shared/`, extend
`tests/test_desktop_logs_reach_genizah_log.py` to `shared/`, and give the caplog tests that read
these modules' records the `genizah` propagate fixture. On the website this moves their info lines
into the `genizah` handlers (the console at INFO, the file at DEBUG): check the server log's volume
before deploying.
