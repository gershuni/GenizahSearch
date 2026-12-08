## [Unreleased] -- Desktop: the desktop/ and shared/ modules write to genizah.log (desktop, branch `claude/funny-euler-wqlneg`)

- **What the program's own modules log now reaches `genizah.log`.** Only the `genizah` logger
  had a handler, and the 78 modules in `desktop/` and `shared/` that log through
  `logging.getLogger(__name__)` are not its children, so their records went nowhere: Python's
  last resort printed warnings and errors to a console the installed program does not have. A
  failed letter-level build left only a one-line "passage index build failed" in the log, without
  the traceback `desktop/passage_workers.py` logged. At startup the program now gives the
  `desktop` and `shared` loggers the `genizah` logger's own handlers at INFO
  (`genizah_core.py::send_app_packages_to_log`, called from `genizah_app.py`): the same handler
  objects, so the file keeps one writer and rotates as one file; the root logger is untouched,
  so no third-party DEBUG (urllib3, PIL) is added. The web app never calls it, and where its
  records go is unchanged (`tests/test_desktop_log_file.py`).
- **A failed letter-level build says what failed.** `desktop/passage_lifecycle.py::execute_build`
  turned the exception into a returned outcome and dropped the traceback, and its text was
  `str(exc)`, which is empty for a bare `MemoryError()`: the log read
  "passage index build failed: " with nothing after it. The traceback is now logged there, and
  the outcome's text names the exception's type (`MemoryError`, or `OSError: disk full`;
  `describe_exception`, `tests/test_passage_lifecycle.py`).
