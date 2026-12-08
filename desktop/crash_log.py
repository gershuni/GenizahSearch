"""crash_log.txt: the traceback of an unhandled exception, written to a file.

It goes into the data folder (``Config.INDEX_DIR``), next to faulthandler_dump.txt: next to the
program is Program Files in an installed copy, which is read-only, so nothing was ever written
there. Before the start gate, when the data folder is not OK (``Config.DATA_LOCATION_STATE``: a
missing drive, a folder that is not this data set's), nothing is written under it, so a crash
then goes to the base folder instead (``shared/data_location.py``), beside startup.log.

``install()`` sets ``sys.excepthook``; genizah_app calls it at import, before the telemetry hooks
(``desktop/telemetry.py::install_exception_hooks``), which chain to it.
"""
from __future__ import annotations

import os
import sys
import traceback
from datetime import datetime

from shared import data_location
from shared.config import Config

CRASH_LOG_FILENAME = "crash_log.txt"


def crash_log_path() -> str:
    """Where a crash is written now: the data folder, or the base folder before the start gate
    when the data folder is not OK."""
    if Config.DATA_LOCATION_STATE == data_location.OK:
        return os.path.join(Config.INDEX_DIR, CRASH_LOG_FILENAME)
    return os.path.join(data_location.base_dir(), CRASH_LOG_FILENAME)


def exception_hook(exc_type, exc_value, exc_tb) -> None:
    """Append the traceback to crash_log.txt, print it, then call Python's own hook."""
    try:
        with open(crash_log_path(), 'a', encoding='utf-8') as f:
            f.write(f"\n{'=' * 60}\n")
            f.write(f"Crash at {datetime.now().isoformat()}\n")
            f.write(''.join(traceback.format_exception(exc_type, exc_value, exc_tb)))
    except OSError:
        pass
    traceback.print_exception(exc_type, exc_value, exc_tb)
    sys.__excepthook__(exc_type, exc_value, exc_tb)


def install() -> None:
    """Make ``exception_hook`` the process's ``sys.excepthook``."""
    sys.excepthook = exception_hook
