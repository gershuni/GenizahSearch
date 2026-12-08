# -*- coding: utf-8 -*-
"""The desktop app's own modules log under the 'genizah' logger, so their lines reach genizah.log.

genizah_core.configure_logger puts the log file's handler on the 'genizah' logger only (and sets
propagate=False). A module that asks for ``logging.getLogger(__name__)`` gets 'desktop.<module>',
which has no handler: its warnings go to stderr (nowhere in the windowed program) and its info
lines are dropped. Until 2026-12 that silenced the research-data update, the first-run window, the
index downloads and the offline packs in genizah.log, the file users send with a bug report.
"""
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

CALL = re.compile(r"getLogger\(([^)]*)\)")
ALLOWED = (
    re.compile(r"""\s*["']genizah\.["']\s*\+\s*__name__\s*"""),
    re.compile(r"""\s*["']genizah(\.[^"']*)?["']\s*"""),
)


def offending_calls(text):
    """The arguments of the getLogger calls that name a logger outside 'genizah'."""
    return [arg for arg in CALL.findall(text) if not any(p.fullmatch(arg) for p in ALLOWED)]


def desktop_sources():
    out = subprocess.run(["git", "-C", str(ROOT), "ls-files", "-z", "--", "desktop", "genizah_app.py"],
                         capture_output=True, check=True).stdout.decode("utf-8")
    return [p for p in out.split("\0") if p.endswith(".py")]


def test_the_check_tells_the_two_forms_apart():
    assert offending_calls('logger = logging.getLogger(__name__)') == ['__name__']
    assert offending_calls("logging.getLogger('desktop.data_update')") == ["'desktop.data_update'"]
    assert offending_calls('logging.getLogger()') == ['']
    assert offending_calls('logger = logging.getLogger("genizah." + __name__)') == []
    assert offending_calls("_log.getLogger('genizah.desktop.x').warning(") == []


def test_every_desktop_logger_is_under_genizah():
    files = desktop_sources()
    assert "desktop/data_update.py" in files and "genizah_app.py" in files
    bad = {}
    for rel in files:
        found = offending_calls((ROOT / rel).read_text(encoding="utf-8"))
        if found:
            bad[rel] = found
    assert not bad, ("use logging.getLogger(\"genizah.\" + __name__): these loggers never reach "
                     f"genizah.log: {bad}")
