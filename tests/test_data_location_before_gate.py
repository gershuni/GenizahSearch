# -*- coding: utf-8 -*-
"""Before the start gate, a data folder that is not OK is never touched.

The desktop program enables the pointer (shared/data_location.py) and then imports genizah_app.
When the folder the pointer names is a missing drive, or a folder that is not this data set's,
importing must raise nothing and must not create, open or read anything under that folder, nor
open its pickles (lang.pkl, config.pkl: pickle runs what the file holds). The only writes allowed
are the base folder's startup.log (and the base lock and the journal, which the gate takes). The
fault handler and telemetry stay off.

Each case runs in a fresh process with an audit hook that records every open, every folder made
and every file removed or renamed.
"""
from __future__ import annotations

import json
import os
import pickle
import subprocess
import sys

import pytest

from shared import data_location as dl

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

pytestmark = pytest.mark.skipif(
    os.path.exists(os.path.join(REPO, "Genizah_Index")),
    reason="a portable Genizah_Index beside the code decides the data folder and turns the pointer off")

CHILD = r'''
import json, os, sys
repo = sys.argv[1]
sys.path.insert(0, repo)
os.chdir(repo)
WRITE = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_TRUNC
CHANGES = {"os.mkdir", "os.rename", "os.replace", "os.remove", "os.rmdir", "os.truncate",
           "os.symlink", "os.link", "shutil.rmtree", "shutil.move", "shutil.copyfile"}
events = []

def hook(event, args):
    if event == "open":
        path, mode, flags = args
        if not isinstance(path, (str, bytes, os.PathLike)):
            return
        writing = bool((isinstance(mode, str) and any(c in mode for c in "wax+"))
                       or (isinstance(flags, int) and flags & WRITE))
        events.append(["write" if writing else "read", os.path.abspath(os.fsdecode(path))])
    elif event in CHANGES or event == "sqlite3.connect":
        path = args[0]
        if isinstance(path, (str, bytes, os.PathLike)):
            path = os.path.abspath(os.fsdecode(path))
        events.append(["sqlite" if event == "sqlite3.connect" else "write", str(path)])

from shared import data_location
data_location.enable_pointer()
sys.addaudithook(hook)
import genizah_app
import faulthandler, logging
from desktop import telemetry
import genizah_core
from shared.config import Config
handlers = [getattr(h, "baseFilename", type(h).__name__)
            for name in ("genizah", "GenizahLab") for h in logging.getLogger(name).handlers]
print("RESULT " + json.dumps({
    "events": events, "state": Config.DATA_LOCATION_STATE, "index": Config.INDEX_DIR,
    "reports": Config.REPORTS_DIR, "fault_handler": faulthandler.is_enabled(),
    "telemetry": telemetry.is_enabled(), "lang": genizah_core.CURRENT_LANG, "handlers": handlers}))
'''


def _start(tmp_path, root):
    """Import genizah_app in a fresh process with a pointer to ``root``; the child's report."""
    local, home = tmp_path / "local", tmp_path / "home"
    (home / "Documents").mkdir(parents=True)
    env = {k: v for k, v in os.environ.items()
           if not k.startswith("GENIZAH_") and k != "PYTHONFAULTHANDLER"}
    env.update(LOCALAPPDATA=str(local), HOME=str(home), USERPROFILE=str(home),
               QT_QPA_PLATFORM="offscreen")
    done = subprocess.run([sys.executable, "-I", "-B", "-c", CHILD, REPO], env=env, cwd=REPO,
                          capture_output=True, text=True, encoding="utf-8", errors="replace",
                          timeout=300)
    lines = [ln for ln in done.stdout.splitlines() if ln.startswith("RESULT ")]
    assert done.returncode == 0 and lines, done.stdout[-2000:] + done.stderr[-4000:]
    return json.loads(lines[-1][len("RESULT "):])


def _pointer(tmp_path, monkeypatch, root):
    """Write a pointer to ``root`` in the child's base folder; the base folder."""
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path / "local"))
    dl.write_pointer(dl.Pointer(root=str(root), dataset_id=dl.new_id(), copy_id=dl.new_id()))
    return tmp_path / "local" / dl.APP_FOLDER


NULL_DEVICE = os.path.abspath(os.devnull)


def _under(path, folder):
    folder = os.path.abspath(str(folder))
    return path == folder or path.startswith(folder + os.sep)


def _check_nothing_touched(report, root, base):
    startup_log = os.path.abspath(str(base / dl.STARTUP_LOG_FILENAME))
    marker = os.path.abspath(str(root / dl.MARKER_FILENAME))
    # Not a write to any folder: on Windows platform.system() (keyring imports it) runs
    # `cmd /c ver`, and subprocess opens the null device for its stdin.
    writes = sorted({p for kind, p in report["events"] if kind == "write"} - {NULL_DEVICE})
    assert all(p.startswith(startup_log) for p in writes), writes
    under_root = sorted({p for kind, p in report["events"] if _under(p, root)} - {marker})
    assert under_root == []
    assert [p for kind, p in report["events"] if kind == "sqlite"] == []
    assert report["state"] == dl.MISSING
    assert report["index"] == os.path.join(str(root), "Index")
    assert report["fault_handler"] is False
    assert report["telemetry"] is False
    assert report["lang"] == "en"               # Setup's language; a run from source: English


def test_a_missing_folder_is_not_touched_or_made(tmp_path, monkeypatch):
    root = tmp_path / "absent" / "GenizahSearchPro"
    base = _pointer(tmp_path, monkeypatch, root)
    report = _start(tmp_path, root)
    _check_nothing_touched(report, root, base)
    assert not (tmp_path / "absent").exists()
    assert report["handlers"][0] == os.path.abspath(str(base / dl.STARTUP_LOG_FILENAME))
    assert "NullHandler" in report["handlers"]   # the Lab log
    assert not (tmp_path / "home" / "Documents" / "GenizahSearchPro").exists()


def test_a_folder_without_the_marker_has_its_pickles_left_unread(tmp_path, monkeypatch):
    root = tmp_path / "other" / "GenizahSearchPro"
    (root / "Index").mkdir(parents=True)
    (root / "Index" / "lang.pkl").write_bytes(pickle.dumps("he"))
    (root / "Index" / "config.pkl").write_bytes(pickle.dumps({"telemetry_enabled": True}))
    before = sorted(os.listdir(root / "Index"))
    base = _pointer(tmp_path, monkeypatch, root)
    report = _start(tmp_path, root)
    _check_nothing_touched(report, root, base)
    assert sorted(os.listdir(root / "Index")) == before
    assert sorted(os.listdir(root)) == ["Index"]


def test_a_base_folder_that_cannot_be_written_leaves_no_log_file(tmp_path, monkeypatch):
    root = tmp_path / "absent" / "GenizahSearchPro"
    base = _pointer(tmp_path, monkeypatch, root)
    (base / dl.STARTUP_LOG_FILENAME).mkdir()          # startup.log cannot be opened
    report = _start(tmp_path, root)
    _check_nothing_touched(report, root, base)
    assert not any(h.endswith(dl.STARTUP_LOG_FILENAME) for h in report["handlers"])
