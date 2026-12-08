# -*- coding: utf-8 -*-
"""``genizah_app.py --self-test-data-location``: the real start, run as the program, with every
dialog of the start gate answered Quit.

Each case runs genizah_app.py as ``__main__`` in a fresh process under an audit hook, so it shows
that the program enables the pointer itself (a module that imports genizah_app does not), that
the start chooses the dialog the state calls for, and that with a data folder that is not ready
nothing under it is opened, made or written -- by the import or by the gate. The packaging smoke
(tests/test_local_pyinstaller_smoke.py) runs the same flag on the built program.
"""
from __future__ import annotations

import json
import os
import subprocess
import sys

import pytest

from shared import data_location as dl

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

pytestmark = pytest.mark.skipif(
    os.path.exists(os.path.join(REPO, "Genizah_Index")),
    reason="a portable Genizah_Index beside the code decides the data folder and turns the pointer off")

CHILD = r'''
import json, os, runpy, sys
repo, how = sys.argv[1], sys.argv[2]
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

sys.addaudithook(hook)
code = None
if how == "program":
    sys.argv = [os.path.join(repo, "genizah_app.py"), "--self-test-data-location"]
    try:
        runpy.run_path(sys.argv[0], run_name="__main__")
    except SystemExit as e:
        code = e.code
else:
    import genizah_app  # noqa: F401
from shared import data_location
from shared.config import Config
print("RESULT " + json.dumps({"events": events, "code": code, "enabled": data_location.pointer_enabled(),
                              "state": Config.DATA_LOCATION_STATE}))
'''


def _run(tmp_path, how="program"):
    local, home = tmp_path / "local", tmp_path / "home"
    (home / "Documents").mkdir(parents=True)
    env = {k: v for k, v in os.environ.items()
           if not k.startswith("GENIZAH_") and k != "PYTHONFAULTHANDLER"}
    env.update(LOCALAPPDATA=str(local), HOME=str(home), USERPROFILE=str(home), QT_QPA_PLATFORM="offscreen")
    done = subprocess.run([sys.executable, "-I", "-B", "-c", CHILD, REPO, how], env=env, cwd=REPO,
                          capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=300)
    lines = done.stdout.splitlines()
    results = [ln for ln in lines if ln.startswith("RESULT ")]
    assert done.returncode == 0 and results, done.stdout[-2000:] + done.stderr[-4000:]
    report = json.loads(results[-1][len("RESULT "):])
    report["said"] = [ln for ln in lines if ln.startswith("DATA_LOCATION_")]
    return report


def _point(tmp_path, monkeypatch, root):
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path / "local"))
    dl.write_pointer(dl.Pointer(root=str(root), dataset_id=dl.new_id(), copy_id=dl.new_id()))
    return tmp_path / "local" / dl.APP_FOLDER


NULL_DEVICE = os.path.abspath(os.devnull)


def _under(path, folder):
    folder = os.path.abspath(str(folder))
    return path == folder or path.startswith(folder + os.sep)


def _untouched(report, root, base):
    """Only the start log written; under the folder, only its marker read."""
    # Not a write to any folder: on Windows platform.system() (keyring imports it) runs
    # `cmd /c ver`, and subprocess opens the null device for its stdin.
    writes = sorted({p for kind, p in report["events"] if kind == "write"} - {NULL_DEVICE})
    assert all(p.startswith(os.path.abspath(str(base / dl.STARTUP_LOG_FILENAME))) for p in writes), writes
    marker = os.path.abspath(str(root / dl.MARKER_FILENAME))
    assert sorted({p for kind, p in report["events"] if _under(p, root)} - {marker}) == []
    assert [p for kind, p in report["events"] if kind == "sqlite"] == []


def test_a_folder_on_a_drive_that_is_gone_gets_the_missing_dialog(tmp_path, monkeypatch):
    root = tmp_path / "absent" / dl.APP_FOLDER
    base = _point(tmp_path, monkeypatch, root)
    report = _run(tmp_path)
    assert (report["code"], report["enabled"], report["state"]) == (0, True, dl.MISSING)
    assert report["said"] == ["DATA_LOCATION_OK outcome=quit state=missing shown=missing"]
    _untouched(report, root, base)
    assert not (tmp_path / "absent").exists()
    assert set(os.listdir(base)) <= {dl.POINTER_FILENAME, dl.STARTUP_LOG_FILENAME}, "the base lock is released"


def test_an_empty_folder_gets_the_missing_dialog_and_stays_empty(tmp_path, monkeypatch):
    root = tmp_path / "empty" / dl.APP_FOLDER
    root.mkdir(parents=True)
    base = _point(tmp_path, monkeypatch, root)
    report = _run(tmp_path)
    assert report["said"] == ["DATA_LOCATION_OK outcome=quit state=missing shown=missing"]
    _untouched(report, root, base)
    assert os.listdir(root) == []


def test_with_no_pointer_the_start_goes_on_and_marks_the_default_folder(tmp_path):
    report = _run(tmp_path)
    assert (report["code"], report["enabled"], report["state"]) == (0, True, dl.OK)
    assert report["said"] == ["DATA_LOCATION_OK outcome=go state=ok shown=-"]
    marker = dl.read_marker(str(tmp_path / "local" / dl.APP_FOLDER))
    assert isinstance(marker, dl.Marker) and marker.state == dl.ACTIVE


def test_importing_genizah_app_leaves_the_pointer_off(tmp_path, monkeypatch):
    """A test or a tool that imports the module gets the base folder, whatever pointer exists."""
    root = tmp_path / "absent" / dl.APP_FOLDER
    _point(tmp_path, monkeypatch, root)
    report = _run(tmp_path, how="import")
    assert (report["enabled"], report["state"]) == (False, dl.OK)
