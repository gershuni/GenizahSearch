# -*- coding: utf-8 -*-
"""Config's data folder with the pointer (shared/data_location.py), and the reads before the gate.

The order: GENIZAH_INDEX_DIR, the portable folder beside the program, the pointer (only when the
desktop program enabled it), the legacy folder, %LOCALAPPDATA%. The first two turn the pointer
off for the whole process. Config is resolved once, at import, so each case runs in a fresh
process, posing as the installed program in a folder of its own (so a Genizah_Index beside this
checkout does not decide every case).

Then, in this process: the language and the telemetry consent are not read from a folder that
may not be opened, nor from one whose marker changed after the state was read; the fault
handler is started only when asked; Reports never raises; and crash_log.txt goes to the
base folder before the gate.
"""
from __future__ import annotations

import json
import os
import pickle
import subprocess
import sys
import threading

import pytest

from shared import data_location as dl
from shared.config import Config

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

CHILD = r'''
import json, os, sys
repo, app_dir, enable = sys.argv[1:4]
sys.path.insert(0, repo)
sys.frozen = True                     # the installed program, in a folder of the test's own
sys.executable = os.path.join(app_dir, "GenizahSearchPro.exe")
if sys.platform == "win32":
    # Windows names Documents by the account, not by HOME: with that lookup finding nothing,
    # Config takes the test's home\Documents, as it does on Linux.
    import ctypes
    ctypes.windll.shell32.SHGetFolderPathW = lambda *args: 1
from shared import data_location
if enable == "1":
    data_location.enable_pointer()
from shared.config import Config
out = {k: v for k, v in vars(Config).items() if isinstance(v, str) and not k.startswith("__")}
out.update(enabled=data_location.pointer_enabled(), data_dir=data_location.data_dir(),
           cache_dir=data_location.cache_dir("puzzle"), may_open=Config.data_may_be_opened())
print("RESULT " + json.dumps(out))
'''


@pytest.fixture
def place(tmp_path, monkeypatch):
    """The folders of one case: the program's, LOCALAPPDATA, the home folder and a data root."""
    class Place:
        app = tmp_path / "app"
        local = tmp_path / "local"
        home = tmp_path / "home"
        base = tmp_path / "local" / dl.APP_FOLDER
        root = tmp_path / "D" / "GenizahSearchPro"
        env = {}
        unset = set()

        def pointer(self, root=None, marker=True, unprotected=True):
            root = root or self.root
            pointer = dl.Pointer(root=str(root), dataset_id=dl.new_id(), copy_id=dl.new_id(),
                                 unprotected=unprotected)
            dl.write_pointer(pointer)
            if marker:
                root.mkdir(parents=True, exist_ok=True)
                dl.write_marker(str(root), dl.Marker(pointer.dataset_id, pointer.copy_id,
                                                     "2026-12-08T00:00:00+00:00"))
            return pointer

        def config(self, enable=True):
            env = {k: v for k, v in os.environ.items() if not k.startswith("GENIZAH_")}
            env.update(LOCALAPPDATA=str(self.local), HOME=str(self.home), USERPROFILE=str(self.home))
            env.update(self.env)
            for name in self.unset:
                env.pop(name, None)
            done = subprocess.run([sys.executable, "-I", "-B", "-c", CHILD, REPO, str(self.app),
                                   "1" if enable else "0"], env=env, capture_output=True,
                                  text=True, encoding="utf-8", errors="replace", timeout=120)
            lines = [ln for ln in done.stdout.splitlines() if ln.startswith("RESULT ")]
            assert done.returncode == 0 and lines, done.stdout[-2000:] + done.stderr[-4000:]
            return json.loads(lines[-1][len("RESULT "):])

    for folder in (Place.app, Place.local, Place.home / "Documents"):
        folder.mkdir(parents=True)
    monkeypatch.setenv("LOCALAPPDATA", str(Place.local))
    return Place()


def _index_paths(cfg):
    """Config's attributes that are paths under INDEX_DIR, by name."""
    index = cfg["INDEX_DIR"]
    return {k: v for k, v in cfg.items()
            if isinstance(v, str) and k.isupper() and (v == index or v.startswith(index + os.sep))}


# ------------------------------------------------------------------------- the resolution table

def test_with_the_pointer_every_index_path_is_in_the_folder_it_names(place):
    place.pointer()
    cfg = place.config()
    index = str(place.root / "Index")
    assert cfg["INDEX_DIR"] == index and cfg["DATA_LOCATION_STATE"] == dl.OK
    assert cfg["INDEX_DIR_SOURCE"] == "pointer"
    paths = _index_paths(cfg)
    assert {"LOG_FILE", "CONFIG_FILE", "LANGUAGE_FILE", "SESSION_FILE", "LAB_DIR", "CACHE_META",
            "IMAGE_CACHE_DIR", "LOCAL_INDEX_DIR", "PASSAGE_INDEX_DIR"} <= set(paths)
    assert cfg["data_dir"] == str(place.root / "data")
    assert cfg["cache_dir"] == str(place.root / "cache" / "puzzle")
    assert cfg["DOWNLOADED_CORPUS"] == str(place.root / "data" / "corpus" / "Transcriptions.txt")
    assert cfg["may_open"] is True
    assert (place.root / "Index").is_dir()
    assert not (place.base / "Index").exists()


def test_without_enable_pointer_the_pointer_is_not_followed(place):
    place.pointer()
    cfg = place.config(enable=False)
    assert cfg["INDEX_DIR"] == str(place.base / "Index") and cfg["INDEX_DIR_SOURCE"] == "default"
    assert cfg["data_dir"] == str(place.base / "data")
    assert not (place.root / "Index").exists()


def test_the_portable_folder_wins_and_turns_the_pointer_off(place):
    (place.app / "Genizah_Index").mkdir()
    place.pointer(root=place.root, marker=False)             # a drive that is not there
    cfg = place.config()
    assert cfg["INDEX_DIR"] == str(place.app / "Genizah_Index") and cfg["INDEX_DIR_SOURCE"] == "portable"
    assert cfg["enabled"] is False and cfg["DATA_LOCATION_STATE"] == dl.OK
    assert cfg["data_dir"] == str(place.base / "data")       # today's paths
    assert not place.root.exists()


def test_genizah_index_dir_wins_and_turns_the_pointer_off(place, tmp_path):
    place.pointer(root=place.root, marker=False)
    place.env["GENIZAH_INDEX_DIR"] = str(tmp_path / "built")
    cfg = place.config()
    assert cfg["INDEX_DIR"] == str(tmp_path / "built") and cfg["INDEX_DIR_SOURCE"] == "GENIZAH_INDEX_DIR"
    assert cfg["enabled"] is False and cfg["DATA_LOCATION_STATE"] == dl.OK
    assert not place.root.exists()


def test_the_pointer_wins_over_the_legacy_folder(place):
    (place.home / "Genizah_Tantivy_Index").mkdir()
    place.pointer()
    assert place.config()["INDEX_DIR"] == str(place.root / "Index")


def test_with_no_pointer_the_legacy_folder_still_wins(place):
    (place.home / "Genizah_Tantivy_Index").mkdir()
    cfg = place.config()
    assert cfg["INDEX_DIR"] == str(place.home / "Genizah_Tantivy_Index") and cfg["INDEX_DIR_SOURCE"] == "legacy"


def test_without_localappdata_the_pointer_in_the_home_folder_is_followed(place, monkeypatch):
    monkeypatch.setenv("LOCALAPPDATA", str(place.home))      # the child's base: ~/GenizahSearchPro
    place.pointer()
    place.unset.add("LOCALAPPDATA")
    cfg = place.config()
    assert cfg["INDEX_DIR"] == str(place.root / "Index")
    assert cfg["data_dir"] == str(place.root / "data")


def test_a_missing_folder_is_named_but_nothing_is_made(place):
    place.pointer(marker=False)
    cfg = place.config()
    assert cfg["DATA_LOCATION_STATE"] == dl.MISSING
    assert cfg["INDEX_DIR"] == str(place.root / "Index")
    assert cfg["REPORTS_DIR"] == str(place.home / "Documents" / "GenizahSearchPro" / "Reports")
    assert cfg["FILE_V8"] == str(place.app / "Transcriptions.txt")
    assert cfg["may_open"] is False
    assert not place.root.exists()
    assert not (place.home / "Documents" / "GenizahSearchPro").exists()


# ------------------------------------------------------------- the reads before the gate (here)

@pytest.fixture
def pointer_on(tmp_path, monkeypatch):
    """The pointer enabled in this process, naming a folder with its marker; off afterwards."""
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path / "local"))
    root = tmp_path / "D"
    root.mkdir()
    pointer = dl.Pointer(root=str(root), dataset_id=dl.new_id(), copy_id=dl.new_id())
    dl.write_pointer(pointer)
    dl.write_marker(str(root), dl.Marker(pointer.dataset_id, pointer.copy_id, "2026-12-08T00:00:00+00:00"))
    dl.enable_pointer()
    monkeypatch.setattr(Config, "DATA_LOCATION_STATE", dl.OK)
    yield pointer
    dl.disable_pointer()


def test_a_marker_changed_after_the_state_was_read_stops_the_pickle_reads(pointer_on):
    assert Config.data_may_be_opened() is True
    dl.write_marker(pointer_on.root, dl.new_marker(pointer_on.dataset_id))   # another copy's
    assert Config.data_may_be_opened() is False


def test_a_state_other_than_ok_stops_the_pickle_reads(monkeypatch):
    monkeypatch.setattr(Config, "DATA_LOCATION_STATE", dl.MISSING)
    assert Config.data_may_be_opened() is False
    monkeypatch.setattr(Config, "DATA_LOCATION_STATE", dl.OK)
    assert Config.data_may_be_opened() is True                  # no pointer: as before


def test_the_language_is_not_read_from_a_folder_that_may_not_be_opened(tmp_path, monkeypatch):
    import genizah_core
    lang = tmp_path / "lang.pkl"
    lang.write_bytes(pickle.dumps("he"))
    saved = []
    monkeypatch.setattr(Config, "LANGUAGE_FILE", str(lang))
    monkeypatch.setattr(genizah_core, "save_language", saved.append)
    monkeypatch.setattr(Config, "data_may_be_opened", staticmethod(lambda: False))
    assert genizah_core.load_language() == "en"                 # Setup's; from source, English
    assert saved == []
    monkeypatch.setattr(Config, "data_may_be_opened", staticmethod(lambda: True))
    assert genizah_core.load_language() == "he"


def test_the_telemetry_consent_is_not_read_from_a_folder_that_may_not_be_opened(monkeypatch):
    import desktop.telemetry as tel
    import shared.posthog_server as ph
    reads = []

    def load():
        reads.append(1)
        return {tel.TELEMETRY_ENABLED_KEY: True}

    monkeypatch.setattr(tel, "load_app_config", load)
    tel._reset_for_tests()
    try:
        monkeypatch.setattr(Config, "data_may_be_opened", staticmethod(lambda: False))
        tel._load_consent_state()
        assert reads == [] and tel.is_enabled() is False
        monkeypatch.setattr(Config, "data_may_be_opened", staticmethod(lambda: True))
        tel._load_consent_state()
        assert reads == [1] and tel.is_enabled() is True
    finally:
        tel._reset_for_tests()
        ph._reset_for_tests()


def test_the_fault_handler_starts_only_when_asked_and_once(monkeypatch):
    import desktop.telemetry as tel
    started = []
    monkeypatch.setattr(tel, "_setup_faulthandler", lambda: started.append(1))
    monkeypatch.setattr(tel, "_fault_handler_started", False)
    hooks = (sys.excepthook, threading.excepthook)
    tel._reset_for_tests()
    try:
        tel.install_exception_hooks()
        assert started == []
        tel.start_fault_handler()
        tel.start_fault_handler()
        assert started == [1]
    finally:
        tel._reset_for_tests()
        sys.excepthook, threading.excepthook = hooks


def test_reports_never_raises_when_neither_folder_can_be_made(tmp_path):
    (tmp_path / "Documents").write_text("a file where the folder would go")
    (tmp_path / "Index").write_text("a file where the folder would go")
    fallback = str(tmp_path / "Index" / "Reports")
    assert Config._pick_writable_dir(str(tmp_path / "Documents" / "Reports"), fallback) == fallback


def test_a_crash_before_the_gate_is_written_to_the_base_folder(tmp_path, monkeypatch):
    from desktop import crash_log
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path / "local"))
    (tmp_path / "local" / dl.APP_FOLDER).mkdir(parents=True)
    monkeypatch.setattr(Config, "INDEX_DIR", str(tmp_path / "D" / "Index"))
    monkeypatch.setattr(Config, "DATA_LOCATION_STATE", dl.MISSING)
    assert crash_log.crash_log_path() == str(tmp_path / "local" / dl.APP_FOLDER / "crash_log.txt")
    monkeypatch.setattr(Config, "DATA_LOCATION_STATE", dl.OK)
    assert crash_log.crash_log_path() == str(tmp_path / "D" / "Index" / "crash_log.txt")
