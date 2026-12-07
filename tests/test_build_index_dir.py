# -*- coding: utf-8 -*-
"""``build_index.py --index-dir <folder>`` writes nothing beside the code or into the live index.

On a machine running the app from source with its index in ``~/Genizah_Tantivy_Index``, one
``--index-dir`` build left ``<repo>/Genizah_Index`` holding ``genizah.log`` and
``lab/lab_genizah.log``: build_index.py made that folder before importing genizah_core, and the
loggers opened ``Config.LOG_FILE`` at import, before ``--index-dir`` was read. From then on
shared/config.py chose that empty folder as the index folder for the app and every script run
from the repository: no index, and settings, lists and My Library read from the wrong place.

Each test copies build_index.py, genizah_core.py, version.py and shared/ into a temporary
repository root and runs build_index.py there in its own process, so the folder beside the code
is a temporary one. HOME, USERPROFILE and LOCALAPPDATA point into the temporary tree too. The
corpus named does not exist, so main() stops after the argument handling (exit 1) and builds
nothing; the loggers, the folder choice and --caches-from have all run by then.
"""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
# What build_index.py imports before main() runs (genizah_core reads version through shared/).
ROOT_FILES = ("build_index.py", "genizah_core.py", "version.py")


def _tree(tmp_path):
    """A temporary repository root, home and LOCALAPPDATA; returns their paths."""
    repo = tmp_path / "repo"
    repo.mkdir()
    for name in ROOT_FILES:
        shutil.copy2(REPO_ROOT / name, repo / name)
    shutil.copytree(REPO_ROOT / "shared", repo / "shared",
                    ignore=shutil.ignore_patterns("__pycache__"))
    home = tmp_path / "home"
    home.mkdir()
    appdata = tmp_path / "appdata"
    appdata.mkdir()
    return repo, home, appdata


def _run(repo, home, appdata, *args, env_extra=None):
    """Run the copied build_index.py from a neutral folder; returns the finished process."""
    env = dict(os.environ)
    env.pop("GENIZAH_INDEX_DIR", None)
    env.update(HOME=str(home), USERPROFILE=str(home), LOCALAPPDATA=str(appdata),
               PYTHONIOENCODING="utf-8")
    env.update(env_extra or {})
    work = repo.parent / "work"
    work.mkdir(exist_ok=True)
    return subprocess.run(
        [sys.executable, str(repo / "build_index.py"), *args],
        cwd=str(work), env=env, capture_output=True, text=True, encoding="utf-8",
        errors="replace", timeout=300)


def _stopped_after_the_arguments(proc, repo):
    """main() read every argument and stopped at the missing corpus, using the copied code."""
    out = proc.stdout + proc.stderr
    assert proc.returncode == 1, out
    assert "Transcriptions file not found" in out, out
    # Config.FILE_V7 is BASE_DIR/AllGenizah_OLD.txt: the copied shared/config.py ran, not the real one.
    assert f"Transcriptions V0.7: {repo / 'AllGenizah_OLD.txt'}" in out, out
    return out


def _listing(folder):
    """Every file and folder under *folder*, with each file's bytes."""
    return {str(p.relative_to(folder)): (p.read_bytes() if p.is_file() else None)
            for p in sorted(folder.rglob("*"))}


def test_index_dir_makes_no_genizah_index_beside_the_code(tmp_path):
    """The machine where it was seen: the live index in ~/Genizah_Tantivy_Index, none beside the code."""
    repo, home, appdata = _tree(tmp_path)
    live = home / "Genizah_Tantivy_Index"
    live.mkdir()
    (live / "config.pkl").write_bytes(b"live settings")
    before = _listing(live)
    target = tmp_path / "next"

    out = _stopped_after_the_arguments(
        _run(repo, home, appdata, "main", "--index-dir", str(target),
             "--corpus-v8", str(tmp_path / "missing.txt")), repo)

    assert not (repo / "Genizah_Index").exists(), sorted(os.listdir(repo))
    assert f"Index directory: {target}" in out, out
    # The build's logs are in the folder it was given, and nowhere else.
    assert sorted(tmp_path.rglob("genizah.log")) == [target / "genizah.log"]
    assert sorted(tmp_path.rglob("lab_genizah.log")) == [target / "lab" / "lab_genizah.log"]
    # The live folder is as it was, and the folder the app would make next is not made.
    assert _listing(live) == before
    assert not (appdata / "GenizahSearchPro" / "Index").exists()


def test_index_dir_beside_a_live_portable_folder_leaves_it_alone(tmp_path):
    """The server: the live index is <repo>/Genizah_Index, and --caches-from copies its caches."""
    repo, home, appdata = _tree(tmp_path)
    live = repo / "Genizah_Index"
    live.mkdir()
    (live / "metadata_cache.pkl").write_bytes(b"meta")
    (live / "nli_cache.pkl").write_bytes(b"nli")
    before = _listing(live)
    target = tmp_path / "next"

    _stopped_after_the_arguments(
        _run(repo, home, appdata, "main", "--index-dir", str(target), "--caches-from", str(live),
             "--corpus-v8", str(tmp_path / "missing.txt")), repo)

    assert _listing(live) == before
    assert (target / "metadata_cache.pkl").read_bytes() == b"meta"
    assert (target / "nli_cache.pkl").read_bytes() == b"nli"
    assert sorted(tmp_path.rglob("genizah.log")) == [target / "genizah.log"]


def test_without_index_dir_the_portable_folder_is_made_and_used(tmp_path):
    """Unchanged without --index-dir: the server relies on build_index.py making <repo>/Genizah_Index."""
    repo, home, appdata = _tree(tmp_path)
    (home / "Genizah_Tantivy_Index").mkdir()

    out = _stopped_after_the_arguments(
        _run(repo, home, appdata, "main", "--corpus-v8", str(tmp_path / "missing.txt")), repo)

    portable = repo / "Genizah_Index"
    assert f"Index directory: {portable}" in out, out
    assert sorted(tmp_path.rglob("genizah.log")) == [portable / "genizah.log"]


def test_genizah_index_dir_alone_chooses_the_folder(tmp_path):
    """GENIZAH_INDEX_DIR, which --index-dir sets, is the index folder even without the flag,
    ahead of a portable folder beside the code, and no portable folder is made for it."""
    repo, home, appdata = _tree(tmp_path)
    target = tmp_path / "chosen"

    out = _stopped_after_the_arguments(
        _run(repo, home, appdata, "main", "--corpus-v8", str(tmp_path / "missing.txt"),
             env_extra={"GENIZAH_INDEX_DIR": str(target)}), repo)

    assert not (repo / "Genizah_Index").exists()
    assert f"Index directory: {target}" in out, out
    assert sorted(tmp_path.rglob("genizah.log")) == [target / "genizah.log"]

    (repo / "Genizah_Index").mkdir()
    out = _stopped_after_the_arguments(
        _run(repo, home, appdata, "main", "--corpus-v8", str(tmp_path / "missing.txt"),
             env_extra={"GENIZAH_INDEX_DIR": str(target)}), repo)
    assert f"Index directory: {target}" in out, out
    assert list((repo / "Genizah_Index").iterdir()) == []


def test_a_named_folder_that_cannot_be_made_stops_the_run(tmp_path):
    """shared/config.py never swaps a folder named outright for the one next to the code."""
    repo, home, appdata = _tree(tmp_path)
    blocker = tmp_path / "a-file"
    blocker.write_text("not a folder", encoding="utf-8")

    proc = _run(repo, home, appdata, "main", "--corpus-v8", str(tmp_path / "missing.txt"),
                env_extra={"GENIZAH_INDEX_DIR": str(blocker / "index")})

    assert proc.returncode != 0, proc.stdout + proc.stderr
    assert "Transcriptions file not found" not in proc.stdout, proc.stdout
    assert not (repo / "Genizah_Index").exists()
    assert not list(tmp_path.rglob("genizah.log"))
