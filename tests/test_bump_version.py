"""scripts/bump_version.py on copies of the files it edits: what a web-only bump keeps."""
import importlib.util
import os
import re
import runpy
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
FILES = [
    "version.py",
    "version_info.txt",
    "CompileScriptGenizah.iss",
    "README.md",
    "tests/test_release_artifacts.py",
    "shared/whats_new_stops.py",
]
STOPS = "shared/whats_new_stops.py"


def _bumper(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location(
        "bump_version_under_test", REPO_ROOT / "scripts" / "bump_version.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    for rel in FILES:
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(REPO_ROOT / rel, tmp_path / rel)
    # The coming release's number, which is written in before the bump.
    for rel in (STOPS, "README.md"):
        (tmp_path / rel).write_text(_read(REPO_ROOT, rel).replace("{n}", "12"), encoding="utf-8")
    monkeypatch.setattr(module, "ROOT", tmp_path)
    return module


def _read(root, rel):
    return (root / rel).read_text(encoding="utf-8")


def _installers(root):
    return re.findall(r"GenizahSearchPro_V([\d.]+)_Setup\.exe", _read(root, "README.md"))


@pytest.mark.parametrize("web_only", [True, False])
def test_bump_renames_the_installer_only_for_a_desktop_release(tmp_path, monkeypatch, web_only):
    bumper = _bumper(tmp_path, monkeypatch)
    before = _installers(tmp_path)
    assert before

    bumper.bump("99.0.1", web_only=web_only)

    assert 'APP_VERSION = "99.0.1"' in _read(tmp_path, "version.py")
    assert _read(tmp_path, "README.md").startswith("# Dicta Genizah Search Pro 99.0.1")
    assert '_TARGET_VERSION = "99.0.1"' in _read(tmp_path, "tests/test_release_artifacts.py")
    assert "OutputBaseFilename=GenizahSearchPro_V99.0.1_Setup" in _read(
        tmp_path, "CompileScriptGenizah.iss")
    assert _installers(tmp_path) == (before if web_only else ["99.0.1"] * len(before))


def _next_names(root):
    return re.findall(r"^    Stop\('[a-z0-9-]+', (NEXT_\w+),", _read(root, STOPS), flags=re.M)


def _with_stops(root, *names):
    lines = "".join(f"    Stop('s-{n}', {name}, 'search', '/search',\n" for n, name in enumerate(names))
    (root / STOPS).write_text(f"from x import NEXT_DESKTOP, NEXT_WEB\n{lines}", encoding="utf-8")


def test_every_coming_stop_is_written_as_the_bump_reads_it():
    """A stop the pattern missed would stay hidden after its release."""
    from shared import whats_new_stops
    from shared.whats_new_tour import NEXT
    waiting = [s for s in whats_new_stops.WEB + whats_new_stops.DESKTOP if s.version in NEXT.values()]
    assert len(_next_names(REPO_ROOT)) == len(waiting)


def test_a_bump_writes_the_version_into_the_coming_stops(tmp_path, monkeypatch):
    bumper = _bumper(tmp_path, monkeypatch)
    _with_stops(tmp_path, "NEXT_WEB", "NEXT_DESKTOP")
    assert STOPS in bumper.bump("99.0.1")
    assert _next_names(tmp_path) == []
    text = _read(tmp_path, STOPS)
    assert text.count("'99.0.1',") == 2 and text.startswith("from x import NEXT_DESKTOP, NEXT_WEB")


def test_a_number_still_to_write_stops_the_bump_before_it_writes(tmp_path, monkeypatch, capsys):
    """A desktop stop's number does not hold a web-only release."""
    bumper = _bumper(tmp_path, monkeypatch)
    _with_stops(tmp_path, "NEXT_WEB", "NEXT_DESKTOP")
    with open(tmp_path / STOPS, "a", encoding="utf-8") as f:
        f.write("         ('T', 'T'), ('It adds {n}.', 'It adds {n}.')),\n")
    version = _read(tmp_path, "version.py")
    with pytest.raises(SystemExit, match="s-1"):
        bumper.bump("99.0.1")
    assert _read(tmp_path, "version.py") == version and _next_names(tmp_path) == ["NEXT_WEB", "NEXT_DESKTOP"]
    bumper.bump("99.0.1", dry_run=True)
    assert "WARN" in capsys.readouterr().out
    bumper.bump("99.0.1", web_only=True)
    assert _next_names(tmp_path) == ["NEXT_DESKTOP"]


@pytest.mark.parametrize("name", ["README.md", "CHANGELOG.md"])
def test_a_number_still_to_write_in_the_release_texts_stops_the_bump(tmp_path, monkeypatch, name):
    bumper = _bumper(tmp_path, monkeypatch)
    text = _read(tmp_path, name) if (tmp_path / name).exists() else ""
    (tmp_path / name).write_text(text + "\nThis release adds {n} pages.\n", encoding="utf-8")
    version = _read(tmp_path, "version.py")
    with pytest.raises(SystemExit, match=name):
        bumper.bump("99.0.1")
    assert _read(tmp_path, "version.py") == version
    (tmp_path / name).write_text(text + "\nOther changes keep their `{n}`.\n", encoding="utf-8")
    bumper.bump("99.0.1")
    assert 'APP_VERSION = "99.0.1"' in _read(tmp_path, "version.py")


def test_a_web_only_bump_leaves_the_desktops_stops_waiting(tmp_path, monkeypatch):
    bumper = _bumper(tmp_path, monkeypatch)
    _with_stops(tmp_path, "NEXT_WEB", "NEXT_DESKTOP")
    bumper.bump("99.0.1", web_only=True)
    assert _next_names(tmp_path) == ["NEXT_DESKTOP"]


def test_a_release_with_no_stops_and_a_dry_run_change_nothing(tmp_path, monkeypatch, capsys):
    bumper = _bumper(tmp_path, monkeypatch)
    _with_stops(tmp_path)
    assert STOPS not in bumper.bump("99.0.1")
    assert "WARN" not in capsys.readouterr().out
    _with_stops(tmp_path, "NEXT_WEB")
    bumper.bump("99.0.2", dry_run=True)
    assert _next_names(tmp_path) == ["NEXT_WEB"]


def test_the_desktops_half_at_the_same_version(tmp_path, monkeypatch):
    """The website had the version first; the installer comes later with the same number. A website
    stop added in between belongs to the website's next release."""
    bumper = _bumper(tmp_path, monkeypatch)
    bumper.bump("99.0.1", web_only=True)
    _with_stops(tmp_path, "NEXT_DESKTOP", "NEXT_WEB")
    monkeypatch.setattr("sys.argv", ["bump_version.py", "99.0.1"])
    bumper.main()
    assert _next_names(tmp_path) == ["NEXT_WEB"]
    assert set(_installers(tmp_path)) == {"99.0.1"}


def test_the_websites_half_run_twice_changes_nothing(tmp_path, monkeypatch):
    bumper = _bumper(tmp_path, monkeypatch)
    bumper.bump("99.0.1", web_only=True)
    _with_stops(tmp_path, "NEXT_DESKTOP", "NEXT_WEB")
    monkeypatch.setattr("sys.argv", ["bump_version.py", "99.0.1", "--web-only"])
    with pytest.raises(SystemExit) as done:
        bumper.main()
    assert done.value.code == 0 and _next_names(tmp_path) == ["NEXT_DESKTOP", "NEXT_WEB"]


def test_the_stops_file_still_lints_and_loads_after_a_bump(tmp_path, monkeypatch):
    """With every stop stamped, nothing in the file uses the two NEXT names it imports. The first
    stop of each app is made to wait, since after a release none may."""
    bumper = _bumper(tmp_path, monkeypatch)
    text = _read(REPO_ROOT, STOPS).replace("{n}", "12")
    for app in ("WEB", "DESKTOP"):
        text, made = re.subn(rf"(^{app} = \(.*?^    Stop\('[a-z0-9-]+', )[^,]+,", rf"\g<1>NEXT_{app},", text,
                             count=1, flags=re.M | re.S)
        assert made == 1
    (tmp_path / STOPS).write_text(text, encoding="utf-8")
    bumper.bump("99.0.1")
    assert _next_names(tmp_path) == []
    ran = runpy.run_path(str(tmp_path / STOPS))
    assert all("99.0.1" in {stop.version for stop in ran[app]} for app in ("WEB", "DESKTOP"))
    ruff = shutil.which("ruff", path=os.pathsep.join([str(Path(sys.executable).parent), os.environ.get("PATH", "")]))
    if ruff:
        done = subprocess.run([ruff, "check", "--config", str(REPO_ROOT / "ruff.toml"), str(tmp_path / STOPS)],
                              capture_output=True, text=True)
        assert done.returncode == 0, done.stdout
