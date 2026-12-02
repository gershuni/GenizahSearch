"""scripts/bump_version.py on copies of the files it edits: what a web-only bump keeps."""
import importlib.util
import re
import shutil
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
FILES = [
    "version.py",
    "version_info.txt",
    "CompileScriptGenizah.iss",
    "README.md",
    "tests/test_release_artifacts.py",
]


def _bumper(tmp_path, monkeypatch):
    spec = importlib.util.spec_from_file_location(
        "bump_version_under_test", REPO_ROOT / "scripts" / "bump_version.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    for rel in FILES:
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(REPO_ROOT / rel, tmp_path / rel)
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
