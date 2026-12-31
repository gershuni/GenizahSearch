"""The name Windows knows the desktop app by (its AppUserModelID) is one name, the same in every version.

A taskbar pin belongs to that name. With the version in it, every upgrade was another program to Windows: the
pinned icon stayed behind and the running window got a second one.
"""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NAME = "genizah.search.pro.12.7.0"      # 12.7.0's own: pins made in it stay. Never changed again.


def test_the_running_app_gives_the_one_name():
    calls = re.findall(r"SetCurrentProcessExplicitAppUserModelID\((.*?)\)", (ROOT / "genizah_app.py").read_text(encoding="utf-8"))
    assert calls == [repr(NAME)]


def test_the_installer_s_shortcuts_carry_it_too():
    script = (ROOT / "CompileScriptGenizah.iss").read_text(encoding="utf-8")
    assert re.findall(r'^#define MyAppUserModelID "(.*)"', script, re.M) == [NAME]
    icons = [line for line in script.split("[Icons]")[1].split("[Run]")[0].splitlines() if line.startswith("Name:")]
    assert len(icons) == 2 and all('AppUserModelID: "{#MyAppUserModelID}"' in line for line in icons)
