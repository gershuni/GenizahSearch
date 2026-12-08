"""The home page's mode chips say which mode they open. The Responsa chip read
"Join Search" (in English, the Joins Lab, another tool) and the Regex chip read
"Advanced Search"."""

from pathlib import Path

from shared.genizah_translations import TRANSLATIONS

_SRC = (Path(__file__).resolve().parent.parent / "web" / "pages" / "home.py").read_text(encoding="utf-8")


def test_each_mode_chip_is_named_for_its_mode():
    assert "('hub', tr('Advanced Search (Responsa style)'), '/search?mode=responsa', None)" in _SRC
    assert "('terminal', tr('Regex Search'), '/search?mode=Regex', None)" in _SRC
    assert "tr('Join Search')" not in _SRC


def test_both_labels_have_hebrew():
    assert TRANSLATIONS["Advanced Search (Responsa style)"] == "חיפוש מתקדם (בסגנון השו״ת)"
    assert "ביטוי רגולרי" in TRANSLATIONS["Regex Search"]          # the Regex mode's own term
    assert TRANSLATIONS["Regex"] == "ביטוי רגולרי"
