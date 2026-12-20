"""The home page names the text search's three main modes, and only those, under the Text Search
card: Exact, Variants, Advanced (2026-12). Each is a plain link that opens the search page in
that mode, by the mode's own short name.

History, so the faults do not come back. A cloud of chips once listed the modes: one for the
Advanced mode read "Join Search" (in English, the Joins Lab, another tool) and one for Regex read
"Advanced Search". The chips went; the Advanced mode then had a name in a line of other tools
under the cards ("More:"), and that line went too. The three links came back on the card itself,
named as the search page's own mode list names them. Regex is an option inside Advanced, not a
mode of its own, so the home page does not offer it. The catalogue's mode is opened by "Search the
catalogue" beside the Search button and by its own card (``tests/test_home_query_routing.py``).
The Advanced mode's long name is "Advanced Search"; until 2026-12 it carried "(Responsa style)"
after it, the mode's former name."""

import re
from pathlib import Path

from shared.genizah_translations import TRANSLATIONS

_SRC = (Path(__file__).resolve().parent.parent / "web" / "pages" / "home.py").read_text(encoding="utf-8")


def test_the_home_page_links_the_three_main_modes_and_no_other():
    assert re.findall(r"/search\?mode=(\w+)", _SRC) == ["exact", "variants", "responsa"]
    assert "('Exact', '/search?mode=exact')" in _SRC
    assert "('Variants', '/search?mode=variants')" in _SRC
    assert "('Advanced', '/search?mode=responsa')" in _SRC
    assert "mode=Regex" not in _SRC
    assert "tr('Join Search')" not in _SRC
    assert "tr('Advanced Search" not in _SRC
    assert "Regex Search" not in TRANSLATIONS          # the old chip's label, removed with it


def test_the_links_read_as_the_search_pages_own_mode_names():
    assert TRANSLATIONS["Exact"] == "מדויק"
    assert TRANSLATIONS["Variants"] == "וריאנטים"
    assert TRANSLATIONS["Advanced"] == "מתקדם"


def test_the_modes_keep_their_names_on_the_search_page():
    assert TRANSLATIONS["Advanced Search"] == "חיפוש מתקדם"
    assert "Advanced Search (Responsa style)" not in TRANSLATIONS   # the former name, removed with it
    assert TRANSLATIONS["Regex"] == "ביטוי רגולרי"          # the mode's own term, on the search page
