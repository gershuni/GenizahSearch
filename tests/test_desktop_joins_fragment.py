# -*- coding: utf-8 -*-
"""The desktop Joins Lab's fragment at the side (desktop/joins_fragment_panel.py) and the page shown when none is
open (desktop/joins_start.py)."""
from __future__ import annotations

import sys
from types import SimpleNamespace

import pytest

pytest.importorskip("PyQt6.QtWidgets")
from PyQt6.QtCore import QPoint, Qt  # noqa: E402
from PyQt6.QtTest import QTest  # noqa: E402
from PyQt6.QtWidgets import QApplication, QLabel  # noqa: E402

from joins_lab_desktop import english, picture, sid, stub_readers  # noqa: E402

_app = QApplication.instance() or QApplication(sys.argv)
pytestmark = pytest.mark.gui   # imports PyQt6: gui bucket only

MEMBERS = [{"other_sid": sid(1), "other_shelf": "T-S 1", "source": "user"},
           {"other_sid": sid(2), "other_shelf": "T-S 2", "source": "PGP"},
           {"other_sid": "", "other_shelf": "ENA 3", "source": "community"}]


@pytest.fixture(autouse=True)
def in_english(monkeypatch):
    english(monkeypatch)


@pytest.fixture
def panel(monkeypatch):
    from desktop.joins_fragment_panel import FragmentPanel
    stub_readers(monkeypatch)
    done = []
    out = FragmentPanel(SimpleNamespace(searcher=None, meta_mgr=None), lambda key, _button: done.append(key),
                        lambda key, member, _button: done.append((key, member["other_shelf"])), lambda: done.append("to puzzle"),
                        lambda member, _at: done.append(("menu", member["other_shelf"])))
    out.done = done
    return out


# -- what a fragment is ---------------------------------------------------------------------------------------

def _plain(text):
    return "".join(ch for ch in text if ch not in "\u2066\u2067\u2068\u2069\u200e\u200f")


@pytest.mark.parametrize("lang, said", [
    ("en", "Letters, Law · 1100 · 13.2×18.4 cm · Letter"), ("he", "מכתבים, הלכה · 1100 · 13.2×18.4 ס\"מ · Letter")])
def test_one_line_says_what_a_fragment_is(monkeypatch, lang, said):
    from desktop.joins_fragment_panel import what_it_is
    english(monkeypatch, lang)
    details = {"domains": [{"domain": "Letters", "domain_heb": "מכתבים"}, {"domain": "Law", "domain_heb": "הלכה"}],
               "dating": "1100", "width_cm": 13.2, "height_cm": 18.4}
    assert _plain(what_it_is("", details, "Letter")) == said
    assert _plain(what_it_is("CUL", details, "Letter")).endswith(said) and "Cambridge" in what_it_is("CUL", None) or lang == "he"
    assert what_it_is("", None) == ""


def test_the_copy_button_copies_the_plain_shelfmark(panel, monkeypatch):
    from desktop import joins_fragment_panel as module
    copied = []                     # not Windows' own clipboard: it is the user's, and is refused while the screen is locked
    monkeypatch.setattr(module, "QApplication", SimpleNamespace(clipboard=lambda: SimpleNamespace(setText=copied.append)))
    panel.card.show_shelfmark("T-S NS 157.175")
    panel.card.copy.click()
    assert copied == ["T-S NS 157.175"]


def test_the_fragments_buttons_are_all_in_sight(panel):
    assert [button.text() for button in panel.buttons.values()] == ["Browse", "List", "Puzzle", "Add a join"]
    for button in panel.buttons.values():
        button.click()
    assert panel.done == ["browse", "list", "puzzle", "join"]


# -- the joins it is known to have --------------------------------------------------------------------------------

def test_with_no_known_joins_there_is_no_such_tab(panel):
    panel.show_known([], lambda _source: "")
    assert panel.known_tab.isHidden() and panel.image_tab.isHidden()


def test_the_known_joins_have_a_tab_that_says_how_many(panel):
    panel.show_known(MEMBERS, lambda source: source.upper())
    assert panel.known_tab.text() == "Known joins (3)" and not panel.known_tab.isHidden()
    assert panel.stack.currentIndex() == 0                          # the image stays on show
    panel.known_tab.click()
    assert panel.stack.currentIndex() == 1 and not panel.image_tab.isChecked()
    row = panel.known.rows[1]
    assert "PGP" in [getattr(label, "full_text", label.text()) for label in row.findChildren(QLabel)]
    for button in row.buttons.values():
        assert button.accessibleName() or button.text()             # the icons have names
        button.click()
    row.picture.pressed.emit()
    assert panel.done == [(key, "T-S 2") for key in ("browse", "list", "puzzle", "work", "work")]
    panel.show_known([], lambda _source: "")                        # another fragment, with none
    assert panel.stack.currentIndex() == 0


def test_the_ticked_ones_go_to_the_puzzle_together(panel):
    panel.show_known(MEMBERS, lambda source: source)
    known = panel.known
    assert not known.puzzle.isEnabled()
    known.rows[1].tick.click()
    assert known.ticked() == [sid(2)] and known.puzzle.isEnabled() and not known.all.isChecked()
    known.all.click()
    assert len(known.ticked()) == 3 and known.all.isChecked()
    known.puzzle.click()
    assert panel.done == ["to puzzle"]
    known.all.click()
    assert known.ticked() == [] and not known.puzzle.isEnabled()


def test_a_picture_reaches_its_member_and_a_late_one_nobody(panel):
    panel.show_known(MEMBERS, lambda source: source)
    panel.known.set_picture(1, picture())
    panel.known.set_picture(2, None)
    panel.known.set_picture(9, picture())
    assert panel.known.rows[1].picture.pixmap() is not None and panel.known.rows[2].picture.said() == "No image"


# -- the start page -------------------------------------------------------------------------------------------------

@pytest.fixture
def start():
    from desktop.joins_start import StartPage
    out = StartPage(lambda sys_id, shelf: opened.append((sys_id, shelf)))
    opened = out.opened = []
    out.setAttribute(Qt.WidgetAttribute.WA_DontShowOnScreen, True)
    return out


def test_the_start_page_opens_a_fragment_by_a_press_or_a_key(start):
    from desktop.joins_start import EXAMPLES
    start.resize(1200, 700)
    start.show()
    QApplication.processEvents()
    first, second = start.tiles()[:2]
    QTest.mouseClick(first, Qt.MouseButton.LeftButton, pos=QPoint(20, 20))
    QTest.mouseClick(first, Qt.MouseButton.RightButton, pos=QPoint(20, 20))
    QTest.keyClick(second, Qt.Key.Key_Return)
    assert start.opened == [(EXAMPLES[0][1], EXAMPLES[0][0]), (EXAMPLES[1][1], EXAMPLES[1][0])]
    assert first.accessibleName().startswith(EXAMPLES[0][0]) and first.focusPolicy() == Qt.FocusPolicy.StrongFocus


def test_the_ones_seen_last_stand_in_one_line_and_not_at_all_when_there_are_none(start):
    assert start.recent.isHidden() and start.recent_name.isHidden()
    start.resize(700, 700)
    start.show()
    start.show_recent([(sid(n), f"T-S {n}", "") for n in range(1, 9)])
    QApplication.processEvents()
    assert not start.recent.isHidden() and len(start.recent.tiles) == 5
    in_line = [tile for tile in start.recent.tiles if not tile.isHidden()]
    assert 1 <= len(in_line) < 5 and len({tile.y() for tile in in_line}) == 1
    start.resize(1300, 700)
    QApplication.processEvents()
    assert all(not tile.isHidden() for tile in start.recent.tiles)


def test_a_start_picture_goes_to_its_tile(start):
    from PyQt6.QtGui import QPixmap
    start.show_recent([(sid(1), "T-S 1", "")])
    start.set_picture(4, QPixmap.fromImage(picture()))
    start.set_picture(0, None)
    start.set_picture(77, None)
    assert start.tiles()[4].picture.pixmap() is not None and start.tiles()[0].picture.said() == "No image"


def test_the_examples_are_the_websites(monkeypatch):
    """The two start pages show the same torn fragments, said in the same words."""
    import ast
    import pathlib

    from desktop.joins_start import EXAMPLES
    tree = ast.parse((pathlib.Path(__file__).parent.parent / "web" / "pages" / "joins_start.py").read_text(encoding="utf-8"))
    said = {node.value for node in ast.walk(tree) if isinstance(node, ast.Constant) and isinstance(node.value, str)}
    for shelf, _sys_id, note in EXAMPLES:
        assert {shelf, note} <= said, shelf
